//! Resolve settlement rates from the selection's already-loaded billing facts.
//! Quota scarcity affects ranking through plan pressure, not the caller's token price.

use std::collections::BTreeMap;

use crate::{subscription::SubscriptionPricing, BasketDimension, BillingPlane, ModelFact};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PriceBasis {
    Metered,
    SubscriptionEquivalent,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PriceRates {
    pub basis: PriceBasis,
    pub multiplier: Option<f64>,
    pub input: f64,
    pub output: f64,
    pub cache_read: Option<f64>,
    pub cache_write: Option<f64>,
    pub cache_write_ttl: BTreeMap<String, f64>,
    /// For the task estimate only; the public rate table has no reasoning field.
    pub reasoning: ReasoningRate,
}

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub enum ReasoningRate {
    #[default]
    IncludedInOutput,
    Separate(f64),
    Unpriced,
}

/// Credential coverage must be for the answered route, not merely its provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct PriceBilling<'a> {
    pub covering_subscription: bool,
    pub covering_metered: bool,
    pub priced_per_token_only: bool,
    pub metered_fallback: bool,
    /// Pay-per-use plane for a mixed-credential fallback. The subscription
    /// plane may quote different list rates and cannot stand in for this one.
    pub metered_plane: Option<&'a BillingPlane>,
    /// The result of the same `SubscriptionPool::price` call used for ranking.
    pub subscription_pricing: Option<&'a SubscriptionPricing>,
    /// Quote the catalog's list rates for a plan whose value nobody measured,
    /// as `Metered` and without a multiplier. Otherwise such a plan has no price.
    pub list_rates_for_unmeasured_plan: bool,
}

impl PriceBilling<'_> {
    /// A key that is paid per use may stand in for the plan, so its rates count.
    fn mixed_fallback(&self) -> bool {
        self.covering_subscription && self.metered_fallback && self.covering_metered
    }

    /// Whether the resolved rates are those of a plan, not of a pay-per-use login.
    pub fn on_plan(&self) -> bool {
        self.covering_subscription && !self.priced_per_token_only && !self.mixed_fallback()
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct PriceRateRequest<'a> {
    pub service_tier: Option<&'a str>,
    pub input_tokens: Option<u64>,
    pub context: Option<f64>,
    pub profile_fresh_input: Option<f64>,
}

impl PriceRateRequest<'_> {
    fn input_size(self) -> f64 {
        self.input_tokens
            .filter(|tokens| *tokens > 0)
            .map(|tokens| tokens as f64)
            .or(self.context)
            .or(self.profile_fresh_input)
            .unwrap_or(0.0)
    }
}

/// `model` holds catalog rates before service-tier ranking overlays. Mode keys
/// select a non-standard tier without borrowing standard rates or the extra
/// quota draw a subscription plan charges for that tier. No catalog reads,
/// quota reads or profile lookups occur here.
/// Missing required rates stay unpriced; cache-write never borrows input rates.
pub fn resolve_price_rates(
    model: &ModelFact,
    billing: PriceBilling<'_>,
    request: PriceRateRequest<'_>,
) -> Option<PriceRates> {
    let mixed_fallback = billing.mixed_fallback();
    let subscription = billing.on_plan();
    let multiplier = if subscription {
        let known = billing.subscription_pricing.and_then(known_value);
        if known.is_none() && !billing.list_rates_for_unmeasured_plan {
            return None;
        }
        known
    } else {
        None
    };
    let divisor = multiplier.unwrap_or(1.0);
    let tier = request.service_tier.filter(|tier| *tier != "standard");
    let plane = if mixed_fallback {
        Some(billing.metered_plane?)
    } else if subscription {
        model.billing_plane.as_ref()
    } else {
        billing.metered_plane.or(model.billing_plane.as_ref())
    };
    let input_size = request.input_size();
    let valid_rate = |value: f64| {
        let value = value / divisor;
        (value.is_finite() && value >= 0.0).then_some(value)
    };
    let rate = |key: &str| {
        let value = match plane {
            Some(plane) => plane_rate(plane, key, tier, input_size),
            None if tier.is_none() => match key {
                "rate.input" => model.input_rate,
                "rate.output" => model.cost_per_m_tok_out,
                "rate.cache_read" => model.cache_read_rate,
                "rate.cache_write" => model.cache_write_rate,
                _ => None,
            },
            None => None,
        }?;
        valid_rate(value)
    };
    let reasoning = match plane {
        Some(plane) => {
            plane_rate_key(plane, "rate.reasoning", tier, input_size).map(|key| plane.rate(key))
        }
        None if tier.is_none() => model.reasoning_rate.map(Some),
        None => None,
    };
    let mut cache_write_ttl = BTreeMap::new();
    if let Some(plane) = plane {
        // A lifetime is the last selector. First choose the cache-write
        // band across all levels and lifetimes. If the combination is
        // missing there, neither the short nor the default rate applies.
        let mut prefix = String::from("rate.cache_write");
        if let Some(band) = cache_write_band(plane, input_size) {
            prefix.push_str(&format!(".above_context.{band}"));
        }
        if let Some(level) = tier {
            prefix.push_str(".mode.");
            prefix.push_str(level);
        }
        prefix.push_str(".ttl.");
        for key in plane.rates.keys() {
            if let Some(lifetime) = key
                .strip_prefix(&prefix)
                .filter(|s| !s.is_empty() && !s.contains('.'))
            {
                if let Some(value) = plane.rate(key).and_then(valid_rate) {
                    cache_write_ttl.insert(lifetime.to_owned(), value);
                }
            }
        }
    }
    Some(PriceRates {
        basis: if multiplier.is_some() {
            PriceBasis::SubscriptionEquivalent
        } else {
            PriceBasis::Metered
        },
        multiplier,
        input: rate("rate.input")?,
        output: rate("rate.output")?,
        cache_read: rate("rate.cache_read"),
        cache_write: rate("rate.cache_write"),
        cache_write_ttl,
        reasoning: match reasoning {
            None => ReasoningRate::IncludedInOutput,
            Some(rate) => rate
                .and_then(valid_rate)
                .map_or(ReasoningRate::Unpriced, ReasoningRate::Separate),
        },
    })
}

/// How much list-price usage one unit of the plan is worth, when it was measured
/// or the operator set it.
fn known_value(pricing: &SubscriptionPricing) -> Option<f64> {
    let assumed = pricing.value_source == "unmeasured"
        || pricing
            .plan_values
            .iter()
            .any(|plan| plan.weight > 0.0 && plan.source == "default");
    let value = pricing.value_multiplier;
    (!assumed && value.is_finite() && value > 0.0).then_some(value)
}

/// The rate of one dimension, such as `rate.input`, for a request whose whole
/// prompt has `input` tokens. Many models cost more above a prompt size, for the
/// whole request and not only for the tokens above that size.
pub fn plane_rate(plane: &BillingPlane, key: &str, tier: Option<&str>, input: f64) -> Option<f64> {
    plane.rate(plane_rate_key(plane, key, tier, input)?)
}

fn cache_write_band(plane: &BillingPlane, input: f64) -> Option<u64> {
    plane
        .rates
        .keys()
        .filter_map(|key| {
            let tail = key.strip_prefix("rate.cache_write.above_context.")?;
            let threshold = tail.split('.').next()?.parse::<u64>().ok()?;
            (input > threshold as f64).then_some(threshold)
        })
        .max()
}

/// Whether the standard rates of a prompt with `input` tokens are other ones
/// than those of a short prompt, in any dimension.
pub fn has_long_prompt_rates(plane: &BillingPlane, input: f64) -> bool {
    BasketDimension::ALL.into_iter().any(|dimension| {
        let key = dimension.fact_key();
        plane_rate_key(plane, key, None, input) != plane_rate_key(plane, key, None, 0.0)
    })
}

fn plane_rate_key<'a>(
    plane: &'a BillingPlane,
    key: &str,
    tier: Option<&str>,
    input: f64,
) -> Option<&'a str> {
    let suffix = tier.map(|tier| format!(".mode.{tier}"));
    let prefix = format!("{key}.above_context.");
    let selected = plane
        .rates
        .keys()
        .filter_map(|candidate| {
            let base = match &suffix {
                Some(suffix) => candidate.strip_suffix(suffix)?,
                None => candidate.as_str(),
            };
            let threshold = base.strip_prefix(&prefix)?.parse::<u64>().ok()?;
            (input > threshold as f64).then_some((threshold, candidate.as_str()))
        })
        .max_by_key(|(threshold, _)| *threshold)
        .map(|(_, key)| key);
    let base = format!("{key}{}", suffix.as_deref().unwrap_or_default());
    selected.or_else(|| {
        plane
            .rates
            .get_key_value(&base)
            .map(|(key, _)| key.as_str())
    })
}

#[cfg(test)]
mod tests;
