use cortexkit_role_routing::select::SelectAnswer;
use striatum_core::billing::BillingRate;
use striatum_core::package_ceiling::{
    BROCA_UNKNOWN_OUTPUT_FALLBACK_TOKENS, PACKAGE_OUTPUT_RESERVE_TOKENS,
};
use striatum_core::price_rates::{plane_rate, resolve_price_rates, PriceBilling, PriceRateRequest};
use striatum_core::ModelFact;

use super::{Budget, Estimate, Proposal};
use crate::fusiform_catalog::PlaneCatalog;

const MAX_NANOS: u64 = (1 << 53) - 1;

pub(super) fn is_explicitly_free(fact: &ModelFact) -> bool {
    let Some(plane) = &fact.billing_plane else {
        return false;
    };
    // Missing prices are not evidence of free usage, and zero input and output
    // prices alone do not rule out charges for other dimensions, such as caching.
    plane.rate("rate.input") == Some(0.0)
        && plane.rate("rate.output") == Some(0.0)
        && plane.rates.keys().all(|key| plane.rate(key) == Some(0.0))
        && fact.input_rate.is_none_or(|rate| rate == 0.0)
        && fact.cost_per_m_tok_out.is_none_or(|rate| rate == 0.0)
}

pub(super) fn attach_mode_rates(fact: &mut ModelFact, catalog: &PlaneCatalog, tier: &str) {
    let Some(plane) = fact.billing_plane.as_mut().filter(|_| tier != "standard") else {
        return;
    };
    let key = format!("{}/{}", plane.provider_id, fact.model_id);
    let modes = catalog.mode_rates(&key, Some(&plane.auth_method), tier);
    let suffix = format!(".mode.{tier}");
    plane.rates.retain(|key, _| !key.ends_with(&suffix));
    for (key, mut rate) in modes.iter().map(|(key, rate)| (key, rate.clone())) {
        // Put aliases to dimensions of the same mode back in its namespace.
        if let BillingRate::BilledAs { key } = &mut rate {
            if modes.contains_key(key) {
                key.push_str(&suffix);
            }
        }
        plane.rates.insert(format!("{key}{suffix}"), rate);
    }
}

fn nanos(dollars: f64) -> u64 {
    (dollars * 1_000_000_000.0)
        .ceil()
        .clamp(1.0, MAX_NANOS as f64) as u64
}

/// The amount named to a Spending Tracker that refuses a request without one,
/// when no price is known.
pub(super) const UNPRICED_MINIMUM_NANOS: u64 = 1;

impl Budget {
    /// Names no amount when no price is known at all.
    ///
    /// `now_ms` is the admission instant. A provider that charges a multiple
    /// of its base rates during peak hours is held at that multiple: the
    /// catalog rates and a linked selection's price are both base prices.
    pub(super) fn estimate<'a>(
        &self,
        proposal: &'a Proposal,
        store: &striatum_store::SqliteRouteStateStore,
        now_ms: u64,
    ) -> Result<Estimate, &'a str> {
        let multiplier = proposal
            .time_windows
            .multiplier_at(i64::try_from(now_ms).unwrap_or(i64::MAX))
            .unwrap_or(1.0);
        let tier = proposal
            .chosen_tier
            .as_deref()
            .filter(|tier| *tier != "standard");
        if tier.is_none() {
            if let Some(price) = proposal
                .select_id
                .as_ref()
                .and_then(|id| store.v1_selection_json(id).ok().flatten())
                .and_then(|bytes| serde_json::from_str::<SelectAnswer>(&bytes).ok())
                .and_then(|answer| answer.price)
                .and_then(|price| price.estimated_task_usd)
                .and_then(|cost| cost.as_f64())
            {
                return Ok(Estimate {
                    rule: "linked_select_price",
                    nanos: Some(nanos(price * multiplier)),
                });
            }
        }

        let fact = proposal.fact.as_ref();
        let published = |tier| {
            let fact = fact.filter(|fact| fact.billing_plane.is_some())?;
            resolve_price_rates(
                fact,
                PriceBilling::default(),
                PriceRateRequest {
                    service_tier: Some(tier),
                    input_tokens: Some(proposal.input_tokens),
                    ..Default::default()
                },
            )
        };
        // Flex and Spot need their own quote, but reserve Standard until the
        // provider confirms the level served. A linked task price may already
        // include the discount, so base tiered holds on catalog rates.
        let rates = match tier {
            Some(tier) => {
                let chosen = published(tier).ok_or(tier)?;
                Some(if matches!(tier, "flex" | "spot") {
                    published("standard").ok_or("standard")?
                } else {
                    chosen
                })
            }
            None => None,
        };
        let (output, rule) = match fact.and_then(|fact| {
            crate::task_profile_refresh::cache()
                .snapshot()
                .typical_output(fact)
        }) {
            Some(output) => (output, "catalog_rate_with_task_profile"),
            None => {
                let maximum = fact.and_then(|fact| {
                    fact.max_output_tokens.filter(|maximum| {
                        *maximum != 0
                            && !fact
                                .context_window
                                .is_some_and(|window| *maximum >= window as u64)
                    })
                });
                let reserve = maximum
                    .unwrap_or(BROCA_UNKNOWN_OUTPUT_FALLBACK_TOKENS)
                    .min(PACKAGE_OUTPUT_RESERVE_TOKENS);
                (reserve as f64, "catalog_rate_with_output_reserve")
            }
        };
        if let Some(rates) = rates {
            let cost = rates.input * proposal.input_tokens as f64 + rates.output * output;
            return Ok(Estimate {
                rule,
                nanos: Some(nanos(cost * multiplier / 1_000_000.0)),
            });
        }
        let plane = fact.and_then(|fact| fact.billing_plane.as_ref());
        let rate = |key: &str| plane_rate(plane?, key, None, proposal.input_tokens as f64);
        let input_rate = rate("rate.input");
        let output_rate = rate("rate.output");
        let highest_rate = plane
            .into_iter()
            .flat_map(|plane| plane.rates.keys().filter_map(|key| plane.rate(key)))
            .chain(fact.into_iter().flat_map(|fact| {
                [fact.input_rate, fact.cost_per_m_tok_out]
                    .into_iter()
                    .flatten()
            }))
            .filter(|rate| rate.is_finite() && *rate > 0.0)
            .reduce(f64::max);
        if input_rate.is_none() && output_rate.is_none() {
            let route = fact.map_or_else(
                || ("unknown".into(), "unknown".into()),
                |fact| (fact.provider_id.clone(), fact.model_id.clone()),
            );
            if self.0.lock().unwrap().unpriced.insert(route.clone()) {
                crate::warn_operator(format!(
                    "[striatum] WARN: budget estimate has unpriced rates for {}/{}",
                    route.0, route.1
                ));
            }
        }
        let cost = input_rate.or(highest_rate).unwrap_or_default() * proposal.input_tokens as f64
            + output_rate.or(highest_rate).unwrap_or_default() * output;
        let rule = match (input_rate, output_rate, highest_rate) {
            (Some(_), Some(_), _) => rule,
            (_, _, Some(_)) => "fallback_catalog_rate",
            _ => {
                return Ok(Estimate {
                    rule: "unpriced",
                    nanos: None,
                })
            }
        };
        Ok(Estimate {
            rule,
            nanos: Some(nanos(cost * multiplier / 1_000_000.0)),
        })
    }
}
