//! Settlement prices use catalog rates and task tokens, never the quota-scarcity
//! adjustment used to rank routes.

use std::collections::BTreeMap;

use cortexkit_role_routing::{
    errors::{NoRouteReason, Refusal, RefusalCode},
    price::{Price, RatesPerMtok},
    select::{Requirements, SelectRequest},
    service_tier::ServiceTier,
};
use serde_json::Number;
use striatum_core::model_router::{RejectedRoute, SelectedModelRoute};
use striatum_core::price_rates::{
    resolve_price_rates, PriceBasis, PriceBilling, PriceRateRequest, PriceRates, ReasoningRate,
};
use striatum_core::task_profile::TokenVector;
use striatum_core::ModelFact;

use crate::{
    account_selection::ClassContext, broca_credentials::BrocaCredentials,
    config_overrides::LiveConfig,
};

pub(super) const UNKNOWN: &str = "price_unknown";

/// Why a request with a dollar cap can't take a route, once its final price is
/// quoted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PriceRefusal {
    Unknown,
    OverCap,
}

/// The routes refused for their final price, by route key.
pub(super) type Unpriceable = BTreeMap<String, PriceRefusal>;

impl PriceRefusal {
    /// The reason listed for a rejected route.
    pub(super) fn reason(self) -> &'static str {
        match self {
            Self::Unknown => UNKNOWN,
            Self::OverCap => "exceeds_max_cost_usd",
        }
    }

    pub(super) fn refusal(self) -> Refusal {
        match self {
            Self::Unknown => Refusal::no_route(NoRouteReason::parse(UNKNOWN), None),
            Self::OverCap => over_cap_refusal(),
        }
    }
}

/// Whether a request's input stays within the cap at a price per million tokens.
fn within_cap(input_price: f64, input_tokens: u64, cap: f64) -> bool {
    input_price * input_tokens as f64 / 1_000_000.0 <= cap
}

/// Drop the models that the caller's cap doesn't allow. Refuses when that leaves
/// nothing, and answers `true` when it leaves only models that cost nothing, so
/// that a later refusal can still name the cap. The check reads the catalog's
/// Standard price. A model in `unpriceable` passed it before, but its final
/// price was over the cap, so it counts as too expensive here too.
pub(super) fn apply_max_cost(
    candidates: &mut Vec<&ModelFact>,
    credentials: Option<&BrocaCredentials>,
    cap: Option<f64>,
    input_tokens: u64,
    unpriceable: &Unpriceable,
    otherwise_capable: impl Fn(&ModelFact) -> bool,
) -> Result<bool, Refusal> {
    let mut any_over_cap = false;
    let mut all_paid_over_cap = true;
    let mut any_free = false;
    candidates.retain(|fact| {
        let price = credentials.and_then(|credentials| {
            super::super::classifier::input_price_at(credentials, fact, input_tokens)
        });
        let fits = price
            .zip(cap)
            .map(|(price, cap)| within_cap(price, input_tokens, cap));
        if otherwise_capable(fact) {
            let final_price_over_cap = unpriceable.get(&striatum_core::fact_route_key(fact))
                == Some(&PriceRefusal::OverCap);
            if price == Some(0.0) && !final_price_over_cap {
                any_free = true;
            } else {
                let over_cap = final_price_over_cap || fits == Some(false);
                any_over_cap |= over_cap;
                all_paid_over_cap &= over_cap;
            }
        }
        fits == Some(true)
    });
    // An unknown price must fail closed, but it does not prove a model costs too much.
    let over_cap = any_over_cap && all_paid_over_cap;
    if over_cap && !any_free {
        return Err(over_cap_refusal());
    }
    Ok(over_cap)
}

fn over_cap_refusal() -> Refusal {
    let mut refusal = Refusal::no_route(NoRouteReason::AllInadequate, None);
    refusal.message = "no route meets the request: all eligible models exceed max_cost_usd".into();
    refusal
}

/// Name the cap as the cause when it excluded every paid model and none of the
/// free ones could take the request. A refusal with a time stands, because a
/// free model returns then.
pub(super) fn name_cap(refusal: Refusal, over_cap: bool) -> Refusal {
    let nothing_left = matches!(
        refusal.code,
        RefusalCode::NoRoute | RefusalCode::PinUnavailable
    ) && refusal.wait_until_ms().is_none();
    if over_cap && nothing_left {
        return over_cap_refusal();
    }
    refusal
}

pub(super) fn record_rejections(rejected: &mut Vec<RejectedRoute>, unpriceable: &Unpriceable) {
    if unpriceable.is_empty() {
        return;
    }
    // The generic availability filter marks excluded candidates as unavailable.
    // Preserve the specific reason even when an ordered pass omits those rows.
    rejected.retain(|row| !unpriceable.contains_key(&row.route_key));
    rejected.extend(unpriceable.iter().map(|(key, refused)| RejectedRoute {
        route_key: key.clone(),
        reason: refused.reason().into(),
        detail: None,
        credential_ids: Vec::new(),
    }));
}

/// The price of a chosen route, at the service level and login that serve it.
pub(super) struct Quote {
    pub price: Price,
    /// A plan pays for the request, so nobody pays this price per token.
    on_plan: bool,
}

impl Quote {
    /// The price for the answer to a request with a dollar cap. The catalog's
    /// Standard price let the route in, but a faster service level or a login with
    /// prices of its own can cost more. A plan is held to the catalog's price only.
    pub(super) fn for_capped(
        quote: Option<Self>,
        requirements: &Requirements,
    ) -> Result<Price, PriceRefusal> {
        let Self { price, on_plan } = quote.ok_or(PriceRefusal::Unknown)?;
        let cap = requirements.max_cost_usd.as_ref().and_then(Number::as_f64);
        let over_cap = !on_plan
            && price
                .rates_per_mtok
                .input
                .as_f64()
                .zip(cap)
                .is_some_and(|(rate, cap)| {
                    !within_cap(rate, requirements.input_tokens.unwrap_or(0), cap)
                });
        if over_cap {
            return Err(PriceRefusal::OverCap);
        }
        Ok(price)
    }
}

pub(super) fn for_selection(
    selected: &SelectedModelRoute,
    facts: &[ModelFact],
    classes: Option<&ClassContext>,
    config: &LiveConfig,
    priced_per_token: bool,
    request: &SelectRequest,
    iq: f64,
    tier: Option<ServiceTier>,
    lookup: &super::ProfileLookup,
) -> Option<Quote> {
    if !super::super::describe::capabilities()
        .contains(&cortexkit_role_routing::capabilities::SELECT_PRICE)
    {
        return None;
    }
    // Tier ranking can scale subscription rates by quota draw. Start with the
    // pre-tier catalog plane instead, then resolve the class that actually served.
    let mut model = facts
        .iter()
        .filter(|fact| {
            fact.provider_id == selected.model.provider_id
                && fact.model_id == selected.model.model_id
        })
        .min_by_key(|fact| u8::from(fact.variant != selected.model.variant))?
        .clone();
    model.variant = selected.prompt_params.variant.clone();
    let profile = lookup(&request.consumer, iq, std::slice::from_ref(&model))
        .profiles
        .remove(&striatum_core::fact_route_key(&model));
    // A caller with a cap needs a price to keep it, and refuses to send without
    // one. For a plan without a measured value or prices of its own, that is the
    // price the catalog states, which the cap itself was checked with.
    let capped = request.requirements.max_cost_usd.is_some();
    let mut metered = model.clone();
    let mut has_metered_plane = false;
    let mut billing = PriceBilling {
        priced_per_token_only: priced_per_token,
        subscription_pricing: selected.score.objective.subscription_pricing.as_ref(),
        list_rates_for_unmeasured_plan: capped,
        ..Default::default()
    };
    if let Some(classes) = classes {
        let chosen = classes.class(&model, priced_per_token);
        billing.covering_subscription = chosen.subscription;
        billing.metered_fallback = classes.config.metered_fallback(&model.provider_id);
        if let Some(method) = chosen
            .rows
            .first()
            .and_then(|row| row.auth_method.as_deref())
        {
            if capped && chosen.subscription {
                classes
                    .credentials
                    .list_price_for_method(&mut model, method);
            } else {
                classes
                    .credentials
                    .price_for_method(&mut model, method, config.pricing());
            }
        }
        let paid = classes.class(&model, true);
        billing.covering_metered = !paid.rows.is_empty();
        if let Some(method) = paid.rows.first().and_then(|row| row.auth_method.as_deref()) {
            classes
                .credentials
                .price_for_method(&mut metered, method, config.pricing());
            has_metered_plane = true;
        }
        if let Some(tier) = tier.filter(|tier| !tier.is_standard()) {
            // Resolve each route's tier on its own billing plane, falling back
            // to catalog modes only when the page carries none. These prices
            // are separate from a plan's extra quota consumption.
            let key = format!("{}/{}", model.provider_id, model.model_id);
            for fact in [&mut model, &mut metered] {
                if let Some(plane) = &mut fact.billing_plane {
                    let modes = classes.credentials.billing_catalog.mode_rates(
                        &key,
                        Some(&plane.auth_method),
                        tier.as_str(),
                    );
                    let suffix = format!(".mode.{}", tier.as_str());
                    plane.rates.retain(|key, _| !key.ends_with(&suffix));
                    for (key, rate) in &modes {
                        let mut rate = rate.clone();
                        if let striatum_core::billing::BillingRate::BilledAs { key } = &mut rate {
                            if modes.contains_key(key) {
                                key.push_str(&suffix);
                            }
                        }
                        plane.rates.insert(format!("{key}{suffix}"), rate);
                    }
                }
            }
        }
    } else {
        billing.covering_subscription =
            !priced_per_token && selected.score.objective.subscription_pricing.is_some();
    }
    billing.metered_plane = has_metered_plane
        .then_some(metered.billing_plane.as_ref())
        .flatten();
    let rates = resolve_price_rates(
        &model,
        billing,
        PriceRateRequest {
            service_tier: tier.map(|tier| tier.as_str()),
            input_tokens: request.requirements.input_tokens,
            context: request
                .requirements
                .context_window
                .map(|tokens| tokens as f64),
            profile_fresh_input: profile.as_ref().map(|profile| profile.tokens.fresh_input),
        },
    )?;
    Some(Quote {
        price: build(&rates, profile.map(|profile| profile.tokens))?,
        on_plan: billing.on_plan(),
    })
}

// JSON number equality distinguishes integers from floats. Keep whole catalog
// rates as integers; divided subscription rates remain floating-point numbers.
fn number(value: f64) -> Option<Number> {
    let float = Number::from_f64(value)?;
    if value >= 0.0 && value < u64::MAX as f64 && value.fract() == 0.0 {
        Some(Number::from(value as u64))
    } else {
        Some(float)
    }
}

fn build(rates: &PriceRates, tokens: Option<TokenVector>) -> Option<Price> {
    let rate_number = |value| match rates.basis {
        PriceBasis::Metered => number(value),
        PriceBasis::SubscriptionEquivalent => Number::from_f64(value),
    };
    let mut wire = RatesPerMtok::new(rate_number(rates.input)?, rate_number(rates.output)?);
    if let Some(rate) = rates.cache_read {
        wire = wire.with_cache_read(rate_number(rate)?);
    }
    if let Some(rate) = rates.cache_write {
        wire = wire.with_cache_write(rate_number(rate)?);
    }
    if !rates.cache_write_ttl.is_empty() {
        wire = wire.with_cache_write_ttl(
            rates
                .cache_write_ttl
                .iter()
                .map(|(ttl, rate)| Some((ttl.clone(), rate_number(*rate)?)))
                .collect::<Option<_>>()?,
        );
    }
    let mut price = match rates.basis {
        PriceBasis::Metered => Price::metered(wire),
        PriceBasis::SubscriptionEquivalent => {
            Price::subscription_equivalent(wire, number(rates.multiplier?)?)
        }
    };
    if let Some(estimate) =
        tokens.and_then(|tokens| estimate(tokens, &price.rates_per_mtok, rates.reasoning))
    {
        price = price.with_estimated_task_usd(estimate);
    }
    price.check().ok()?;
    Some(price)
}

fn estimate(tokens: TokenVector, rates: &RatesPerMtok, reasoning: ReasoningRate) -> Option<Number> {
    let mut cost = 0.0;
    let (output, reasoning_tokens, reasoning_rate) = match reasoning {
        ReasoningRate::IncludedInOutput => (
            tokens.output_excluding_reasoning + tokens.reasoning,
            0.0,
            None,
        ),
        ReasoningRate::Separate(rate) => (
            tokens.output_excluding_reasoning,
            tokens.reasoning,
            Some(rate),
        ),
        ReasoningRate::Unpriced => (tokens.output_excluding_reasoning, tokens.reasoning, None),
    };
    for (tokens, rate) in [
        (tokens.fresh_input, rates.input.as_f64()),
        (
            tokens.cached_read,
            rates.cache_read.as_ref().and_then(Number::as_f64),
        ),
        (
            tokens.cache_write,
            rates.cache_write.as_ref().and_then(Number::as_f64),
        ),
        (output, rates.output.as_f64()),
        (reasoning_tokens, reasoning_rate),
    ] {
        if tokens == 0.0 {
            continue;
        }
        cost += tokens * rate? / 1_000_000.0;
    }
    number(cost)
}
