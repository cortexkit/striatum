//! Request-local tier eligibility and pricing. Public facts never infer a plan.

use std::sync::{Mutex, OnceLock};

use cortexkit_claustrum_client::ListedCredential;
use serde_json::Value;
use striatum_core::{BillingRate, ModelFact};

use crate::broca_credentials::BrocaCredentials;

/// Tier eligibility needs all three independently refreshed account views.
/// An empty published answer is authoritative; an absent snapshot is not.
pub(crate) fn unobserved_account_input(credentials: &BrocaCredentials) -> Option<&'static str> {
    if credentials.listing_version().is_none() {
        Some("routing just started and hasn't read the credential list yet")
    } else if !credentials.billing_catalog.is_loaded() {
        Some("routing just started and hasn't read the models' service tiers yet")
    } else if credentials.plan_prices["prices"].as_array().is_none() {
        Some("routing just started and hasn't read plan prices yet")
    } else {
        None
    }
}

fn decimal(value: &Value) -> Option<f64> {
    let exponent = value["exponent"].as_u64()?;
    if exponent > 6 {
        return None;
    }
    let rate = value["units"].as_f64()? / 10_f64.powi(exponent as i32);
    (rate.is_finite() && rate > 0.0).then_some(rate)
}

struct ModelRate<'a> {
    provider: &'a str,
    plan: &'a str,
    mode: &'a str,
    models: &'a [Value],
    included: f64,
    credit: Option<f64>,
    review_by_ms: u64,
}

impl<'a> ModelRate<'a> {
    fn parse(entry: &'a Value) -> Option<Self> {
        let text = |key| entry[key].as_str().filter(|text| !text.trim().is_empty());
        let provider = text("provider_id")?;
        let models = entry["models"].as_array()?;
        if models.is_empty()
            || !models.iter().all(|model| {
                model
                    .as_str()
                    .and_then(|model| model.split_once('/'))
                    .is_some_and(|(prefix, name)| prefix == provider && !name.trim().is_empty())
            })
        {
            return None;
        }
        text("source_ref")?;
        text("quote")?;
        let review_by_ms = entry["review_by_ms"].as_u64()?;
        if entry["established_at_ms"].as_u64()? > review_by_ms {
            return None;
        }
        let credit = match entry.get("credit_rate") {
            Some(rate) => Some(decimal(rate)?),
            None => None,
        };
        Some(Self {
            provider,
            plan: text("tier")?,
            mode: text("mode")?,
            models,
            included: decimal(&entry["included_usage_rate"])?,
            credit,
            review_by_ms,
        })
    }
}

pub(crate) fn warn_malformed_model_rates(prices: &Value, now_ms: i64) {
    let Some(entries) = prices.get("service_tier_models") else {
        return;
    };
    if !tracing::enabled!(tracing::Level::WARN)
        || entries.as_array().is_some_and(|entries| {
            entries
                .iter()
                .all(|entry| ModelRate::parse(entry).is_some())
        })
    {
        return;
    }
    static WARNINGS: OnceLock<Mutex<crate::account_refusal_log::LogLimiter>> = OnceLock::new();
    if let Some(suppressed) = WARNINGS
        .get_or_init(Default::default)
        .lock()
        .ok()
        .and_then(|mut limiter| limiter.admit("fusiform", "malformed_service_tier_models", now_ms))
    {
        tracing::warn!(
            suppressed,
            "ignoring malformed per-model service tier data from Fusiform"
        );
    }
}

fn plan_name<'a>(row: &'a ListedCredential, provider: &str) -> Option<&'a str> {
    let plan = row.plan_tier.as_deref()?;
    match plan.split_once('/') {
        Some((plan_provider, plan)) if plan_provider == provider => Some(plan),
        Some(_) => None,
        None => Some(plan),
    }
}

fn model_plan_rate<'a>(
    prices: &'a Value,
    (provider, model): (&str, &str),
    plan: &str,
    tier: &str,
    now_ms: u64,
) -> Option<ModelRate<'a>> {
    let model_key = format!("{provider}/{model}");
    prices["service_tier_models"]
        .as_array()?
        .iter()
        .filter_map(ModelRate::parse)
        .find(|entry| {
            entry.provider == provider
                && entry.plan == plan
                && entry.mode == tier
                && now_ms <= entry.review_by_ms
                && entry.models.iter().any(|model| model == &model_key)
        })
}

pub(crate) fn plan_rate(
    prices: &Value,
    row: &ListedCredential,
    (provider, model): (&str, &str),
    tier: &str,
    credits: bool,
    now_ms: u64,
) -> Option<f64> {
    if tier == "standard" {
        return Some(1.0);
    }
    let plan = plan_name(row, provider)?;
    if let Some(rate) = model_plan_rate(prices, (provider, model), plan, tier, now_ms) {
        // A matching row is authoritative even when it does not state a
        // rate for credit draw. A plan-wide rate would invent one.
        return if credits {
            rate.credit
        } else {
            Some(rate.included)
        };
    }
    let mut rows = prices["prices"]
        .as_array()?
        .iter()
        .filter(|price| price["provider_id"] == provider && price["tier"] == plan);
    let price = rows.next()?;
    if rows.next().is_some() || price["service_tiers"]["state"] != "established" {
        return None;
    }
    let rate = price["service_tiers"]["tiers"]
        .as_array()?
        .iter()
        .find(|entry| entry["tier"] == tier)?;
    decimal(
        &rate[if credits {
            "credit_rate"
        } else {
            "included_usage_rate"
        }],
    )
}

pub(crate) fn runner_supports(
    credentials: &BrocaCredentials,
    runner: &crate::routing_v1::runners::EffectiveRunner,
    fact: &ModelFact,
    row: &ListedCredential,
    tier: &str,
) -> bool {
    if tier == "standard" {
        return true;
    }
    let Some(wire) = row
        .auth_method
        .as_deref()
        .and_then(|method| credentials.wire_api(fact, method))
    else {
        return false;
    };
    if !runner.follows_account_choice {
        return false;
    }
    credentials
        .runner_service_tiers
        .get(&runner.policy.module)
        .and_then(|tiers| match &tiers.by_provider {
            // A gateway can borrow catalog prices and a wire family, but not
            // the runner's permission for the catalog provider.
            Some(providers) => providers.get(&fact.provider_id)?.get(wire),
            None => tiers.legacy.get(wire),
        })
        .is_some_and(|support| support.levels.iter().any(|level| level.as_str() == tier))
}

pub(crate) fn model_offers(credentials: &BrocaCredentials, fact: &ModelFact, tier: &str) -> bool {
    model_offers_for_method(
        credentials,
        fact,
        fact.billing_plane
            .as_ref()
            .map(|plane| plane.auth_method.as_str()),
        tier,
    )
}

pub(crate) fn model_offers_for_credential(
    credentials: &BrocaCredentials,
    fact: &ModelFact,
    row: &ListedCredential,
    tier: &str,
    now_ms: u64,
) -> bool {
    let method = row.auth_method.as_deref();
    if model_offers_for_method(credentials, fact, method, tier) {
        return true;
    }
    // Subscription planes can omit API mode prices. An explicit model entry
    // on the login's plan can establish the offer; a plan-wide rate is only
    // a pricing fallback, not proof that the plan offers the tier for this model.
    method.is_some_and(|method| credentials.is_subscription_plane(fact, method))
        && plan_name(row, &fact.provider_id).is_some_and(|plan| {
            model_plan_rate(
                &credentials.plan_prices,
                (&fact.provider_id, &fact.model_id),
                plan,
                tier,
                now_ms,
            )
            .is_some()
        })
}

fn model_offers_for_method(
    credentials: &BrocaCredentials,
    fact: &ModelFact,
    auth_method: Option<&str>,
    tier: &str,
) -> bool {
    tier == "standard"
        || credentials.billing_catalog.offers_tier(
            &format!("{}/{}", fact.provider_id, fact.model_id),
            auth_method,
            tier,
        )
}

/// Credits pay only after included quota is exhausted. A balance alone is not
/// evidence that the account has stopped drawing its included allowance.
pub(crate) fn drawing_credits(entry: &Value) -> bool {
    let exhausted = ["primary", "secondary", "tertiary"].iter().any(|key| {
        let window = &entry["usage"][key];
        window["rawUsedPercent"]
            .as_f64()
            .or_else(|| window["usedPercent"].as_f64())
            .is_some_and(|used| used >= 100.0)
    });
    exhausted
        && entry["spend"].as_array().is_some_and(|pools| {
            pools.iter().any(|pool| {
                pool["id"] == "credits"
                    && pool["spendable"].as_bool() != Some(false)
                    && pool["remaining"]["minor"]
                        .as_i64()
                        .is_some_and(|balance| balance > 0)
            })
        })
}

pub(crate) fn price_fact(
    credentials: &BrocaCredentials,
    fact: &mut ModelFact,
    tier: &str,
    subscription: bool,
    multiplier: f64,
) {
    if tier == "standard" {
        return;
    }
    if let Some(plane) = &mut fact.billing_plane {
        if subscription {
            for rate in plane.rates.values_mut() {
                if let BillingRate::Priced { rate } = rate {
                    *rate *= multiplier;
                }
            }
        } else {
            // A mode does not inherit missing dimensions from standard.
            plane.rates = credentials.billing_catalog.mode_rates(
                &format!("{}/{}", fact.provider_id, fact.model_id),
                Some(&plane.auth_method),
                tier,
            );
        }
    }
}

pub(crate) fn usage_cost(
    fact: &ModelFact,
    usage: &cortexkit_role_routing::report::Usage,
) -> Option<f64> {
    use striatum_core::BasketDimension;
    let output = usage.output_tokens?;
    let reasoning = usage.reasoning_tokens?;
    let dimensions = [
        (BasketDimension::FreshInput, usage.input_tokens?),
        (
            BasketDimension::OutputExcludingReasoning,
            output.saturating_sub(reasoning),
        ),
        (BasketDimension::Reasoning, reasoning),
        (BasketDimension::CachedRead, usage.cached_input_tokens?),
        (BasketDimension::CacheWrite, usage.cache_write_tokens?),
    ];
    let mut total = 0.0;
    for (dimension, tokens) in dimensions {
        if tokens != 0 {
            total += tokens as f64 * fact.basket_rate(dimension)? / 1_000_000.0;
        }
    }
    total.is_finite().then_some(total)
}
