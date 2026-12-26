//! Request-local tier eligibility and pricing. Public facts never infer a plan.

use std::sync::{Mutex, OnceLock};

use cortexkit_claustrum_client::ListedCredential;
use cortexkit_role_routing::service_tier::ServiceTier;
use serde_json::Value;
use striatum_core::billing::BillingPlane;
use striatum_core::price_rates::has_long_prompt_rates;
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
            &credentials.catalog_route_key(fact),
            auth_method,
            tier,
        )
}

/// A pay-per-token login can use a level only when the catalog publishes both
/// its input and output rate for that level on the login's method. A partial
/// quote is not a price: Standard never fills the missing dimension.
fn metered_level_published(
    credentials: &BrocaCredentials,
    fact: &ModelFact,
    row: &ListedCredential,
    tier: &str,
) -> bool {
    let Some(method) = row.auth_method.as_deref() else {
        return false;
    };
    let level = BillingPlane {
        provider_id: fact.provider_id.clone(),
        auth_method: method.into(),
        kind: "service level".into(),
        selection_reason: "service level price check".into(),
        rates: credentials.level_rates(fact, Some(method), tier),
    };
    level.rate("rate.input").is_some() && level.rate("rate.output").is_some()
}

/// How one account pays for a service level.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum LevelCharge {
    /// A plan-covered account draws its included allowance at this multiple
    /// of Standard.
    Plan(f64),
    /// A pay-per-token account pays the catalog's published rates for the level.
    Metered,
}

impl LevelCharge {
    /// The multiple of the route's Standard draw used to compare accounts.
    /// Pay-per-token accounts on one route share the level's published rates.
    pub(crate) fn draw(self) -> f64 {
        match self {
            Self::Plan(rate) => rate,
            Self::Metered => 1.0,
        }
    }
}

/// Which check keeps an account off a service level.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LevelGap {
    /// The model does not offer the level to this login.
    Model,
    /// The login's plan has no established rate for the level.
    Plan,
}

/// Whether the model offers `tier` to `row`. `covered` is the account's plan
/// coverage as `crate::plan_coverage` classes it: a plan-covered login needs
/// the level offered on its plane or plan, while a pay-per-token login needs
/// the level's published input and output rates.
pub(crate) fn level_offered(
    credentials: &BrocaCredentials,
    fact: &ModelFact,
    row: &ListedCredential,
    covered: bool,
    tier: &str,
    now_ms: u64,
) -> bool {
    if tier == "standard" {
        true
    } else if covered {
        model_offers_for_credential(credentials, fact, row, tier, now_ms)
    } else {
        metered_level_published(credentials, fact, row, tier)
    }
}

/// What `row` pays for `tier`, or `None` when no price is established. A
/// plan-covered login is priced by its plan, never by API list rates; a
/// pay-per-token login needs no plan, only the level's published rates.
pub(crate) fn level_price(
    credentials: &BrocaCredentials,
    fact: &ModelFact,
    row: &ListedCredential,
    covered: bool,
    tier: &str,
    credits: bool,
    now_ms: u64,
) -> Option<LevelCharge> {
    if !covered {
        return (tier == "standard" || metered_level_published(credentials, fact, row, tier))
            .then_some(LevelCharge::Metered);
    }
    plan_rate(
        &credentials.plan_prices,
        row,
        (&fact.provider_id, &fact.model_id),
        tier,
        credits,
        now_ms,
    )
    .map(LevelCharge::Plan)
}

/// The shared eligibility rule for one account and level, apart from the
/// runner's permission ([`runner_supports`]): the model must offer the level
/// and the account must have an established price for it.
pub(crate) fn level_charge(
    credentials: &BrocaCredentials,
    fact: &ModelFact,
    row: &ListedCredential,
    covered: bool,
    tier: &str,
    credits: bool,
    now_ms: u64,
) -> Result<LevelCharge, LevelGap> {
    if !level_offered(credentials, fact, row, covered, tier, now_ms) {
        return Err(LevelGap::Model);
    }
    level_price(credentials, fact, row, covered, tier, credits, now_ms).ok_or(LevelGap::Plan)
}

/// The level whose rates price a request before the provider reports the
/// level it served. Flex and Spot can be served at another level, so they
/// reserve and estimate at Standard; callers must first check that the
/// requested level itself has a published price.
pub(crate) fn unreported_price_level(level: ServiceTier) -> ServiceTier {
    match level {
        ServiceTier::Flex | ServiceTier::Spot => ServiceTier::Standard,
        level => level,
    }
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
    if subscription {
        if let Some(plane) = &mut fact.billing_plane {
            for rate in plane.rates.values_mut() {
                if let BillingRate::Priced { rate } = rate {
                    *rate *= multiplier;
                }
            }
        }
    } else if let Some(method) = fact
        .billing_plane
        .as_ref()
        .map(|plane| plane.auth_method.clone())
    {
        // A mode does not inherit missing dimensions from standard. An aliased
        // route reads the level's rates under the catalog provider it borrows.
        let rates = credentials.level_rates(fact, Some(&method), tier);
        if let Some(plane) = &mut fact.billing_plane {
            plane.rates = rates;
        }
    }
}

/// What a run cost at the rates of a short prompt.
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

/// Whether [`usage_cost`] is certain. A provider charges a higher rate for each
/// call whose prompt is above a size, but a report states only the totals of the
/// run. Once the total input is above the first such size, one long call and
/// several short ones can't be told apart.
pub(crate) fn usage_cost_is_certain(
    fact: &ModelFact,
    usage: &cortexkit_role_routing::report::Usage,
) -> bool {
    let input = [
        usage.input_tokens,
        usage.cached_input_tokens,
        usage.cache_write_tokens,
    ]
    .into_iter()
    .flatten()
    .fold(0, u64::saturating_add);
    fact.billing_plane
        .as_ref()
        .is_none_or(|plane| !has_long_prompt_rates(plane, input as f64))
}
