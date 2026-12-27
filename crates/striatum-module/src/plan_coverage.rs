//! Whether routing treats an account as covered by a plan (a subscription) or
//! as pay-per-use.
//!
//! A routing setting decides when it is set: `providers.<provider>.subscription`
//! or a model's `subscription`, true or false. When neither is set, the
//! credential decides. A sign-in is plan-covered. An API key is plan-covered
//! when its vault cost setting (the listing's `charge_basis`) says a
//! subscription includes its usage; a key the vault records as metered, or
//! whose cost setting is unknown, is pay-per-use. A gateway is never
//! plan-covered by its cost setting: it bills the upstream API's metered rates.
//!
//! Every place that classes an account reads the class through this module, so
//! account selection, the head picker's billing label, the built-in pin-only
//! rule for pay-per-use routes and the spending check give one answer.

use std::collections::{BTreeMap, HashSet};

use cortexkit_claustrum_client::{ChargeBasis, ListedCredential};
use striatum_core::provider_model_spec::SpecResolver;
use striatum_core::{ModelFact, RouteId, RouteSet};

use crate::broca_credentials::{credential_serves_fact, AuthCatalog, CredentialData};

/// An API key whose vault cost setting says a subscription includes its usage.
pub(crate) fn key_plan_covered(row: &ListedCredential) -> bool {
    row.auth_method.as_deref() == Some("apikey")
        && row.charge_basis == ChargeBasis::SubscriptionIncluded
}

/// The class a credential has when no routing setting names its route.
fn default_plan_covered(row: &ListedCredential) -> bool {
    row.credential_type == "oauth" || key_plan_covered(row)
}

/// Whether `row` is plan-covered on the route or capacity `key`. `specs` holds
/// the routing settings' subscription marks; an explicit mark wins over the
/// credential's own class.
pub(crate) fn row_plan_covered(
    specs: &(impl SpecResolver + ?Sized),
    key: &str,
    row: &ListedCredential,
) -> bool {
    specs.resolve(key, default_plan_covered(row))
}

/// The same rule for a route as a whole, for the built-in pin-only rule:
/// `setting` is the most specific subscription mark the routing settings give
/// the route, and `key_plan_covered` says whether an API key serving it is
/// plan-covered by its cost setting.
pub(crate) fn route_plan_covered(setting: Option<bool>, key_plan_covered: bool) -> bool {
    setting.unwrap_or(key_plan_covered)
}

/// Adds to `subscription_keys`, the routes the routing settings alone mark
/// plan-covered, each route in `key_plan_covered` that no setting in `specs`
/// marks pay-per-use. The result is the routes [`row_plan_covered`] would
/// class as plan-covered for an API key, for paths that class whole routes.
pub(crate) fn extend_subscription_keys(
    subscription_keys: &mut RouteSet,
    specs: &(impl SpecResolver + ?Sized),
    key_plan_covered: &RouteSet,
) {
    for route in key_plan_covered
        .exact()
        .filter(|route| specs.resolve(&route.legacy_route_key(), true))
    {
        subscription_keys.insert_row(route.as_view());
    }
}

/// The route keys in `facts` that an active API key serves whose cost setting
/// says a subscription includes it. A provider that borrows another
/// provider's catalog rows (a key in `targets`) is left out: its keys bill
/// their own metered rates, as the account class treats them.
pub(crate) fn key_plan_covered_routes(
    credentials: &CredentialData,
    facts: &[ModelFact],
    targets: &BTreeMap<String, String>,
) -> RouteSet {
    let rows = credentials.listed_credentials();
    // Most listings have no such key; skip the per-route matching then.
    if !rows.iter().any(key_plan_covered) {
        return RouteSet::default();
    }
    let mut catalog: AuthCatalog = facts.iter().collect();
    catalog
        .providers
        .retain(|provider| !targets.contains_key(provider));
    facts
        .iter()
        .filter(|fact| !targets.contains_key(&fact.provider_id))
        .filter(|fact| {
            rows.iter().any(|row| {
                key_plan_covered(row) && credential_serves_fact(row, fact, &catalog, credentials)
            })
        })
        .map(ModelFact::route_id)
        .collect()
}

/// The route keys in `facts` that cost nothing: the `keyless` ones, which need
/// no login, and those whose published input and output prices are both zero.
///
/// A zero behind a login that a plan covers needs a second look. Some plans have
/// every model listed at zero, because the plan's fee includes the usage. There
/// the zero says nothing about a model, so it counts only when the provider
/// states a price for another one.
pub(crate) fn free_routes(
    facts: &[ModelFact],
    keyless: &HashSet<RouteId>,
    plan_covered: impl Fn(&ModelFact) -> bool,
) -> HashSet<RouteId> {
    let priced = std::cell::OnceCell::<HashSet<&str>>::new();
    let provider_states_a_price = |provider: &str| {
        priced
            .get_or_init(|| {
                facts
                    .iter()
                    .filter(|fact| fact.states_a_price())
                    .map(|fact| fact.provider_id.as_str())
                    .collect()
            })
            .contains(provider)
    };
    let mut free = keyless.clone();
    free.extend(
        facts
            .iter()
            .filter(|fact| fact.states_free_rates())
            .filter(|fact| provider_states_a_price(&fact.provider_id) || !plan_covered(fact))
            .map(|fact| fact.route_id().to_owned_id()),
    );
    free
}

#[cfg(test)]
#[path = "plan_coverage_tests.rs"]
mod tests;
