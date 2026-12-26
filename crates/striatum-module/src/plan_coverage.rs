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
//! Borrowing a catalog supplies model facts, not coverage. Only direct API keys
//! keep their own coverage rule when their route borrows model facts.
//!
//! Every place that classes an account reads the class through this module, so
//! account selection, the head picker's billing label, the built-in pin-only
//! rule for pay-per-use routes and the spending check give one answer.

use std::collections::{BTreeMap, HashSet};

use cortexkit_claustrum_client::{ChargeBasis, ListedCredential};
use striatum_core::provider_model_spec::{CompiledSpecs, SpecResolver};
use striatum_core::ModelFact;

use crate::broca_credentials::{credential_serves_fact, AuthCatalog, CredentialData};

/// An API key whose vault cost setting says a subscription includes its usage.
pub(crate) fn key_plan_covered(row: &ListedCredential) -> bool {
    is_direct_key(row) && row.charge_basis == ChargeBasis::SubscriptionIncluded
}

fn is_direct_key(row: &ListedCredential) -> bool {
    row.auth_method.as_deref() == Some("apikey")
}

/// Whether `row` is plan-covered on the route or capacity `key`. `specs` holds
/// the routing settings' subscription marks; an explicit mark wins over the
/// credential's own class. A borrowed route uses its own key, not the target's
/// coverage. Other login methods on borrowed routes remain pay-per-use.
pub(crate) fn row_plan_covered(
    specs: &(impl SpecResolver + ?Sized),
    key: &str,
    row: &ListedCredential,
    borrowed: bool,
) -> bool {
    if is_direct_key(row) {
        specs.resolve(key, key_plan_covered(row))
    } else {
        !borrowed && specs.resolve(key, row.credential_type == "oauth")
    }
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
    subscription_keys: &mut HashSet<String>,
    specs: &(impl SpecResolver + ?Sized),
    key_plan_covered: &HashSet<String>,
) {
    subscription_keys.extend(
        key_plan_covered
            .iter()
            .filter(|route| specs.resolve(route, true))
            .cloned(),
    );
}

/// Route keys served by an active, plan-covered API key. With no `specs`, this
/// records the key's own cost setting for callers that apply settings later.
pub(crate) fn key_plan_covered_routes(
    credentials: &CredentialData,
    facts: &[ModelFact],
    targets: &BTreeMap<String, String>,
    specs: Option<&CompiledSpecs>,
) -> HashSet<String> {
    let rows: Vec<_> = credentials
        .listed_credentials()
        .iter()
        .filter(|row| match specs {
            Some(_) => is_direct_key(row),
            None => key_plan_covered(row),
        })
        .collect();
    if rows.is_empty() {
        return HashSet::new();
    }
    let mut catalog: AuthCatalog = facts.iter().collect();
    catalog
        .providers
        .retain(|provider| !targets.contains_key(provider));
    facts
        .iter()
        .filter_map(|fact| {
            let route = striatum_core::fact_route_keys(fact);
            rows.iter()
                .any(|row| {
                    specs.is_none_or(|specs| {
                        row_plan_covered(
                            specs,
                            &route.capacity_key,
                            row,
                            targets.contains_key(&fact.provider_id),
                        )
                    }) && credential_serves_fact(row, fact, &catalog, credentials)
                })
                .then_some(route.route_key)
        })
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
    keyless: &HashSet<String>,
    plan_covered: impl Fn(&ModelFact) -> bool,
) -> HashSet<String> {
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
            .map(|fact| striatum_core::fact_route_key(fact)),
    );
    free
}

#[cfg(test)]
#[path = "plan_coverage_tests.rs"]
mod tests;
