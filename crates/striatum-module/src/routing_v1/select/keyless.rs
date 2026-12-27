//! Route checks that do not use vault account state.

use std::collections::HashSet;

use striatum_core::model_identity::RouteLookup;
use striatum_core::{ModelFact, ModelRouteStateSnapshot, RouteId};

use crate::config_policy::RunnerPolicy;
use crate::routing_v1::runners::Registry;

/// Identify models that need no account test. A test holds the next attempt
/// to see whether a blocked credential can send again. Keep account tests
/// enabled if any runnable placement of this model or variant needs a login.
pub(in crate::routing_v1) fn models_without_logins<'a>(
    facts: &'a [ModelFact],
    registry: &Registry,
    policies: &[RunnerPolicy],
) -> HashSet<(&'a str, &'a str)> {
    let mut keyless = HashSet::new();
    let mut credentialed = HashSet::new();
    if registry.has_keyless_routes() {
        for fact in facts {
            let route = fact.route_id();
            for policy in policies
                .iter()
                .filter(|policy| registry.runs(*policy, route))
            {
                let model = (fact.provider_id.as_str(), fact.model_id.as_str());
                if registry
                    .get(policy)
                    .is_some_and(|runner| runner.keyless(route))
                {
                    keyless.insert(model);
                } else {
                    credentialed.insert(model);
                }
            }
        }
        keyless.retain(|model| !credentialed.contains(model));
    }
    keyless
}

pub(in crate::routing_v1) fn routes(
    facts: &[ModelFact],
    registry: &Registry,
    policies: &[RunnerPolicy],
    preferred: Option<&str>,
    runs: impl Fn(&RunnerPolicy, RouteId<&str>) -> bool,
) -> HashSet<RouteId> {
    if !registry.has_keyless_routes() {
        return HashSet::new();
    }
    facts
        .iter()
        .filter_map(|fact| {
            let route = fact.route_id();
            crate::select_policy::choose_runner(policies, preferred, route, &runs)
                .and_then(|policy| registry.get(policy))
                .filter(|runner| runner.keyless(route))
                .map(|_| route.to_owned_id())
        })
        .collect()
}

/// The routes a runner of ordinary chat work serves without a login.
pub(in crate::routing_v1) fn chat_routes(
    config: &crate::config_overrides::LiveConfig,
    credentials: &crate::broca_credentials::BrocaCredentials,
    facts: &[ModelFact],
    now_ms: u64,
) -> HashSet<RouteId> {
    let policy = crate::config_policy::ConsumerPolicy::default();
    let registry = Registry::build_for_task(
        crate::routing_v1::runners::RunnerPolicies::for_consumer(config, &policy),
        credentials,
        facts,
        now_ms,
        None,
        &cortexkit_role_routing::select::Requirements::iq(0),
    );
    let runners = registry.task_policies();
    routes(facts, &registry, &runners, None, |runner, route| {
        registry.can_run(runner, route)
    })
}

pub(in crate::routing_v1) fn clear_account_state(
    routes: &HashSet<RouteId>,
    facts: &mut [ModelFact],
    snapshot: &mut ModelRouteStateSnapshot,
) {
    if routes.is_empty() {
        return;
    }
    snapshot.keyless_routes = routes.clone();
    let shared: HashSet<_> = facts
        .iter()
        .map(ModelFact::route_id)
        .filter(|route| !routes.contains(route as &dyn RouteLookup))
        .map(|route| route.capacity().to_owned_id())
        .collect();
    for fact in facts {
        let route = fact.route_id();
        if !routes.contains(&route as &dyn RouteLookup) {
            continue;
        }
        if let Some(state) = snapshot.route_state_mut(route) {
            state.clear_account_state();
        }
        if shared.contains(route.capacity() as &dyn striatum_core::model_identity::CapacityLookup) {
            snapshot.keyless_mixed_routes.insert(route.to_owned_id());
        } else if let Some(state) = snapshot.capacity_state_mut(*route.capacity()) {
            state.clear_account_state();
        }
        fact.billing_plane = None;
        fact.subscription_multiplier = None;
    }
}

#[cfg(test)]
#[path = "keyless_tests.rs"]
mod tests;
