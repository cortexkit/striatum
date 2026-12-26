//! Route checks that do not use vault account state.

use std::collections::HashSet;

use striatum_core::{fact_route_keys, ModelFact, ModelRouteStateSnapshot};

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
            let route = fact_route_keys(fact);
            let legacy_route = route.id.legacy_route_key();
            let legacy_capacity = route.id.capacity().legacy_capacity_key();
            for policy in policies
                .iter()
                .filter(|policy| registry.runs(*policy, &legacy_route, &legacy_capacity))
            {
                let model = (fact.provider_id.as_str(), fact.model_id.as_str());
                if registry
                    .get(policy)
                    .is_some_and(|runner| runner.keyless(&legacy_route, &legacy_capacity))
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
    runs: impl Fn(&RunnerPolicy, &str, &str) -> bool,
) -> HashSet<String> {
    if !registry.has_keyless_routes() {
        return HashSet::new();
    }
    facts
        .iter()
        .filter_map(|fact| {
            let route = fact_route_keys(fact);
            let legacy_route = route.id.legacy_route_key();
            let legacy_capacity = route.id.capacity().legacy_capacity_key();
            crate::select_policy::choose_runner(
                policies,
                preferred,
                &legacy_route,
                &legacy_capacity,
                &runs,
            )
            .and_then(|policy| registry.get(policy))
            .filter(|runner| runner.keyless(&legacy_route, &legacy_capacity))
            .map(|_| legacy_route)
        })
        .collect()
}

/// The routes a runner of ordinary chat work serves without a login.
pub(in crate::routing_v1) fn chat_routes(
    config: &crate::config_overrides::LiveConfig,
    credentials: &crate::broca_credentials::BrocaCredentials,
    facts: &[ModelFact],
    now_ms: u64,
) -> HashSet<String> {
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
    routes(facts, &registry, &runners, None, |runner, route, model| {
        registry.can_run(runner, route, model)
    })
}

pub(in crate::routing_v1) fn clear_account_state(
    routes: &HashSet<String>,
    facts: &mut [ModelFact],
    snapshot: &mut ModelRouteStateSnapshot,
) {
    if routes.is_empty() {
        return;
    }
    snapshot.keyless_routes = routes.clone();
    let shared: HashSet<_> = facts
        .iter()
        .map(fact_route_keys)
        .filter(|route| !routes.contains(&route.id.legacy_route_key()))
        .map(|route| route.id.capacity().legacy_capacity_key())
        .collect();
    for fact in facts {
        let route = fact_route_keys(fact);
        let legacy_route = route.id.legacy_route_key();
        let legacy_capacity = route.id.capacity().legacy_capacity_key();
        if !routes.contains(&legacy_route) {
            continue;
        }
        fact.billing_plane = None;
        fact.subscription_multiplier = None;
        if let Some(state) = snapshot.by_route.get_mut(&legacy_route) {
            state.clear_account_state();
        }
        if shared.contains(&legacy_capacity) {
            snapshot.keyless_mixed_routes.insert(legacy_route);
        } else if let Some(state) = snapshot.by_capacity.get_mut(&legacy_capacity) {
            state.clear_account_state();
        }
    }
}
