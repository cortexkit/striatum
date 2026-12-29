//! Session task admission is separate from route admission and runner ranking.

use cortexkit_role_routing::errors::{NoRouteReason, Refusal};
use cortexkit_role_routing::placement::HarnessCapability;
use cortexkit_role_routing::select::{Requirements, SelectRequest, ToolsRequirement};

use super::{EffectiveRunner, Reach, Registry, RunnerKey, RunnerPolicies};
use crate::config_policy::RunnerPolicy;

#[path = "task_refusal.rs"]
mod task_refusal;
pub(crate) use task_refusal::empty_reachable;
pub(crate) use task_refusal::TaskRunnerDiagnostics;

#[derive(Clone, Debug)]
pub(super) struct Candidate {
    harness: String,
    runner: EffectiveRunner,
}

/// One settings entry's runner on each harness that a task asks about. Several
/// questions of a task lead to the same harness, so each is worked out once.
struct Placements<'a> {
    reach: &'a Reach<'a>,
    policy: RunnerPolicy,
    by_harness: std::collections::BTreeMap<Option<String>, EffectiveRunner>,
}

impl Placements<'_> {
    /// The runner on `harness`, or without one on all that start sessions.
    fn on(&mut self, harness: Option<&str>) -> EffectiveRunner {
        self.by_harness
            .entry(harness.map(str::to_owned))
            .or_insert_with(|| self.reach.runner(self.policy.clone(), harness))
            .clone()
    }
}

/// The parts of a task's requirements that choose its runners' harnesses.
#[derive(PartialEq)]
pub(crate) struct TaskNeeds {
    needs: Vec<HarnessCapability>,
    explicit: Vec<HarnessCapability>,
}

impl TaskNeeds {
    pub(crate) fn of(requirements: &Requirements) -> Self {
        Self {
            needs: task_needs(requirements),
            explicit: explicit_needs(requirements).to_vec(),
        }
    }
}

fn task_needs(requirements: &Requirements) -> Vec<HarnessCapability> {
    let mut needs = Vec::new();
    if requirements.tools == Some(ToolsRequirement::None) {
        needs.push(HarnessCapability::OneOff);
    }
    if requirements.max_output_tokens.is_some() {
        needs.push(HarnessCapability::OutputCap);
    }
    for need in explicit_needs(requirements) {
        if !needs.contains(need) {
            needs.push(need.clone());
        }
    }
    needs
}

fn explicit_needs(requirements: &Requirements) -> &[HarnessCapability] {
    requirements
        .harness_capabilities
        .as_deref()
        .unwrap_or_default()
}

impl Registry {
    pub(crate) fn task_harness_unavailable(
        &self,
        request: &SelectRequest,
        runners: &[crate::config_policy::RunnerPolicy],
    ) -> Refusal {
        let mut refusal = Refusal::no_route(NoRouteReason::HarnessUnavailable, None);
        if let Some(explicit) = &request.requirements.harness_capabilities {
            let needs = task_needs(&request.requirements);
            let mut missing = std::collections::BTreeMap::new();
            for policy in runners {
                let Some(runner) = self.get(policy) else {
                    continue;
                };
                let requested = request.harness.as_deref().or(policy.harness.as_deref());
                for harness in runner.task_harnesses(requested) {
                    let lacking: Vec<_> = needs
                        .iter()
                        .filter(|need| !runner.supports_need(harness, need, explicit))
                        .collect();
                    missing.insert(format!("{}/{harness}", policy.module), lacking);
                }
            }
            refusal
                .detail
                .insert("missing".into(), serde_json::json!(missing));
        }
        refusal
    }

    pub(crate) fn serves_on_other_harness(
        &self,
        key: &(impl RunnerKey + ?Sized),
        route: striatum_core::RouteId<&str>,
    ) -> bool {
        self.get(key).is_some_and(|runner| {
            !self.can_run(key, route)
                && (runner.placement_baseline.as_ref().is_some_and(|baseline| {
                    baseline.matches_route(route, |runner| &runner.statically_reachable_models)
                }))
        })
    }

    pub(crate) fn task_policies(&self) -> Vec<crate::config_policy::RunnerPolicy> {
        self.entries
            .iter()
            // Let task admission judge declaring runners, even if all their
            // harnesses are stopped. That produces harness_unavailable rather
            // than treating the runner as absent from operator settings.
            .filter(|runner| runner.starts_sessions || runner.harness_choices.is_some())
            .map(|runner| runner.policy.clone())
            .collect()
    }

    pub(crate) fn build_for_task<'a>(
        policies: impl Into<RunnerPolicies<'a>>,
        credentials: &crate::broca_credentials::BrocaCredentials,
        facts: &[striatum_core::ModelFact],
        now_ms: u64,
        requested: Option<&str>,
        requirements: &Requirements,
    ) -> Self {
        let source = policies.into();
        let source_policies = source.enrolled(credentials, now_ms);
        let reach = Reach::new(&source, credentials, facts, now_ms);
        let mut placements: Vec<_> = source_policies
            .iter()
            .map(|policy| Placements {
                reach: &reach,
                policy: policy.clone(),
                by_harness: Default::default(),
            })
            .collect();
        // A settings entry's harness narrows only where new sessions start.
        // The head-choice picker still lists every model the runner can open
        // on any harness, even when the settings entry names one harness.
        let mut registry = Self {
            entries: placements
                .iter_mut()
                .map(|placements| {
                    let named = requested.or(placements.policy.harness.as_deref());
                    let selected = reach
                        .starting_harness(&placements.policy.module, named)
                        .map(str::to_owned);
                    placements.on(selected.as_deref())
                })
                .collect(),
        };
        let TaskNeeds { needs, explicit } = &TaskNeeds::of(requirements);
        for ((entry, policy), placements) in registry
            .entries
            .iter_mut()
            .zip(&source_policies)
            .zip(&mut placements)
        {
            let requested = requested.or(policy.harness.as_deref());
            let declaring = entry
                .wire_declaration
                .as_ref()
                .is_some_and(|declaration| declaration.declares_harness_facts());
            if !declaring && !explicit.is_empty() {
                // Legacy inference is permissive, but an explicit need requires
                // affirmative evidence from the named harness.
                entry.harness_choices = Some(Vec::new());
                continue;
            }
            let unbound_legacy = !declaring
                && requested.is_none()
                && !entry.harnesses.is_empty()
                && entry.selection_harness(None).is_none()
                && super::super::describe::capabilities()
                    .contains(&cortexkit_role_routing::capabilities::DECISION_HARNESS);
            if !declaring && !unbound_legacy {
                // A legacy default keeps its existing reach: another harness
                // must not rescue a route that the default refuses. A runner
                // declaring no harnesses also keeps its unnamed wire shape.
                continue;
            }
            let candidates = entry
                .task_harnesses(requested)
                .into_iter()
                .filter(|name| {
                    !declaring
                        || entry.wire_declaration.as_ref().is_some_and(|declaration| {
                            declaration
                                .limits_for_harness(Some(name))
                                .is_ok_and(|limits| limits.starts_sessions == Some(true))
                                && needs
                                    .iter()
                                    .all(|need| declaration.harness_supports(name, need))
                        })
                })
                .map(|harness| Candidate {
                    runner: placements.on(Some(harness)),
                    harness: harness.to_owned(),
                })
                .collect::<Vec<_>>();
            // The parent retains runner-wide credential metadata for account
            // selection. Route admission uses each candidate's own permitted
            // served models, never a union for a single selected harness.
            let mut parent = placements.on(None);
            parent.harness_choices = Some(candidates);
            parent.policy.routes = Some(
                reach
                    .rows
                    .iter()
                    .filter(|row| {
                        parent.matches_route(row.fact.route_id(), |runner| &runner.reachable_models)
                    })
                    .map(|row| row.route.clone())
                    .collect(),
            );
            *entry = parent;
        }
        for ((entry, policy), placements) in registry
            .entries
            .iter_mut()
            .zip(&source_policies)
            .zip(&mut placements)
        {
            if requested.is_some() || policy.harness.is_some() || !explicit.is_empty() {
                entry.placement_baseline = Some(Box::new(placements.on(None)));
            }
        }
        registry.keep_distinct_placement_keys(&source_policies);
        registry
    }
}

impl EffectiveRunner {
    pub(super) fn exclude_unrouted_pools(
        &mut self,
        pools: &std::sync::Arc<std::collections::HashSet<striatum_core::CapacityId>>,
    ) {
        self.unrouted_pools = Some(pools.clone());
        if let Some(baseline) = &mut self.placement_baseline {
            baseline.exclude_unrouted_pools(pools);
        }
        for choice in self.harness_choices.iter_mut().flatten() {
            choice.runner.exclude_unrouted_pools(pools);
        }
    }

    fn task_harnesses(&self, requested: Option<&str>) -> Vec<&str> {
        if let Some(requested) = requested {
            return self
                .harnesses
                .iter()
                .map(String::as_str)
                .filter(|name| *name == requested)
                .collect();
        }
        let mut names: Vec<_> = self.default_harness.as_deref().into_iter().collect();
        for name in &self.harnesses {
            if !names.contains(&name.as_str()) {
                names.push(name);
            }
        }
        names
    }

    fn supports_need(
        &self,
        harness: &str,
        need: &HarnessCapability,
        explicit: &[HarnessCapability],
    ) -> bool {
        let declaring = self
            .wire_declaration
            .as_ref()
            .filter(|declaration| declaration.declares_harness_facts());
        declaring.map_or_else(
            || !explicit.contains(need),
            |declaration| declaration.harness_supports(harness, need),
        )
    }

    pub(crate) fn hosts_task(&self, requirements: &Requirements) -> bool {
        self.harness_choices.as_ref().map_or_else(
            || explicit_needs(requirements).is_empty(),
            |choices| !choices.is_empty(),
        )
    }

    pub(super) fn matches_route(
        &self,
        route: striatum_core::RouteId<&str>,
        models: impl Fn(&Self) -> &std::collections::HashSet<striatum_core::CapacityId> + Copy,
    ) -> bool {
        if let Some(choices) = &self.harness_choices {
            return choices
                .iter()
                .any(|candidate| candidate.admits(route, models));
        }
        let capacity = route.capacity() as &dyn striatum_core::model_identity::CapacityLookup;
        (self
            .unrouted_pools
            .as_ref()
            .is_none_or(|pools| !pools.contains(capacity))
            || self.keyless_models.contains(capacity))
            && models(self).contains(capacity)
            && self
                .route_policy
                .as_ref()
                .is_none_or(|specs| specs.resolve(&route.legacy_route_key(), false))
    }

    pub(crate) fn harness_for_route(
        &self,
        requested: Option<&str>,
        route: striatum_core::RouteId<&str>,
    ) -> Option<String> {
        match &self.harness_choices {
            Some(choices) => choices
                .iter()
                .find(|candidate| candidate.admits(route, |runner| &runner.reachable_models))
                .map(|candidate| candidate.harness.clone()),
            None => self.selection_harness(requested.or(self.policy.harness.as_deref())),
        }
    }

    pub(crate) fn keyless(&self, route: striatum_core::RouteId<&str>) -> bool {
        match &self.harness_choices {
            Some(choices) => choices
                .iter()
                .find(|candidate| candidate.admits(route, |runner| &runner.reachable_models))
                .is_some_and(|candidate| candidate.runner.has_keyless_model(*route.capacity())),
            None => self.matches_route(route, |runner| &runner.keyless_models),
        }
    }
}

impl Candidate {
    fn admits(
        &self,
        route: striatum_core::RouteId<&str>,
        models: impl Fn(&EffectiveRunner) -> &std::collections::HashSet<striatum_core::CapacityId>
            + Copy,
    ) -> bool {
        self.runner.matches_route(route, models)
    }
}
