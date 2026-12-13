use super::{Caller, RunnerPolicy};
use crate::account_selection::ClassContext;
use crate::config_overrides::ModelLimits;
use crate::fusiform_catalog::{PlaneCatalog, PlaneTokenLimits};
use crate::route_transport::AttributedAgent;
use crate::routing_v1::runners::Registry;
use striatum_core::{fact_to_route, ModelFact};

pub(super) struct ContextFit<'a> {
    limits: &'a ModelLimits,
    scoped: Option<&'a ModelLimits>,
    catalog: Option<&'a PlaneCatalog>,
    consumer: &'a str,
    alfonso: Option<&'a str>,
    // Reuse lookup buffers across candidates instead of allocating catalog
    // keys for every variant. Only billed candidates need these buffers.
    keys: PlaneLimitKeys,
}

#[derive(Default)]
struct PlaneLimitKeys {
    plane: (String, String),
    model: String,
}

impl<'a> ContextFit<'a> {
    pub(super) fn new(
        limits: &'a ModelLimits,
        scoped: Option<&'a ModelLimits>,
        classes: Option<&'a ClassContext>,
        consumer: &'a str,
        caller: &'a Caller,
    ) -> Self {
        Self {
            limits,
            scoped,
            catalog: classes.map(|class| &class.credentials.billing_catalog),
            consumer,
            alfonso: caller.attributed_agent().map(|agent| match agent {
                AttributedAgent::AgentId(id) | AttributedAgent::OnBehalfOfAgent(id) => id.as_str(),
            }),
            keys: PlaneLimitKeys::default(),
        }
    }

    pub(super) fn reachable<'f>(
        &mut self,
        facts: &'f mut [ModelFact],
        available: impl Fn(&ModelFact) -> bool,
        runners: &[RunnerPolicy],
        registry: &Registry,
    ) -> Vec<(&'f ModelFact, u64)> {
        facts
            .iter_mut()
            .filter(|fact| available(fact))
            .filter(|fact| {
                let route = fact_to_route(fact);
                runners.iter().any(|runner| {
                    registry.can_run(runner, &route.route_key, &route.capacity_key)
                        || registry.serves_on_other_harness(
                            runner,
                            &route.route_key,
                            &route.capacity_key,
                        )
                })
            })
            .map(|fact| {
                let output = self.apply(fact);
                (&*fact, output)
            })
            .collect()
    }

    fn plane_limits(&mut self, fact: &ModelFact) -> Option<PlaneTokenLimits> {
        let catalog = self.catalog?;
        let plane = fact.billing_plane.as_ref()?;
        // The billed provider may differ from the route that supplied the facts.
        plane.provider_id.clone_into(&mut self.keys.plane.0);
        plane.auth_method.clone_into(&mut self.keys.plane.1);
        self.keys.model.clear();
        self.keys.model.push_str(&plane.provider_id);
        self.keys.model.push('/');
        self.keys.model.push_str(&fact.model_id);
        catalog.token_limits(&self.keys.plane, &self.keys.model)
    }

    fn apply(&mut self, fact: &mut ModelFact) -> u64 {
        let plane = self.plane_limits(fact);
        let context = plane.and_then(|limits| limits.context).or_else(|| {
            fact.context_window
                .filter(|window| window.is_finite() && *window >= 0.0)
                .map(|window| window as u64)
        });
        let output = plane.map_or(fact.max_output_tokens, |limits| limits.output);
        let limits = self.limits.resolve(
            &fact.provider_id,
            &fact.model_id,
            context,
            output,
            self.consumer,
            self.alfonso,
            self.scoped,
        );
        fact.context_window = limits.context_tokens.map(|window| window as f64);
        // Keep the legacy reply's catalog output until the reply carries the
        // resolved limits. Only this request's eligibility uses resolved output.
        limits.output_tokens
    }
}
