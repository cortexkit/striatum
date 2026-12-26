use super::{Caller, RunnerPolicy};
use crate::account_selection::ClassContext;
use crate::config_overrides::model_limits::{ModelLimits, ResolvedLimits};
use crate::fusiform_catalog::{PlaneCatalog, PlaneTokenLimits};
use crate::routing_v1::runners::Registry;
use cortexkit_role_routing::{limits::ResolvedLimits as WireLimits, select::RouteRef};
use striatum_core::{fact_route_keys, ModelFact};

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
            alfonso: caller.attributed_alfonso(),
            keys: PlaneLimitKeys::default(),
        }
    }

    pub(super) fn reachable<'f>(
        &mut self,
        facts: &'f mut [ModelFact],
        available: impl Fn(&ModelFact) -> bool,
        runners: &[RunnerPolicy],
        registry: &Registry,
        context_floor: Option<u64>,
        output_floor: Option<u64>,
    ) -> Vec<(&'f ModelFact, u64)> {
        facts
            .iter_mut()
            .filter(|fact| available(fact))
            .filter(|fact| {
                let route = fact_route_keys(fact);
                let legacy_route = route.id.legacy_route_key();
                let legacy_capacity = route.id.capacity().legacy_capacity_key();
                runners.iter().any(|runner| {
                    registry.can_run(runner, &legacy_route, &legacy_capacity)
                        || registry.serves_on_other_harness(runner, &legacy_route, &legacy_capacity)
                })
            })
            .map(|fact| {
                let mut output = 0;
                if context_floor.is_some_and(|floor| floor > 0)
                    || output_floor.is_some_and(|floor| floor > 0)
                {
                    let limits = self.resolve(fact, fact.context_window);
                    if context_floor.is_some() {
                        fact.context_window = limits.context_tokens.map(|window| window as f64);
                    }
                    output = limits.output_tokens;
                }
                (&*fact, output)
            })
            .collect()
    }

    pub(super) fn for_answer<'f>(
        &mut self,
        priced: &'f [ModelFact],
        original: &[ModelFact],
        route: &RouteRef,
    ) -> (Option<&'f ModelFact>, WireLimits) {
        // Fit may have capped the working context in place. Resolve provenance
        // from the original context and the picked variant's priced plane.
        let picked = priced
            .iter()
            .zip(original)
            .filter(|(fact, _)| fact.provider_id == route.provider && fact.model_id == route.model)
            .min_by_key(|(fact, _)| u8::from(fact.variant != route.variant));
        match picked {
            Some((fact, original)) => (
                Some(fact),
                self.resolve(fact, original.context_window).into(),
            ),
            None => (
                None,
                self.limits
                    .resolve(
                        &route.provider,
                        &route.model,
                        None,
                        None,
                        self.consumer,
                        self.alfonso,
                        self.scoped,
                    )
                    .into(),
            ),
        }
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

    fn resolve(&mut self, fact: &ModelFact, catalog_context: Option<f64>) -> ResolvedLimits<'a> {
        let plane = self.plane_limits(fact);
        let context = plane.and_then(|limits| limits.context).or_else(|| {
            catalog_context
                .filter(|window| window.is_finite() && *window >= 0.0)
                .map(|window| window as u64)
        });
        let output = plane.map_or(fact.max_output_tokens, |limits| limits.output);
        self.limits.resolve(
            &fact.provider_id,
            &fact.model_id,
            context,
            output,
            self.consumer,
            self.alfonso,
            self.scoped,
        )
    }
}
