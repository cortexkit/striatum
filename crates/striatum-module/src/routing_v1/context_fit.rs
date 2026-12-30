use crate::config_overrides::model_limits::{ModelLimits, ResolvedLimits};
use crate::config_policy::RunnerPolicy;
use crate::fusiform_catalog::{PlaneCatalog, PlaneTokenLimits};
use crate::routing_v1::runners::Registry;
use cortexkit_role_routing::panel::PanelPackageFit;
use cortexkit_role_routing::select::RouteRef;
use striatum_core::package_ceiling::{
    seat_package_ceiling, PACKAGE_OUTPUT_RESERVE_TOKENS, SEAT_PROMPT_RESERVE_TOKENS,
    UNKNOWN_SEAT_OUTPUT_TOKENS,
};
use striatum_core::ModelFact;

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
        catalog: Option<&'a PlaneCatalog>,
        consumer: &'a str,
        alfonso: Option<&'a str>,
    ) -> Self {
        Self {
            limits,
            scoped,
            catalog,
            consumer,
            alfonso,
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
                let route = fact.route_id();
                runners.iter().any(|runner| {
                    registry.can_run(runner, route)
                        || registry.serves_on_other_harness(runner, route)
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
    ) -> (Option<&'f ModelFact>, ResolvedLimits<'a>) {
        // Fit may have capped the working context in place. Resolve provenance
        // from the original context and the picked variant's priced plane.
        let picked = priced
            .iter()
            .zip(original)
            .filter(|(fact, _)| fact.provider_id == route.provider && fact.model_id == route.model)
            .min_by_key(|(fact, _)| u8::from(fact.variant != route.variant));
        match picked {
            Some((fact, original)) => (Some(fact), self.resolve(fact, original.context_window)),
            None => (
                None,
                self.limits.resolve(
                    &route.provider,
                    &route.model,
                    None,
                    None,
                    self.consumer,
                    self.alfonso,
                    self.scoped,
                ),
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

    pub(super) fn resolve(
        &mut self,
        fact: &ModelFact,
        catalog_context: Option<f64>,
    ) -> ResolvedLimits<'a> {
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

/// A package reserves fallback output room when the *answered* output is a
/// placeholder. Resolving rules first matters: a smaller context rule can
/// turn an otherwise valid catalog output into a placeholder in the answer.
#[derive(Clone, Copy)]
pub(super) struct PackageLimits {
    pub context: Option<u64>,
    pub output: Option<u64>,
}

impl PackageLimits {
    pub fn from_resolved(limits: &ResolvedLimits<'_>) -> Self {
        Self::new(limits.context_tokens, limits.known_output())
    }

    fn new(context: Option<u64>, output: Option<u64>) -> Self {
        let context = context.filter(|window| *window > 0);
        let output = output.filter(|tokens| {
            *tokens > 0 && cortexkit_role_routing::limits::catalog_output_known(output, context)
        });
        Self { context, output }
    }

    pub fn meets_context(self, floor: Option<u64>) -> bool {
        floor.is_none_or(|floor| self.context.is_some_and(|window| window >= floor))
    }

    pub fn detail(self, tokens: u64) -> PanelPackageFit {
        let ceiling = seat_package_ceiling("", self.context, self.output);
        PanelPackageFit::new(
            tokens,
            ceiling.tokens as u64,
            ceiling.context_window,
            ceiling.context_window_known,
            self.output,
            self.output
                .unwrap_or(UNKNOWN_SEAT_OUTPUT_TOKENS)
                .min(PACKAGE_OUTPUT_RESERVE_TOKENS),
            SEAT_PROMPT_RESERVE_TOKENS,
        )
    }
}
