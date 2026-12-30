//! The candidates of one selection at one service tier: what is worked out
//! before a pin or a demand is looked at.

use super::*;
use cortexkit_role_routing::service_tier::ServiceTier;
use striatum_core::model_identity::CapacityLookup;

pub(super) fn demand_policy(
    request: &SelectRequest,
    operator: &config_overrides::LiveConfig,
) -> impl Fn(f64, Option<f64>) -> ModelRequirements + use<> {
    let classifier = crate::routing_v1::classifier::matches_consumer(&request.consumer);
    // Keep fractional operator score targets out of the integer-only request parser.
    let policy =
        operator.consumer_policy(&request.consumer, &Default::default(), &Default::default());
    let (iq_override, eq_override) = (policy.iq, policy.eq);
    let eq_default = f64::from(request.requirements.eq.unwrap_or(0));
    move |iq, eq| {
        if classifier {
            // Classifier order precedes scoring, so the scorer only admits, at zero demand.
            ModelRequirements { iq: 0.0, eq: 0.0 }
        } else {
            ModelRequirements {
                iq: iq_override.unwrap_or(iq),
                eq: eq_override.or(eq).unwrap_or(eq_default),
            }
        }
    }
}

pub(super) fn scoring_demand(
    request: &SelectRequest,
    evaluation: Option<&Evaluation<'_>>,
    demand_for: &impl Fn(f64, Option<f64>) -> ModelRequirements,
) -> (
    ModelRequirements,
    Option<ModelRequirements>,
    Option<RequiredCapabilities>,
) {
    let requirements = &request.requirements;
    let asked = ModelRequirements {
        iq: f64::from(requirements.iq),
        eq: f64::from(requirements.eq.unwrap_or(0)),
    };
    if crate::routing_v1::classifier::matches_consumer(&request.consumer) {
        return (
            ModelRequirements { iq: 0.0, eq: 0.0 },
            Some(asked),
            Some(RequiredCapabilities {
                vision: None,
                min_context: Some(0.0),
            }),
        );
    }
    let demand = demand_for(
        evaluation.map_or(asked.iq, |view| view.iq),
        evaluation.and_then(|view| view.eq),
    );
    let vision = requirements
        .modalities
        .as_deref()
        .unwrap_or_default()
        .contains(&Modality::Image);
    let capabilities = match (vision, requirements.context_window) {
        (false, None)
            if (demand.iq > 0.0 || demand.eq > 0.0)
                && evaluation.is_none_or(|view| view.task.is_none()) =>
        {
            None
        }
        // A zero context floor lets the scorer accept zero demand without adding a constraint.
        (vision, context) => Some(RequiredCapabilities {
            vision: vision.then_some(true),
            min_context: Some(context.map_or(0.0, |floor| floor as f64)),
        }),
    };
    (demand, None, capabilities)
}

pub(super) struct Attempt {
    pub facts: Vec<ModelFact>,
    pub snapshot: ModelRouteStateSnapshot,
    pub priced: crate::select::PricedSelection,
    /// The tier the settings give each model, when the request names none.
    pub configured_tiers: HashMap<CapacityId, ServiceTier>,
    pub keyless_routes: HashSet<RouteId>,
    pub unavailable_placements: HashSet<RouteId>,
    pub statically_available: HashSet<RouteId>,
    pub available: RouteSet,
    /// The available routes that an account can serve right now.
    pub usable: RouteSet,
    pub scale_only: RouteSet,
    pub rejections: AvailabilityRejections,
    pub runtime_unavailable: RouteSet,
    pub account_blocks: HashMap<RouteId, AccountBlock>,
    pub cost_blocks: restricted_cost::Blocks,
    pub subscription_keys: RouteSet,
    pub key_plan_covered: RouteSet,
    /// The routes that cost nothing, see [`crate::plan_coverage::free_routes`].
    pub free_routes: HashSet<RouteId>,
    /// The caller's cap excluded every model that costs something.
    pub paid_over_cap: bool,
    /// Preparation found nothing reachable. A refusal must name the trial's pin.
    pub empty_reachable: bool,
    pub early_refusal: Option<Refusal>,
}

/// Give back the account view that a live attempt took from its selection.
pub(super) fn take_classes(
    attempt: &mut std::sync::Arc<Attempt>,
) -> Option<account_selection::ClassContext> {
    std::sync::Arc::get_mut(attempt)?.priced.classes.take()
}

/// A route's quota wall folds what Usage Limits read about any account of the
/// provider. The account allocator knows more: another sign-in without usable
/// figures, or an API key that this request may pay with. While it has an
/// account for the route, the readings only weigh in on the ranking.
pub(in crate::routing_v1) struct ReadingWalls<'a> {
    deps: &'a Deps<'a>,
    config: &'a crate::config_overrides::LiveConfig,
    now: f64,
    captured: Option<&'a ModelRouteStateSnapshot>,
    purchased_credit: purchased_credit::Rule<'a>,
    reported: std::cell::OnceCell<Option<ModelRouteStateSnapshot>>,
    windows: std::cell::OnceCell<Vec<striatum_core::ProviderUsage>>,
}

impl<'a> ReadingWalls<'a> {
    pub(in crate::routing_v1) fn new(
        deps: &'a Deps<'a>,
        config: &'a config_overrides::LiveConfig,
        operator: &'a config_overrides::LiveConfig,
        now: f64,
        listed: Option<&'a str>,
    ) -> Self {
        Self {
            deps,
            config,
            now,
            captured: None,
            purchased_credit: purchased_credit::Rule {
                config: operator,
                credentials: deps.broca_credentials,
                listed,
                view: Default::default(),
            },
            reported: Default::default(),
            windows: Default::default(),
        }
    }

    fn with_captured(mut self, captured: Option<&'a ModelRouteStateSnapshot>) -> Self {
        self.captured = captured;
        self
    }

    pub(in crate::routing_v1) fn open_for_covered(
        &self,
        snapshot: &mut ModelRouteStateSnapshot,
        fact: &ModelFact,
    ) {
        // Preflight tested the covered logins, rather than the fallback
        // class's combined credential status.
        if let Some(state) = snapshot.capacity_state_mut(*fact.route_id().capacity()) {
            state.credential_refusal = None;
        }
        if self.stand(snapshot, fact) {
            self.open(snapshot, fact, true);
        }
    }

    /// Whether anything closes the route, so that it's worth looking further.
    fn stand(&self, snapshot: &ModelRouteStateSnapshot, fact: &ModelFact) -> bool {
        snapshot
            .capacity_state(*fact.route_id().capacity())
            .is_some_and(|state| {
                state
                    .quota_exhausted_until
                    .is_some_and(|until| until > self.now)
                    || state
                        .subscription_pool
                        .as_ref()
                        .is_some_and(|pool| !pool.available(0.0, true))
            })
    }

    /// Open a route that quota readings closed, because the allocator has an
    /// account for it. A block that a report stored for the route itself stays.
    /// `subscription`: that account is a plan's.
    fn open(&self, snapshot: &mut ModelRouteStateSnapshot, fact: &ModelFact, subscription: bool) {
        let capacity = *fact.route_id().capacity();
        let Some(state) = snapshot.capacity_state_mut(capacity) else {
            return;
        };
        if state
            .quota_exhausted_until
            .is_some_and(|until| until > self.now)
            && !self.reported(capacity)
        {
            state.quota_exhausted_until = None;
            state.needs_purchased_credit = false;
            state.purchased_credit_unread = false;
        }
        if let Some(pool) = state.subscription_pool.as_mut().filter(|_| subscription) {
            // The owner's own sessions may use a share that is kept free, so
            // this asks whether any account has anything left at all.
            if !pool.available(0.0, true) {
                for plan in &mut std::sync::Arc::make_mut(pool).plans {
                    plan.accounts.clear();
                }
            }
        }
    }

    fn reported(&self, capacity: striatum_core::CapacityId<&str>) -> bool {
        self.captured
            .or_else(|| {
                self.reported
                    .get_or_init(|| {
                        crate::account_state::published(self.deps.store, self.now as i64)
                            .and_then(|state| state.route_state_snapshot(self.now))
                            .ok()
                    })
                    .as_ref()
            })
            .is_none_or(|reported| {
                reported.capacity_state(capacity).is_some_and(|state| {
                    state
                        .quota_exhausted_until
                        .is_some_and(|until| until > self.now)
                })
            })
    }

    /// Whether the quota readings of `logins` alone, each a credential and its
    /// account, close the route to this request. A reading that names no login
    /// may be about one of them.
    fn close(&self, fact: &ModelFact, logins: &[(&str, &str)]) -> bool {
        let windows = self.windows.get_or_init(|| {
            let cache = self.deps.quota_cache.lock();
            cache.map_or_else(|_| Vec::new(), |cache| cache.windows.clone())
        });
        let own: Vec<_> = windows
            .iter()
            .filter(
                |reading| match (&reading.credential_ref, &reading.account) {
                    (Some(credential), _) => logins.iter().any(|(id, _)| id == credential),
                    (None, Some(account)) => logins.iter().any(|(_, owner)| owner == account),
                    (None, None) => true,
                },
            )
            .cloned()
            .collect();
        let mut snapshot = ModelRouteStateSnapshot {
            now: self.now,
            ..Default::default()
        };
        crate::select::merge_live_quota_overlay(
            &mut snapshot,
            &own,
            std::slice::from_ref(fact),
            self.config,
            |entry, capacity| self.purchased_credit.decide(entry, capacity),
        );
        snapshot
            .capacity_state(*fact.route_id().capacity())
            .is_some_and(|state| {
                state
                    .quota_exhausted_until
                    .is_some_and(|until| until > self.now)
            })
    }
}

/// Whether a runner can run a route on an account that has the route's tier.
pub(super) struct AtTier<'a> {
    registry: &'a crate::routing_v1::runners::Registry,
    facts: &'a [ModelFact],
    classes: Option<&'a account_selection::ClassContext>,
    service_tier: Option<ServiceTier>,
    configured_tiers: &'a HashMap<CapacityId, ServiceTier>,
    catalog: std::sync::OnceLock<tier_catalog::TierCatalog<'a>>,
}

impl<'a> AtTier<'a> {
    pub fn new(
        registry: &'a crate::routing_v1::runners::Registry,
        facts: &'a [ModelFact],
        classes: Option<&'a account_selection::ClassContext>,
        service_tier: Option<ServiceTier>,
        configured_tiers: &'a HashMap<CapacityId, ServiceTier>,
    ) -> Self {
        Self {
            registry,
            facts,
            classes,
            service_tier,
            configured_tiers,
            catalog: Default::default(),
        }
    }

    pub fn runs(&self, runner: &RunnerPolicy, route: RouteId<&str>) -> bool {
        self.runs_using(runner, route, || {
            self.catalog
                .get_or_init(|| tier_catalog::TierCatalog::new(self.facts))
                .get(route.capacity())
        })
    }

    pub(super) fn runs_using(
        &self,
        runner: &RunnerPolicy,
        route: RouteId<&str>,
        fact: impl FnOnce() -> Option<&'a ModelFact>,
    ) -> bool {
        self.registry.runs(runner, route) && {
            let capacity = route.capacity();
            self.service_tier
                .or_else(|| {
                    self.configured_tiers
                        .get(capacity as &dyn CapacityLookup)
                        .copied()
                })
                .filter(|tier| !tier.is_standard())
                .is_none_or(|tier| {
                    self.classes.is_some_and(|classes| {
                        fact().is_some_and(|fact| {
                            self.registry.get(runner).is_some_and(|runner| {
                                !runner.keyless(route)
                                    && classes.tier_runner_serves(runner, fact, tier.as_str())
                            })
                        })
                    })
                })
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn prepare(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    service_tier: Option<ServiceTier>,
    own_login: OwnLogin<'_>,
    tier_trace: &mut TierTrace,
    tier_settings: &crate::tier_settings::Layers,
    run: Run<'_, '_>,
    shared: &RequestInputs,
    inputs: &mut SelectionInputs,
    unpriceable: &price_answer::Unpriceable,
    captured: Option<&ModelRouteStateSnapshot>,
) -> Result<Attempt, Refusal> {
    let live_config = &shared.live_config;
    let operator_config = &shared.operator_config;
    let catalog_targets = &shared.catalog_targets;
    let request = &inputs.request;
    let consumer = &request.consumer;
    let consumer_policy = &inputs.consumer_policy;
    let legacy_consumer = select_policy::Consumer::from_id(consumer);
    let priced_per_token = inputs.priced_per_token;
    let now = inputs.now;
    #[cfg(test)]
    {
        count_search(SearchEvent::FactListCopy);
        count_search(SearchEvent::SnapshotClone);
    }
    let mut facts = inputs.facts.to_vec();
    let mut snapshot = ModelRouteStateSnapshot::clone(&inputs.snapshot);
    let registry = &inputs.registry;
    let runners = &inputs.runners;
    // Start from pre-tier facts and account evidence, never the affinity
    // attempt's tier-filtered account lists or sticky credential.
    let mut priced = crate::select::PricedSelection {
        routing_config: inputs.priced.routing_config.clone(),
        provenance: inputs.priced.provenance.clone(),
        entitlement_fences: inputs.priced.entitlement_fences.clone(),
        subscription_plan_providers: inputs.priced.subscription_plan_providers.clone(),
        // A single-attempt selection can use the original context and its
        // indexes. Tier and panel payment retries need an intact starting view.
        classes: if run.is_comparison() {
            inputs
                .priced
                .classes
                .as_ref()
                .map(account_selection::ClassContext::for_project_comparison)
        } else if service_tier.is_none() && !run.panel_payment.tracked() {
            inputs.priced.classes.take()
        } else {
            #[cfg(test)]
            if inputs.priced.classes.is_some() {
                count_search(SearchEvent::ClassClone);
            }
            inputs.priced.classes.clone()
        },
    };
    if let Some(classes) = priced.classes.as_mut().filter(|_| run.limits_payment()) {
        run.constrain(classes);
    }
    let classifier = crate::routing_v1::classifier::matches_consumer(consumer);
    if let Some(classes) = &mut priced.classes {
        classes.restricted_selection = request.cost.is_some();
    }
    let tier_consumer = tier_consumer(params, request);
    if !inputs.opened.is_empty() {
        if let Some(classes) = &mut priced.classes {
            saved_reset::lift_quota_walls(&mut snapshot, inputs.opened.at_limit().is_empty(), {
                let classes = &*classes;
                facts
                    .iter()
                    .filter(|fact| classes.serves_with(fact, priced_per_token, &inputs.opened))
            });
            classes.opened.clone_from(&inputs.opened);
        }
    }
    let configured_tiers = if service_tier.is_none() {
        priced
            .classes
            .as_mut()
            .map(|classes| {
                let tiers = tier_settings.tier_resolver(operator_config, tier_consumer);
                classes.apply_configured_service_tiers(
                    &mut facts,
                    |fact| tiers.resolve(&fact.provider_id, &fact.model_id),
                    runners,
                    registry,
                    priced_per_token,
                )
            })
            .unwrap_or_default()
    } else {
        Default::default()
    };
    if let Some(tier) = service_tier {
        let Some(classes) = &mut priced.classes else {
            tier_trace.rejections.push(json!({"check": "account"}));
            return Err(Refusal::no_route(NoRouteReason::NoAvailableModel, None));
        };
        tier_trace.rejections = classes.apply_service_tier(
            &mut facts,
            tier.as_str(),
            runners,
            registry,
            priced_per_token,
            own_login,
            inputs.judges_used_up,
        );
    }
    let at_tier = AtTier::new(
        registry,
        &inputs.facts,
        priced.classes.as_ref(),
        service_tier,
        &configured_tiers,
    );
    let runs = |runner: &RunnerPolicy, route: RouteId<&str>| {
        at_tier.runs(runner, route)
            && run.can_run(registry, runner, route, live_config.account_flags().enabled)
    };
    let eligible_catalog_empty = request.eligible_routes.is_some()
        && !facts
            .iter()
            .any(|fact| eligible_routes::includes_model(request.eligible_routes.as_deref(), fact));
    let keyless_routes = keyless::routes(
        &facts,
        registry,
        runners,
        consumer_policy.runner.as_deref(),
        &runs,
    )
    .into_iter()
    .filter(|route| {
        request.cost.is_none()
            || !runners.iter().any(|runner| {
                runs(runner, route.as_view())
                    && !restricted_cost::keyless(registry, runner, route.as_view())
            })
    })
    .collect();
    keyless::clear_account_state(&keyless_routes, &mut facts, &mut snapshot);
    let available_capacities = request
        .available_routes
        .as_deref()
        .map(route_keys::available_capacities);
    let available_fact = |fact: &ModelFact| {
        eligible_routes::includes_model(request.eligible_routes.as_deref(), fact)
            && available_capacities
                .as_ref()
                .is_none_or(|routes| routes.contains(fact.route_id().capacity()))
    };
    let mut runner_rejections = AvailabilityRejections::default();
    for route in facts.iter().map(ModelFact::route_id) {
        if !runners.iter().any(|runner| runs(runner, route))
            && runners
                .iter()
                .any(|runner| registry.no_runner_account(runner, route))
        {
            runner_rejections.insert_row(route, "no_runner_account".into());
        }
    }
    let requirements = &request.requirements;
    let mut context_fit = context_fit::ContextFit::new(
        live_config.model_limits(),
        tier_settings.model_limits.as_deref(),
        priced
            .classes
            .as_ref()
            .map(|class| &class.credentials.billing_catalog),
        consumer,
        caller.attributed_alfonso(),
    );
    let reachable = context_fit.reachable(
        &mut facts,
        available_fact,
        runners,
        inputs.unrestricted_registry.as_ref().unwrap_or(registry),
        (!classifier)
            .then_some(requirements.context_window)
            .flatten(),
        requirements.max_output_tokens,
    );
    let modalities = requirements.modalities.as_deref().unwrap_or_default();
    let vision = modalities.contains(&Modality::Image);
    let audio = modalities.contains(&Modality::Audio);
    let pdf = modalities.contains(&Modality::Pdf);
    // There is no routing fact that can confirm structured-output support.
    let unconfirmable = requirements.structured_output == Some(true);
    let mut capable: Vec<&ModelFact> = reachable
        .iter()
        .copied()
        .filter(|(_, output)| {
            requirements
                .max_output_tokens
                .is_none_or(|floor| *output >= floor)
        })
        .map(|(fact, _)| fact)
        .filter(|_| !unconfirmable)
        .filter(|_| classifier || requirements.questions.is_none())
        .filter(|fact| {
            (!audio || shared.supports_catalog_input(fact, "audio"))
                && (!pdf || shared.supports_catalog_input(fact, "pdf"))
        })
        .filter(|fact| {
            !classifier
                || deps.broca_credentials.lock().is_ok_and(|credentials| {
                    // Classifier placements all belong to one module. Check
                    // the same listing that supplied the prepared runners.
                    runners.first().is_some_and(|runner| {
                        crate::routing_v1::classifier::meets_capabilities(
                            &credentials,
                            &runner.module,
                            fact,
                            requirements,
                            now as i64,
                        )
                    })
                })
        })
        .filter(|fact| {
            requirements.tools != Some(ToolsRequirement::Required)
                || fact.supports_tool_use == Some(true)
        })
        .collect();
    let mut paid_over_cap = false;
    if let Some(cap) = &requirements.max_cost_usd {
        paid_over_cap = price_answer::apply_max_cost(
            &mut capable,
            deps.broca_credentials.lock().ok().as_deref(),
            cap.as_f64(),
            requirements.input_tokens.unwrap_or(0),
            unpriceable,
            |fact| {
                // Chat checks vision and context in the scorer. A route that
                // would fail those checks cannot establish a cost-only refusal.
                if !classifier
                    && ((vision && fact.supports_vision != Some(true))
                        || requirements.context_window.is_some_and(|floor| {
                            floor > 0 && fact.context_window.is_none_or(|size| size < floor as f64)
                        }))
                {
                    return false;
                }
                striatum_core::model_facts::llm_classification_rejection(fact, classifier).is_none()
                    && runners.iter().any(|runner| runs(runner, fact.route_id()))
            },
        )?;
    }
    let no_reachable =
        capable.is_empty() && runner_rejections.is_empty() && !eligible_catalog_empty;
    let empty_reachable = no_reachable
        && reachable.is_empty()
        && !classifier
        && !unconfirmable
        && !audio
        && !pdf
        && requirements.questions.is_none();
    if captured.is_none() {
        if capable.is_empty() && !reachable.is_empty() {
            return Err(Refusal::no_route(NoRouteReason::MissingCapability, None));
        }
        if empty_reachable {
            let credentials = deps
                .broca_credentials
                .lock()
                .map_err(store_refusal)?
                .snapshot();
            let listed: Vec<_> = facts.iter().filter(|fact| available_fact(fact)).collect();
            let pin = request
                .pin
                .as_deref()
                .or(inputs.slot_pin.as_deref())
                .filter(|_| !restricted_cost::pin_falls_back(request))
                .and_then(|text| {
                    let parts = inputs
                        .panel_pin
                        .as_ref()
                        .map(RouteId::as_view)
                        .or_else(|| {
                            work_model_pin::parse_pin_parts(text, listed.iter().copied())
                        })?;
                    Some((text, parts))
                });
            return Err(crate::routing_v1::runners::empty_reachable(
                request,
                pin,
                registry,
                runners,
                &listed,
                &credentials,
                now as u64,
            ));
        }
        if no_reachable {
            return Err(Refusal::no_route(NoRouteReason::MissingCapability, None));
        }
    }

    // A route served only by another harness or a runner without the needed
    // decision capability can explain a refusal, but cannot be ranked.
    let mut unavailable_placements: HashSet<RouteId> = capable
        .iter()
        .filter_map(|fact| {
            let route = fact.route_id();
            if runners.iter().any(|runner| registry.can_run(runner, route)) {
                return None;
            }
            if inputs
                .unrestricted_registry
                .as_ref()
                .is_some_and(|ordinary| {
                    runners.iter().any(|runner| ordinary.can_run(runner, route))
                })
            {
                runner_rejections.insert_row(route, restricted_cost::RUNNER_UNAVAILABLE.into());
            }
            Some(route.to_owned_id())
        })
        .collect();
    let mut statically_available: HashSet<RouteId> = capable
        .iter()
        .map(|fact| fact.route_id())
        .filter(|route| !unavailable_placements.contains(route as &dyn RouteLookup))
        .map(|route| route.to_owned_id())
        .collect();
    let mut available: RouteSet = capable
        .iter()
        .filter_map(|fact| {
            let route = fact.route_id();
            runners
                .iter()
                .any(|runner| runs(runner, route))
                .then_some(route)
        })
        .collect();
    let mut scale_only = RouteSet::default();
    if run.limits_payment() {
        scale_only = capable
            .iter()
            .map(|fact| fact.route_id())
            .filter(|&route| {
                run.blocks_payment(route)
                    && !available.contains_exact(route)
                    && runners.iter().any(|runner| at_tier.runs(runner, route))
            })
            .collect();
        for fact in &capable {
            let route = fact.route_id();
            if request.cost.is_none()
                && run.blocks_payment(route)
                && available.contains_exact(route)
                && !keyless_routes.contains(&route as &dyn RouteLookup)
                && priced
                    .classes
                    .as_ref()
                    .is_none_or(|classes| !classes.select_has_covered_login(fact, priced_per_token))
            {
                available.remove_row(route);
                scale_only.insert_row(route);
            }
        }
        statically_available.retain(|route| {
            !run.blocks_payment(route.as_view()) || available.contains_exact(route.as_view())
        });
    }
    let missing_capability = (capable.is_empty() && !reachable.is_empty())
        || (available.is_empty()
            && runner_rejections.is_empty()
            && !eligible_catalog_empty
            && unavailable_placements.is_empty()
            && scale_only.is_empty());
    if missing_capability && captured.is_none() {
        return Err(Refusal::no_route(NoRouteReason::MissingCapability, None));
    }
    let early_refusal = (missing_capability && !empty_reachable)
        .then(|| Refusal::no_route(NoRouteReason::MissingCapability, None));
    if let Some(classes) = &priced.classes {
        classes.apply_eligibility(
            &mut snapshot,
            facts
                .iter()
                .filter(|fact| !keyless_routes.contains(&fact.route_id() as &dyn RouteLookup)),
            priced_per_token,
            false,
        );
    }
    let candidates = select_policy::prepare_candidates(
        &facts,
        &mut snapshot,
        available,
        runner_rejections,
        select_policy::CandidateSource::Vault {
            credentials: deps.broca_credentials,
            fences: &priced.entitlement_fences,
            stale: &[],
            defer_pool_pin: false,
            keyless_routes: Some(&keyless_routes),
        },
        classifier,
        legacy_consumer,
        priced_per_token,
        None,
        priced.subscription_plan_providers.as_ref(),
        operator_config.as_ref(),
        catalog_targets,
        priced.classes.as_ref(),
    );
    let mut rejections = candidates.rejected;
    let mut available = candidates.available;
    for (route, refused) in unpriceable {
        available.remove_row(route.as_view());
        rejections.insert_row(route.as_view(), refused.reason().into());
    }
    let mut usable = available.clone();
    let mut runtime_unavailable: RouteSet = statically_available
        .iter()
        .map(RouteId::as_view)
        .filter(|route| {
            !available.contains_exact(*route) && rejections.exact_reason(*route).is_none()
        })
        .collect();
    let mut account_blocks = HashMap::new();
    let private = run
        .evaluation()
        .filter(|view| {
            request.cost.is_some() && (view.task.is_some() || view.accounts.assumes_limits())
        })
        .map(|view| view.accounts.state())
        .or_else(|| run.compared_accounts());
    let cost_blocks = restricted_cost::check_candidates(
        request.cost,
        deps,
        live_config,
        operator_config,
        priced.classes.as_ref(),
        private.as_ref(),
        &facts,
        &available,
        &keyless_routes,
        priced_per_token,
        now,
    );
    for route in cost_blocks.keys().map(RouteId::as_view) {
        if usable.contains_exact(route) && rejections.exact_reason(route).is_none() {
            // Removing a login does not lower the quality floor for another model.
            runtime_unavailable.insert_row(route);
        }
    }
    usable.retain(|route| !cost_blocks.contains_key(&route as &dyn RouteLookup));
    if let Some(classes) = &priced.classes {
        let walls = ReadingWalls::new(
            deps,
            live_config,
            operator_config,
            now,
            inputs
                .purchased_credit_provider
                .as_deref()
                .filter(|_| run.pins != run::Pins::Automatic && !run.nonpayable),
        )
        .with_captured(captured);
        let used_up_keys = std::cell::OnceCell::new();
        let covered_only = std::cell::OnceCell::new();
        for fact in &facts {
            if keyless_routes.contains(&fact.route_id() as &dyn RouteLookup)
                || (run.blocks_payment(fact.route_id())
                    && scale_only.contains_exact(fact.route_id()))
            {
                continue;
            }
            if request.cost.is_some() {
                let route = fact.route_id();
                if available.contains_exact(route)
                    && !cost_blocks.contains_key(&route as &dyn RouteLookup)
                {
                    walls.open_for_covered(&mut snapshot, fact);
                }
                continue;
            }
            // A sibling may use a paid key. Do not reuse the paid-key result
            // for a variant that must wait for a place on the plan instead.
            let classes = if run.nonpayable_routes.is_some_and(|limits| {
                let route = fact.route_id();
                limits.contains_exact(route) && !limits.contains_capacity(*route.capacity())
            }) {
                covered_only
                    .get_or_init(|| {
                        let mut view = classes.clone();
                        view.select_without_payment();
                        Box::new(view)
                    })
                    .as_ref()
            } else {
                classes
            };
            let admission = classes.admission(&fact.provider_id, &fact.model_id, priced_per_token);
            let withheld = walls.purchased_credit.withholds(fact).then(|| {
                let class = classes.class(fact, priced_per_token);
                classes.only_bought_credit(class.rows, &fact.provider_id, &fact.model_id)
            });
            if let Some(credit) = withheld.flatten() {
                purchased_credit::close_route(&mut snapshot, fact, credit);
            } else if admission.is_ok() && walls.stand(&snapshot, fact) {
                let class = classes.class(fact, priced_per_token);
                // The allocator doesn't know a key's balances, so one without
                // money left must not open the route.
                let opens = if class.subscription {
                    classes.admits_beyond(
                        fact,
                        &class.rows,
                        used_up_keys.get_or_init(|| classes.keys_with_used_up_balance()),
                    )
                } else {
                    !walls.close(fact, &classes.login_accounts(&class))
                };
                if opens {
                    walls.open(&mut snapshot, fact, class.subscription);
                }
            }
            if let Err(block) = admission {
                let route = fact.route_id();
                if usable.contains_exact(route) && rejections.exact_reason(route).is_none() {
                    runtime_unavailable.insert_row(route);
                }
                usable.remove_row(route);
                if let Some(block) = block {
                    account_blocks.insert(route.to_owned_id(), block);
                }
            }
        }
    }

    // Previews, payment comparisons and model searches must not update the ledger.
    if run.is_live() {
        // V1 keeps account walls out of scoring so pinned and ladder requests can
        // still inspect holds. Its ledger must nevertheless record the same timed
        // account exclusions that removed routes from automatic selection.
        #[cfg(test)]
        count_search(SearchEvent::SnapshotClone);
        let mut account_snapshot = snapshot.clone();
        for fact in &facts {
            let route = fact_route_keys(fact);
            if let Some(block) = account_blocks.get(&route.id as &dyn RouteLookup) {
                let state = account_snapshot
                    .by_capacity
                    .entry(route.id.capacity().to_owned_id())
                    .or_default();
                if block.out_of_quota() {
                    state.quota_exhausted_until = block.reset_at_ms.map(|reset| reset as f64);
                    state.quota_pressure = Some(1.0);
                } else {
                    state.failure_backoff_until = block.reset_at_ms.map(|reset| reset as f64);
                }
            }
        }
        priced.provenance = priced.provenance.with_account_snapshot(&account_snapshot);
    }
    let free_routes = crate::plan_coverage::free_routes(&facts, &keyless_routes, |fact| {
        let route = fact.route_id();
        striatum_core::billing::plan_pays(
            fact.billing_plane.as_ref(),
            candidates.subscription_keys.contains_exact(route)
                || (!catalog_targets.contains_key(&fact.provider_id)
                    && candidates.key_plan_covered.contains_exact(route)),
        )
    });
    // Denied routes still set the quality scale: an allowlist must not make a
    // weaker model meet the floor. Their account recovery and runners cannot
    // make them selectable or time a refusal.
    if !run.providers.unrestricted() {
        let permits = |route: RouteId<&str>| run.providers.permits(route.capacity().provider());
        for route in usable
            .exact()
            .chain(runtime_unavailable.exact())
            .map(RouteId::as_view)
            .filter(|&route| !permits(route))
        {
            scale_only.insert_row(route);
        }
        available.retain(permits);
        usable.retain(permits);
        runtime_unavailable.retain(permits);
        unavailable_placements.retain(|route| permits(route.as_view()));
        statically_available.retain(|route| permits(route.as_view()));
        account_blocks.retain(|route, _| permits(route.as_view()));
    }
    Ok(Attempt {
        free_routes,
        facts,
        snapshot,
        priced,
        configured_tiers,
        keyless_routes,
        unavailable_placements,
        statically_available,
        available,
        usable,
        scale_only,
        rejections,
        runtime_unavailable,
        account_blocks,
        cost_blocks,
        subscription_keys: candidates.subscription_keys,
        key_plan_covered: candidates.key_plan_covered,
        paid_over_cap,
        empty_reachable,
        early_refusal,
    })
}
