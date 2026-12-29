//! Request-local preparation and side-effect-free exact pin trials.

use super::*;
use crate::managed_settings::projects::DelegatedProject;
#[cfg(test)]
use crate::routing_v1::pin_search_trace::{count, Event};
use cortexkit_role_routing::service_tier::ServiceTier;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use striatum_core::billing::RouteBilling;
use striatum_core::model_identity::CapacityLookup;

#[cfg(test)]
#[path = "pin_trials_tests.rs"]
pub(in crate::routing_v1) mod tests;

pub(in crate::routing_v1) struct PreparedPinTrials<'a> {
    caller: &'a Caller,
    live_deps: &'a Deps<'a>,
    credentials: crate::SharedBrocaCredentials,
    quota: crate::SharedQuotaCache,
    project_layers: &'a crate::tier_settings::Layers,
    providers: project::Providers<'a>,
    profiles: Arc<crate::task_profile_refresh::ProfileSnapshot>,
    shared: RequestInputs,
    demand: AdmittedDemand,
    accounts: account_selection::Sweep,
    reported: ModelRouteStateSnapshot,
    resets: crate::saved_resets::SavedResetSnapshot,
    pools: BTreeMap<String, CapturedPool>,
    attempts: HashMap<AttemptKey, Result<PreparedAttempt, Refusal>>,
    catalog_rows: HashMap<CapacityId, Vec<usize>>,
}

struct CapturedPool {
    view: striatum_store::PoolKeyView,
    keys: Result<Vec<striatum_core::key_pool::PoolKey>, key_pool::PoolRefusal>,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct AttemptKey {
    tier: Option<&'static str>,
    credit_provider: Option<String>,
    view: View,
    nonpayable: bool,
    compare: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum View {
    Unrestricted,
    Project,
    Active,
    Pending,
}

struct PreparedAttempt {
    inputs: SelectionInputs,
    attempt: Attempt,
    rows: HashMap<CapacityId, Vec<usize>>,
    tier_rows: HashMap<CapacityId, usize>,
    capacity: crate::select_concurrency::CapacityViews,
    recovery: Option<account_selection::recovery_view::RecoveryView>,
    private: Arc<crate::account_state::AccountState>,
    accounts: BTreeMap<String, String>,
    operator_pin: Option<RouteId>,
    ladder: Vec<Option<select_policy::LadderEntry>>,
    scoring: (
        ModelRequirements,
        Option<ModelRequirements>,
        Option<RequiredCapabilities>,
    ),
}

#[derive(Debug)]
pub(in crate::routing_v1) struct UsablePin {
    pub route: RouteId,
    pub billing: RouteBilling,
    pub tier: Option<ServiceTier>,
    pub account_held: bool,
}

#[derive(Debug)]
pub(in crate::routing_v1) struct BlockedPin {
    pub refusal: Refusal,
    pub billing: Option<RouteBilling>,
}

struct AdmittedPin {
    usable: UsablePin,
    compared: Option<run::Compared>,
}

pub(in crate::routing_v1) fn admit_consumer(
    consumers: &super::super::consumers::Registry,
    consumer: &str,
    caller: &Caller,
) -> Result<(), Refusal> {
    consumers
        .admit(consumer, caller)
        .map_err(crate::causes::selection::task_admission)?;
    let defaults = consumers.defaults_for(consumer);
    let kind = super::super::consumers::kind::resolve(
        defaults.kind.as_ref().map(|kind| kind.as_str()),
        None,
    )?;
    if kind != "llm" {
        return Err(Refusal::invalid_request(
            "consumer",
            "Only LLM consumers can search for pinnable models.",
        ));
    }
    Ok(())
}

impl<'a> PreparedPinTrials<'a> {
    /// The caller resolves project layers from the authenticated route's project,
    /// not from a project named in the search request.
    #[cfg(test)]
    pub(in crate::routing_v1) async fn prepare(
        consumer: &str,
        caller: &'a Caller,
        deps: &'a Deps<'a>,
        project_layers: &'a crate::tier_settings::Layers,
    ) -> Result<Self, Refusal> {
        Self::prepare_project(consumer, caller, deps, project_layers, None).await
    }

    pub(in crate::routing_v1) async fn prepare_project(
        consumer: &str,
        caller: &'a Caller,
        deps: &'a Deps<'a>,
        project_layers: &'a crate::tier_settings::Layers,
        project: Option<&'a DelegatedProject>,
    ) -> Result<Self, Refusal> {
        Self::prepare_with_pool_reader(
            consumer,
            caller,
            deps,
            project_layers,
            project,
            |pool, target, now, blocks| deps.store.read_pool_key_view(pool, target, now, blocks),
        )
        .await
    }

    pub(in crate::routing_v1) async fn prepare_with_pool_reader(
        consumer: &str,
        caller: &'a Caller,
        deps: &'a Deps<'a>,
        project_layers: &'a crate::tier_settings::Layers,
        project: Option<&'a DelegatedProject>,
        mut read_pool: impl FnMut(
            &str,
            &str,
            i64,
            &striatum_store::BlockState,
        )
            -> striatum_core::RouteStateResult<striatum_store::PoolKeyView>,
    ) -> Result<Self, Refusal> {
        let config = operator_config(deps);
        let consumers = super::super::consumers::effective(&config);
        admit_consumer(&consumers, consumer, caller)?;
        let params = json!({"consumer": consumer, "requirements": {"iq": 0}});
        {
            let credentials = deps.broca_credentials.lock().map_err(store_refusal)?;
            crate::catalog_trust::check_on_record("route.select", &params, &credentials)?;
        }
        if matches!(project, Some(DelegatedProject::Waiting)) {
            return Err(project::waiting());
        }
        let providers = project::policies(project);
        readiness::await_billing(deps).await?;
        let now = now_ms();
        let credentials = deps
            .broca_credentials
            .lock()
            .map_err(store_refusal)?
            .snapshot();
        if let Some(refusal) = readiness::not_ready_in(&credentials, now) {
            return Err(refusal);
        }
        let credentials = Arc::new(Mutex::new(credentials));
        let quota = Arc::new(Mutex::new(
            deps.quota_cache.lock().map_err(store_refusal)?.clone(),
        ));
        let quota_accounts = crate::ACCOUNT_QUOTA
            .get()
            .map(|accounts| accounts.lock().map(|state| state.clone()))
            .transpose()
            .map_err(store_refusal)?
            .unwrap_or_default();
        let resets = quota_accounts.saved_resets.snapshot();
        let accounts = account_selection::Sweep::capture_for_pin_trials(
            deps.store,
            now as i64,
            Arc::new(quota_accounts),
            deps.broca_credentials,
        )
        .map_err(store_refusal)?;
        let reported = accounts.route_snapshot(now as f64).map_err(store_refusal)?;
        let private_deps = Deps {
            store: deps.store,
            settings: deps.settings.clone(),
            quota_cache: &quota,
            broca_credentials: &credentials,
        };
        let mut shared =
            RequestInputs::read_with_config_at(&private_deps, config.clone(), config, now, true)?;
        shared.captured_consumers = Some(consumers);
        shared.economics_capture = Some(Arc::new(
            crate::subscription_economics::CapturedEconomics::read(shared.live_config.pricing())
                .map_err(store_refusal)?,
        ));
        let mut demand = admitted_demand(&params, caller, &shared, &shared.consumers(), false)
            .map_err(crate::causes::selection::task_admission)?;
        demand.request.pin_origin = shared
            .operator_config
            .honours_pin_origin(&caller.principal)
            .then_some(PinOrigin::User);
        let mut catalog_rows: HashMap<_, Vec<_>> = HashMap::new();
        if !providers.unrestricted() {
            #[cfg(test)]
            count(Event::FullFactPass);
            for (index, fact) in shared.facts.iter().enumerate() {
                catalog_rows
                    .entry(fact.route_id().capacity().to_owned_id())
                    .or_default()
                    .push(index);
            }
        }
        let mut trials = Self {
            caller,
            live_deps: deps,
            credentials,
            quota,
            project_layers,
            providers,
            profiles: crate::task_profile_refresh::cache().snapshot(),
            shared,
            demand,
            accounts,
            reported,
            resets,
            pools: Default::default(),
            attempts: Default::default(),
            catalog_rows,
        };
        let key = AttemptKey {
            tier: None,
            credit_provider: None,
            view: View::Unrestricted,
            nonpayable: false,
            compare: false,
        };
        let base = trials.prepare_attempt(None, &key)?;
        let blocks = &base.private.blocks;
        for (pool, target) in &trials.shared.catalog_targets {
            #[cfg(test)]
            count(Event::PoolView);
            let view = read_pool(pool, target, now as i64, blocks).map_err(store_refusal)?;
            let keys = trials
                .credentials
                .lock()
                .map_err(store_refusal)?
                .pool_keys(pool, now)
                .map_err(|(code, message)| key_pool::refusal(&code, message));
            trials
                .pools
                .insert(pool.clone(), CapturedPool { view, keys });
        }
        trials.attempts.insert(key, Ok(base));
        Ok(trials)
    }

    fn deps(&self) -> Deps<'_> {
        Deps {
            store: self.live_deps.store,
            settings: self.live_deps.settings.clone(),
            quota_cache: &self.quota,
            broca_credentials: &self.credentials,
        }
    }

    pub(in crate::routing_v1) fn facts(&self) -> &[ModelFact] {
        &self.attempts[&AttemptKey {
            tier: None,
            credit_provider: None,
            view: View::Unrestricted,
            nonpayable: false,
            compare: false,
        }]
            .as_ref()
            .expect("base preparation succeeded")
            .attempt
            .facts
    }

    pub(in crate::routing_v1) fn request_inputs(&self) -> &RequestInputs {
        &self.shared
    }

    pub(in crate::routing_v1) fn speed_twin_facts(&self) -> &[ModelFact] {
        &self.shared.facts
    }

    pub(in crate::routing_v1) fn catalog_display_snapshot(
        &self,
    ) -> Option<&crate::fusiform_catalog::CatalogSnapshot> {
        self.shared.fusiform_catalog.as_deref()
    }

    fn providers_for(&self, view: View) -> project::Providers<'a> {
        match view {
            View::Unrestricted => Default::default(),
            View::Project => self.providers,
            View::Active => self.providers.overlap().expect("overlap view")[0],
            View::Pending => self.providers.overlap().expect("overlap view")[1],
        }
    }

    fn check_project_pin(&self, pin: &str, requested: RouteId<&str>) -> Result<(), Refusal> {
        let capacity = requested.capacity();
        let provider = capacity.provider();
        if !self.shared.operator_config.route_allowed(
            &self.demand.request.consumer,
            &capacity.legacy_capacity_key(),
            true,
        ) {
            return Err(Refusal::pin_unavailable(
                pin,
                PinUnavailableReason::Excluded,
                None,
            ));
        }
        let source = |route: RouteId<&str>| {
            let rows = self
                .catalog_rows
                .get(route.capacity() as &dyn CapacityLookup)?;
            work_model_pin::source_row(rows.iter().map(|&index| &self.shared.facts[index]), route)
        };
        let alias =
            striatum_core::score_alias::alias_target(&self.shared.catalog_targets, provider);
        project::check_pin_catalog_row(
            pin,
            requested,
            source(requested).or_else(|| {
                source(RouteId::from_parts(
                    alias?,
                    capacity.model(),
                    requested.variant(),
                ))
            }),
            || true, // Inventory only names providers with catalog rows.
            self.shared.catalog_snapshot.reasoning.as_deref(),
            &self.shared.catalog_targets,
        )?;
        self.providers.check_pin(pin, provider)
    }

    fn prepare_attempt(
        &self,
        tier: Option<ServiceTier>,
        key: &AttemptKey,
    ) -> Result<PreparedAttempt, Refusal> {
        #[cfg(test)]
        count(Event::Preparation);
        let deps = self.deps();
        // Repairs are private to this preparation. Every tier starts at the same capture.
        let sweep = self.accounts.fork_with_fresh_answers();
        let consumers = self.shared.consumers();
        let prepared = selection_setup::prepare_demand(
            self.caller,
            &self.shared,
            self.project_layers,
            &consumers,
            self.demand.clone(),
            false,
            true,
        )?;
        let mut inputs = prepare_admitted_selection(
            self.caller,
            &deps,
            &self.shared,
            None,
            None,
            &consumers,
            prepared,
            Some((&sweep, key.credit_provider.as_deref())),
            false,
        )?;
        let run = Run::pin_trial(self.providers_for(key.view), key.nonpayable, key.compare);
        let attempt = attempt::prepare(
            &Value::Null,
            self.caller,
            &deps,
            tier,
            OwnLogin::None,
            &mut TierTrace::default(),
            self.project_layers,
            run,
            &self.shared,
            &mut inputs,
            &Default::default(),
            Some(&self.reported),
        )?;
        let private = sweep.state();
        let capacity = crate::select_concurrency::capture_views_with_snapshot(
            deps.store,
            attempt.priced.classes.as_ref(),
            &attempt.facts,
            inputs.priced_per_token,
            inputs.now as i64,
            Some(&private),
            |fact| {
                run.providers.permits(&fact.provider_id)
                    && !attempt
                        .keyless_routes
                        .contains(&fact.route_id() as &dyn RouteLookup)
            },
        )
        .map_err(store_refusal)?;
        let mut rows: HashMap<_, Vec<_>> = HashMap::new();
        #[cfg(test)]
        count(Event::FullFactPass);
        for (index, fact) in attempt.facts.iter().enumerate() {
            rows.entry(fact.route_id().capacity().to_owned_id())
                .or_default()
                .push(index);
        }
        let (recovery, accounts) = attempt
            .priced
            .classes
            .as_ref()
            .map(|classes| (Some(classes.recovery_view()), classes.probe_accounts()))
            .unwrap_or_default();
        let ladder = resolve_ladder(
            &inputs.consumer_policy,
            &attempt.facts,
            &inputs.request.consumer,
        );
        let operator_pin = consumer_pin_parts(&inputs.consumer_policy, &attempt.facts);
        let demand_for = attempt::demand_policy(&inputs.request, &self.shared.operator_config);
        let scoring = attempt::scoring_demand(&inputs.request, None, &demand_for);
        let mut tier_rows = HashMap::new();
        #[cfg(test)]
        count(Event::FullFactPass);
        for (index, fact) in inputs.facts.iter().enumerate() {
            tier_rows
                .entry(fact.route_id().capacity().to_owned_id())
                .or_insert(index);
        }
        Ok(PreparedAttempt {
            inputs,
            attempt,
            rows,
            tier_rows,
            capacity,
            recovery,
            private,
            accounts,
            operator_pin,
            ladder,
            scoring,
        })
    }

    /// Outer errors invalidate the search; an inner refusal applies to this pin only.
    pub(in crate::routing_v1) fn trial(
        &mut self,
        requested: RouteId<&str>,
        tier: Option<ServiceTier>,
    ) -> Result<Result<UsablePin, BlockedPin>, Refusal> {
        #[cfg(test)]
        count(match (tier, requested.variant()) {
            (Some(_), _) => Event::TierTrial,
            (None, Some(_)) => Event::EffortTrial,
            (None, None) => Event::BaseTrial,
        });
        let result = if self.providers.unrestricted() {
            self.trial_mode(requested, tier, View::Unrestricted, false, false)?
                .map(|choice| choice.usable)
        } else {
            self.trial_project(requested, tier)?
        };
        if result
            .as_ref()
            .is_ok_and(|choice| choice.route.as_view().capacity() != requested.capacity())
        {
            return Err(provider_refusal(
                "internal_error",
                "The effective pin names a different model.",
            ));
        }
        #[cfg(test)]
        if tier.is_none() && requested.variant().is_none() && result.is_ok() {
            count(Event::BaseUsable);
        }
        Ok(result)
    }

    fn trial_project(
        &mut self,
        requested: RouteId<&str>,
        tier: Option<ServiceTier>,
    ) -> Result<Result<UsablePin, BlockedPin>, Refusal> {
        let pin = requested.legacy_pin();
        if let Err(refusal) = self.check_project_pin(&pin, requested) {
            return Ok(Err(BlockedPin {
                refusal,
                billing: None,
            }));
        }
        let baseline = self.trial_mode(requested, tier, View::Unrestricted, false, true)?;
        let billing = baseline
            .as_ref()
            .map_or_else(|blocked| blocked.billing, |pick| Some(pick.usable.billing));
        let baseline = baseline
            .map(|pick| pick.compared.expect("comparison evidence"))
            .map_err(|blocked| blocked.refusal);
        // A plain pin has neither an automatic fallback nor a second named
        // route that could inherit the first route's payment permission.
        let nonpayable = project::must_not_pay(&baseline);
        let choice = self.trial_mode(requested, tier, View::Project, nonpayable, true)?;
        let mut overlap = None;
        let mut without_payment_limit = None;
        let restriction = loop {
            match project::review_restriction(
                self.providers,
                &baseline,
                choice
                    .as_ref()
                    .map(|_| ())
                    .map_err(|blocked| &blocked.refusal),
                nonpayable,
                Some(&pin),
                overlap,
                without_payment_limit
                    .as_ref()
                    .map(Result::as_ref)
                    .map(|result| result.map(|_| ())),
            ) {
                project::Review::CheckOverlap => {
                    let mut admits = false;
                    for view in [View::Active, View::Pending] {
                        let providers = self.providers_for(view);
                        if providers.unusable() {
                            continue;
                        }
                        if self
                            .trial_mode(
                                requested,
                                tier,
                                view,
                                nonpayable && !providers.unrestricted(),
                                true,
                            )?
                            .is_ok()
                        {
                            admits = true;
                            break;
                        }
                    }
                    overlap = Some(admits);
                }
                project::Review::CheckPayment => {
                    without_payment_limit = Some(
                        self.trial_mode(requested, tier, View::Project, false, true)?
                            .map(|_| ())
                            .map_err(|blocked| blocked.refusal),
                    );
                }
                project::Review::Refuse(refusal) => {
                    return Ok(Err(BlockedPin { refusal, billing }))
                }
                project::Review::Finish(restriction) => break restriction,
            }
        };
        let live_equivalent = self.trial_mode(requested, tier, View::Project, nonpayable, false)?;
        Ok(match live_equivalent {
            Ok(choice) => Ok(choice.usable),
            Err(blocked) => {
                project::finish_restriction(Err(blocked.refusal), restriction).map_err(|refusal| {
                    BlockedPin {
                        refusal,
                        billing: blocked.billing.or(billing),
                    }
                })
            }
        })
    }

    fn trial_mode(
        &mut self,
        requested: RouteId<&str>,
        tier: Option<ServiceTier>,
        view: View,
        nonpayable: bool,
        compare: bool,
    ) -> Result<Result<AdmittedPin, BlockedPin>, Refusal> {
        let provider = requested.capacity().provider();
        let key = AttemptKey {
            tier: tier.map(|tier| tier.as_str()),
            credit_provider: self
                .shared
                .operator_config
                .purchased_credit_for(provider, &self.demand.request.consumer)
                .then(|| provider.to_owned()),
            view,
            nonpayable,
            compare,
        };
        if !self.attempts.contains_key(&key) {
            let prepared = self.prepare_attempt(tier, &key);
            self.attempts.insert(key.clone(), prepared);
        }
        let prepared = match &self.attempts[&key] {
            Ok(prepared) => prepared,
            Err(error) if tier.is_some() && error.code == RefusalCode::NoRoute => {
                return Ok(Err(BlockedPin {
                    refusal: error.clone(),
                    billing: None,
                }));
            }
            Err(error) => return Err(error.clone()),
        };
        let run = Run::pin_trial(self.providers_for(view), nonpayable, compare);
        Ok(self.trial_prepared(prepared, requested, tier, run))
    }

    fn trial_prepared(
        &self,
        prepared: &PreparedAttempt,
        requested: RouteId<&str>,
        tier: Option<ServiceTier>,
        run: Run<'_, '_>,
    ) -> Result<AdmittedPin, BlockedPin> {
        let PreparedAttempt {
            inputs,
            attempt,
            rows,
            capacity,
            recovery,
            private,
            accounts,
            operator_pin,
            ladder,
            tier_rows,
            scoring: (demand, asked, capabilities),
        } = prepared;
        let deps = self.deps();
        let pin = requested.legacy_pin();
        let candidate_rows: Vec<_> = rows
            .get(requested.capacity() as &dyn CapacityLookup)
            .into_iter()
            .flatten()
            .map(|&index| &attempt.facts[index])
            .collect();
        let billing_for = |route: RouteId<&str>, subscription| {
            work_model_pin::source_row(candidate_rows.iter().copied(), route).map(|fact| {
                super::super::what_if::billing_for_priced_fact(
                    fact,
                    subscription,
                    attempt.keyless_routes.contains(&route as &dyn RouteLookup),
                )
            })
        };
        let standing_billing = || {
            let resolved =
                work_model_pin::resolve_route_keys(requested, candidate_rows.iter().copied());
            let fact = work_model_pin::source_row(candidate_rows.iter().copied(), resolved)?;
            if attempt
                .keyless_routes
                .contains(&resolved as &dyn RouteLookup)
                || fact.states_free_rates()
            {
                Some(RouteBilling::Free)
            } else {
                attempt
                    .priced
                    .classes
                    .as_ref()?
                    .standing_pin_billing(fact, inputs.priced_per_token)
            }
        };
        let blocked = |refusal| BlockedPin {
            refusal,
            billing: standing_billing(),
        };
        if let Some(refusal) = &attempt.early_refusal {
            return Err(blocked(refusal.clone()));
        }
        if attempt.empty_reachable {
            let credentials = self
                .credentials
                .lock()
                .map_err(|error| blocked(store_refusal(error)))?;
            return Err(blocked(super::super::runners::empty_reachable(
                &inputs.request,
                Some((&pin, requested)),
                &inputs.registry,
                &inputs.runners,
                &candidate_rows,
                &credentials,
                inputs.now as u64,
            )));
        }
        let sources = SelectionPolicySources {
            live_config: &self.shared.live_config,
            operator_config: &self.shared.operator_config,
            operator_config_path: deps.settings.path(),
            catalog_targets: &self.shared.catalog_targets,
        };
        let at_tier = attempt::AtTier::new(
            &inputs.registry,
            &inputs.facts,
            attempt.priced.classes.as_ref(),
            tier,
            &attempt.configured_tiers,
        );
        let tier_fact = tier_rows
            .get(requested.capacity() as &dyn CapacityLookup)
            .map(|&index| &inputs.facts[index]);
        let runs = |runner: &RunnerPolicy, route: RouteId<&str>| {
            at_tier.runs_using(runner, route, || tier_fact)
                && run.can_run(
                    &inputs.registry,
                    runner,
                    route,
                    self.shared.live_config.account_flags().enabled,
                )
        };
        let caps = std::cell::Cell::new(capacity.has_limits_in_effect());
        let profiles = self.profiles.clone();
        let profiles = move |consumer: &str, iq, rows: &[RouteId<&str>]| {
            profiles_from(&profiles, consumer, iq, rows)
        };
        let unpriceable = Default::default();
        let diagnostics = Mutex::default();
        let mut selection = Selection::for_attempt(
            self.caller,
            &deps,
            &profiles,
            &self.shared,
            inputs,
            attempt,
            run,
            &sources,
            &runs,
            &unpriceable,
            capacity,
            &caps,
            ladder,
            &[],
            &[],
            &[],
            None,
            *demand,
            *asked,
            *capabilities,
            None,
            &diagnostics,
        );
        selection.private_accounts = Some(private.clone());
        let exempt = inputs.request.pin_origin == Some(PinOrigin::User)
            || operator_pin
                .as_ref()
                .is_some_and(|pin| pin.as_view() == requested)
            || matches_operator_ladder(requested, ladder);
        let decide = || {
            selection.decide_pin(
                &pin,
                requested,
                &candidate_rows,
                !candidate_rows.is_empty(),
                &attempt.available,
                exempt,
                true,
                recovery.as_ref(),
                // The indexed catalog preflight already checked this project pin.
                || Ok(()),
            )
        };
        let mut choice = decide();
        if selection.retries_without_caps(choice.as_ref().err().is_some_and(|error| {
            error.refusal.detail.get("reason").and_then(Value::as_str) == Some("concurrency_full")
        })) {
            caps.set(false);
            choice = decide();
        }
        let pin::PinChoice {
            mut selected,
            account_held,
        } = choice.map_err(|error| {
            let refusal = if tier.is_none() && !run.is_comparison() {
                selection
                    .waiting_on_saved_reset(
                        &error.refusal,
                        requested,
                        &candidate_rows,
                        &self.resets,
                    )
                    .unwrap_or(error.refusal)
            } else {
                error.refusal
            };
            let billing = error
                .priced
                .and_then(|(route, subscription)| billing_for(route.as_view(), subscription))
                .or_else(standing_billing);
            BlockedPin { refusal, billing }
        })?;
        let (choice, fact) = selection.catalog_choice_from(
            &selected,
            Basis::RequestPin,
            requested.variant(),
            candidate_rows.iter().copied(),
        );
        choice.apply_selection(&mut selected);
        let (runner, keyless) = selection
            .runner(selected.route_id.as_view())
            .ok_or_else(|| blocked(Refusal::no_route(NoRouteReason::NoAvailableModel, None)))?;
        let billing = super::super::what_if::billing_for_priced_fact(
            fact,
            selected.score.objective.subscription_covered,
            keyless,
        );
        let route = RouteId::from_parts(
            selected.model.provider_id.clone(),
            selected.model.model_id.clone(),
            selected.prompt_params.variant.clone(),
        );
        let provider = route.capacity().provider();
        let answer_fact = candidate_rows
            .iter()
            .copied()
            .min_by_key(|fact| fact.variant.as_deref() != route.variant());
        if !run.is_comparison()
            && !run.blocks_payment(selected.route_id.as_view())
            && pool_applies(keyless, &self.shared.catalog_targets, answer_fact, provider)
            && !runner_admits_keys(&inputs.registry, runner)
        {
            let allowed = allowed_pool_keys(
                attempt.priced.classes.as_ref(),
                fact,
                inputs.priced_per_token,
                &self.shared.operator_config,
                inputs.purchased_credit_provider.as_deref(),
            );
            let pool = &self.pools[provider];
            key_pool::pick_captured_key(
                provider,
                &self.shared.catalog_targets[provider],
                route.capacity().model(),
                selected.route_id.as_view(),
                inputs.now as i64,
                pool.keys.clone(),
                &allowed,
                &pool.view,
                attempt.priced.classes.as_ref(),
                accounts,
            )
            .map_err(|error| BlockedPin {
                refusal: pool_select_refusal(error, Some(&pin), inputs.now as u64),
                billing: Some(billing),
            })?;
        }
        let tier = tier.or_else(|| {
            attempt
                .configured_tiers
                .get(selected.route_id.capacity())
                .copied()
        });
        let compared = run.is_comparison().then(|| run::Compared {
            payment: project::payment(
                keyless,
                inputs
                    .registry
                    .get(runner)
                    .is_some_and(|runner| runner.follows_account_choice),
                &selected,
                fact,
                attempt.priced.classes.as_ref(),
                inputs.priced_per_token,
                selection.conversation_key,
            ),
            route: selected.route_id,
            basis: Basis::RequestPin,
        });
        Ok(AdmittedPin {
            usable: UsablePin {
                route,
                billing,
                tier,
                account_held,
            },
            compared,
        })
    }
}

pub(super) fn pool_applies(
    keyless: bool,
    targets: &BTreeMap<String, String>,
    fact: Option<&ModelFact>,
    provider: &str,
) -> bool {
    !keyless
        && key_pool::is_pool_provider(targets, provider)
        && !fact.is_some_and(|fact| {
            fact.billing_plane
                .as_ref()
                .is_some_and(|plane| plane.auth_method == "gateway")
        })
}

pub(super) fn runner_admits_keys(
    registry: &super::super::runners::Registry,
    runner: &RunnerPolicy,
) -> bool {
    registry.get(runner).is_some_and(|runner| {
        runner
            .routed_accounts
            .iter()
            .any(|method| method == "apikey")
    })
}

pub(super) fn allowed_pool_keys(
    classes: Option<&account_selection::ClassContext>,
    fact: &ModelFact,
    priced_per_token: bool,
    config: &config_overrides::LiveConfig,
    credit_provider: Option<&str>,
) -> HashSet<String> {
    classes
        .map(|classes| {
            let class = classes.class(fact, priced_per_token);
            // A runner that receives its key from select skips account admission and
            // the spending tracker. Do not send it a key that needs bought credit.
            let withhold_credit = class.subscription
                || (credit_provider != Some(fact.provider_id.as_str())
                    && config.limits_purchased_credit(&fact.provider_id));
            class
                .rows
                .into_iter()
                .filter(|row| !withhold_credit || !classes.spends_bought_credit(&row.id, fact))
                .map(|row| row.id.clone())
                .collect()
        })
        .unwrap_or_default()
}
