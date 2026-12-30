//! Assemble the same borrowed decision inputs for live selection and pin trials.

use super::*;

pub(super) struct PreparedDemand {
    pub request: SelectRequest,
    pub workload: Option<efforts::Workload>,
    pub declared_placement: Option<cortexkit_role_routing::placement::Placement>,
    pub consumer_policy: crate::config_policy::ConsumerPolicy,
    pub project_candidates: Option<Vec<(RunnerPolicy, bool)>>,
    pub consumer_pinned: bool,
    pub fallback_pin: Option<String>,
    pub slot_pin: Option<String>,
    pub project_pin: Option<String>,
    pub twin_pin_tier: Option<cortexkit_role_routing::service_tier::ServiceTier>,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn prepare_demand(
    caller: &Caller,
    shared: &RequestInputs,
    project_layers: &crate::tier_settings::Layers,
    consumers: &super::super::consumers::Registry,
    demand: AdmittedDemand,
    panel_pin: bool,
    pin_trial: bool,
) -> Result<PreparedDemand, Refusal> {
    let operator_config = &shared.operator_config;
    let AdmittedDemand {
        mut request,
        workload,
        ladder,
        placement: declared_placement,
    } = demand;
    let consumer = request.consumer.clone();
    // Keep the declared ladder separate from settings policy looked up by
    // consumer name: a settings child belonging to another owner must not
    // inherit it.
    let consumer_policy = operator_config.consumer_policy(
        &consumer,
        &crate::config_policy::ConsumerPolicy {
            iq: Some(f64::from(request.requirements.iq)),
            eq: request.requirements.eq.map(f64::from),
            mode: ladder
                .as_ref()
                .map(|_| crate::config_policy::ConsumerMode::Ladder),
            ladder,
            ladder_source: Some(crate::config_policy::ConsumerLadderSource::Declaration),
            ..Default::default()
        },
        &consumers.policies,
    );
    let project_candidates = project_layers.runner_candidates(
        &consumer,
        operator_config,
        consumer_policy.runners.as_deref(),
    );
    // An operator's consumer pin is a hard selection, not a one-route ladder:
    // it bypasses automatic pin-only fences but still uses all pin admission
    // and account checks. Never let a caller's fallback preference replace it.
    let mut operator_pin = consumer_policy.pin.as_ref().map(|pin| {
        pin.variant.as_ref().map_or_else(
            || pin.model.clone(),
            |variant| {
                CapacityId::from_legacy_key(&pin.model).map_or_else(
                    || format!("{}:{variant}", pin.model),
                    |capacity| RouteId::with_capacity(capacity, Some(variant)).legacy_pin(),
                )
            },
        )
    });
    let consumer_pinned =
        !pin_trial && request.pin.is_none() && request.pin_slot.is_none() && operator_pin.is_some();
    if consumer_pinned {
        request.pin = operator_pin.take();
        request.pin_fallback = None;
    }
    // A caller's pin that falls back leaves a request without a pin, and the
    // operator's pin decides those.
    let mut fallback_pin = operator_pin.filter(|_| restricted_cost::pin_falls_back(&request));
    speed_twin_pin::resolve_fallback(
        &request,
        &mut fallback_pin,
        &shared.facts,
        &shared.catalog_targets,
    )?;
    let mut slot_pin = request
        .pin_slot
        .as_deref()
        .and_then(|slot| operator_config.select_slot_pin(slot));
    let mut project_pin = request
        .settings
        .as_ref()
        .is_none_or(|settings| settings.project_id.is_some())
        .then(|| {
            caller
                .scope
                .as_ref()?
                .project_id
                .as_deref()
                .and_then(|project| operator_config.project_pin(project, &consumer))
                .map(str::to_owned)
        })
        .flatten();
    // A project-level speed-twin pin sets the tier only without a request,
    // slot, or consumer pin. Trying a project pin as a fallback does not
    // change the service tier used to admit the higher-priority pin.
    let settings_pin = if request.pin.is_none() && request.pin_slot.is_none() {
        &mut project_pin
    } else {
        &mut slot_pin
    };
    // Panel ranking uses the serving model after faster catalog entries have
    // been folded into its service levels. The pin text may name such an entry
    // even when the panel actually picked a different model and effort.
    let twin_pin_tier = if panel_pin || pin_trial {
        None
    } else {
        speed_twin_pin::resolve(
            &mut request,
            settings_pin,
            &shared.facts,
            &shared.catalog_targets,
        )?
    };
    Ok(PreparedDemand {
        request,
        workload,
        declared_placement,
        consumer_policy,
        project_candidates,
        consumer_pinned,
        fallback_pin,
        slot_pin,
        project_pin,
        twin_pin_tier,
    })
}

impl<'a> Selection<'a> {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn for_attempt(
        caller: &Caller,
        deps: &'a Deps<'a>,
        profile_lookup: &'a ProfileLookup,
        shared: &'a RequestInputs,
        inputs: &'a SelectionInputs,
        attempt: &'a Attempt,
        run: Run<'a, '_>,
        sources: &'a SelectionPolicySources<'a>,
        runs: &'a RunsRoute<'a>,
        unpriceable: &'a price_answer::Unpriceable,
        concurrency: &'a crate::select_concurrency::CapacityViews,
        use_concurrency: &'a std::cell::Cell<bool>,
        ladder: &'a [Option<select_policy::LadderEntry>],
        exclude: &'a [RequestEntry],
        operator_exclude: &'a [String],
        consumer_exclude: &'a [String],
        slots: Option<&'a ConcurrencySlots>,
        demand: ModelRequirements,
        asked: Option<ModelRequirements>,
        required_capabilities: Option<RequiredCapabilities>,
        classifier_order: Option<super::super::classifier::RankedRoutes>,
        effort_diagnostics: &'a std::sync::Mutex<efforts::Diagnostics>,
    ) -> Self {
        let request = &inputs.request;
        let live_config = &shared.live_config;
        let Attempt {
            facts,
            snapshot,
            priced,
            keyless_routes,
            free_routes,
            unavailable_placements,
            statically_available,
            available,
            usable,
            scale_only,
            rejections,
            runtime_unavailable,
            account_blocks,
            cost_blocks,
            subscription_keys,
            key_plan_covered,
            ..
        } = attempt;
        Self {
            providers: run.providers,
            pins: run.pins,
            scale_only,
            panel_pin: inputs.panel_pin.as_ref().map(RouteId::as_view),
            request,
            consumer_policy: &inputs.consumer_policy,
            consumer_pinned: inputs.consumer_pinned,
            slot_pin: inputs.slot_pin.as_deref(),
            fallback_pin: inputs.fallback_pin.as_deref(),
            project_pin: inputs.project_pin.as_deref(),
            continuing: None,
            available,
            usable,
            unpriceable,
            unavailable_placements,
            statically_available,
            registry: &inputs.registry,
            runner_diagnostics: &inputs.runner_diagnostics,
            runners: &inputs.runners,
            runs,
            private_accounts: None,
            preview: None,
            live_reply: true,
            efforts: &shared.efforts,
            workload: inputs.workload,
            effort_diagnostics,
            marks_lifted: Default::default(),
            without_paid: Default::default(),
            plan_waits_at_other_tier: Default::default(),
            panel_seat: false,
            opened: None,
            policy_memo: &shared.policy_memo,
            concurrency,
            use_concurrency,
            eligible_routes: request.eligible_routes.as_deref(),
            classifier_order,
            ladder,
            prefer_prompt_cache: request.prefer_prompt_cache.unwrap_or(false),
            consumer: &request.consumer,
            priced_per_token: inputs.priced_per_token,
            demand,
            asked,
            profile_lookup,
            task_ref: request.task_ref.as_deref(),
            required_capabilities,
            facts,
            snapshot,
            exclude,
            operator_exclude,
            consumer_exclude,
            subscription_keys,
            key_plan_covered,
            rejections,
            runtime_unavailable,
            recovery_available: Default::default(),
            account_blocks,
            cost_blocks,
            routing_config: &priced.routing_config,
            slots,
            min_band: live_config.min_band(),
            providers_without_prompt_cache: live_config.providers_without_prompt_cache(),
            deps,
            sources,
            reasoning: shared.catalog_snapshot.reasoning.as_deref(),
            account_flags: live_config.account_flags(),
            classes: priced.classes.as_ref(),
            keyless_routes,
            free_routes,
            scope: caller.scope.clone(),
            now: inputs.now,
            hold_ok: true,
            hold_wait_max_s: None,
            conversation_key: request.affinity.as_deref().unwrap_or("select"),
        }
    }
}
