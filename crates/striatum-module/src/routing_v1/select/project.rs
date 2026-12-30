//! Provider eligibility for delegated LLM selections whose route was bound
//! to a project by the service, not by a project ID in the request body.

use super::*;
use crate::managed_settings::projects::DelegatedProject;
use crate::project_settings::DelegatedProviders;
use cortexkit_role_routing::select::{ProjectSettings, SelectSettings};

#[derive(Clone, Copy, Debug, Default)]
pub(in crate::routing_v1) struct Providers<'a> {
    active: Option<&'a DelegatedProviders>,
    pending: Option<&'a DelegatedProviders>,
}

impl<'a> Providers<'a> {
    fn one(rule: &'a DelegatedProviders) -> Self {
        Self {
            active: Some(rule),
            pending: None,
        }
    }

    pub(in crate::routing_v1) fn unrestricted(self) -> bool {
        self.active
            .into_iter()
            .chain(self.pending)
            .all(|rule| *rule == DelegatedProviders::Omitted)
    }

    pub(in crate::routing_v1) fn unusable(self) -> bool {
        self.active
            .into_iter()
            .chain(self.pending)
            .any(|rule| *rule == DelegatedProviders::Unusable)
    }

    pub(in crate::routing_v1) fn denies_all(self) -> bool {
        self.unusable()
            || self
                .active
                .into_iter()
                .chain(self.pending)
                .any(|rule| matches!(rule, DelegatedProviders::Allow(ids) if ids.is_empty()))
    }

    pub(in crate::routing_v1) fn permits(self, provider: &str) -> bool {
        self.active
            .into_iter()
            .chain(self.pending)
            .all(|rule| match rule {
                DelegatedProviders::Omitted => true,
                DelegatedProviders::Allow(ids) => ids.contains(provider),
                DelegatedProviders::Unusable => false,
            })
    }

    pub(in crate::routing_v1) fn overlap(self) -> Option<[Self; 2]> {
        Some([Self::one(self.active?), Self::one(self.pending?)])
    }

    pub(in crate::routing_v1) fn rules(self) -> [Option<&'a DelegatedProviders>; 2] {
        [self.active, self.pending]
    }

    pub(super) fn check_pin(self, pin: &str, provider: &str) -> Result<(), Refusal> {
        if self.pending.is_none() {
            if self.unusable() {
                return Err(unusable());
            }
            if !self.permits(provider) {
                return Err(denied(Some(pin), Some(provider)));
            }
        }
        Ok(())
    }
}

pub(in crate::routing_v1) fn single_is_delegated(consumer: &str) -> bool {
    consumer
        .strip_prefix("prefrontal.")
        .is_some_and(|child| !child.is_empty())
}

pub(in crate::routing_v1) async fn lookup(
    settings: Option<&SelectSettings>,
    stamped: &str,
    deps: &Deps<'_>,
    config: &crate::config_overrides::LiveConfig,
    request_views: &crate::managed_settings::RequestViews,
) -> Result<
    (
        crate::tier_settings::Layers,
        Option<ProjectSettings>,
        DelegatedProject,
    ),
    Refusal,
> {
    let project = request_views
        .lookup(deps.settings.path(), stamped)
        .await
        .delegated;
    let requested = settings.and_then(|settings| settings.project_id.as_deref());
    let view = match &project {
        DelegatedProject::Current(view) | DelegatedProject::Overlap { active: view, .. } => {
            Some(view.as_ref())
        }
        DelegatedProject::Waiting | DelegatedProject::Absent => None,
    };
    let (layers, mut status) =
        super::super::scoped_layers(view, Some(stamped), requested, deps, config)?;
    if requested.is_some()
        && view.is_some_and(|view| view.delegated_providers != DelegatedProviders::Omitted)
    {
        status = Some(ProjectSettings::Applied);
    }
    Ok((layers, status, project))
}

pub(in crate::routing_v1) const REASON: &str = "project_settings";

pub(in crate::routing_v1) fn waiting() -> Refusal {
    let mut refusal = provider_refusal(
        "routing_not_ready",
        "Routing is waiting for the project's delegated_providers in .cortexkit/striatum.jsonc.",
    );
    refusal.detail.insert("reason".into(), json!(REASON));
    refusal
}

pub(in crate::routing_v1) fn unusable() -> Refusal {
    let mut refusal = Refusal::no_route(NoRouteReason::parse(REASON), None);
    refusal.message =
        "The project's delegated_providers in .cortexkit/striatum.jsonc could not be applied."
            .into();
    use crate::causes::{local_cause, selection};
    selection::attach(
        refusal,
        local_cause(&selection::PROJECT_PROVIDER_RULE_UNUSABLE, []),
    )
}

pub(in crate::routing_v1) fn denied(pin: Option<&str>, provider: Option<&str>) -> Refusal {
    let mut refusal = match pin {
        Some(pin) => Refusal::pin_unavailable(pin, PinUnavailableReason::parse(REASON), None),
        None => Refusal::no_route(NoRouteReason::parse(REASON), None),
    };
    refusal.message = "The project's delegated_providers in .cortexkit/striatum.jsonc does not allow this choice.".into();
    use crate::causes::selection;
    selection::attach(
        refusal,
        selection::for_provider(&selection::PROJECT_PROVIDER_NOT_ALLOWED, provider),
    )
}

pub(in crate::routing_v1) fn charge_denied(pin: Option<&str>, provider: Option<&str>) -> Refusal {
    let mut refusal = denied(pin, provider);
    refusal.message = "A choice permitted by delegated_providers in .cortexkit/striatum.jsonc could add a charge.".into();
    refusal
}

pub(super) fn payment(
    keyless: bool,
    follows_account_choice: bool,
    selected: &SelectedModelRoute,
    fact: &ModelFact,
    classes: Option<&account_selection::ClassContext>,
    priced: bool,
    conversation: &str,
) -> run::Payment {
    use run::Payment;

    if keyless {
        return Payment::Nonpayable;
    }
    // A selected plan can represent a place in a queue rather than an account
    // that will admit new work now. A wait authorizes no payment.
    if choose::queues(selected) {
        return Payment::Unknown;
    }
    match classes.and_then(|classes| classes.selection_payment(fact, priced, conversation)) {
        Some((false, _)) => Payment::Nonpayable,
        Some((true, true)) if fact.states_free_rates() => Payment::ZeroRateKey,
        // A runner that chooses its own login need not use the login the
        // allocator predicts will draw credits.
        Some((true, false)) if !follows_account_choice => Payment::Unknown,
        Some((true, _)) => Payment::Payable,
        None => Payment::Unknown,
    }
}

pub(in crate::routing_v1) fn is_project_refusal(refusal: &Refusal) -> bool {
    refusal.detail.get("reason").and_then(Value::as_str) == Some(REASON)
}

pub(in crate::routing_v1) fn policies(project: Option<&DelegatedProject>) -> Providers<'_> {
    match project {
        Some(DelegatedProject::Current(view)) => Providers::one(&view.delegated_providers),
        Some(DelegatedProject::Overlap { active, pending }) => Providers {
            active: Some(&active.delegated_providers),
            pending: (active.delegated_providers != pending.delegated_providers)
                .then_some(&pending.delegated_providers),
        },
        _ => Providers::default(),
    }
}

/// A missing or unreadable project view cannot hide a request's own invalid
/// pin. Check hard pin identity without looking at logins, holds or quotas.
pub(super) fn check_view(
    project: &DelegatedProject,
    request: &SelectRequest,
    slot_pin: Option<&str>,
    project_pin: Option<&str>,
    shared: &RequestInputs,
) -> Result<(), Refusal> {
    let providers = policies(Some(project));
    let waiting_for_view = matches!(project, DelegatedProject::Waiting);
    if !waiting_for_view && providers.unrestricted() {
        return Ok(());
    }
    if !restricted_cost::pin_falls_back(request) {
        let pin = request.pin.as_deref().or(slot_pin);
        if let Some(slot) = request.pin_slot.as_deref().filter(|_| pin.is_none()) {
            use crate::causes::{local_cause, selection};
            return Err(selection::attach(
                Refusal::pin_unavailable(slot, PinUnavailableReason::parse("unknown_slot"), None),
                local_cause(
                    &selection::MODEL_CHOICE_INVALID,
                    [("field", cortexkit_causes::Value::choice("pin_slot"))],
                ),
            ));
        }
        if let Some(pin) = pin.or(project_pin) {
            let route = work_model_pin::parse_pin_parts(pin, &shared.facts).ok_or_else(|| {
                use crate::causes::{local_cause, selection};
                selection::attach(
                    Refusal::pin_unavailable(pin, PinUnavailableReason::Invalid, None),
                    local_cause(
                        &selection::MODEL_CHOICE_INVALID,
                        [("field", cortexkit_causes::Value::choice("pin"))],
                    ),
                )
            })?;
            let cap = route.capacity();
            if [&request.exclude, &request.exclude_providers]
                .into_iter()
                .flatten()
                .flatten()
                .any(|entry| RequestEntry::from(entry.as_str()).covers(cap.provider(), cap.model()))
                || !shared.operator_config.route_allowed(
                    &request.consumer,
                    &cap.legacy_capacity_key(),
                    true,
                )
            {
                return Err(Refusal::pin_unavailable(
                    pin,
                    PinUnavailableReason::Excluded,
                    None,
                ));
            }
            check_pin_catalog(
                pin,
                route,
                &shared.facts,
                shared.catalog_snapshot.reasoning.as_deref(),
                &shared.catalog_targets,
            )?;
            providers.check_pin(pin, cap.provider())?;
        }
    }
    if waiting_for_view {
        return Err(waiting());
    }
    if providers.pending.is_none() && providers.unusable() {
        return Err(unusable());
    }
    Ok(())
}

pub(super) fn check_pin_catalog(
    pin: &str,
    route: RouteId<&str>,
    facts: &[ModelFact],
    catalog: Option<&striatum_store::ReasoningCatalog>,
    catalog_targets: &std::collections::BTreeMap<String, String>,
) -> Result<(), Refusal> {
    let cap = route.capacity();
    let alias = striatum_core::score_alias::alias_target(catalog_targets, cap.provider());
    let source = work_model_pin::source_row(facts, route).or_else(|| {
        work_model_pin::source_row(
            facts,
            RouteId::from_parts(alias?, cap.model(), route.variant()),
        )
    });
    check_pin_catalog_row(
        pin,
        route,
        source,
        || alias.is_some() || facts.iter().any(|fact| fact.provider_id == cap.provider()),
        catalog,
        catalog_targets,
    )
}

pub(super) fn check_pin_catalog_row(
    pin: &str,
    route: RouteId<&str>,
    source: Option<&ModelFact>,
    known_provider: impl FnOnce() -> bool,
    catalog: Option<&striatum_store::ReasoningCatalog>,
    catalog_targets: &std::collections::BTreeMap<String, String>,
) -> Result<(), Refusal> {
    let cap = route.capacity();
    let Some(source) = source else {
        let known = known_provider();
        let reason = if known {
            PinUnavailableReason::UnknownModel
        } else {
            PinUnavailableReason::UnknownProvider
        };
        return Err(Refusal::pin_unavailable(pin, reason, None));
    };
    if source.decommissioned {
        return Err(Refusal::pin_unavailable(
            pin,
            PinUnavailableReason::parse("decommissioned"),
            None,
        ));
    }
    if let (Some(variant), Some(catalog)) = (route.variant(), catalog) {
        if let Some(striatum_store::PublishedEfforts::Published(variants)) =
            crate::variant_policy::published(catalog, catalog_targets, cap.provider(), cap.model())
        {
            if !variants.iter().any(|value| value == variant) {
                return Err(Refusal::pin_unavailable(
                    pin,
                    PinUnavailableReason::InvalidVariant,
                    None,
                ));
            }
        }
    }
    Ok(())
}

pub(super) async fn choose(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    profile_lookup: &ProfileLookup,
    request: &SelectRequest,
    layers: &crate::tier_settings::Layers,
    status: Option<ProjectSettings>,
    panel_seat: bool,
    shared: &RequestInputs,
    inputs: &mut SelectionInputs,
    project: Option<&DelegatedProject>,
) -> Result<Value, Refusal> {
    let providers = policies(project);
    let selection = ChoiceRequest {
        params,
        caller,
        deps,
        profile_lookup,
        request,
        layers,
        status,
        panel_seat,
        shared,
    };
    let mut live = Run::live(providers);
    if providers.unrestricted() {
        reserve_probes(inputs, deps, live, None)?;
        return selection.pick(inputs, live).await.map(Answer::wire);
    }

    let accounts = crate::account_state::snapshot(deps.store).map_err(store_refusal)?;
    let baseline_run = Run::compare(Default::default(), &accounts);
    let baseline = selection.compare(inputs, baseline_run).await;
    let automatic_limits = baseline
        .as_ref()
        .is_ok_and(|pick| pick.payment == run::Payment::Payable)
        .then(|| automatic_payment_limits(inputs, &shared.operator_config));
    let (trial, choice) = selection
        .restricted(
            inputs,
            Run::compare(providers, &accounts),
            &baseline,
            automatic_limits.as_ref(),
        )
        .await;
    live.nonpayable = trial.nonpayable;
    live.nonpayable_routes = trial.nonpayable_routes;
    live.named_payment = trial.named_payment;
    let mut overlap = None;
    let mut without_payment_limit = None;
    let restriction = loop {
        match review_restriction(
            providers,
            &baseline,
            choice.as_ref().map(|_| ()),
            trial.limits_payment(),
            (!restricted_cost::pin_falls_back(&inputs.request))
                .then(|| {
                    inputs
                        .request
                        .pin_slot
                        .as_deref()
                        .or(inputs.request.pin.as_deref())
                        .or(inputs.project_pin.as_deref())
                })
                .flatten(),
            overlap,
            without_payment_limit
                .as_ref()
                .map(|answer: &Result<run::Compared, Refusal>| answer.as_ref().map(|_| ())),
        ) {
            Review::CheckOverlap => {
                let mut admits = false;
                for rule in providers
                    .overlap()
                    .into_iter()
                    .flatten()
                    .filter(|rule| !rule.unusable())
                {
                    if selection
                        .restricted(
                            inputs,
                            Run::compare(rule, &accounts),
                            &baseline,
                            automatic_limits.as_ref(),
                        )
                        .await
                        .1
                        .is_ok()
                    {
                        admits = true;
                        break;
                    }
                }
                overlap = Some(admits);
            }
            Review::CheckPayment => {
                without_payment_limit = Some(
                    selection
                        .compare(inputs, Run::compare(providers, &accounts))
                        .await,
                );
            }
            Review::Refuse(refusal) => return Err(refusal),
            Review::Finish(restriction) => break restriction,
        }
    };

    reserve_probes(inputs, deps, live, None)?;
    let result = selection.pick(inputs, live).await.map(Answer::wire);
    finish_restriction(result, restriction)
}

struct ChoiceRequest<'a, 'deps> {
    params: &'a Value,
    caller: &'a Caller,
    deps: &'a Deps<'deps>,
    profile_lookup: &'a ProfileLookup,
    request: &'a SelectRequest,
    layers: &'a crate::tier_settings::Layers,
    status: Option<ProjectSettings>,
    panel_seat: bool,
    shared: &'a RequestInputs,
}

impl ChoiceRequest<'_, '_> {
    async fn pick(
        &self,
        inputs: &mut SelectionInputs,
        run: Run<'_, '_>,
    ) -> Result<Answer, Refusal> {
        // The choice future holds its account and catalog views across awaits.
        Box::pin(select_with_tier_fallback(
            self.params,
            self.caller,
            self.deps,
            self.profile_lookup,
            self.request,
            self.layers,
            self.status.clone(),
            self.panel_seat,
            self.shared,
            inputs,
            run,
        ))
        .await
    }

    async fn compare(
        &self,
        inputs: &mut SelectionInputs,
        run: Run<'_, '_>,
    ) -> Result<run::Compared, Refusal> {
        match self.pick(inputs, run).await? {
            Answer::Compared(pick) => Ok(pick),
            Answer::Wire(_) | Answer::Panel { .. } => {
                unreachable!("a comparison must not commit a decision")
            }
        }
    }

    async fn restricted<'a, 'view>(
        &self,
        inputs: &mut SelectionInputs,
        mut trial: Run<'a, 'view>,
        baseline: &'a Result<run::Compared, Refusal>,
        automatic_limits: Option<&'a std::sync::Arc<RouteSet>>,
    ) -> (Run<'a, 'view>, Result<run::Compared, Refusal>) {
        if trial.providers.unrestricted() {
            return (trial, self.compare(inputs, trial).await);
        }
        let paid = baseline
            .as_ref()
            .ok()
            .filter(|pick| pick.payment == run::Payment::Payable);
        trial.nonpayable = must_not_pay(baseline);
        if let Some(paid_pin) = paid.filter(|pick| {
            matches!(
                pick.basis,
                Basis::RequestPin | Basis::ConsumerPin | Basis::ProjectPin
            )
        }) {
            if restricted_cost::pin_falls_back(&inputs.request) {
                if trial
                    .providers
                    .permits(paid_pin.route.capacity().provider())
                {
                    if let Ok(pick) = self.compare(inputs, trial).await {
                        if pick.basis == paid_pin.basis && pick.route == paid_pin.route {
                            trial.named_payment = Some((&paid_pin.route, paid_pin.basis));
                            return (trial, Ok(pick));
                        }
                    }
                }
                let mut automatic = trial;
                automatic.providers = Default::default();
                automatic.pins = run::Pins::Automatic;
                // Payment permission for the first pin does not extend to another named route.
                trial.nonpayable = inputs.fallback_pin.is_some()
                    || inputs.project_pin.is_some()
                    || self
                        .compare(inputs, automatic)
                        .await
                        .ok()
                        .is_none_or(|pick| pick.payment != run::Payment::Payable);
                trial.nonpayable_routes = automatic_limits;
            }
        } else if paid.is_some() {
            trial.nonpayable_routes = automatic_limits;
        }
        let choice = self.compare(inputs, trial).await;
        (trial, choice)
    }
}

fn automatic_payment_limits(
    inputs: &SelectionInputs,
    config: &crate::config_overrides::LiveConfig,
) -> std::sync::Arc<RouteSet> {
    let ladder = payment_ladder(inputs);
    // Naming permission belongs to a catalog row. Only restrict the shared
    // account lookup when every row on that capacity has the same limit.
    let mut limits = RouteSet::default();
    let mut payable = RouteSet::default();
    for fact in inputs.facts.iter() {
        let route = fact.route_id();
        if automatic_route_can_pay(&inputs.request.consumer, route, config, &ladder) {
            payable.insert_capacity(*route.capacity());
        } else {
            limits.insert_exact(route);
        }
    }
    for fact in inputs.facts.iter() {
        let capacity = *fact.route_id().capacity();
        if !payable.contains_capacity(capacity) {
            limits.insert_capacity(capacity);
        }
    }
    std::sync::Arc::new(limits)
}

pub(super) fn panel_seat_can_pay(
    inputs: &SelectionInputs,
    config: &crate::config_overrides::LiveConfig,
    route: RouteId<&str>,
) -> bool {
    automatic_route_can_pay(
        &inputs.request.consumer,
        route,
        config,
        &payment_ladder(inputs),
    )
}

fn payment_ladder(inputs: &SelectionInputs) -> Vec<select_policy::LadderEntry> {
    let policy = &inputs.consumer_policy;
    policy
        .ladder
        .as_deref()
        .unwrap_or_default()
        .iter()
        .filter(|_| policy.operator_ladder())
        .filter_map(|entry| select_policy::LadderEntry::resolve(entry, &inputs.facts, true, false))
        .collect()
}

fn automatic_route_can_pay(
    consumer: &str,
    route: RouteId<&str>,
    config: &crate::config_overrides::LiveConfig,
    ladder: &[select_policy::LadderEntry],
) -> bool {
    // Payment authorized by a distinct route cannot release a metered
    // credential that the person only allows when this route is named.
    let named = ladder.iter().any(|entry| entry.target.names_route(route));
    config.route_allowed_with_default(
        consumer,
        &route.legacy_route_key(),
        named,
        RouteCost::PayPerUse,
    )
}

pub(super) fn must_not_pay(baseline: &Result<run::Compared, Refusal>) -> bool {
    !baseline
        .as_ref()
        .is_ok_and(|pick| pick.payment == run::Payment::Payable)
}

pub(super) struct Restriction {
    compared: Refusal,
    provider: Option<String>,
}

pub(super) enum Review {
    CheckOverlap,
    CheckPayment,
    Refuse(Refusal),
    Finish(Option<Restriction>),
}

/// Interpret the same comparisons for a live selection and an indexed pin
/// trial. The caller supplies only the comparisons the refusal actually needs.
pub(super) fn review_restriction(
    providers: Providers<'_>,
    baseline: &Result<run::Compared, Refusal>,
    restricted: Result<(), &Refusal>,
    limits_payment: bool,
    pin: Option<&str>,
    overlap_admits: Option<bool>,
    without_payment_limit: Option<Result<(), &Refusal>>,
) -> Review {
    let Err(refusal) = restricted else {
        return Review::Finish(None);
    };
    if providers.overlap().is_some() {
        match overlap_admits {
            None => return Review::CheckOverlap,
            Some(true) => return Review::Refuse(waiting()),
            Some(false) if providers.unusable() => return Review::Refuse(unusable()),
            Some(false) => {}
        }
    }
    let provider = baseline
        .as_ref()
        .ok()
        .map(|pick| pick.route.capacity().provider())
        .filter(|provider| !providers.permits(provider));
    if limits_payment
        && can_compare(refusal)
        && !is_project_refusal(refusal)
        && !is_ordinary_wait(refusal)
    {
        match without_payment_limit {
            None => return Review::CheckPayment,
            Some(Ok(())) => return Review::Refuse(charge_denied(pin, provider)),
            Some(Err(permitted))
                if is_ordinary_wait(permitted)
                    && baseline
                        .as_ref()
                        .is_err_and(|before| same_reason(before, permitted)) =>
            {
                // This timing is from a permitted route and cannot authorize a charge.
                return Review::Refuse(permitted.clone());
            }
            Some(Err(_)) => {}
        }
    }
    let restricted = can_be_project_restriction(refusal)
        && match baseline {
            Ok(_) => true,
            Err(other) => can_compare(other) && !same_reason(other, refusal),
        };
    Review::Finish(restricted.then(|| Restriction {
        compared: refusal.clone(),
        provider: provider.map(str::to_owned),
    }))
}

pub(super) fn finish_restriction<T>(
    result: Result<T, Refusal>,
    restriction: Option<Restriction>,
) -> Result<T, Refusal> {
    match (result, restriction) {
        (Err(live), Some(restriction))
            if same_reason(&live, &restriction.compared) && can_be_project_restriction(&live) =>
        {
            Err(denied(None, restriction.provider.as_deref()))
        }
        (result, _) => result,
    }
}

fn can_compare(refusal: &Refusal) -> bool {
    matches!(
        refusal.code,
        RefusalCode::NoRoute
            | RefusalCode::AuthRequired
            | RefusalCode::PinUnavailable
            | RefusalCode::AccountHold
    )
}

fn can_be_project_restriction(refusal: &Refusal) -> bool {
    matches!(
        refusal.code,
        RefusalCode::NoRoute | RefusalCode::AuthRequired
    ) && !is_project_refusal(refusal)
        && !is_ordinary_wait(refusal)
        && refusal.detail.get("reason").and_then(Value::as_str)
            != Some(restricted_cost::NO_COVERAGE)
}

pub(super) fn is_ordinary_wait(refusal: &Refusal) -> bool {
    refusal.wait_until_ms().is_some()
        || refusal.detail.contains_key("waiting_for")
        || refusal.code == RefusalCode::AccountHold
        || refusal
            .detail
            .get("reason")
            .and_then(Value::as_str)
            .is_some_and(|reason| {
                reason == NoRouteReason::ConcurrencyFull.as_str()
                    || reason == NoRouteReason::QuotaOrCooldown.as_str()
                    || (refusal.code == RefusalCode::PinUnavailable
                        && [
                            PinUnavailableReason::QuotaExhausted,
                            PinUnavailableReason::Cooldown,
                            PinUnavailableReason::Backoff,
                        ]
                        .iter()
                        .any(|ordinary| ordinary.as_str() == reason))
            })
}

fn same_reason(a: &Refusal, b: &Refusal) -> bool {
    a.code == b.code && a.detail.get("reason") == b.detail.get("reason")
}

pub(super) fn reserve_probes(
    inputs: &mut SelectionInputs,
    deps: &Deps<'_>,
    run: Run<'_, '_>,
    capacity: Option<CapacityId<&str>>,
) -> Result<(), Refusal> {
    debug_assert!(run.is_live());
    if inputs.request.cost.is_some() {
        return Ok(());
    }
    if let Some(classes) = inputs.priced.classes.as_mut() {
        run.constrain(classes);
        let keyless_models =
            keyless::models_without_logins(&inputs.facts, &inputs.registry, &inputs.runners);
        let accounts_enabled = classes.config.account_flags().enabled;
        classes
            .reserve_selection_probes_where(deps.store, deps.broca_credentials, |fact| {
                run.providers.permits(&fact.provider_id)
                    && capacity.is_none_or(|capacity| fact.route_id().capacity() == &capacity)
                    && run.named_payment.is_none_or(|(pin, _)| {
                        pin.as_view().capacity() == fact.route_id().capacity()
                    })
                    && !keyless_models
                        .contains(&(fact.provider_id.as_str(), fact.model_id.as_str()))
                    && (!run.blocks_payment(fact.route_id())
                        || inputs.runners.iter().any(|runner| {
                            inputs.registry.runs(runner, fact.route_id())
                                && run.can_run(
                                    &inputs.registry,
                                    runner,
                                    fact.route_id(),
                                    accounts_enabled,
                                )
                        }))
            })
            .map_err(store_refusal)?;
    }
    Ok(())
}
