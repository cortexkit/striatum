//! Hard pin admission and pricing shared by selection and pin trials.

use super::*;

pub(super) struct PinChoice {
    pub selected: SelectedModelRoute,
    pub account_held: bool,
}

pub(super) struct PinRefusal {
    pub refusal: Refusal,
    pub priced: Option<(RouteId, bool)>,
}

impl From<Refusal> for PinRefusal {
    fn from(refusal: Refusal) -> Self {
        Self {
            refusal,
            priced: None,
        }
    }
}

impl Selection<'_> {
    pub(super) fn pin_is_classifier(&self) -> bool {
        self.classifier_order.is_some() || self.asked.is_some()
    }
    /// The panel's hard pin already names a model and effort independently of
    /// how the pin is spelled. Other pins are resolved against the catalog.
    pub(super) fn pin_parts<'p>(&'p self, pin: &'p str) -> Option<RouteId<&'p str>> {
        self.panel_pin
            .or_else(|| work_model_pin::parse_pin_parts(pin, self.facts))
    }

    /// A named model, through the same pin admission a work run's `model=`
    /// takes: hard admission only, never a quality ranking.
    pub(super) fn pin(
        &self,
        pin: &str,
        available: &RouteSet,
        keep_free_exempt: bool,
        answer: bool,
    ) -> Result<SelectedModelRoute, Refusal> {
        use crate::causes::{local_cause, selection as facts};

        let requested = self.pin_parts(pin).ok_or_else(|| {
            let refusal = Refusal::pin_unavailable(pin, PinUnavailableReason::Invalid, None);
            self.with_pin_cause(answer, refusal, || {
                local_cause(
                    &facts::MODEL_CHOICE_INVALID,
                    [("field", cortexkit_causes::Value::choice("pin"))],
                )
            })
        })?;
        #[cfg(test)]
        count_search(SearchEvent::FullFactPass);
        let rows: Vec<_> = self
            .facts
            .iter()
            .filter(|fact| fact.route_id().capacity() == requested.capacity())
            .collect();
        let known_provider = !rows.is_empty() || {
            #[cfg(test)]
            count_search(SearchEvent::FullFactPass);
            self.facts
                .iter()
                .any(|fact| fact.provider_id == requested.capacity().provider())
        };
        self.decide_pin(
            pin,
            requested,
            &rows,
            known_provider,
            available,
            keep_free_exempt,
            answer,
            None,
            || {
                project::check_pin_catalog(
                    pin,
                    requested,
                    self.facts,
                    self.reasoning_catalog().as_deref(),
                    self.sources.catalog_targets,
                )
            },
        )
        .map(|choice| choice.selected)
        .map_err(|error| error.refusal)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn decide_pin(
        &self,
        pin: &str,
        requested: RouteId<&str>,
        rows: &[&ModelFact],
        known_provider: bool,
        available: &RouteSet,
        keep_free_exempt: bool,
        answer: bool,
        recovery_view: Option<&account_selection::recovery_view::RecoveryView>,
        check_catalog: impl FnOnce() -> Result<(), Refusal>,
    ) -> Result<PinChoice, PinRefusal> {
        use crate::causes::selection as facts;

        let variant = requested.variant();
        let capacity = requested.capacity();
        let source = work_model_pin::source_row(rows.iter().copied(), requested);
        if source.is_some_and(|fact| fact.decommissioned) {
            return Err(Refusal::pin_unavailable(
                pin,
                PinUnavailableReason::parse("decommissioned"),
                None,
            )
            .into());
        }
        if self
            .exclude
            .iter()
            .any(|entry| entry.covers(capacity.provider(), capacity.model()))
            || !self.sources.operator_config.route_allowed(
                self.consumer,
                &requested.capacity().legacy_capacity_key(),
                true,
            )
        {
            return Err(Refusal::pin_unavailable(pin, PinUnavailableReason::Excluded, None).into());
        }
        if !self.providers.permits(capacity.provider()) {
            check_catalog()?;
            return Err(project::denied(Some(pin), Some(capacity.provider())).into());
        }
        let pin_id = work_model_pin::resolve_route_keys(requested, rows.iter().copied());
        if let Some(refused) = self.unpriceable.get(&pin_id as &dyn RouteLookup) {
            return Err(refused.refusal().into());
        }
        let attempt = if keep_free_exempt {
            ScoreAttempt::ExemptPin
        } else {
            ScoreAttempt::Pin
        };
        // The scorer owns its inputs. Build each from just this pin's states
        // instead of cloning either the catalog snapshot or a previous input.
        let overlay = || {
            let (mut snapshot, available) = pin_inputs(
                self.snapshot,
                available,
                pin_id,
                rows.iter().map(|fact| fact.route_id()).chain([requested]),
            );
            let lifted =
                keep_free_exempt && exempt_pinned_keep_free(&mut snapshot, *pin_id.capacity());
            (snapshot, available, lifted)
        };
        let refused = |code: &str, cause: Option<String>, message: String, provider| {
            if self.request.cost.is_some() {
                if let Some(refusal) = self.restricted_pin_runner_refusal(pin, pin_id, code, answer)
                {
                    return refusal;
                }
                if let Some(refusal) = self.restricted_pin_account_refusal(pin, pin_id, code) {
                    return refusal;
                }
            }
            if code == "login_condition" || cause.as_deref() == Some("login_condition") {
                if let Some(detail) = self.classes.and_then(|classes| {
                    classes.login_condition_detail(
                        capacity.provider(),
                        capacity.model(),
                        self.priced_per_token,
                    )
                }) {
                    let refusal = Refusal::with(
                        RefusalCode::AuthRequired,
                        "The vault lists a provider condition that requires action on the pinned route's logins.",
                        &detail.detail(),
                    );
                    return self.with_pin_cause(answer, refusal, || {
                        choose::verification_cause(&detail, provider)
                    });
                }
            }
            let reserve_limited =
                code == "subscription_reserve" || cause.as_deref() == Some("subscription_reserve");
            let (snapshot, available, _) = overlay();
            let (mut reason, mut reset) = pin_reason(code, &snapshot, pin_id, self.now);
            let mut window = self
                .account_blocks
                .get(&pin_id as &dyn RouteLookup)
                .and_then(|block| {
                    (block.reset_at_ms.and_then(|at| u64::try_from(at).ok()) == reset)
                        .then_some(block.limit_window)
                        .flatten()
                });
            let unknown = reason == PinUnavailableReason::NotAvailable;
            let mut quota_time = true;
            let mut account_recovery = None;
            if !self.keyless_routes.contains(&pin_id as &dyn RouteLookup)
                && ((unknown
                    && matches!(
                        code,
                        "not_available" | "no_eligible_account" | "no_available_model"
                    ))
                    || matches!(
                        code,
                        "credential_billing_exhausted" | "credential_unentitled"
                    )
                    || reserve_limited)
            {
                let recovery = self.pin_account_recovery(
                    pin_id,
                    variant,
                    rows,
                    &available,
                    &snapshot,
                    recovery_view,
                    || overlay().0,
                );
                if let Some(block) = recovery {
                    reason = account_block_pin_reason(&block);
                    quota_time = block.lifetime == striatum_core::blocks::LifetimeClass::Quota;
                    window = block.limit_window;
                    reset = block
                        .reset_at_ms
                        .and_then(|reset| u64::try_from(reset).ok());
                    account_recovery = Some(block);
                } else if reserve_limited {
                    reason = PinUnavailableReason::QuotaExhausted;
                }
            }
            let pause_until = reset;
            if reason == PinUnavailableReason::QuotaExhausted
                && quota_time
                && !account_recovery
                    .as_ref()
                    .is_some_and(|block| block.due_probe)
            {
                reset = crate::routing_v1::quota_retry_hint(reset, self.now as u64);
            }
            if reason == PinUnavailableReason::QuotaExhausted
                && purchased_credit::is_withheld(&snapshot, *pin_id.capacity())
            {
                return purchased_credit::name_setting(
                    Refusal::pin_unavailable(pin, reason, None),
                    pin_id.capacity().provider(),
                    purchased_credit::is_unread(&snapshot, *pin_id.capacity()),
                );
            }
            let mut refusal = Refusal::pin_unavailable(pin, reason.clone(), reset);
            if unknown {
                // Availability's specific cause lives in the private refusal's
                // message, not its generic code. Keep it even without a retry time.
                refusal.message = message;
            }
            let refusal = account_selection::limit_window::attach(refusal, window);
            self.with_pin_cause(answer, refusal, || {
                self.pin_cause(
                    reason,
                    provider,
                    pin_id,
                    account_recovery.as_ref(),
                    reserve_limited.then_some(&snapshot),
                    code == "quota_exhausted",
                    pause_until,
                )
            })
        };
        let catalog = self.reasoning_catalog();
        let (snapshot, available, keep_free_exempt) = overlay();
        let mut selected = work_model_pin::select_resolved(
            pin,
            requested,
            known_provider,
            source,
            self.pass().pin_input(available, snapshot, Vec::new()),
            self.routing_config,
            self.slots,
            catalog.as_deref(),
            self.sources.catalog_targets,
            self.rejections,
            self.pin_is_classifier(),
            self.request.requirements.tools == Some(ToolsRequirement::Required),
        )
        .map_err(|refusal| {
            let provider = choose::checked_pin_provider(capacity.provider(), &refusal.code);
            refused(&refusal.code, refusal.cause, refusal.message, provider)
        })?;
        self.check_eligible_pin(pin, &selected, variant, rows.first().copied())?;
        // Hard pin admission remains shared with legacy selection. Reprice only
        // the admitted route, retaining its real demand's profile bucket.
        let mut fact = source
            .expect("pin admission selected a catalog fact")
            .clone();
        fact.variant = selected.route_id.variant().map(str::to_owned);
        let (snapshot, available, _) = overlay();
        let mut input = self.pass().pin_input(available, snapshot, vec![fact]);
        input.requirements = ModelRequirements { iq: 0.0, eq: 0.0 };
        input
            .required_capabilities
            .get_or_insert_with(Default::default)
            .min_context = Some(0.0);
        #[cfg(test)]
        crate::routing_v1::pin_search_trace::count(
            crate::routing_v1::pin_search_trace::Event::PinPricing,
        );
        let mut priced = self
            .score_input_evaluated(input, &[], variant, attempt, None, None)
            .map_err(|error| {
                if error.reason == RouteFailureReason::ConcurrencyFull {
                    let refusal = no_route_refusal(&error, self.now);
                    let deadline = refusal.wait_until_ms();
                    self.with_pin_cause(answer, refusal, || {
                        facts::timed(&facts::CONCURRENT_LIMIT, None, deadline, self.now as u64)
                    })
                } else {
                    refused(
                        error.reason.as_str(),
                        error
                            .rejected
                            .first()
                            .map(|rejected| rejected.reason.clone()),
                        error.refusal_message(),
                        Some(selected.model.provider_id.as_str()),
                    )
                }
            })?;
        priced.score.adequacy = selected.score.adequacy;
        priced.score.raw_adequacy = selected.score.raw_adequacy;
        priced.score.metrics = selected.score.metrics;
        selected.score = priced.score;
        selected.priced_with_basket = priced.priced_with_basket;
        selected.explanation.extend(priced.explanation);
        if self.request.cost.is_some() {
            if let Some(refusal) = self.restricted_pin_account_refusal(pin, pin_id, "admitted") {
                return Err(refusal.into());
            }
        }
        let mut account_held = false;
        if let Err(refusal) = self.account_check(&selected) {
            if refusal.code.as_str() != "account_hold" {
                let block = self.classes.and_then(|classes| {
                    classes.blocked_account(
                        &selected.model.provider_id,
                        &selected.model.model_id,
                        self.priced_per_token,
                    )
                });
                return Err(PinRefusal {
                    refusal: self.pin_account_refusal(
                        pin,
                        refusal,
                        block.as_ref(),
                        &selected.model.provider_id,
                        answer,
                    ),
                    priced: Some((
                        selected.route_id,
                        selected.score.objective.subscription_covered,
                    )),
                });
            }
            account_held = true;
        }
        if keep_free_exempt {
            selected
                .explanation
                .push(PINNED_KEEP_FREE_EXPLANATION.into());
        }
        Ok(PinChoice {
            selected,
            account_held,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn pin_account_recovery(
        &self,
        pin_id: striatum_core::RouteId<&str>,
        variant: Option<&str>,
        rows: &[&ModelFact],
        available: &RouteSet,
        snapshot: &ModelRouteStateSnapshot,
        recovery_view: Option<&account_selection::recovery_view::RecoveryView>,
        overlay: impl FnOnce() -> ModelRouteStateSnapshot,
    ) -> Option<AccountBlock> {
        if !self.providers.permits(pin_id.capacity().provider())
            || (!available.contains(pin_id) && !self.runtime_unavailable.contains(pin_id))
        {
            return None;
        }
        let mut fact = rows
            .iter()
            .copied()
            .find(|fact| fact.route_id() == pin_id)
            .or_else(|| rows.first().copied())?
            .clone();
        if let Some(variant) = variant {
            fact.variant = Some(variant.into());
        }
        let target_is_head = self.sources.operator_config.is_head_agent(self.consumer);
        let keep_free = [
            snapshot.route_state(pin_id),
            snapshot.capacity_state(*pin_id.capacity()),
        ]
        .into_iter()
        .flatten()
        .find_map(|state| state.subscription_pool.as_ref())
        .filter(|pool| !pool.available(pool.keep_free_percent, target_is_head))
        .map_or(0.0, |pool| {
            if target_is_head {
                0.0
            } else {
                pool.keep_free_percent
            }
        });
        let captured = self.account_blocks.get(&pin_id as &dyn RouteLookup);
        let account_recovery = if let Some(block) = captured.filter(|block| block.due_probe) {
            Some(block.clone())
        } else if let Some(view) = recovery_view {
            view.account_recovery(
                &fact.provider_id,
                &fact.model_id,
                self.priced_per_token,
                keep_free,
            )
        } else {
            self.classes.and_then(|classes| {
                classes.account_recovery_with_keep_free(
                    &fact.provider_id,
                    &fact.model_id,
                    self.priced_per_token,
                    keep_free,
                )
            })
        };
        let mut block = account_recovery.clone().or_else(|| captured.cloned())?;
        let Some(reset) = block.retry_at_ms() else {
            // A due probe still explains why an account cannot serve, but it
            // supplies no time at which this request can safely retry.
            return recovery_view.is_some().then_some(block);
        };
        let mut input = self
            .pass()
            .pin_input(available.clone(), overlay(), vec![fact]);
        if account_recovery.is_some() {
            let snapshot = input.runtime_snapshot.as_mut()?;
            for state in snapshot
                .route_and_capacity_states_mut(pin_id)
                .into_iter()
                .flatten()
            {
                // A dated account recovery can lift a billing refusal for the
                // recovery probe. Its stored class still controls the public reason.
                if state.credential_refusal.as_ref().is_some_and(|mark| {
                    mark.reason == "credential_billing_exhausted"
                        || (block.credential_code.is_some()
                            && block.lifetime == striatum_core::blocks::LifetimeClass::NonQuota
                            && mark.reason == "credential_unentitled")
                }) {
                    state.credential_refusal = None;
                }
            }
        }
        input.available_models.insert_row(pin_id);
        // A pin bypasses quality ranking, but its recovery must still pass hard
        // admission. Narrowing to the pinned fact prevents an unrelated route's
        // earlier reset from becoming a promise that this pin can be served.
        input.requirements = ModelRequirements { iq: 0.0, eq: 0.0 };
        input
            .required_capabilities
            .get_or_insert_with(Default::default)
            .min_context
            .get_or_insert(0.0);
        let account_resets = HashMap::from([(pin_id.to_owned_id(), reset as f64)]);
        let (reset, _) = striatum_core::model_router::earliest_admissible_recovery(
            &input,
            &self.attempt_config(true, None),
            &[],
            self.rejections,
            &account_resets,
            self.pin_is_classifier(),
        );
        block.reset_at_ms = reset.map(|reset| reset as i64);
        block.reset_at_ms.map(|_| block)
    }
}

/// Keep typed state and exact-spelling restrictions separate, as in the shared
/// snapshot. A synthesized effort may have state even without its own fact.
pub(super) fn pin_inputs<'a>(
    snapshot: &ModelRouteStateSnapshot,
    available: &RouteSet,
    pin: RouteId<&'a str>,
    routes: impl Iterator<Item = RouteId<&'a str>>,
) -> (ModelRouteStateSnapshot, RouteSet) {
    let capacity = *pin.capacity();
    let mut local = ModelRouteStateSnapshot {
        now: snapshot.now,
        ..Default::default()
    };
    let mut reachable = RouteSet::default();
    if let Some(state) = snapshot.capacity_state(capacity) {
        local
            .by_capacity
            .insert(capacity.to_owned_id(), state.clone());
    }
    if available.contains_capacity(capacity) {
        reachable.insert_capacity(capacity);
    }
    for route in routes
        .chain(std::iter::once(pin))
        .chain(std::iter::once(RouteId::with_capacity(capacity, None)))
    {
        if let Some(state) = snapshot.by_route.get(&route as &dyn RouteLookup) {
            local.by_route.insert(route.to_owned_id(), state.clone());
        }
        if !snapshot.unresolved_routes.is_empty() {
            let key = route.legacy_route_key();
            if let Some(state) = snapshot.unresolved_routes.get(&key) {
                local.unresolved_routes.insert(key, state.clone());
            }
        }
        if snapshot.keyless_routes.contains(&route as &dyn RouteLookup) {
            local.keyless_routes.insert(route.to_owned_id());
        }
        if snapshot
            .keyless_mixed_routes
            .contains(&route as &dyn RouteLookup)
        {
            local.keyless_mixed_routes.insert(route.to_owned_id());
        }
        if available.contains_exact(route) {
            reachable.insert_exact(route);
        }
    }
    (local, reachable)
}
