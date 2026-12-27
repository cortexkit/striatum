//! The ordered choice of one route: pins, the continuing model, an operator's
//! ladder, then the automatic order, and what a failed choice is refused with.
//!
//! Live selections, `route.what_if` and the task preview all decide here, so a
//! preview cannot rank or refuse by rules of its own.

use super::*;

const MARKS_LIFTED_EXPLANATION: &str =
    "the catalog keeps this model from this kind of work, but no other model could do it";

struct Choice {
    ordered: Result<
        (SelectedModelRoute, select_policy::OrderBasis),
        select_policy::OrderFailure<Refusal, NoRouteError>,
    >,
    request_pin: Option<String>,
    pin_reason: Option<String>,
    pin_outcome: Option<PinOutcome>,
    ladder_variant: Option<String>,
    preferred: bool,
    respects_keep_free: bool,
}

/// The route a selection settled on, before its effort and runner are resolved.
pub(super) struct Decided {
    pub selected: SelectedModelRoute,
    pub basis: Basis,
    pub explicit_variant: Option<String>,
    pub request_pin: Option<String>,
    pub pin_reason: Option<String>,
    pub pin_outcome: Option<PinOutcome>,
    /// The share kept for a person's own chats held for this choice, however
    /// large it was at the time.
    pub respects_keep_free: bool,
}

/// Why no route was chosen. The scorer's failures stay unformatted, because
/// writing one out names every rejected route and a preview of many demands
/// reads only the code and reason.
pub(super) enum Undecided {
    Refused(Refusal),
    Score(ScoreRefusal, NoRouteError),
    /// Only limits that a saved reset could take away stand in the way of a
    /// live selection. It says what happens instead of a refusal.
    Instead(saved_reset::Instead),
}

pub(super) enum ScoreRefusal {
    HarnessUnavailable,
    LoginConditions(account_selection::class_context::LoginConditions),
    AccountsBlocked,
    NoRoute,
}

impl Undecided {
    /// The code and `detail.reason` that [`Selection::refusal`] answers with.
    pub(super) fn code_and_reason(&self) -> (String, Option<String>) {
        let no_route = |reason: NoRouteReason| {
            (
                RefusalCode::NoRoute.as_str().to_owned(),
                Some(reason.as_str().to_owned()),
            )
        };
        match self {
            Self::Refused(refusal) => refusal_code_and_reason(refusal),
            Self::Score(ScoreRefusal::HarnessUnavailable, _) => {
                no_route(NoRouteReason::HarnessUnavailable)
            }
            Self::Score(ScoreRefusal::LoginConditions(_), _) => {
                (RefusalCode::AuthRequired.as_str().to_owned(), None)
            }
            Self::Score(ScoreRefusal::AccountsBlocked, _) => no_route(accounts_blocked()),
            Self::Score(ScoreRefusal::NoRoute, error) => no_route(no_route_reason(error)),
            Self::Instead(_) => no_route(NoRouteReason::ConcurrencyFull),
        }
    }
}

pub(super) fn refusal_code_and_reason(refusal: &Refusal) -> (String, Option<String>) {
    (
        refusal.code.as_str().to_owned(),
        refusal
            .detail
            .get("reason")
            .and_then(Value::as_str)
            .map(str::to_owned),
    )
}

fn accounts_blocked() -> NoRouteReason {
    NoRouteReason::parse("accounts_blocked")
}

/// One entry of a consumer's ladder, resolved against the catalog.
pub(super) struct LadderStep<'a> {
    pub entry: &'a select_policy::LadderEntry,
    pub target: &'a select_policy::RouteTarget,
    /// The entry's routes that a runner can reach and an account can serve.
    pub routes: RouteSet,
}

impl Selection<'_> {
    pub(super) fn laddered(&self) -> bool {
        self.consumer_policy.mode == Some(crate::config_policy::ConsumerMode::Ladder)
    }

    pub(super) fn ladder_step<'a>(
        &self,
        entry: &'a select_policy::LadderEntry,
    ) -> Option<LadderStep<'a>> {
        let target = entry.prepass()?;
        Some(LadderStep {
            routes: select_policy::routes_matching(self.available, self.facts, target),
            entry,
            target,
        })
    }

    /// Request (or consumer settings) pin, then project pin, then the continuing
    /// model, then the mode.
    /// A pin does not fall through unless the request asks for it with
    /// `pin_fallback: "route"`: then a pin that cannot be served is dropped
    /// before the order runs, and the order runs as for an unpinned request,
    /// starting with the pin in the consumer's settings.
    /// The continuing model falls through once it is no longer allowed. Older
    /// request bodies that name a `targetAgent` never reach this path.
    fn choose(&self) -> Result<Choice, Refusal> {
        let request = self.request;
        let consumer_policy = self.consumer_policy;
        let facts = self.facts;
        let (usable, available) = (self.usable, self.available);
        let (project_pin, continuing) = (self.project_pin, self.continuing.as_ref());
        let classifier = self.classifier_order.is_some();
        let mut request_pin_exempt = self.consumer_pinned
            || (request.pin.is_none() && request.pin_slot.is_some())
            || request.pin_origin == Some(PinOrigin::User)
            || request_pin_is_keep_free_exempt(
                request.pin.as_deref().and_then(|pin| self.pin_parts(pin)),
                consumer_policy,
                facts,
                self.ladder,
            );
        let mut request_pin = request
            .pin
            .clone()
            .or_else(|| self.slot_pin.map(str::to_owned));
        let mut pin_reason = None;
        if request.pin_slot.is_some() && request_pin.is_none() {
            if request.pin_fallback == Some(PinFallback::Route) {
                pin_reason = Some("unknown_slot".into());
            } else {
                return Err(Refusal::pin_unavailable(
                    request.pin_slot.as_deref().unwrap(),
                    PinUnavailableReason::parse("unknown_slot"),
                    None,
                ));
            }
        }
        if request.pin_fallback == Some(PinFallback::Route) {
            if let Some(Err(refusal)) = request_pin
                .as_deref()
                .map(|pin| self.pin(pin, available, request_pin_exempt))
            {
                // Explicit fallback authorizes another route, including when
                // the pin's eligible accounts have no concurrency capacity.
                pin_reason = Some(refused_pin_reason(&refusal));
                request_pin = None;
            }
            if let (None, Some(pin)) = (&request_pin, self.fallback_pin) {
                request_pin = Some(pin.to_owned());
                request_pin_exempt = true;
            }
        }
        let mut ladder_variant = None;
        let ladder_choice = if request_pin.is_none()
            && !classifier
            && project_pin.is_none()
            && continuing.is_none()
            && consumer_policy.mode == Some(crate::config_policy::ConsumerMode::Ladder)
        {
            let mut result = None;
            let mut fallback_hold = None;
            let mut ledger_rejected = Vec::new();
            for entry in self.ladder.iter().flatten() {
                let Some(step) = self.ladder_step(entry) else {
                    continue;
                };
                let variant = entry.variant();
                let scored =
                    self.score_ladder(&step.routes, consumer_policy, variant, Some(step.target));
                if let Err(error) = &scored {
                    ledger_rejected.extend(
                        error
                            .rejected
                            .iter()
                            .filter(|r| {
                                r.reason == "concurrency_full"
                                    && entry.owns_refusal(step.target, r.route_id.as_view())
                            })
                            .cloned(),
                    );
                }
                if let Ok(mut selected) = scored {
                    selected.rejected.extend(ledger_rejected.clone());
                    self.check_ladder_variant(&selected, variant)?;
                    match self.account_check(&selected) {
                        Ok(()) => {
                            ladder_variant = variant.map(str::to_owned);
                            result = Some(Ok((selected, select_policy::OrderBasis::Mode)));
                            break;
                        }
                        Err(refusal) if refusal.code.as_str() == "account_hold" => {
                            if self.hold_ok {
                                ladder_variant = variant.map(str::to_owned);
                                result = Some(Ok((selected, select_policy::OrderBasis::Mode)));
                                break;
                            }
                            if fallback_hold.as_ref().is_none_or(
                                |(_, previous, _): &(
                                    SelectedModelRoute,
                                    Refusal,
                                    Option<String>,
                                )| {
                                    previous.detail.get("reset_at_ms").and_then(Value::as_i64)
                                        > refusal.detail.get("reset_at_ms").and_then(Value::as_i64)
                                },
                            ) {
                                fallback_hold =
                                    Some((selected, refusal, variant.map(str::to_owned)));
                            }
                        }
                        Err(_) => {}
                    }
                }
            }
            result.or_else(|| {
                fallback_hold.map(|(selected, _, variant)| {
                    ladder_variant = variant;
                    Ok((selected, select_policy::OrderBasis::Mode))
                })
            })
        } else {
            None
        };
        let mut ordered = ladder_choice.unwrap_or_else(|| {
            select_policy::select_ordered(
                request_pin.as_deref(),
                project_pin,
                continuing.map(|model| select_policy::routes_matching(usable, facts, model)),
                |pin| self.pin(pin, available, request_pin.is_none() || request_pin_exempt),
                |only| self.score(only),
                || {
                    if classifier {
                        return self.score(usable);
                    }
                    select_policy::select_in_order(
                        usable,
                        consumer_policy,
                        facts,
                        self.ladder,
                        |only, variant, key| {
                            let result = self.score_ladder(only, consumer_policy, variant, key);
                            if result.is_ok() {
                                ladder_variant = variant.map(str::to_owned);
                            }
                            result
                        },
                    )
                },
            )
        });
        // The contract reserves pin_outcome for a pin carried by the request,
        // not a settings pin promoted internally for admission.
        let pin_outcome = (!self.consumer_pinned)
            .then(|| request.pin.as_ref().or(request.pin_slot.as_ref()))
            .flatten()
            .map(|_| {
                if pin_reason.is_some() {
                    PinOutcome::FellBack
                } else {
                    PinOutcome::Pinned
                }
            });
        // `prefer` ranks within the automatic order only: a pin, the continuing
        // model and an operator ladder each decide before it. A listed route is
        // answered only when it alone would be an adequate answer to this same
        // request, so the preference never admits a route the request would not
        // otherwise get.
        let mut preferred = false;
        let laddered =
            classifier || consumer_policy.mode == Some(crate::config_policy::ConsumerMode::Ladder);
        if let (Ok((normal, select_policy::OrderBasis::Mode)), Some(prefer), false) =
            (&ordered, &request.prefer, laddered)
        {
            if let Some(listed) = self.preferred(usable, prefer, normal) {
                ordered = Ok((listed, select_policy::OrderBasis::Mode));
                preferred = true;
            }
        }
        // The same cases for which the scorer lifts the margin of the route.
        let keep_free_exempt = match &ordered {
            Ok((_, select_policy::OrderBasis::RequestPin)) => request_pin_exempt,
            Ok((_, select_policy::OrderBasis::ProjectPin)) => true,
            Ok((_, select_policy::OrderBasis::Mode)) => {
                !classifier && consumer_policy.operator_ladder()
            }
            Ok((_, select_policy::OrderBasis::Continuing)) | Err(_) => false,
        };
        let respects_keep_free = !(keep_free_exempt
            || self.priced_per_token
            || self.sources.operator_config.is_head_agent(self.consumer));
        Ok(Choice {
            ordered,
            request_pin,
            pin_reason,
            pin_outcome,
            ladder_variant,
            preferred,
            respects_keep_free,
        })
    }

    /// [`Self::choose`] with the accounts that have room for another request,
    /// then with the full ones where the settings or the caller allow that.
    fn choose_with_room(&self, provenance: Option<&DecisionProvenance>) -> Result<Choice, Refusal> {
        let operator_config = self.sources.operator_config;
        self.use_concurrency
            .set(!self.concurrency.full_routes.is_empty());
        let mut choice = self.choose()?;
        let concurrency_failure = match &choice.ordered {
            Err(select_policy::OrderFailure::Score(error)) => {
                error.reason == RouteFailureReason::ConcurrencyFull
            }
            Err(select_policy::OrderFailure::Pin(error)) => {
                error.detail.get("reason").and_then(Value::as_str) == Some("concurrency_full")
            }
            _ => false,
        };
        if (concurrency_failure && crate::select_concurrency::head(operator_config, self.consumer))
            || (!self
                .sources
                .live_config
                .concurrency_caps()
                .enforcement_enabled
                && self.use_concurrency.get())
        {
            if concurrency_failure
                && provenance.is_some()
                && !crate::select_concurrency::head(operator_config, self.consumer)
            {
                if let Err(select_policy::OrderFailure::Score(error)) = &choice.ordered {
                    crate::select_concurrency::record(
                        "routing/v1",
                        self.consumer,
                        operator_config,
                        error,
                    );
                } else {
                    let routes = match &choice.ordered {
                        Err(select_policy::OrderFailure::Pin(refusal)) => {
                            concurrency_rejected_routes(
                                refusal,
                                choice
                                    .request_pin
                                    .as_deref()
                                    .or(self.project_pin)
                                    .and_then(|pin| self.pin_parts(pin)),
                                self.facts,
                            )
                        }
                        _ => Vec::new(),
                    };
                    crate::select_concurrency::record(
                        "routing/v1",
                        self.consumer,
                        operator_config,
                        &self.concurrency.refusal(&routes),
                    );
                }
            }
            self.use_concurrency.set(false);
            choice = self.choose()?;
        }
        Ok(choice)
    }

    /// Choose a route for this selection's demand. `provenance` is present for a
    /// live selection, whose refusals are recorded, and absent for a preview.
    pub(super) fn decide(
        &self,
        provenance: Option<&DecisionProvenance>,
    ) -> Result<Decided, Undecided> {
        let operator_config = self.sources.operator_config;
        self.marks_lifted.set(MarksLifted::None);
        self.without_paid.set(false);
        let mut choice = self
            .choose_with_room(provenance)
            .map_err(Undecided::Refused)?;
        if matches!(&choice.ordered, Err(select_policy::OrderFailure::Score(error)) if self.lifts_marks(error))
        {
            self.lift_marks(MarksLifted::All);
            choice = self
                .choose_with_room(provenance)
                .map_err(Undecided::Refused)?;
        }
        if self.picks_paid(&choice) || self.waits_for_paid(&choice) {
            if let Some(of_plans) = self
                .choose_without_paid(provenance)
                .map_err(Undecided::Refused)?
            {
                choice = of_plans;
            }
        }
        if self.marks_lifted.get() != MarksLifted::None {
            if let Ok((selected, _)) = &mut choice.ordered {
                selected.explanation.push(MARKS_LIFTED_EXPLANATION.into());
            }
        }
        if let Err(failure) = &choice.ordered {
            // Before anything records the refusal: this one may not be answered.
            if let Some(instead) = self.instead_of_refusing(failure) {
                return Err(Undecided::Instead(instead));
            }
        }
        let Choice {
            ordered,
            request_pin,
            pin_reason,
            pin_outcome,
            ladder_variant,
            preferred,
            respects_keep_free,
        } = choice;
        let (selected, basis, explicit_variant) = match ordered {
            Ok((selected, order)) => {
                let explicit = match order {
                    select_policy::OrderBasis::RequestPin => request_pin
                        .as_deref()
                        .and_then(|pin| self.pin_parts(pin))
                        .and_then(|pin| pin.variant().map(str::to_owned)),
                    select_policy::OrderBasis::ProjectPin => self
                        .project_pin
                        .and_then(|pin| work_model_pin::parse_pin(pin, self.facts))
                        .and_then(|pin| pin.variant),
                    select_policy::OrderBasis::Mode => ladder_variant,
                    select_policy::OrderBasis::Continuing => None,
                };
                let basis = match order {
                    // After a fallback, the only pin left in the request's
                    // place is the one in the consumer's settings.
                    select_policy::OrderBasis::RequestPin
                        if self.consumer_pinned || pin_reason.is_some() =>
                    {
                        Basis::ConsumerPin
                    }
                    select_policy::OrderBasis::RequestPin => Basis::RequestPin,
                    select_policy::OrderBasis::ProjectPin => Basis::ProjectPin,
                    select_policy::OrderBasis::Continuing => Basis::Affinity,
                    select_policy::OrderBasis::Mode if preferred => Basis::Preferred,
                    select_policy::OrderBasis::Mode => Basis::Automatic,
                };
                (selected, basis, explicit)
            }
            Err(select_policy::OrderFailure::Pin(refusal)) => {
                if refusal.detail.get("reason").and_then(Value::as_str) == Some("concurrency_full")
                {
                    if let Some(provenance) = provenance {
                        let routes = concurrency_rejected_routes(
                            &refusal,
                            request_pin
                                .as_deref()
                                .or(self.project_pin)
                                .and_then(|pin| self.pin_parts(pin)),
                            self.facts,
                        );
                        let error = self.concurrency.refusal(&routes);
                        let request = self.request;
                        if (request.pin.is_none() && request.pin_slot.is_none())
                            || request.pin_fallback == Some(PinFallback::Route)
                        {
                            self.record_refusal(&error, provenance);
                        }
                        crate::select_concurrency::record(
                            "routing/v1",
                            self.consumer,
                            operator_config,
                            &error,
                        );
                    }
                }
                return Err(Undecided::Refused(refusal));
            }
            Err(select_policy::OrderFailure::Score(mut no_route)) => {
                if self.requested_harness_emptied_routes() {
                    return Err(Undecided::Score(ScoreRefusal::HarnessUnavailable, no_route));
                }
                price_answer::record_rejections(&mut no_route.rejected, self.unpriceable);
                if let Some(provenance) = provenance {
                    self.record_refusal(&no_route, provenance);
                    crate::select_concurrency::record(
                        "routing/v1",
                        self.consumer,
                        operator_config,
                        &no_route,
                    );
                }
                return Err(Undecided::Score(self.refusal_cause(&no_route), no_route));
            }
        };
        Ok(Decided {
            selected,
            basis,
            explicit_variant,
            request_pin,
            pin_reason,
            pin_outcome,
            respects_keep_free,
        })
    }

    fn lift_marks(&self, marks: MarksLifted) {
        self.marks_lifted.set(marks);
        self.effort_diagnostics
            .lock()
            .unwrap()
            .rejected
            .retain(|_, reason| !reason.can_be_lifted());
    }

    /// Whether routing itself picked a pay-per-use route, although plans come
    /// first and a plan has models that this request may use.
    fn picks_paid(&self, choice: &Choice) -> bool {
        let Ok((selected, select_policy::OrderBasis::Mode)) = &choice.ordered else {
            return false;
        };
        self.plans_come_first()
            && !choice.preferred
            && !selected.score.objective.subscription_covered
            && !self.keyless_routes.contains(&selected.route_id)
            && !self.facts.iter().any(|fact| {
                fact.states_free_rates() && fact.route_id() == selected.route_id.as_view()
            })
            && self.has_plan_route()
    }

    /// Whether the request would wait for a paused model, which can be one of a
    /// pay-per-use key, while a plan may have a marked model that is free now.
    fn waits_for_paid(&self, choice: &Choice) -> bool {
        matches!(&choice.ordered, Err(select_policy::OrderFailure::Score(error))
            if error.reason != RouteFailureReason::ConcurrencyFull)
            && self.marks_lifted.get() == MarksLifted::None
            && self.plans_come_first()
            && self.has_plan_route()
            && !self.requested_harness_emptied_routes()
            && self.model_returns_soon()
    }

    /// What the plans alone answer to a request that a pay-per-use key would
    /// take now or in a moment: a model that the catalog keeps from this kind of
    /// work, or a refusal while one of their models is about to return. `None`
    /// leaves the request to the key.
    fn choose_without_paid(
        &self,
        provenance: Option<&DecisionProvenance>,
    ) -> Result<Option<Choice>, Refusal> {
        let marks = self.marks_lifted.get();
        let excluded = self.effort_diagnostics.lock().unwrap().rejected.clone();
        self.without_paid.set(true);
        let mut wait = self.model_returns_soon();
        if !wait && marks == MarksLifted::None && self.has_marked_model() {
            self.lift_marks(MarksLifted::OfPlans);
            // A plan whose accounts are all busy counts as unable to take the
            // job, as in the scorer's `hold_back_paid`. So a full account must
            // not be tried after all, and a queue is no answer.
            let choice = self.choose()?;
            if let Ok((selected, _)) = &choice.ordered {
                let queues = selected
                    .slot_saturation
                    .as_ref()
                    .is_some_and(|saturation| saturation.queued_on.is_some());
                if selected.score.objective.subscription_covered && !queues {
                    return Ok(Some(choice));
                }
            }
            wait = self.model_returns_soon();
        }
        if wait {
            return self.choose_with_room(provenance).map(Some);
        }
        self.without_paid.set(false);
        self.marks_lifted.set(marks);
        self.effort_diagnostics.lock().unwrap().rejected = excluded;
        Ok(None)
    }

    fn refusal_cause(&self, no_route: &NoRouteError) -> ScoreRefusal {
        if let Some(conditions) = self.login_conditions(no_route) {
            return ScoreRefusal::LoginConditions(conditions);
        }
        if self.account_block_refused(no_route) {
            return ScoreRefusal::AccountsBlocked;
        }
        ScoreRefusal::NoRoute
    }

    /// The conditions to resolve, when every route waits for one on its login.
    fn login_conditions(
        &self,
        no_route: &NoRouteError,
    ) -> Option<account_selection::class_context::LoginConditions> {
        let find = || {
            let classes = self.classes.filter(|_| !self.available.is_empty())?;
            let mut conditions = account_selection::class_context::LoginConditions::default();
            let all_marked = self.available.exact().all(|route| {
                no_route
                    .rejected
                    .iter()
                    .any(|row| row.route_id == *route && row.reason == "login_condition")
                    && self
                        .facts
                        .iter()
                        .find(|fact| fact.route_id() == route.as_view())
                        .and_then(|fact| {
                            classes.login_condition_detail(
                                &fact.provider_id,
                                &fact.model_id,
                                self.priced_per_token,
                            )
                        })
                        .is_some_and(|detail| {
                            conditions.extend(detail);
                            true
                        })
            });
            all_marked.then_some(conditions)
        };
        // Login conditions reject routes before any demand is applied, so one
        // answer holds for every demand of a preview.
        match self.prepared() {
            Some(preview) => preview.login_conditions(find),
            None => find(),
        }
    }

    /// Account preflight is separate from model scoring. Only name an account
    /// block when an otherwise adequate, policy-allowed model would have been
    /// selected without that block. One such route is enough, and each check
    /// scores the catalog again, so stop at the first: checking every walled
    /// route cost seconds per refusal.
    fn account_block_refused(&self, no_route: &NoRouteError) -> bool {
        // The route whose recovery the refusal names, when what blocks it is not
        // quota, is named without checking that it would be selected.
        let named_non_quota = !matches!(
            no_route.reason,
            RouteFailureReason::NoAdequateRoute | RouteFailureReason::AllRoutesInadequate
        ) && no_route.earliest_reset_route.as_ref().is_some_and(|key| {
            self.account_blocks.get(key).is_some_and(|block| {
                block.lifetime == striatum_core::blocks::LifetimeClass::NonQuota
            }) && self.ladder_names(key.as_view())
        });
        if named_non_quota {
            #[cfg(test)]
            self.count_account_block_check();
            return true;
        }
        if let Some(preview) = self.prepared().filter(|_| !self.laddered()) {
            return preview.any_blocked_serves(self);
        }
        self.account_blocks.keys().any(|key| {
            #[cfg(test)]
            self.count_account_block_check();
            self.ladder_names(key.as_view()) && self.available.contains_exact(key.as_view()) && {
                let only = std::iter::once(key.as_view()).collect();
                let consumer_policy = self.consumer_policy;
                let matching = || {
                    self.ladder
                        .iter()
                        .flatten()
                        .filter(|entry| entry.permits_recovery(key.as_view()))
                };
                let entry = matching()
                    .find(|entry| entry.variant().is_some())
                    .or_else(|| matching().next());
                let base = select_policy::RouteTarget::Automatic(key.clone());
                self.score_ladder(
                    &only,
                    consumer_policy,
                    entry.and_then(select_policy::LadderEntry::variant),
                    Some(entry.map_or(&base, |entry| &entry.target)),
                )
                .is_ok()
            }
        })
    }

    /// Whether a ladder consumer lists this route. Every other consumer may use
    /// any route.
    pub(super) fn ladder_names(&self, route: RouteId<&str>) -> bool {
        !self.laddered()
            || self
                .ladder
                .iter()
                .flatten()
                .any(|entry| entry.permits_recovery(route))
    }

    #[cfg(test)]
    fn count_account_block_check(&self) {
        *ACCOUNT_BLOCK_CHECKS
            .lock()
            .unwrap()
            .entry(self.sources.operator_config_path.to_path_buf())
            .or_default() += 1;
    }

    /// Write out the refusal of a failed [`Selection::decide`].
    pub(super) fn refusal(&self, failure: Undecided) -> Refusal {
        let (cause, no_route) = match failure {
            Undecided::Refused(refusal) => return refusal,
            Undecided::Instead(instead) => return instead.refusal(),
            Undecided::Score(cause, no_route) => (cause, no_route),
        };
        let refusal = match cause {
            ScoreRefusal::LoginConditions(conditions) => return Refusal::with(
                RefusalCode::AuthRequired,
                "The vault lists provider conditions that require action on the available logins.",
                &conditions.detail(),
            ),
            ScoreRefusal::HarnessUnavailable => self.runner_diagnostics.attach(
                Refusal::no_route(NoRouteReason::HarnessUnavailable, None),
                self.request,
                self.registry,
                "harness_routes",
            ),
            ScoreRefusal::AccountsBlocked => {
                let reset = no_route.earliest_reset.map(|reset| reset as u64);
                let quota = no_route
                    .earliest_reset_route
                    .as_ref()
                    .and_then(|key| self.account_blocks.get(key))
                    .is_some_and(|block| {
                        block.lifetime == striatum_core::blocks::LifetimeClass::Quota
                    });
                let mut refusal = Refusal::no_route(
                    accounts_blocked(),
                    if quota {
                        super::super::quota_retry_hint(reset, self.now as u64)
                    } else {
                        reset
                    },
                );
                if no_route.earliest_reset.is_some() {
                    refusal.message =
                        format!("{}: {}", refusal.message, no_route.refusal_message());
                }
                account_selection::limit_window::attach(refusal, self.refused_window(&no_route))
            }
            ScoreRefusal::NoRoute => account_selection::limit_window::attach(
                no_route_refusal(&no_route, self.now),
                self.refused_window(&no_route),
            ),
        };
        let refusal = self.with_withheld_credit(refusal, &no_route);
        self.with_paid_choice(refusal)
    }

    /// Name the setting when it is what closes a route this request could use.
    fn with_withheld_credit(&self, refusal: Refusal, no_route: &NoRouteError) -> Refusal {
        if refusal.wait_until_ms().is_some() {
            return refusal;
        }
        let provider = no_route
            .rejected
            .iter()
            .filter(|row| row.reason == "quota_exhausted")
            .find_map(|row| {
                let fact = self
                    .facts
                    .iter()
                    .find(|fact| fact.route_id() == row.route_id.as_view())?;
                let capacity = *fact.route_id().capacity();
                purchased_credit::is_withheld(self.snapshot, capacity).then(|| {
                    (
                        &fact.provider_id,
                        purchased_credit::is_unread(self.snapshot, capacity),
                    )
                })
            });
        match provider {
            Some((provider, unread)) => purchased_credit::name_setting(refusal, provider, unread),
            None => refusal,
        }
    }

    fn refused_window(&self, no_route: &NoRouteError) -> Option<&'static str> {
        if let Some(key) = &no_route.earliest_reset_route {
            self.account_blocks.get(key).and_then(|block| {
                (block.reset_at_ms.map(|at| at as f64) == no_route.earliest_reset)
                    .then_some(block.limit_window)
                    .flatten()
            })
        } else if no_route.earliest_reset.is_none() {
            account_selection::limit_window::earliest(no_route.rejected.iter().filter_map(|row| {
                let block = self.account_blocks.get(&row.route_id)?;
                block
                    .reset_at_ms
                    .is_none()
                    .then_some((None, block.limit_window))
            }))
        } else {
            None
        }
    }
}
