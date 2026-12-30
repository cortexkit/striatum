//! The ordered choice of one route: pins, the continuing model, an operator's
//! ladder, then the automatic order, and what a failed choice is refused with.
//!
//! Live selections, `route.what_if` and the task preview all decide here, so a
//! preview cannot rank or refuse by rules of its own.

use super::*;
use crate::causes::{local_cause, selection as facts};

const MARKS_LIFTED_EXPLANATION: &str =
    "the catalog keeps this model from this kind of work, but no other suitable model is available now";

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
    /// `prefer` chose a pay-per-use route where the automatic order had chosen
    /// another pay-per-use route, or a free one. The automatic order hadn't
    /// tried the plans' models that the catalog keeps from this kind of work.
    preferred_over_metered: bool,
    preferred_over_free: bool,
    /// The automatic answer, whatever `prefer` made of it, passed over plans
    /// that could do the job but have no room.
    plans_busy: bool,
    /// Made without the accounts' limits on simultaneous requests, after a plan
    /// was found busy with them.
    past_plan_limit: bool,
    respects_keep_free: bool,
}

/// Whether the caller would queue this selection on a full slot of its own.
pub(super) fn queues(selected: &SelectedModelRoute) -> bool {
    selected
        .slot_saturation
        .as_ref()
        .is_some_and(|saturation| saturation.queued_on.is_some())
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
    AccountsBlocked(Option<RouteId>),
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
            Self::Score(ScoreRefusal::AccountsBlocked(_), _) => no_route(accounts_blocked()),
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

pub(super) fn with_live_cause(
    live: bool,
    refusal: Refusal,
    definition: &cortexkit_causes::StaticCauseDefinition,
) -> Refusal {
    if live {
        facts::attach(refusal, local_cause(definition, []))
    } else {
        refusal
    }
}

pub(super) fn verification_cause(
    conditions: &account_selection::class_context::LoginConditions,
    provider: Option<&str>,
) -> Option<cortexkit_causes::Cause> {
    if !conditions.requires_provider_verification() {
        return None;
    }
    facts::for_provider(&facts::PROVIDER_VERIFICATION, provider)
}

pub(super) fn checked_pin_provider<'a>(provider: &'a str, code: &str) -> Option<&'a str> {
    // The catalog checks the provider before reporting other pin refusals.
    // Parsing the pin alone doesn't prove the provider exists.
    (!matches!(code, "invalid_model_pin" | "unknown_model_provider")).then_some(provider)
}

pub(super) fn reserve_cause(
    snapshot: &ModelRouteStateSnapshot,
    route: RouteId<&str>,
    provider: Option<&str>,
) -> Option<cortexkit_causes::Cause> {
    let pool = snapshot
        .capacity_state(*route.capacity())?
        .subscription_pool
        .as_ref()?;
    // The scorer uses the same rejection code for a fully used or unread pool.
    // With no positive live quota to keep free, that code doesn't prove a reserve.
    if pool.keep_free_percent <= 0.0
        || !pool
            .plans
            .iter()
            .flat_map(|plan| &plan.accounts)
            .any(|account| !account.short_walled && account.weekly_used < 100.0)
    {
        return None;
    }
    facts::for_provider(&facts::QUOTA_RESERVED, provider)
}

/// One entry of a consumer's ladder, resolved against the catalog.
pub(super) struct LadderStep<'a> {
    pub entry: &'a select_policy::LadderEntry,
    pub target: &'a select_policy::RouteTarget,
    /// The entry's routes that a runner can reach and an account can serve.
    pub routes: RouteSet,
}

impl Selection<'_> {
    pub(super) fn causes_enabled(&self) -> bool {
        // A panel or preview has its own reply shape and reader contract.
        self.live_reply
    }

    pub(super) fn with_cause(
        &self,
        refusal: Refusal,
        cause: impl FnOnce() -> Option<cortexkit_causes::Cause>,
    ) -> Refusal {
        self.with_pin_cause(true, refusal, cause)
    }

    pub(super) fn with_pin_cause(
        &self,
        answer: bool,
        refusal: Refusal,
        cause: impl FnOnce() -> Option<cortexkit_causes::Cause>,
    ) -> Refusal {
        if answer && self.causes_enabled() {
            facts::attach(refusal, cause())
        } else {
            refusal
        }
    }

    pub(super) fn pin_account_refusal(
        &self,
        pin: &str,
        refusal: Refusal,
        block: Option<&AccountBlock>,
        provider: &str,
        answer: bool,
    ) -> Refusal {
        let mut pin_refusal = Refusal::pin_unavailable(
            pin,
            block
                .map(account_block_pin_reason)
                .unwrap_or(PinUnavailableReason::NotAvailable),
            if let Some(block) = block.filter(|block| block.due_probe) {
                block
                    .reset_at_ms
                    .and_then(|at| u64::try_from(at).ok())
                    .filter(|at| *at > self.now as u64)
            } else {
                refusal.wait_until_ms()
            },
        );
        pin_refusal.message = "No account can serve the pinned route right now. \
             The detail gives the reason and, when known, the time to retry."
            .into();
        let pin_refusal =
            account_selection::limit_window::attach(pin_refusal, refusal.limit_window());
        self.with_pin_cause(answer, pin_refusal, || {
            self.account_block_cause(block?, Some(provider))
        })
    }

    pub(super) fn account_block_cause(
        &self,
        block: &AccountBlock,
        provider: Option<&str>,
    ) -> Option<cortexkit_causes::Cause> {
        // The pin reason `quota_exhausted` covers both credit and quota.
        // A credit recheck is not a promise that the plan resets then.
        if block.limit_window == Some("credit") {
            return facts::for_provider(&crate::causes::accounts::CREDIT_EXHAUSTED, provider);
        }
        if !block.out_of_quota() {
            return None;
        }
        facts::quota_exhausted(provider, block.quota_reset_at_ms, self.now as u64)
    }

    pub(super) fn pin_cause(
        &self,
        reason: PinUnavailableReason,
        provider: Option<&str>,
        key: RouteId<&str>,
        recovery: Option<&AccountBlock>,
        reserve: Option<&ModelRouteStateSnapshot>,
        quota_wall: bool,
        pause_until: Option<u64>,
    ) -> Option<cortexkit_causes::Cause> {
        match reason {
            PinUnavailableReason::UnknownModel | PinUnavailableReason::UnknownProvider => {
                facts::for_provider(&facts::MODEL_MISSING, provider)
            }
            PinUnavailableReason::DeprecatedUpstream => {
                facts::for_provider(&facts::MODEL_RETIRED, provider)
            }
            PinUnavailableReason::InvalidVariant => {
                facts::for_provider(&facts::EFFORT_UNAVAILABLE, provider)
            }
            PinUnavailableReason::QuotaExhausted => {
                if let Some(block) =
                    recovery.or_else(|| self.account_blocks.get(&key as &dyn RouteLookup))
                {
                    self.account_block_cause(block, provider)
                } else if let Some(snapshot) = reserve {
                    reserve_cause(snapshot, key, provider)
                } else if quota_wall {
                    // The local quota restriction can expire at a recheck, not at a provider reset.
                    facts::quota_exhausted(provider, None, self.now as u64)
                } else {
                    None
                }
            }
            PinUnavailableReason::Cooldown | PinUnavailableReason::Backoff
                if recovery.is_none() =>
            {
                facts::timed(&facts::MODEL_PAUSED, provider, pause_until, self.now as u64)
            }
            _ => None,
        }
    }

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
    /// An unrestricted pin does not fall through unless the request asks for it with
    /// `pin_fallback: "route"`: then a pin that cannot be served is dropped
    /// before the order runs, and the order runs as for an unpinned request,
    /// starting with the pin in the consumer's settings.
    /// The continuing model falls through once it is no longer allowed. Older
    /// request bodies that name a `targetAgent` never reach this path.
    fn choose(&self, hold_preferred_paid: bool) -> Result<Choice, Refusal> {
        let request = self.request;
        let consumer_policy = self.consumer_policy;
        let facts = self.facts;
        let (usable, available) = (self.usable, self.available);
        let automatic = self.pins == run::Pins::Automatic;
        let project_pin = self.project_pin.filter(|_| !automatic);
        // A continuing model may be outside the settings order or a later
        // member. With nothing-extra, start at the top of the settings order.
        let continuing = self
            .continuing
            .as_ref()
            .filter(|_| !restricted_cost::keeps_settings_order(request, consumer_policy));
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
            .or_else(|| self.slot_pin.map(str::to_owned))
            .filter(|_| !automatic);
        let mut pin_reason = None;
        if !automatic && request.pin_slot.is_some() && request_pin.is_none() {
            if restricted_cost::pin_falls_back(request) {
                pin_reason = Some("unknown_slot".into());
            } else {
                let refusal = Refusal::pin_unavailable(
                    request.pin_slot.as_deref().unwrap(),
                    PinUnavailableReason::parse("unknown_slot"),
                    None,
                );
                return Err(self.with_cause(refusal, || {
                    local_cause(
                        &facts::MODEL_CHOICE_INVALID,
                        [("field", cortexkit_causes::Value::choice("pin_slot"))],
                    )
                }));
            }
        }
        if self.pins == run::Pins::Normal && restricted_cost::pin_falls_back(request) {
            if let Some(Err(refusal)) = request_pin
                .as_deref()
                .map(|pin| self.pin(pin, available, request_pin_exempt, false))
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
                let Some(mut step) = self.ladder_step(entry) else {
                    continue;
                };
                if request.cost.is_some() {
                    step.routes.retain(|route| usable.contains_exact(route));
                }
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
                |pin| {
                    self.pin(
                        pin,
                        available,
                        request_pin.is_none() || request_pin_exempt,
                        true,
                    )
                },
                |only| self.score_continuing(only),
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
        let mut preferred_over_metered = false;
        let mut preferred_over_free = false;
        let plans_busy = matches!(&ordered,
            Ok((normal, select_policy::OrderBasis::Mode)) if normal.plans_busy);
        let laddered =
            classifier || consumer_policy.mode == Some(crate::config_policy::ConsumerMode::Ladder);
        if let (Ok((normal, select_policy::OrderBasis::Mode)), Some(prefer), false) =
            (&ordered, &request.prefer, laddered)
        {
            if let Some(listed) = self.preferred(usable, prefer, normal, hold_preferred_paid) {
                if self.plans_come_first() && self.is_metered_pick(&listed) {
                    preferred_over_metered = self.is_metered_pick(normal);
                    preferred_over_free =
                        !preferred_over_metered && !normal.score.objective.subscription_covered;
                }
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
            Err(select_policy::OrderFailure::Pin(_)) => request_pin.is_none() || request_pin_exempt,
            Ok((_, select_policy::OrderBasis::Continuing)) | Err(_) => false,
        };
        let respects_keep_free = self.respects_keep_free(keep_free_exempt);
        Ok(Choice {
            ordered,
            request_pin,
            pin_reason,
            pin_outcome,
            ladder_variant,
            preferred,
            preferred_over_metered,
            preferred_over_free,
            plans_busy,
            past_plan_limit: false,
            respects_keep_free,
        })
    }

    /// Score the model that the conversation already runs on. Waiting for a
    /// plan at a higher service tier keeps a new pay-per-use key from the job,
    /// but it doesn't take away the one that the conversation has.
    fn score_continuing(&self, only: &RouteSet) -> Result<SelectedModelRoute, NoRouteError> {
        let without_paid = self.without_paid.get();
        self.without_paid
            .set(without_paid && !self.plan_waits_at_other_tier.get());
        let scored = self.score(only);
        self.without_paid.set(without_paid);
        scored
    }

    /// [`Self::choose`] with the accounts that have room for another request,
    /// then with the full ones where the settings or the caller allow that.
    fn choose_with_room(&self, provenance: Option<&DecisionProvenance>) -> Result<Choice, Refusal> {
        let operator_config = self.sources.operator_config;
        self.use_concurrency
            .set(self.concurrency.has_limits_in_effect());
        let mut choice = self.choose(false)?;
        let concurrency_failure = match &choice.ordered {
            Err(select_policy::OrderFailure::Score(error)) => {
                error.reason == RouteFailureReason::ConcurrencyFull
            }
            Err(select_policy::OrderFailure::Pin(error)) => {
                error.detail.get("reason").and_then(Value::as_str) == Some("concurrency_full")
            }
            _ => false,
        };
        if self.retries_without_caps(concurrency_failure) {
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
                        &self
                            .concurrency
                            .for_attempt(choice.respects_keep_free)
                            .refusal(&routes),
                    );
                }
            }
            let hold_preferred_paid = choice.plans_busy || self.waits_for_plan_capacity(&choice);
            self.use_concurrency.set(false);
            choice = self.choose(hold_preferred_paid)?;
            choice.past_plan_limit = hold_preferred_paid;
        }
        Ok(choice)
    }

    pub(super) fn retries_without_caps(&self, concurrency_failure: bool) -> bool {
        (concurrency_failure
            && crate::select_concurrency::head(self.sources.operator_config, self.consumer))
            || (!self
                .sources
                .live_config
                .concurrency_caps()
                .enforcement_enabled
                && self.use_concurrency.get())
    }

    /// Choose a route for this selection's demand. `provenance` is present for a
    /// live selection, whose refusals are recorded, and absent for a preview.
    pub(super) fn decide(
        &self,
        provenance: Option<&DecisionProvenance>,
        plan_wait_at_other_tier: bool,
    ) -> Result<Decided, Undecided> {
        let operator_config = self.sources.operator_config;
        self.marks_lifted.set(MarksLifted::None);
        self.without_paid.set(plan_wait_at_other_tier);
        self.plan_waits_at_other_tier.set(plan_wait_at_other_tier);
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
        let plans_full = self.waits_for_plan_capacity(&choice);
        let probe_marked_capacity =
            (choice.preferred_over_metered || choice.preferred_over_free) && self.has_plan_route();
        let may_wait = self.picks_paid(&choice) || self.waits_for_paid(&choice);
        if may_wait
            || ((plans_full || probe_marked_capacity || self.weak_plan_full(&choice))
                && self.marks_lifted.get() == MarksLifted::None
                && self.has_marked_model())
        {
            let caps = self.use_concurrency.get();
            if let Some(of_plans) = self
                .choose_without_paid(provenance, plans_full, probe_marked_capacity, may_wait)
                .map_err(Undecided::Refused)?
            {
                if choice.preferred_over_free {
                    // Without `prefer`, the free route would have had the job
                    // and no mark would have been lifted. So it takes the job
                    // rather than making it wait for the busy plan.
                    self.without_paid.set(plan_wait_at_other_tier);
                    self.use_concurrency.set(caps);
                    self.lift_marks(MarksLifted::None);
                    choice = self.choose(true).map_err(Undecided::Refused)?;
                } else {
                    choice = of_plans;
                }
            }
        }
        if self.marks_lifted.get() != MarksLifted::None {
            if let Ok((selected, _)) = &mut choice.ordered {
                // An unmarked free route can win while the marks are lifted.
                if self.mark_lifted_for(selected) {
                    selected.explanation.push(MARKS_LIFTED_EXPLANATION.into());
                }
            }
        }
        let waits_for_plan = self.waits_for_plan_capacity(&choice);
        if let Err(failure) = &choice.ordered {
            // Before anything records the refusal: this one may not be answered.
            // A quota reset won't free an occupied plan slot.
            if let Some(instead) = (!waits_for_plan && !plan_wait_at_other_tier)
                .then(|| self.instead_of_refusing(failure))
                .flatten()
            {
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
            ..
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
                if pin_reason.as_deref() == Some(project::REASON)
                    && project::is_project_refusal(&refusal)
                {
                    let denied_provider = request_pin
                        .as_deref()
                        .or(self.project_pin)
                        .and_then(|pin| self.pin_parts(pin))
                        .map(|route| route.capacity().provider().to_owned())
                        .filter(|provider| !self.providers.permits(provider));
                    return Err(Undecided::Refused(project::denied(
                        None,
                        denied_provider.as_deref(),
                    )));
                }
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
                        let error = self
                            .concurrency
                            .for_attempt(respects_keep_free)
                            .refusal(&routes);
                        let request = self.request;
                        if (request.pin.is_none() && request.pin_slot.is_none())
                            || restricted_cost::pin_falls_back(request)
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
                if self.decision_runner_emptied_routes(&no_route)
                    || self.requested_harness_emptied_routes()
                {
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
                let cause = if waits_for_plan {
                    ScoreRefusal::NoRoute
                } else {
                    self.refusal_cause(&no_route)
                };
                return Err(Undecided::Score(cause, no_route));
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
            && self.is_metered_pick(selected)
            && self.has_plan_route()
    }

    pub(super) fn is_metered_pick(&self, selected: &SelectedModelRoute) -> bool {
        !selected.score.objective.subscription_covered
            && !self.keyless_routes.contains(&selected.route_id)
            && !self.facts.iter().any(|fact| {
                fact.states_free_rates() && fact.route_id() == selected.route_id.as_view()
            })
    }

    fn waits_for_plan_capacity(&self, choice: &Choice) -> bool {
        match &choice.ordered {
            Ok((selected, select_policy::OrderBasis::Mode)) => self.queues_on_plan(selected),
            Err(select_policy::OrderFailure::Score(error)) => self.plan_accounts_full(error),
            _ => false,
        }
    }

    pub(super) fn queues_on_plan(&self, selected: &SelectedModelRoute) -> bool {
        self.plans_come_first()
            && selected.below_floor.is_none()
            && selected.score.objective.subscription_covered
            && queues(selected)
    }

    /// Whether a plan that can do the job well enough only lacks room for it.
    pub(super) fn plan_accounts_full(&self, error: &NoRouteError) -> bool {
        self.plans_come_first()
            && error.reason == RouteFailureReason::ConcurrencyFull
            && error.plans_busy
    }

    /// Whether the full routes include one of a plan, but none that clears the
    /// quality floor. Nothing waits for such a plan, but one of its marked
    /// models may have room and do the job properly.
    fn weak_plan_full(&self, choice: &Choice) -> bool {
        let Err(select_policy::OrderFailure::Score(error)) = &choice.ordered else {
            return false;
        };
        self.plans_come_first()
            && error.reason == RouteFailureReason::ConcurrencyFull
            && !error.plans_busy
            && error.rejected.iter().any(|row| {
                row.reason == "concurrency_full"
                    && self.facts.iter().any(|fact| {
                        fact.route_id() == row.route_id.as_view() && self.plan_covers(fact)
                    })
            })
    }

    /// Whether this route could be chosen only because the marks are lifted.
    fn mark_lifted_for(&self, selected: &SelectedModelRoute) -> bool {
        self.facts
            .iter()
            .find(|fact| fact.route_id() == selected.route_id.as_view())
            .is_some_and(|fact| {
                self.effort(fact, false, None)
                    .is_ok_and(|choice| choice.workload_mark_lifted)
            })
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

    /// Retry without metered routes. Some workload exclusions permit a model
    /// to run as a fallback; hard exclusions still apply.
    /// Keep an existing plan wait unless the retry finds a plan with room.
    /// Keep a preferred metered choice (`only_capacity`) unless the retry finds
    /// a busy plan: `prefer` may pass over a plan with room, not jump its queue.
    /// `may_wait` allows waiting for a plan's model that pauses briefly.
    fn choose_without_paid(
        &self,
        provenance: Option<&DecisionProvenance>,
        plans_full: bool,
        only_capacity: bool,
        may_wait: bool,
    ) -> Result<Option<Choice>, Refusal> {
        let marks = self.marks_lifted.get();
        let without_paid = self.without_paid.get();
        let other_tier = self.plan_waits_at_other_tier.get();
        let use_concurrency = self.use_concurrency.get();
        let excluded = self.effort_diagnostics.lock().unwrap().rejected.clone();
        self.without_paid.set(true);
        self.plan_waits_at_other_tier.set(false);
        let mut wait = may_wait && self.model_returns_soon();
        if !wait && marks == MarksLifted::None && self.has_marked_model() {
            self.lift_marks(MarksLifted::OfPlans);
            let choice = self.choose_with_room(provenance)?;
            if let Ok((selected, _)) = &choice.ordered {
                let has_room = selected.score.objective.subscription_covered && !queues(selected);
                let busy = choice.plans_busy || choice.past_plan_limit;
                if (has_room && !only_capacity) || (busy && !plans_full) {
                    return Ok(Some(choice));
                }
            }
            if !plans_full && self.waits_for_plan_capacity(&choice) {
                return Ok(Some(choice));
            }
            wait = may_wait && self.model_returns_soon();
        }
        if wait {
            return self.choose_with_room(provenance).map(Some);
        }
        self.without_paid.set(without_paid);
        self.plan_waits_at_other_tier.set(other_tier);
        self.use_concurrency.set(use_concurrency);
        self.marks_lifted.set(marks);
        self.effort_diagnostics.lock().unwrap().rejected = excluded;
        Ok(None)
    }

    fn refusal_cause(&self, no_route: &NoRouteError) -> ScoreRefusal {
        if let Some(conditions) = self.login_conditions(no_route) {
            return ScoreRefusal::LoginConditions(conditions);
        }
        let mut witness = None;
        if self.account_block_refused(no_route, &mut witness) {
            return ScoreRefusal::AccountsBlocked(witness);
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
    fn account_block_refused(
        &self,
        no_route: &NoRouteError,
        witness: &mut Option<RouteId>,
    ) -> bool {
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
            witness.clone_from(&no_route.earliest_reset_route);
            return true;
        }
        if let Some(preview) = self.prepared().filter(|_| !self.laddered()) {
            return preview.any_blocked_serves(self);
        }
        // The first eligible block supplies the explanation. Hash order can
        // otherwise tell the person to wait for a later provider, and change
        // the answer on every retry. Keep checking eligibility before naming it.
        let mut blocks: Vec<_> = self.account_blocks.iter().collect();
        blocks.sort_unstable_by_key(|(key, block)| (block.reset_at_ms.unwrap_or(i64::MAX), *key));
        let blocked = blocks.into_iter().map(|(key, _)| key).find(|key| {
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
                let base = select_policy::RouteTarget::Automatic((*key).clone());
                self.score_ladder(
                    &only,
                    consumer_policy,
                    entry.and_then(select_policy::LadderEntry::variant),
                    Some(entry.map_or(&base, |entry| &entry.target)),
                )
                .is_ok()
            }
        });
        *witness = blocked.cloned();
        blocked.is_some()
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
        if let Some(refusal) = self.restricted_score_refusal(&cause, &no_route) {
            return refusal;
        }
        let refusal = match &cause {
            ScoreRefusal::LoginConditions(conditions) => {
                let refusal = Refusal::with(
                RefusalCode::AuthRequired,
                "The vault lists provider conditions that require action on the available logins.",
                &conditions.detail(),
                );
                return self.with_cause(refusal, || {
                    let mut providers = self.available.exact().map(|key| key.capacity().provider());
                    let first = providers.next();
                    let provider = first.filter(|first| providers.all(|other| other == *first));
                    verification_cause(conditions, provider)
                });
            }
            ScoreRefusal::HarnessUnavailable => self.runner_diagnostics.attach(
                Refusal::no_route(NoRouteReason::HarnessUnavailable, None),
                self.request,
                self.registry,
                "harness_routes",
            ),
            ScoreRefusal::AccountsBlocked(_) => {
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
        let (refusal, paid) = self.with_paid_choice(refusal);
        if !self.causes_enabled() {
            return refusal;
        }
        if matches!(&cause, ScoreRefusal::HarnessUnavailable) {
            return facts::attach(refusal, local_cause(&facts::RUNNER_UNAVAILABLE, []));
        }
        let primary = match &cause {
            ScoreRefusal::LoginConditions(_) | ScoreRefusal::HarnessUnavailable => {
                unreachable!("runner and login refusals return above")
            }
            ScoreRefusal::AccountsBlocked(key) => key.as_ref().and_then(|key| {
                let block = self.account_blocks.get(key)?;
                self.account_block_cause(block, Some(key.capacity().provider()))
            }),
            ScoreRefusal::NoRoute if no_route.reason == RouteFailureReason::ConcurrencyFull => {
                facts::timed(
                    &facts::CONCURRENT_LIMIT,
                    None,
                    refusal.wait_until_ms(),
                    self.now as u64,
                )
            }
            ScoreRefusal::NoRoute => None,
        };
        if matches!(&cause, ScoreRefusal::AccountsBlocked(_)) && primary.is_none() {
            return refusal;
        }
        let mut entries: Vec<_> = primary.into_iter().collect();
        let mut reserve_sent = false;
        // The rejected rows retain the scorer's order. Ignore unsuitable rows
        // and don't give multiple choices for the same remedy.
        for row in &no_route.rejected {
            let Some(deadline) = no_route.adequate_blockers.get(&row.route_id) else {
                continue;
            };
            let provider = row.route_id.capacity().provider();
            let entry = match row.reason.as_str() {
                "subscription_reserve" if !reserve_sent => {
                    let entry =
                        reserve_cause(self.snapshot, row.route_id.as_view(), Some(provider));
                    reserve_sent = entry.is_some();
                    entry
                }
                "quota_exhausted" => self
                    .account_blocks
                    .get(&row.route_id)
                    .and_then(|block| self.account_block_cause(block, Some(provider))),
                "cooldown_active" | "backoff_active" => facts::timed(
                    &facts::MODEL_PAUSED,
                    Some(provider),
                    deadline.map(|at| at as u64),
                    self.now as u64,
                ),
                _ => None,
            };
            if let Some(entry) =
                entry.filter(|entry| !entries.iter().any(|prior| prior.code == entry.code))
            {
                entries.push(entry);
            }
        }
        entries.extend(paid);
        if entries.is_empty() && matches!(cause, ScoreRefusal::NoRoute) {
            if no_route.reason == RouteFailureReason::NoAvailableModel && self.available.is_empty()
            {
                if let Some(classes) = self.classes {
                    entries.extend(
                        classes
                            .credentials
                            .withheld_chat_groups()
                            .into_iter()
                            .filter_map(crate::causes::common::keys_withheld),
                    );
                }
            }
            if entries.is_empty() {
                let definition = match no_route.reason {
                    RouteFailureReason::NoAdequateRoute
                    | RouteFailureReason::AllRoutesInadequate => Some(&facts::QUALITY_UNAVAILABLE),
                    RouteFailureReason::MissingRequiredCapability => Some(&facts::REQUIRED_FEATURE),
                    RouteFailureReason::ContextTooSmall => Some(&facts::PROMPT_TOO_LARGE),
                    RouteFailureReason::NoAvailableModel
                        if no_route_reason(&no_route) == NoRouteReason::NoAvailableModel =>
                    {
                        Some(&facts::NO_SUITABLE_MODEL)
                    }
                    _ => None,
                };
                entries.extend(definition.and_then(|definition| local_cause(definition, [])));
            }
        }
        facts::attach(refusal, entries)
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
