use super::*;

pub(super) type Inheritance = Arc<Mutex<Result<Option<InheritedHold>, Refusal>>>;

pub(super) struct Probed {
    pub(super) previous: Option<QuestionTerms>,
    pub(super) card_owner: Option<String>,
    pub(super) own_card: Option<(String, String)>,
    pub(super) kept_generation: Option<u64>,
    pub(super) existing_hold: Option<RunHold>,
    pub(super) proposal: Proposal,
    pub(super) inheritance: Option<Inheritance>,
    pub(super) dispatch_probe: Option<Pass>,
    pub(super) free_retry: Option<Pass>,
    pub(super) free_search: Option<Pass>,
    pub(super) approval_retry: approvals::Retry,
}

impl Budget {
    #[allow(clippy::too_many_arguments)]
    #[inline(never)]
    pub(super) fn probe_admission<'a, R: AllocationReply + Send + 'a>(
        &'a self,
        store: &'a striatum_store::SqliteRouteStateStore,
        turn: &'a Arc<tokio::sync::OwnedMutexGuard<()>>,
        original: &'a Key,
        caller: &'a Caller,
        selection: Option<&'a str>,
        continuation: bool,
        billing: bool,
        connected: bool,
        on_pin: bool,
        kept_scope: Option<KeptScope<'a>>,
        searching: bool,
        allowed: &'a mut Option<Box<Allowed>>,
        echo: Option<choice_attempt::Echo<'a>>,
        now: u64,
        allocate: impl Fn(Pass) -> R + Sync + 'a,
    ) -> std::pin::Pin<Box<impl std::future::Future<Output = Result<Probed, R>> + 'a>> {
        Box::pin(self.probe_admission_inner(
            store,
            turn,
            original,
            caller,
            selection,
            continuation,
            billing,
            connected,
            on_pin,
            kept_scope,
            searching,
            allowed,
            echo,
            now,
            allocate,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn probe_admission_inner<R: AllocationReply + Send>(
        &self,
        store: &striatum_store::SqliteRouteStateStore,
        turn: &Arc<tokio::sync::OwnedMutexGuard<()>>,
        original: &Key,
        caller: &Caller,
        selection: Option<&str>,
        continuation: bool,
        billing: bool,
        connected: bool,
        on_pin: bool,
        kept_scope: Option<KeptScope<'_>>,
        searching: bool,
        allowed: &mut Option<Box<Allowed>>,
        echo: Option<choice_attempt::Echo<'_>>,
        now: u64,
        allocate: impl Fn(Pass) -> R + Sync,
    ) -> Result<Probed, R> {
        let (previous, card_owner, own_card, kept_generation, existing_hold) = {
            let mut state = self.0.lock().unwrap();
            if echo.is_none() {
                state.pending_cards.forget_expired(now);
                state.holds.retain(|key, run| {
                    run.hold.expires_at_ms > now
                        || crate::account_state::spending_run_is_open(store, &key.0, &key.1)
                });
                state
                    .refused
                    .retain(|_, refused| refused.limit.limit.resets_at_ms > now);
            }
            let card = if echo.is_some() {
                state.approvals.verified_standing(original, selection, now)
            } else if continuation {
                state.continuation_pending.get(original)
            } else {
                state.standing.get(original)
            }
            .filter(|prior| !caller.spend_check_wait || prior.limit_resets_at_ms > now)
            .filter(|prior| echo.is_none() || prior.selection.as_deref() == selection);
            let card_owner = card.map(|prior| prior.owner.clone());
            let own_card =
                card.and_then(|prior| Some((prior.owner.clone(), prior.card_id.clone()?)));
            let mut kept_generation = None;
            let previous = card.map(|prior| prior.terms.clone()).or_else(|| {
                let scope = kept_scope.filter(|_| caller.spend_check_wait && !searching)?;
                let generation = self.1.model_spend().generation();
                if echo.is_none() {
                    state.kept_questions.set_generation(generation);
                }
                let kept = state.kept_questions.get_at(scope, generation)?.clone();
                kept_generation = Some(generation);
                Some(kept)
            });
            let previous = previous.filter(|prior| {
                prior.request.hold_id.as_ref().is_none_or(|hold| {
                    let run = prior.proposal.run_id().map_or_else(
                        || (*original).clone(),
                        |id| (original.0.clone(), id.to_owned()),
                    );
                    state
                        .live_run_hold(store, &run)
                        .is_some_and(|known| known.hold.hold_id == *hold)
                })
            });
            if previous.is_none() {
                kept_generation = None;
            }
            (
                previous,
                card_owner,
                own_card,
                kept_generation,
                continuation
                    .then(|| state.live_run_hold(store, original))
                    .flatten(),
            )
        };
        let replay = previous
            .as_ref()
            .filter(|prior| !billing && !prior.recovery);
        let extension_replay = replay.filter(|prior| prior.request.hold_id.is_some());
        // An approval covers what its card said. So a strict placement is asked
        // about again only while the work would still get those terms.
        let strict_card = previous
            .as_ref()
            .filter(|prior| !billing && prior.request.strict_placement.is_some());
        let changed_owner = if echo.is_none() {
            let endpoint = std::cell::LazyCell::new(|| self.1.endpoint().ok());
            let differs = |issuer: &str| {
                endpoint
                    .as_ref()
                    .is_some_and(|owner| owner.module() != issuer)
            };
            let changed = allowed
                .as_ref()
                .is_some_and(|prior| differs(prior.hold.hold.owner()))
                || self.0.lock().unwrap().has_other_owner(
                    original,
                    now,
                    caller.spend_check_wait,
                    differs,
                )
                || endpoint.as_ref().is_some_and(|owner| {
                    crate::account_state::published_run_has_other_hold_issuer(
                        store,
                        original,
                        owner.module(),
                    )
                });
            changed.then(|| self.approval_owner_changed(original, caller))
        } else {
            None
        };
        let needs_live_terms = strict_card.is_some() || (!billing && kept_generation.is_some());
        let candidate = Arc::new(Mutex::new(None));
        let checking_old_question = extension_replay.is_some() || strict_card.is_some();
        let checking_cleanup = allowed.as_ref().is_some_and(|allow| allow.releasable);
        let approval_retry = approvals::Retry {
            budget: self.clone(),
            work: (*original).clone(),
            wait: caller.spend_check_wait,
            requested: Arc::default(),
            offline: !connected,
            paid: Arc::default(),
            rejected: Arc::default(),
            inherited: Arc::default(),
            inherited_hold: Arc::default(),
        };
        let pass = Pass {
            search: None,
            // A continuation or strict card checks the live roster before
            // asking again. A missing login can leave a refusal in the ledger,
            // so that check must not consume the card's original decision id.
            // Other pending admissions replay the proposal without a lookup.
            decision_id: previous
                .as_ref()
                .filter(|_| !continuation && !needs_live_terms)
                .map(|prior| &prior.proposal)
                .or(allowed.as_ref().map(|allowed| &allowed.proposal))
                .map_or_else(
                    || crate::account_selection::new_id("acd"),
                    |proposal| proposal.decision_id.clone(),
                ),
            phase: Arc::new(Phase::Propose {
                output: candidate.clone(),
                admission_body: Arc::new(OnceLock::new()),
                standing: previous
                    .as_ref()
                    .filter(|_| echo.is_none() && !continuation && kept_generation.is_none())
                    .map(|prior| prior.proposal.clone()),
                paid_credits: Arc::default(),
                credit_at_ms: now,
                run: Arc::default(),
                inheritance: on_pin.then(|| InheritanceProbe {
                    original: (*original).clone(),
                    budget: self.clone(),
                    spend_check_wait: caller.spend_check_wait,
                    found: Arc::new(Mutex::new(Ok(None))),
                }),
                changed_owner,
                plans_only: false,
                probe: echo.is_some() || checking_old_question || checking_cleanup,
                key_search_probe: false,
                needs_live_terms,
                choice_probe: echo.is_some(),
                choice_inputs: echo.map(|_| choice_attempt::ProbeInputs::default()),
                approval_retry: echo.is_none().then(|| approval_retry.clone()),
            }),
        };
        let inheritance = match pass.phase.as_ref() {
            Phase::Propose { inheritance, .. } => {
                inheritance.as_ref().map(|probe| probe.found.clone())
            }
            _ => None,
        };
        let dispatch_probe = echo.map(|_| pass.clone());
        let free_retry = (checking_cleanup && !checking_old_question).then(|| pass.clone());
        let mut reply = allocate(pass.clone());
        let retry = approval_retry.requested.lock().unwrap().take();
        if let Some(run) = retry {
            match self
                .retry_approvals(store, turn, original, Some(&run))
                .await
            {
                Ok(true) => {}
                other => {
                    return Err(R::refused(self.release_refusal(
                        original,
                        caller,
                        other.err(),
                    )))
                }
            }
            match self.retry_run_hold(store, turn, &run).await {
                Ok(true) => {}
                other => {
                    return Err(R::refused(self.release_refusal(
                        original,
                        caller,
                        other.err(),
                    )))
                }
            }
            reply = allocate(pass.clone());
            if approval_retry.requested.lock().unwrap().is_some() {
                return Err(R::refused(self.release_refusal(original, caller, None)));
            }
        }
        let proposed = candidate.lock().unwrap().take();
        if approval_retry.rejected.load(Ordering::Relaxed) {
            return Err(R::refused(self.release_refusal(original, caller, None)));
        }
        let Some(proposal) = proposed.filter(|_| reply.is_error()) else {
            if reply.placed(continuation) {
                approval_retry.grant_check(None).committed();
                self.forget_kept(kept_scope);
            } else if let Err(error) = self
                .release_unused(store, turn, original, allowed.take())
                .await
            {
                return Err(R::refused(echo.map_or_else(
                    || self.release_refusal(original, caller, Some(error)),
                    |echo| echo.unavailable(self),
                )));
            }
            return Err(reply);
        };
        Ok(Probed {
            free_search: (searching && !proposal.requires_verdict).then_some(pass),
            previous,
            card_owner,
            own_card,
            kept_generation,
            existing_hold,
            proposal,
            inheritance,
            dispatch_probe,
            free_retry,
            approval_retry,
        })
    }
}
