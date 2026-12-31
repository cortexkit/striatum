use super::*;

pub(super) struct Grant<'a> {
    pub(super) store: &'a striatum_store::SqliteRouteStateStore,
    pub(super) settings: &'a RequestSettings,
    pub(super) search: Option<key_search::Allocation>,
    pub(super) choice: Option<choice_commit::Request<'a>>,
    pub(super) turn: &'a Arc<tokio::sync::OwnedMutexGuard<()>>,
    pub(super) original: Key,
    pub(super) caller: &'a Caller,
    pub(super) continuation: bool,
    pub(super) endpoint: Option<transport::Endpoint>,
    pub(super) proposal: Proposal,
    pub(super) request: VerdictRequest,
    pub(super) hold: Option<BudgetHold>,
    pub(super) returned_hold: Option<ReturnHold>,
    pub(super) estimate: Estimate,
    pub(super) price_check: Option<price_check::Check>,
    pub(super) run_hold: Option<RunHold>,
    pub(super) existing_hold: Option<RunHold>,
    pub(super) saved_owner: Option<&'a str>,
    pub(super) card_owner: Option<&'a str>,
    pub(super) has_answer: bool,
    pub(super) releasable: bool,
    pub(super) resolution: Option<approval_resolution::Resolution>,
    pub(super) paid_binding: Option<bound_hold::Paid>,
    pub(super) run_key: Option<Key>,
    pub(super) watched_run: Option<&'a Key>,
    pub(super) moving: bool,
    pub(super) kept_scope: Option<KeptScope<'a>>,
    pub(super) recovery_run: Option<&'a Key>,
    pub(super) recovery_flight: Option<Arc<()>>,
    pub(super) watch: Option<&'a EndWatch>,
    pub(super) approved_terms: ApprovedTerms,
    pub(super) unavailable: Option<std::borrow::Cow<'static, str>>,
}

impl Budget {
    #[inline(never)]
    pub(super) fn finish_grant<'a, R: AllocationReply + Send + 'a>(
        &'a self,
        grant: Grant<'a>,
        allocate: impl Fn(&RequestSettings, Pass) -> R + Sync + Send + 'a,
    ) -> std::pin::Pin<Box<impl std::future::Future<Output = Attempt<R>> + 'a>> {
        Box::pin(self.finish_grant_inner(grant, allocate))
    }

    async fn finish_grant_inner<R: AllocationReply + Send>(
        &self,
        grant: Grant<'_>,
        allocate: impl Fn(&RequestSettings, Pass) -> R + Sync + Send,
    ) -> Attempt<R> {
        let Grant {
            store,
            settings,
            search,
            choice,
            turn,
            original,
            caller,
            continuation,
            endpoint,
            proposal,
            request,
            hold,
            returned_hold,
            estimate,
            price_check,
            run_hold,
            existing_hold,
            saved_owner,
            card_owner,
            has_answer,
            releasable,
            resolution,
            paid_binding,
            run_key,
            watched_run,
            moving,
            kept_scope,
            recovery_run,
            recovery_flight,
            watch,
            approved_terms,
            unavailable,
        } = grant;
        let echo = choice.as_ref().map(|request| request.echo);
        let unavailable_for = |otherwise: &dyn Fn() -> Refusal| {
            R::refused(echo.map_or_else(otherwise, |echo| echo.unavailable(self)))
        };
        macro_rules! settle_unused {
            ($save:expr) => {
                if let Err(error) = $save.await {
                    return Attempt::Answered(unavailable_for(&|| {
                        self.release_refusal(&original, caller, Some(error.clone()))
                    }));
                }
            };
        }
        macro_rules! settle_resolution {
            ($save:expr) => {
                if let Err(error) = $save.await {
                    return Attempt::Answered(unavailable_for(&|| {
                        self.approval_save_failed(&original, caller, error.clone())
                    }));
                }
            };
        }
        let owner = endpoint
            .as_ref()
            .map(|endpoint| endpoint.module().to_owned());
        // A Tracker can return an id without an expiry. That isn't a hold we
        // can publish to the runner, but an unused id still needs returning.
        let releasable_hold = returned_hold
            .as_ref()
            .filter(|_| releasable && hold.is_some());
        let unused_search_hold = returned_hold
            .as_ref()
            .filter(|_| search.is_some() && releasable);
        let changed = Arc::new(Mutex::new(None));
        let live_run: Arc<Mutex<Option<ServedRun>>> = Arc::default();
        let hold_issuer = owner
            .as_deref()
            .or_else(|| {
                run_hold
                    .as_ref()
                    .or(existing_hold.as_ref())
                    .map(|known| known.hold.owner())
            })
            .or(saved_owner)
            .or(card_owner);
        let hold_check = hold_issuer.and_then(|owner| {
            release::CommitHoldCheck::new(
                owner,
                returned_hold
                    .as_ref()
                    .map(|hold| hold.hold.hold_id.as_str()),
                request.hold_id.as_deref(),
                caller.spend_check_wait,
            )
        });
        let approval_check = approvals::GrantCheck {
            budget: self.clone(),
            work: original.clone(),
            run: watched_run.cloned(),
            issuer: has_answer.then(|| owner.clone()).flatten(),
            free: false,
            wait: caller.spend_check_wait,
            inherited: Arc::default(),
            inherited_hold: Arc::default(),
            rejected: Arc::default(),
            paid_binding,
            choice: echo.is_some(),
        };
        let approval_resolution =
            resolution.map(|resolution| approval_resolution::GrantResolution {
                resolution,
                veto: Arc::default(),
                failed: Arc::default(),
                attempted: Arc::default(),
                nonblocking: echo.is_some(),
            });
        let mut pass = Pass {
            search: search.clone().map(Arc::new),
            decision_id: proposal.decision_id.clone(),
            phase: Arc::new(Phase::Commit {
                proposal,
                choice: None,
                hold: hold.clone(),
                // A continuation's hold belongs to its run, whose id is
                // `original` here.
                places_hold: hold.is_some()
                    && !continuation
                    && run_key.is_none()
                    && request.hold_id.is_none()
                    && request.request_id == original.1,
                estimate,
                price_check,
                hold_check: hold_check.clone(),
                approval_check: Some(approval_check.clone()),
                approval_resolution: approval_resolution.clone(),
                run: live_run.clone(),
                paid_credits: Arc::default(),
                changed: changed.clone(),
            }),
        };
        let (answer, replayed) = if search.is_some() {
            let current = settings.replaced();
            (allocate(current.as_ref().unwrap_or(settings), pass), false)
        } else if let Some(choice) = &choice {
            let mut did_refresh = false;
            loop {
                let current = settings.replaced();
                let current = current.as_ref().unwrap_or(settings);
                let proof = Arc::new(choice_commit::Check::capture(
                    choice,
                    current,
                    store,
                    &self.1,
                    endpoint.as_ref(),
                    &request,
                ));
                if let Phase::Commit { choice, .. } = Arc::make_mut(&mut pass.phase) {
                    *choice = Some(proof.clone());
                }
                let answer = allocate(current, pass.clone());
                let replayed = proof.did_replay();
                if replayed || did_refresh || !proof.should_refresh() || answer.placed(continuation)
                {
                    break (answer, replayed);
                }
                if approval_resolution
                    .as_ref()
                    .is_some_and(|resolution| resolution.failed.lock().unwrap().is_some())
                {
                    break (answer, false);
                }
                did_refresh = true;
            }
        } else {
            (allocate(settings, pass), false)
        };
        if answer.placed(continuation) && !replayed {
            approval_check.committed();
            if search.is_some() {
                self.forget_search(&original);
            }
        } else if let (Some(run), Some(hold)) = (recovery_run, &hold) {
            if !hold_check.as_ref().is_some_and(|check| check.rejected())
                && !approval_check.rejected.load(Ordering::Relaxed)
            {
                match self
                    .save_run_hold(store, turn, run, &original, hold, watch)
                    .await
                {
                    Ok(
                        crate::account_state::RecoveryWrite::Saved
                        | crate::account_state::RecoveryWrite::Recorded
                        | crate::account_state::RecoveryWrite::RunEnded,
                    ) => {}
                    Ok(crate::account_state::RecoveryWrite::Conflict) => {
                        if !replayed {
                            return Attempt::Answered(unavailable_for(&|| {
                                self.approval_owner_changed(&original, caller)
                            }));
                        }
                    }
                    Err(error) => {
                        if !replayed {
                            return Attempt::Answered(unavailable_for(&|| {
                                self.approval_save_failed(&original, caller, error.clone())
                            }));
                        }
                    }
                }
            }
        }
        if replayed {
            if let Some(resolution) = approval_resolution.filter(|resolution| {
                !resolution.attempted.load(Ordering::Relaxed) || resolution.nonblocking
            }) {
                let _ = self
                    .try_save_resolution(store, turn, resolution.resolution)
                    .await;
            }
            if let (Some(endpoint), Some(hold)) = (endpoint, hold.filter(|_| releasable)) {
                if !answer.names_hold(&hold) {
                    let _ = self
                        .exclude_unused(
                            store,
                            turn,
                            &original,
                            &request.request_id,
                            Some(endpoint),
                            ReturnHold::new(hold, Exposure::MayHaveBeenSent),
                            Some(approved_terms),
                        )
                        .await;
                }
            }
            return Attempt::Answered(answer);
        }
        if let Some(error) = approval_resolution
            .as_ref()
            .and_then(|resolution| resolution.failed.lock().unwrap().take())
        {
            if let (Some(endpoint), Some(hold)) =
                (endpoint, releasable_hold.filter(|_| search.is_none()))
            {
                settle_unused!(self.exclude_unused(
                    store,
                    turn,
                    &original,
                    &request.request_id,
                    Some(endpoint),
                    hold.clone(),
                    Some(approved_terms)
                ));
            }
            return Attempt::Answered(unavailable_for(&|| {
                self.approval_save_failed(&original, caller, error.clone())
            }));
        }
        if approval_check.rejected.load(Ordering::Relaxed) {
            if let (Some(endpoint), Some(hold)) = (endpoint, releasable_hold) {
                settle_unused!(self.exclude_unused(
                    store,
                    turn,
                    &original,
                    &request.request_id,
                    Some(endpoint),
                    hold.clone(),
                    Some(approved_terms),
                ));
            }
            return Attempt::Answered(unavailable_for(&|| {
                self.release_refusal(&original, caller, None)
            }));
        }
        if hold_check.is_some_and(|check| check.rejected()) {
            if let (Some(run), Some(flight)) = (recovery_run, &recovery_flight) {
                self.0.lock().unwrap().forget_paid_recovery(run, flight);
            }
            return Attempt::Answered(unavailable_for(&|| {
                self.release_refusal(&original, caller, None)
            }));
        }
        if let Some(search) = search.as_ref().filter(|_| !answer.placed(continuation)) {
            if search.writer_failed.load(Ordering::Relaxed) {
                // The writer did not commit this grant. Keep its question and
                // hold available for the same eligibility check on a retry.
                return Attempt::Answered(answer);
            }
            if let Some(expected) = search.revision() {
                let unused = unused_search_hold.map(|hold| (hold, Some(approved_terms)));
                if let Err(error) = self
                    .close_search(store, turn, &original, expected, unused)
                    .await
                {
                    return Attempt::Answered(R::refused(self.release_refusal(
                        &original,
                        caller,
                        Some(error),
                    )));
                }
                self.clear_search_choice(&original);
                if let Some(resolution) = approval_resolution {
                    // Closing the search prevents a repeat from taking the old hold.
                    // The approval can then be retired without waiting for the hold return.
                    let _ = self
                        .try_save_resolution(store, turn, resolution.resolution)
                        .await;
                }
                settle_unused!(Box::pin(
                    self.return_closed_search(store, turn, &original, endpoint)
                ));
                let refusal = if search.source_ineligible() {
                    key_search::no_other_key(false)
                } else {
                    key_search::cannot_grant()
                };
                return Attempt::Answered(R::refused(refusal));
            }
        }
        if has_answer && (echo.is_none() || answer.placed(continuation)) {
            self.note_allowed(
                &original.0,
                &request,
                owner.as_deref(),
                hold.as_ref().map(|hold| hold.hold_id.as_str()),
            );
            let mut state = self.0.lock().unwrap();
            state.refused.remove(&original);
            state.pending_cards.remove(&original, &request.request_id);
        }
        if !answer.placed(continuation) {
            if let Some(resolution) = approval_resolution.filter(|resolution| {
                !resolution.attempted.load(Ordering::Relaxed) || resolution.nonblocking
            }) {
                if resolution.nonblocking {
                    settle_resolution!(self.try_save_resolution(
                        store,
                        turn,
                        resolution.resolution
                    ));
                } else {
                    settle_resolution!(self.save_resolution(store, turn, resolution.resolution));
                }
            }
            let changed = changed.lock().unwrap().take();
            let live = live_run.lock().unwrap().take();
            let run_changed = changed.is_some()
                && live.map(|run| run.admission_id) != run_key.map(|(_, run)| run);
            if run_changed || changed == Some(Change::Price) || (moving && changed.is_some()) {
                // A pending approval for another run, login or source of payment doesn't
                // answer any question about this allocation.
                let mut state = self.0.lock().unwrap();
                if continuation {
                    state.continuation_pending.remove(&original);
                } else {
                    state.forget_standing(&original);
                }
            }
            if let (Some(endpoint), Some(hold)) = (endpoint, releasable_hold.or(unused_search_hold))
            {
                let receipt = self
                    .exclude_unused(
                        store,
                        turn,
                        &original,
                        &request.request_id,
                        Some(endpoint),
                        hold.clone(),
                        Some(approved_terms),
                    )
                    .await;
                let receipt = match receipt {
                    Ok(receipt) => receipt,
                    Err(error) => {
                        return Attempt::Answered(unavailable_for(&|| {
                            self.release_refusal(&original, caller, Some(error.clone()))
                        }))
                    }
                };
                if let Some(receipt) = receipt.filter(|_| search.is_some()) {
                    self.remember_search_return(&original, hold.hold.clone());
                    if !receipt.await.unwrap_or(false) {
                        return Attempt::Answered(R::refused(key_search::cannot_grant()));
                    }
                }
            }
            if search.is_some() {
                self.forget_search(&original);
            }
            // A changed placement needs its own verdict. The runner decides
            // whether to try again after this admission failed.
            return Attempt::Answered(echo.map_or_else(
                || changed.map_or(answer, |change| R::refused(change.into())),
                |echo| R::refused(echo.retry()),
            ));
        }
        if !has_answer {
            if let Some(reason) = unavailable {
                self.1.proceeded_unchecked(&reason);
            }
        }
        let mut state = self.0.lock().unwrap();
        if let (Some(run), Some(flight)) = (recovery_run, &recovery_flight) {
            state.forget_paid_recovery(run, flight);
        }
        if let Some(scope) = kept_scope {
            state.kept_questions.forget(scope);
        }
        if continuation {
            state.continuation_pending.remove(&original);
        } else {
            state.forget_standing(&original);
        }
        if let Some(hold) = hold {
            // A question that names no hold gets the one under its request id.
            // An extension leaves the hold with the admission that placed it.
            let placed_by = |admission: &Key, kept: Option<&RunHold>| {
                if request.hold_id.is_none() {
                    owner.clone().filter(|_| request.request_id == admission.1)
                } else {
                    kept.filter(|kept| same_hold(&kept.hold, &hold))
                        .and_then(|kept| kept.placed_by.clone())
                }
            };
            if let Some(run) = run_key {
                let kept = RunHold {
                    hold: hold.clone(),
                    recovered_from: None,
                    placed_by: placed_by(&run, run_hold.as_ref()),
                    unannounced: false,
                    run_owned: true,
                };
                state.holds.insert(run, kept);
            }
            let previous = existing_hold.filter(|_| continuation);
            let kept = RunHold {
                placed_by: placed_by(&original, previous.as_ref()),
                hold: hold.clone(),
                recovered_from: None,
                unannounced: false,
                run_owned: !releasable,
            };
            state.holds.insert(original, kept);
        }
        Attempt::Answered(answer)
    }
}
