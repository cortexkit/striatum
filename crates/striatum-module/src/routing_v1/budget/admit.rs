//! Checks a proposed admission with the Spending Tracker before the allocator commits it.
//! A retry can carry the verdict and the admission's turn across a settings change.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use cortexkit_role_budget::{
    CardPolicy, EstCovers, Kind, SpendLimitReached, Verdict, VerdictAsk, VerdictReply,
    VerdictRequest,
};
use cortexkit_role_routing::account::BudgetHold;
use cortexkit_role_routing::account_continue::{ContinueAnswer, ContinueHold};
use cortexkit_role_routing::errors::{Refusal, RefusalCode};
use serde_json::{json, Value};

use super::allocator_pass::try_plans;
use super::moves::{extension_id, only_looks_for_hold, recovery_question, Move};
use super::pending_cards::PendingCard;
use super::release::ApprovedTerms;
use super::return_hold::{Exposure, ReturnHold};
use super::{
    admission_conflict, admission_probe, approval_resolution, bound_hold, choice_attempt,
    choice_commit, choice_digest, estimate, finish_grant, first_wait, key_search, moves,
    price_check, refusal, spend_check_unavailable, spending_owner_changed, spending_scope,
    tracker_damage, transport, AdmissionError, AllocationReply, Allowed, Attempt, Budget, Change,
    Estimate, KeptScope, Pass, Phase, Proposal, Question, QuestionTerms, Reached, Standing,
    Surface, CODE,
};
use crate::{causes, request_settings::RequestSettings, task_profile_refresh};

impl Budget {
    /// `reached` is the answer from the attempt that the settings change ended.
    /// A request starts again once: with it, this attempt always answers.
    #[inline(never)]
    pub(crate) fn admit<'a, R: AllocationReply + Send + 'a>(
        &'a self,
        question: Question<'a>,
        reached: Option<Box<Reached>>,
        allocate_current: impl Fn(&RequestSettings, Pass) -> R + Sync + 'a,
    ) -> std::pin::Pin<Box<impl std::future::Future<Output = Attempt<R>> + 'a>> {
        // The large future's construction slot must not stay on its caller's
        // stack while polling enters the allocator.
        Box::pin(self.admit_inner(question, reached, allocate_current))
    }

    async fn admit_inner<R: AllocationReply + Send>(
        &self,
        question: Question<'_>,
        reached: Option<Box<Reached>>,
        allocate_current: impl Fn(&RequestSettings, Pass) -> R + Sync,
    ) -> Attempt<R> {
        let Question {
            renewal,
            connected,
            store,
            credentials,
            surface,
            original,
            selection,
            on_pin,
            continuation_question,
            params,
            caller,
            card,
            settings,
            choice,
        } = question;
        let advancing = reached
            .as_ref()
            .is_some_and(|reached| reached.search.is_some());
        let echo = choice
            .filter(|_| !advancing)
            .map(|choice| choice_attempt::Echo {
                choice,
                original: &original,
                params,
                selection,
                caller,
            });
        let retry_choice = || echo.map(|echo| Attempt::Answered(R::refused(echo.retry())));
        let unavailable = |otherwise: &dyn Fn() -> Refusal| {
            echo.map_or_else(otherwise, |echo| echo.unavailable(self))
        };
        let hold_rejected = |rejected| {
            if let Some(echo) = echo.filter(|_| !matches!(rejected, moves::HoldRejected::RunEnded))
            {
                Attempt::Answered(R::refused(echo.unavailable(self)))
            } else {
                self.refuse_run_hold(&original, caller, rejected)
            }
        };
        let continuation = surface == Surface::Continuation;
        let spending_unsettled = caller.spending_unsettled
            && !caller
                .attested_module()
                .is_some_and(super::consumers::is_media_provider);
        let billing = continuation_question.is_some_and(|request| {
            request.exhausted.limit_window
                == cortexkit_role_routing::account_continue::BILLING_EXHAUSTED
        });
        let kept_scope = (!continuation || continuation_question.is_some()).then_some(KeptScope {
            original: &original,
            continuation: continuation_question,
        });
        let restarted = reached.is_some();
        let replaced_settings = || {
            (!restarted && echo.is_none())
                .then(|| settings.replaced())
                .flatten()
        };
        // Serialize budget work for one run, not the allocator. Other requests may
        // use the writer and the same budget owner while a verdict is pending.
        let (turn, mut allowed, mut search) = match reached {
            Some(reached) => (reached.turn, reached.allowed, reached.search),
            None => (
                Arc::new(self.flight(&original).lock_owned().await),
                None,
                None,
            ),
        };
        let search_enabled = !continuation && key_search::enabled(credentials);
        // Requests with other_key go through the routing v1 parser and source checks.
        let linked =
            search_enabled && surface == Surface::RoutingV1 && params.get("other_key").is_some();
        let stated_card_never = super::accounts::requested_card(params).is_some();
        let card = if linked {
            Some(CardPolicy::Never)
        } else {
            card
        };
        if search_enabled && !restarted {
            search = match key_search::read(store, &original) {
                Ok(entry) => entry
                    .map(|entry| key_search::Progress::loaded(entry, crate::now_ms()))
                    .or_else(|| self.remembered_search(&original)),
                Err(AdmissionError::Refusal(refusal)) => {
                    return Attempt::Answered(R::refused(refusal))
                }
                Err(_) => return Attempt::Answered(R::refused(key_search::unavailable(caller))),
            };
            if let Some(progress) = &mut search {
                progress.prepare_retry(
                    crate::now_ms(),
                    self.approval_blocks(store, &original, None, None),
                );
            }
        }
        let card = search
            .as_ref()
            .map_or(card, key_search::Progress::card_policy);
        let continue_search = |progress, settings: &RequestSettings| Attempt::SettingsChanged {
            settings: settings.replaced().unwrap_or_else(|| settings.clone()),
            verdict: Box::new(Reached {
                original: original.clone(),
                turn: turn.clone(),
                allowed: None,
                search: Some(progress),
            }),
        };
        let search_allocation = search
            .as_ref()
            .map(|progress| {
                let mut allocation = progress.allocation(None, progress.only());
                if !advancing {
                    progress.validate(&mut allocation, stated_card_never);
                }
                allocation
            })
            .or_else(|| linked.then(key_search::Allocation::linked))
            .map(Arc::new);
        let live_settings = echo.and_then(|_| settings.replaced());
        let settings = live_settings.as_ref().unwrap_or(settings);
        let allocate = |pass: Pass| {
            let pass = match &search_allocation {
                Some(restriction) => pass.with_search(restriction.clone()),
                None => pass,
            };
            allocate_current(settings, pass)
        };
        let settle = |progress, stop_after, for_free| {
            Box::pin(self.settle_unavailable_key(key_search::Settlement {
                store,
                turn: &turn,
                original: &original,
                caller,
                connected,
                spending_unsettled,
                stop_after,
                for_free,
                echo,
                progress,
            }))
        };
        macro_rules! settle_unused {
            ($cleanup:expr) => {
                if let Err(error) = $cleanup.await {
                    return Attempt::Answered(R::refused(echo.map_or_else(
                        || self.release_refusal(&original, caller, Some(error)),
                        |echo| echo.unavailable(self),
                    )));
                }
            };
        }
        macro_rules! settle_resolution {
            ($write:expr) => {
                if let Err(error) = $write.await {
                    return Attempt::Answered(R::refused(echo.map_or_else(
                        || self.approval_save_failed(&original, caller, error),
                        |echo| echo.unavailable(self),
                    )));
                }
            };
        }
        macro_rules! save_recovered {
            ($write:expr) => {
                match $write.await {
                    Ok(crate::account_state::RecoveryWrite::Saved) => true,
                    Ok(crate::account_state::RecoveryWrite::Recorded) => false,
                    Ok(crate::account_state::RecoveryWrite::RunEnded) => {
                        return self.refuse_run_hold(
                            &original,
                            caller,
                            moves::HoldRejected::RunEnded,
                        );
                    }
                    Ok(crate::account_state::RecoveryWrite::Conflict) => {
                        return Attempt::Answered(R::refused(unavailable(&|| {
                            self.approval_owner_changed(&original, caller)
                        })));
                    }
                    Err(error) => {
                        return Attempt::Answered(R::refused(echo.map_or_else(
                            || self.approval_save_failed(&original, caller, error),
                            |echo| echo.unavailable(self),
                        )))
                    }
                }
            };
        }
        let now = crate::now_ms();
        let admission_probe::Probed {
            previous,
            card_owner,
            own_card,
            kept_generation,
            mut existing_hold,
            mut proposal,
            inheritance,
            dispatch_probe,
            free_retry,
            free_search,
            approval_retry,
        } = match self
            .probe_admission(
                store,
                &turn,
                &original,
                caller,
                selection,
                continuation,
                billing,
                connected,
                on_pin,
                kept_scope,
                search.is_some() || linked,
                &mut allowed,
                echo,
                now,
                &allocate,
            )
            .await
        {
            Ok(probed) => probed,
            Err(answer) => {
                if linked
                    && search.is_none()
                    && answer.is_error()
                    && search_allocation.as_ref().is_some_and(|allocation| {
                        allocation.source().is_some() && key_search::matched(allocation)
                    })
                {
                    return Attempt::Answered(R::refused(key_search::no_other_key(
                        search_allocation.as_ref().is_some_and(|allocation| {
                            allocation
                                .exhausted
                                .load(std::sync::atomic::Ordering::Relaxed)
                        }),
                    )));
                }
                if let Some((progress, allocation)) =
                    search.as_ref().zip(search_allocation.as_deref())
                {
                    if key_search::closed_matches(allocation) {
                        let expired = progress
                            .retry(now, self.approval_blocks(store, &original, None, None))
                            == key_search::Retry::ExpiredReturn;
                        let returned = match Box::pin(
                            self.return_closed_search(store, &turn, &original, None),
                        )
                        .await
                        {
                            Ok(returned) => returned,
                            Err(error) => {
                                return Attempt::Answered(R::refused(self.release_refusal(
                                    &original,
                                    caller,
                                    Some(error),
                                )))
                            }
                        };
                        if expired && returned {
                            let restored = key_search::read(store, &original)
                                .ok()
                                .flatten()
                                .map(|entry| key_search::Progress::loaded(entry, now));
                            if let Some(resumed) = restored
                                .or_else(|| progress.revision.is_none().then(|| progress.clone()))
                            {
                                return continue_search(resumed.resumed(now), settings);
                            }
                        }
                    } else if key_search::matched(allocation) && answer.is_error() {
                        let source_ineligible = allocation.source_ineligible();
                        if source_ineligible && !progress.has_open_question() {
                            return Attempt::Answered(R::refused(key_search::no_other_key(false)));
                        }
                        if progress.has_open_question() {
                            return match settle(progress.clone(), source_ineligible, false).await {
                                Ok(_) if source_ineligible => {
                                    Attempt::Answered(R::refused(key_search::no_other_key(false)))
                                }
                                Ok(progress) => continue_search(progress, settings),
                                Err(refusal) => Attempt::Answered(R::refused(refusal)),
                            };
                        }
                        if !progress.is_finished_refused() {
                            if let Some(final_question) = progress.final_question(card) {
                                return continue_search(final_question, settings);
                            }
                        }
                        settle_resolution!(Box::pin(self.finish_refused_search(
                            store,
                            &turn,
                            &original,
                            progress.clone(),
                            echo
                        )));
                        return Attempt::Answered(
                            progress.finish(caller, (!progress.is_final()).then_some(allocation)),
                        );
                    }
                }
                return Attempt::Answered(answer);
            }
        };
        if let Some((pass, progress)) = free_search.zip(search.as_ref()) {
            let settled = if progress.has_open_question() {
                match settle(progress.clone(), false, true).await {
                    Ok(progress) => progress,
                    Err(refusal) => return Attempt::Answered(R::refused(refusal)),
                }
            } else {
                progress.clone()
            };
            if let Some(echo) = echo {
                return Attempt::Answered(R::refused(echo.retry()));
            }
            // A paid limit on the saved key doesn't rule out using that same
            // key without charge. The writer checks it is still free.
            let allocation = settled
                .allocation(None, Some(&proposal.credential_id))
                .for_free(&settled);
            let reply = allocate_current(settings, pass.with_search(Arc::new(allocation)));
            if reply.placed(continuation) {
                approval_retry.grant_check(None).committed();
                self.forget_search(&original);
            }
            return Attempt::Answered(reply);
        }
        if linked && search.is_none() {
            search = self.linked_progress(
                &proposal,
                search_allocation.as_deref(),
                caller,
                connected,
                stated_card_never,
            );
            if search.is_none() {
                return Attempt::Answered(R::refused(key_search::unavailable(caller)));
            }
        }
        // An open card takes precedence over a newly available alternate key.
        let open_ordinary_card = search.is_none()
            && previous.is_none()
            && crate::account_state::published_spending_records(store).is_some_and(|records| {
                records
                    .approvals_for_work(&original, None)
                    .any(|row| !row.resolved)
            });
        // If the card might have named a run, wait for the issuer's description.
        let reconstructing_placement =
            open_ordinary_card && proposal.placement_run(caller).is_some();
        if search.is_none()
            && search_enabled
            && !on_pin
            && previous.is_none()
            && !open_ordinary_card
            && proposal.requires_verdict
            && !proposal.on_credit
            && proposal.run.is_none()
        {
            if let (Ok(endpoint), _) = self.1.verdict_endpoint(caller.spend_check_wait) {
                if connected && endpoint.accepts_strict_placement() {
                    if let Some(progress) = key_search::Progress::first(
                        &proposal,
                        endpoint.module(),
                        card,
                        stated_card_never,
                    ) {
                        let alternatives = Pass::key_search_probe().with_search(Arc::new(
                            progress.allocation(Some(&proposal.credential_id), None),
                        ));
                        let _ = allocate_current(settings, alternatives.clone());
                        if alternatives
                            .take_proposal()
                            .is_some_and(|next| next.requires_verdict)
                        {
                            search = Some(progress);
                        }
                    }
                }
            }
        }
        let after_search_refusal = search
            .as_ref()
            .is_some_and(key_search::Progress::after_refusal);
        let final_search_question = search.as_ref().is_some_and(key_search::Progress::is_final);
        let saved_question = search
            .as_ref()
            .and_then(key_search::Progress::repeated_question);
        let search_run_form = search
            .as_ref()
            .and_then(key_search::Progress::placement_run_form);
        let saved_first_step = saved_question.and_then(|question| question.first_step_nanos);
        let saved_output = saved_question.and_then(|question| question.asked_output());
        let saved_request = match saved_question.map(key_search::saved_request).transpose() {
            Ok(saved) => saved,
            Err(_) => return Attempt::Answered(R::refused(key_search::unavailable(caller))),
        };
        let replay = previous
            .as_ref()
            .filter(|prior| !billing && !prior.recovery);
        let extension_replay = replay.filter(|prior| prior.request.hold_id.is_some());
        let strict_card = previous.as_ref().filter(|prior| {
            saved_request.is_none() && !billing && prior.request.strict_placement.is_some()
        });
        let kept_placement =
            replay.filter(|prior| kept_generation.is_some() && prior.request.hold_id.is_none());
        if let Some(mut pass) = free_retry.filter(|_| !proposal.requires_verdict) {
            // A settings change can make the new placement free. Let it commit
            // only after settling the hold from the previous paid proposal.
            settle_unused!(self.release_unused(store, &turn, &original, allowed));
            if let Some(echo) = echo {
                // A request repeating a spending choice asks for that paid
                // placement, not a new free one.
                return Attempt::Answered(R::refused(echo.retry()));
            }
            if let Phase::Propose { probe, .. } = Arc::make_mut(&mut pass.phase) {
                *probe = false;
            }
            let reply = allocate(pass);
            if reply.placed(continuation) {
                approval_retry.grant_check(None).committed();
                self.forget_kept(kept_scope);
            }
            return Attempt::Answered(reply);
        }
        let inherited = proposal.inherited.take();
        if final_search_question && card.is_some() {
            let progress = search.as_ref().expect("only a search has a final question");
            return Attempt::Answered(progress.finish(caller, None));
        }
        let (agent_id, project_id) = spending_scope(caller);
        if let Some((saved, _)) = &saved_request {
            if saved.credential_id.as_deref() != Some(proposal.credential_id.as_str())
                || saved.agent_id.as_deref() != agent_id
                || saved.project_id.as_deref() != project_id
            {
                return Attempt::Answered(R::refused(key_search::unavailable(caller)));
            }
            // A plain admission names the allocator's decision. A bound
            // admission names its selection instead, leaving the decision new.
            if proposal.select_id.is_none() {
                if let Some(decision_id) = &saved.decision_id {
                    proposal.decision_id.clone_from(decision_id);
                }
            }
        }
        if search_allocation
            .as_ref()
            .is_some_and(|allocation| allocation.excluded.contains(&proposal.credential_id))
        {
            return Attempt::Answered(R::refused(key_search::unavailable(caller)));
        }
        // A billing question checks the key the allocator would offer now.
        // Leave an older card with its issuer, but don't send its question
        // unless its terms still describe this move.
        let previous = previous.as_ref().filter(|prior| {
            !billing
                || prior.matches_billing_move(
                    &proposal,
                    existing_hold.as_ref(),
                    agent_id,
                    project_id,
                    now,
                )
        });
        let choice_form = if let Some((request, omitted)) = &saved_request {
            if !self.matches_search_choice(&original, search.as_ref().unwrap(), echo) {
                return Attempt::Answered(R::refused(key_search::unavailable(caller)));
            }
            echo.map(|_| choice_attempt::Form::sent(request, *omitted))
        } else if let Some(echo) = echo {
            match Box::pin(self.prepare_choice(
                store,
                &turn,
                echo,
                &proposal,
                continuation,
                connected,
                now,
                || {
                    inheritance
                        .as_ref()
                        .is_some_and(|found| found.lock().unwrap().is_err())
                },
                own_card.as_ref(),
                card_owner.as_deref(),
                previous,
            ))
            .await
            {
                Ok(omitted) => Some(omitted),
                Err(choice_attempt::ChoiceBlocked::Refused(refusal)) => {
                    return Attempt::Answered(R::refused(refusal));
                }
                Err(choice_attempt::ChoiceBlocked::TrackerUpdate) => {
                    return self.wait_for_update(
                        Outdated::SpendingTracker,
                        continuation,
                        billing,
                        proposal,
                        allocate,
                    );
                }
            }
        } else {
            None
        };
        let choice_omits = choice_form.map(|form| form.omitted);
        let prior_output = previous
            .filter(|prior| !prior.recovery)
            .and_then(|prior| prior.estimate.output_tokens);

        let live_on_credit = proposal.on_credit;
        let live = (strict_card.is_some() || kept_placement.is_some()).then(|| proposal.clone());
        if let Some(prior) = previous.as_ref().filter(|_| !billing) {
            if !continuation && prior.proposal.fingerprint != proposal.fingerprint {
                settle_unused!(self.release_unused(store, &turn, &original, allowed));
                return Attempt::Answered(R::refused(admission_conflict()));
            }
            // Ask the card's original question, even if a different login has
            // become the best placement since the card was opened.
            let recovery = prior.recovery;
            let prior = prior.proposal.clone();
            proposal.decision_id.clone_from(&prior.decision_id);
            if (!continuation || extension_replay.is_some())
                && !(recovery && kept_generation.is_some())
            {
                proposal = prior;
            } else if !recovery {
                proposal.credential_id = prior.credential_id;
                proposal.account_id = prior.account_id;
                proposal.chosen_tier = prior.chosen_tier;
                proposal.uses_paid_credits = prior.uses_paid_credits;
                proposal.paid_extra = prior.paid_extra;
            }
        }
        let run_key = proposal
            .run
            .as_ref()
            .map(|run| (original.0.clone(), run.admission_id.clone()));
        let mut run_hold = run_key
            .as_ref()
            .and_then(|run| self.0.lock().unwrap().live_run_hold(store, run));
        // The run that the paid login takes over, and this move of it.
        let moving = if continuation {
            selection.map(|selection| (original.clone(), Move::Continuation { selection }))
        } else {
            let moves = proposal.run.as_ref().is_some_and(|run| !run.stays);
            run_key.clone().filter(|_| moves).map(|run| {
                let admission = original.1.as_str();
                (run, Move::Reassignment { admission })
            })
        };
        if let Some(run) = moving.as_ref().map(|(run, _)| run).or(run_key.as_ref()) {
            self.0.lock().unwrap().disputes.run_is_live(run, now);
        }
        let saved_owner = inherited
            .as_ref()
            .map(|saved| saved.hold.owner().to_owned());
        let kept_generation = kept_generation.filter(|_| previous.is_some());
        let replay = previous.filter(|prior| !prior.recovery);
        let extension_replay = replay.filter(|prior| prior.request.hold_id.is_some());
        let (endpoint, mut attempt_generation) = self
            .1
            .verdict_endpoint(caller.spend_check_wait || search.is_some());
        if reconstructing_placement
            && !endpoint
                .as_ref()
                .is_ok_and(|owner| self.1.has_complete_description(owner))
        {
            return Attempt::Answered(R::refused(spending_owner_changed(caller.spend_check_wait)));
        }
        if let Some(progress) = &search {
            if !endpoint
                .as_ref()
                .is_ok_and(|owner| progress.endpoint_matches(owner))
                || !connected
                || !proposal.requires_verdict
                || saved_request.as_ref().is_some_and(|(asked, omitted)| {
                    !endpoint
                        .as_ref()
                        .is_ok_and(|owner| owner.accepts_unchanged(asked, *omitted))
                })
            {
                return Attempt::Answered(R::refused(key_search::unavailable(caller)));
            }
        }
        // A catalog change during allocation must not re-stamp a question from
        // an ended installation as though it had been sent to the new one.
        attempt_generation = kept_generation.or(attempt_generation);
        let held_owner = [existing_hold.as_ref(), run_hold.as_ref()]
            .map(|known| known.map(|known| known.hold.owner().to_owned()));
        let owner_changed = |owner: &str, carried: Option<&str>| {
            let differs = |issuer: &str| issuer != owner;
            let state = self.0.lock().unwrap();
            carried.is_some_and(differs)
                || saved_owner.as_deref().is_some_and(differs)
                || card_owner.as_deref().is_some_and(differs)
                || held_owner.iter().flatten().any(|issuer| differs(issuer))
                || state
                    .approvals
                    .other_issuer(&original, run_key.as_ref(), owner)
                || state.has_other_owner(&original, now, caller.spend_check_wait, differs)
                || crate::account_state::published_run_has_other_hold_issuer(
                    store, &original, owner,
                )
                || run_key.as_ref().is_some_and(|run| {
                    state.has_other_owner(run, now, caller.spend_check_wait, differs)
                        || crate::account_state::published_run_has_other_hold_issuer(
                            store, run, owner,
                        )
                })
        };
        if endpoint.as_ref().is_ok_and(|owner| {
            owner_changed(
                owner.module(),
                allowed.as_ref().map(|prior| prior.hold.hold.owner()),
            )
        }) {
            settle_unused!(self.release_unused(store, &turn, &original, allowed));
            if search.is_some() {
                return Attempt::Answered(R::refused(key_search::unavailable(caller)));
            }
            return Attempt::Answered(R::refused(unavailable(&|| {
                self.approval_owner_changed(&original, caller)
            })));
        }
        let watched_run = moving.as_ref().map(|(run, _)| run).or(run_key.as_ref());
        let binding = Mutex::new(watched_run.map_or_else(bound_hold::Stamp::default, |run| {
            self.0.lock().unwrap().stamp_binding(store, run)
        }));
        let check_send = |issuer: &str| {
            !self.approval_blocks(store, &original, watched_run, Some(issuer))
                && !watched_run
                    .is_some_and(|run| self.hold_owner_changed(store, run, &original, issuer))
        };
        let reproposed_reply = Mutex::new(None);
        let older_card_returned = AtomicBool::new(false);
        let resolves_own_question = |resolution: &approval_resolution::Resolution| {
            echo.is_none()
                || own_card.as_ref().is_some_and(|(issuer, id)| {
                    let card = resolution.card();
                    *issuer == card.issuer && *id == card.card
                })
        };
        let earlier_card_in_reply =
            |owner: Option<&transport::Endpoint>, observation: &transport::Observation| match (
                echo,
                owner,
                observation.explicit_card.as_deref(),
            ) {
                (Some(echo), Some(owner), Some(card)) => self.returned_older_card(
                    store,
                    echo,
                    watched_run,
                    own_card.as_ref(),
                    owner.module(),
                    card,
                    choice_attempt::CardReply::Definitive,
                ),
                _ => false,
            };
        let check_choice =
            |owner: &transport::Endpoint, request: &VerdictRequest, ask: &VerdictAsk| {
                let Some(echo) = echo else {
                    return Ok(());
                };
                let pass = dispatch_probe
                    .as_ref()
                    .expect("choice dispatch probe")
                    .for_dispatch();
                let propose = || {
                    let current = settings.replaced().unwrap_or_else(|| settings.clone());
                    (allocate_current(&current, pass.clone()), current)
                };
                let (reply, current) = if tokio::runtime::Handle::current().runtime_flavor()
                    == tokio::runtime::RuntimeFlavor::MultiThread
                {
                    // Catalog and writer calls can block. Dispatch still
                    // checks the original verdict deadline after the probe.
                    tokio::task::block_in_place(propose)
                } else {
                    propose()
                };
                let Some(live) = pass.take_proposal() else {
                    if pass.did_replay() {
                        *reproposed_reply.lock().unwrap() = Some(reply);
                    }
                    return Err(transport::CHOICE_CHANGED);
                };
                let matched = echo.live_form(&live, Some(owner), crate::now_ms(), prior_output);
                if matched != choice_form
                    || current.replaced().is_some()
                    || (!only_looks_for_hold(request)
                        && matched
                            != Some(choice_attempt::Form::sent(
                                request,
                                matches!(ask, VerdictAsk::Unpriced(_)),
                            )))
                {
                    return Err(transport::CHOICE_CHANGED);
                }
                let hold = binding
                    .lock()
                    .unwrap()
                    .effective
                    .as_ref()
                    .and_then(|bound| bound.row.hold_id.clone());
                if !self.choice_separate(
                    store,
                    echo,
                    &live,
                    watched_run,
                    owner.module(),
                    own_card.as_ref(),
                    hold.as_deref(),
                    (!only_looks_for_hold(request)).then_some(request),
                ) {
                    return Err(transport::CHOICE_CHANGED);
                }
                Ok(())
            };
        let search = search.map(Mutex::new);
        let unit_rates = search
            .as_ref()
            .and_then(|_| proposal.standard_token_rates());
        let sent_terms = std::sync::OnceLock::<key_search::QuoteTerms>::new();
        let save_question: &transport::SaveQuestion<'_> = &|endpoint, ask| {
            let search = search.as_ref().expect("only a search saves its questions");
            let (turn, original) = (&turn, &original);
            let pricing = sent_terms.get().copied().unwrap_or_default();
            Box::pin(async move {
                key_search::save_send(
                    self,
                    search,
                    store,
                    turn,
                    original,
                    &endpoint,
                    &ask,
                    echo.is_some(),
                    pricing,
                )
                .await?;
                self.remember_search(original, &search.lock().unwrap(), echo);
                if let Some(echo) = echo {
                    self.keep_search_token(original, &search.lock().unwrap(), echo.choice.clone());
                }
                Ok(())
            })
        };
        let hooks = transport::VerdictHooks {
            before_send: search.as_ref().map(|_| save_question),
            spending_unsettled,
            reconstructing_placement,
            search_run_is_bound: search_run_form.is_some(),
            check_choice: echo
                .filter(|_| saved_request.is_none())
                .map(|_| &check_choice as &_),
            can_send: &|issuer, request| {
                check_send(issuer)
                    && watched_run.is_none_or(|run| {
                        let state = self.0.lock().unwrap();
                        binding
                            .lock()
                            .unwrap()
                            .agrees_with(&state.stamp_binding(store, run))
                            && request.hold_id.as_ref().is_none_or(|hold| {
                                state
                                    .live_run_hold(store, run)
                                    .is_some_and(|known| known.hold.hold_id == *hold)
                            })
                    })
            },
            stamp_approval: &|issuer, request| {
                Some(
                    self.0
                        .lock()
                        .unwrap()
                        .approvals
                        .stamp(&original.0, issuer, request),
                )
            },
            read_reply: &|issuer, request, reply| {
                if let (
                    Some(echo),
                    Verdict::Pending { card_id, .. } | Verdict::Ask { card_id, .. },
                ) = (echo, &reply.verdict)
                {
                    if self.returned_older_card(
                        store,
                        echo,
                        watched_run,
                        own_card.as_ref(),
                        issuer,
                        card_id,
                        choice_attempt::CardReply::Pending,
                    ) {
                        older_card_returned.store(true, Ordering::Relaxed);
                        return Err(());
                    }
                }
                self.card_arrived(
                    store,
                    &original,
                    watched_run,
                    issuer,
                    &request.request_id,
                    reply,
                    caller.spend_check_wait,
                )
            },
        };
        if endpoint
            .as_ref()
            .is_ok_and(|owner| !check_send(owner.module()))
        {
            settle_unused!(self.release_unused(store, &turn, &original, allowed));
            if search.is_some() {
                return Attempt::Answered(R::refused(key_search::unavailable(caller)));
            }
            return Attempt::Answered(R::refused(unavailable(&|| {
                self.approval_owner_changed(&original, caller)
            })));
        }
        let watch = watched_run.map(|run| self.0.lock().unwrap().watch_end(run));
        let kept_watch = caller
            .spend_check_wait
            .then(|| {
                watch.clone().or_else(|| {
                    run_key
                        .as_ref()
                        .map(|run| self.0.lock().unwrap().watch_end(run))
                })
            })
            .flatten();
        let mut verdict_window = transport::VerdictWindow::start();
        let deadline = verdict_window.deadline;
        // A known hold is extended, unless the answer that is already here asked
        // under the run's own id.
        let extended = if continuation {
            existing_hold.as_ref()
        } else {
            run_hold.as_ref()
        }
        .filter(|_| moving.is_some())
        .filter(|_| {
            allowed
                .as_ref()
                .is_none_or(|allowed| allowed.asked.hold_id.is_some())
        })
        .map(|run| run.hold.hold_id.clone());
        let replay_terms_changed = extension_replay.is_some_and(|prior| {
            prior.request.agent_id.as_deref() != agent_id
                || prior.request.project_id.as_deref() != project_id
                || extended
                    .as_ref()
                    .is_some_and(|hold| Some(hold) != prior.request.hold_id.as_ref())
        });
        let mut recovering = match &previous {
            Some(prior) => prior.recovery,
            None => moving.is_some() && extended.is_none() && allowed.is_none(),
        };
        // A renewal that changes nothing only gets the run's hold back. It
        // names the price of the current step, not the terms of the first
        // question, so comparing them would stop a healthy run.
        let renews = moving.is_none() && proposal.run.is_some();
        let placement_id = match &moving {
            Some((run, _)) => run.1.as_str(),
            None => proposal.run_id().unwrap_or(&original.1),
        }
        .to_owned();
        // Both sides have to know the strict form: the tracker to compare, and
        // the runner on this very route to stop for good on a mismatch.
        let outdated = endpoint.as_ref().ok().and_then(|owner| {
            if !owner.accepts_strict_placement() {
                Some(Outdated::SpendingTracker)
            } else {
                (!caller.account_final_on_resume && search.is_none()).then_some(Outdated::Runner)
            }
        });
        let strict = endpoint.is_ok() && outdated.is_none();
        if let Ok(owner) = &endpoint {
            let wait = if allowed.is_some() {
                None
            } else if !linked && caller.spend_check_wait && owner.inconsistent_limits() {
                // After a lost reply only the owner can tell whether a repeat
                // would reuse another login's reservation. A limits-aware
                // owner must also know how to compare the original terms.
                Some(Outdated::SpendingTracker)
            } else if recovering && !owner.accepts_run_estimate() {
                Some(Outdated::SpendingTracker)
            } else if echo.is_none()
                && kept_generation.is_some()
                && previous
                    .as_ref()
                    .is_some_and(|prior| !owner.accepts_unchanged(&prior.request, prior.unpriced))
            {
                Some(Outdated::SpendingTracker)
            } else {
                match previous
                    .as_ref()
                    .map(|prior| (&prior.request, prior.unpriced))
                {
                    Some((asked, _)) if asked.hold_id.is_some() || only_looks_for_hold(asked) => {
                        None
                    }
                    Some((asked, unpriced)) if asked.strict_placement.is_some() => outdated
                        .or_else(|| {
                            (echo.is_none() && !owner.accepts_unchanged(asked, unpriced))
                                .then_some(Outdated::SpendingTracker)
                        }),
                    Some(_) => outdated.filter(|_| moving.is_some()),
                    // The checks of a move follow once its hold is looked for.
                    None => outdated.filter(|_| {
                        moving.is_none()
                            && !renews
                            && self
                                .0
                                .lock()
                                .unwrap()
                                .disputes
                                .contains(&original, owner.module())
                    }),
                }
            };
            if let Some(outdated) = wait {
                return self.wait_for_update(outdated, continuation, billing, proposal, allocate);
            }
        }
        let compare_card = strict_card.zip(live.as_ref()).filter(|_| strict);
        let card_quote = compare_card.and_then(|(card, live)| {
            card.request
                .est_covers
                .as_ref()
                .and_then(|_| live.whole_run_quote(now))
        });
        let quote_run = replay.is_none()
            && extended.is_none()
            && !search_run_form.as_ref().is_some_and(Option::is_some)
            && allowed.as_ref().map_or_else(
                || {
                    !continuation
                        && proposal.run.is_none()
                        && endpoint
                            .as_ref()
                            .is_ok_and(|owner| owner.accepts_run_estimate())
                },
                // Recheck the same scope when settings changed during the call.
                |prior| prior.asked.est_covers.is_some(),
            );
        let run_quote = quote_run
            .then(|| {
                compare_card
                    .map_or(&proposal, |(_, live)| live)
                    .whole_run_quote(now)
            })
            .flatten();
        let prices_step = (compare_card.is_some() && card_quote.is_none())
            || (replay.is_none() && run_quote.is_none());
        let profiles = task_profile_refresh::cache().published_snapshot();
        // After a restart a pending card may exist only at the Tracker. Quoting
        // before login prices or the usage history load can turn an unchanged
        // retry into a permanent refusal. A loaded catalog with no price is
        // different: keep the ordinary unpriced spending check.
        if saved_request.is_none()
            && echo.is_none()
            && strict
            && !renews
            && extended.is_none()
            && (replay.is_none() || strict_card.is_some())
        {
            let missing = if !live.as_ref().unwrap_or(&proposal).login_prices_loaded {
                Some("login prices")
            } else if prices_step && profiles.is_none() {
                Some("the usage history for step prices")
            } else {
                None
            };
            if let Some(missing) = missing {
                settle_unused!(self.release_unused(store, &turn, &original, allowed));
                return Attempt::Answered(R::refused(choice_attempt::prices_pending(missing)));
            }
        }
        let covered_quote =
            if let (true, Some(card), Some(live)) = (strict, strict_card, live.as_ref()) {
                match live.covered_quote(
                    card,
                    agent_id,
                    project_id,
                    now,
                    choice_omits,
                    card_quote,
                    profiles.as_deref(),
                    caller,
                ) {
                    Ok(Some(quote)) => {
                        // The hold stays under the id of the run that was asked about.
                        proposal = Proposal {
                            decision_id: proposal.decision_id,
                            run: proposal.run,
                            ..live.clone()
                        };
                        Some(quote)
                    }
                    Ok(None) => {
                        return self.refuse_placement(
                            &original,
                            &card.request,
                            card_owner.as_deref().or_else(|| {
                                endpoint.as_ref().ok().map(transport::Endpoint::module)
                            }),
                            moving.is_some(),
                            proposal.decision_id,
                            continuation,
                            allocate,
                        );
                    }
                    Err(tier) => return Attempt::Answered(R::refused(missing_quote(tier))),
                }
            } else {
                None
            };
        let prior_question = (saved_request.clone(), replay);
        let asked_output = if saved_request.is_some() {
            saved_output
        } else {
            replay
                .map(|prior| prior.estimate)
                .or_else(|| allowed.as_ref().map(|prior| prior.estimate))
                .and_then(|estimate| estimate.output_tokens)
        };
        let (mut request, mut unpriced, mut estimate, new_quote) = match prior_question {
            (Some((request, unpriced)), _) => {
                let estimate = Estimate {
                    rule: estimate::UNPRICED_MINIMUM_RULE,
                    nanos: (!unpriced).then_some(request.est_cost_nanos),
                    output_tokens: saved_output,
                };
                (request, unpriced, estimate, None)
            }
            (None, Some(prior)) => (prior.request.clone(), prior.unpriced, prior.estimate, None),
            (None, None) => {
                // Budget matches priced spend to the original run id. Under
                // budget/v1's repeat rule, a no-hold allow is checked again, but
                // an allow that placed a hold (even if we timed out) replays it.
                // So a renewal that keeps its sign-in repeats the run's own
                // question and adds nothing. A move whose run has no hold asks
                // under the run's id too, where the run's spend is matched.
                let request_id = placement_id;
                // A known hold gets a framed move id instead of this run id.
                if extended.is_none()
                    && (request_id.is_empty()
                        || request_id.len() > 128
                        || !request_id.bytes().all(|byte| (0x21..=0x7e).contains(&byte)))
                {
                    settle_unused!(self.release_unused(store, &turn, &original, allowed));
                    return Attempt::Answered(R::refused(Refusal::invalid_request(
                        "admission_id",
                        "a spending admission id must be 1–128 printable ASCII bytes",
                    )));
                }
                let (quote, whole_run) = match run_quote {
                    Some(quote) => (quote, true),
                    None => {
                        match self.step_quote(&proposal, now, profiles.as_deref(), asked_output) {
                            Ok(quote) => (quote, false),
                            Err(tier) => {
                                let refusal = missing_quote(tier);
                                settle_unused!(
                                    self.release_unused(store, &turn, &original, allowed)
                                );
                                return Attempt::Answered(R::refused(refusal));
                            }
                        }
                    }
                };
                let estimate = quote.estimate;
                let nanos = estimate.nanos.unwrap_or(estimate::UNPRICED_MINIMUM_NANOS);
                let mut request = VerdictRequest::new(request_id, Kind::Model, nanos);
                if whole_run {
                    request = request.with_est_covers(EstCovers::Run);
                }
                request.decision_id = Some(
                    if surface == Surface::RoutingV1 {
                        proposal.select_id.as_ref().unwrap_or(&proposal.decision_id)
                    } else {
                        &proposal.decision_id
                    }
                    .clone(),
                );
                request.credential_id = Some(proposal.credential_id.clone());
                request.agent_id = agent_id.map(str::to_owned);
                request.project_id = project_id.map(str::to_owned);
                request.hold_id = extended;
                if !whole_run && request.hold_id.is_none() {
                    request.run = search_run_form
                        .clone()
                        .or_else(|| allowed.as_ref().map(|prior| prior.asked.run.clone()))
                        .unwrap_or_else(|| {
                            if choice_form
                                .map(|form| form.placement_run)
                                .unwrap_or_else(|| {
                                    endpoint
                                        .as_ref()
                                        .is_ok_and(|owner| owner.accepts_placement_run())
                                })
                            {
                                proposal.placement_run(caller)
                            } else {
                                None
                            }
                        });
                }
                request.card = if search.is_some() && !final_search_question {
                    Some(CardPolicy::Never)
                } else if final_search_question {
                    None
                } else {
                    card
                };
                (request, estimate.nanos.is_none(), estimate, Some(quote))
            }
        };
        // An unanswered question can still open a card, so use the current
        // continuation's choice without changing the saved terms or request id.
        // An open card keeps the original question.
        if continuation && kept_generation.is_some() && replay.is_some() {
            request.card = card;
        }
        if let Some(omitted) = choice_omits {
            unpriced = omitted;
        }
        // A replay can come back on a route with a different declaration set.
        // Capture the paid terms even if this caller cannot receive a choice.
        let mut paid = replay
            .filter(|prior| prior.request.strict_placement.is_none())
            .and_then(|prior| prior.paid.clone())
            .or_else(|| {
                let quote = new_quote.or(covered_quote).or_else(|| {
                    request
                        .est_covers
                        .as_ref()
                        .and_then(|_| proposal.whole_run_quote(now))
                        .or_else(|| {
                            proposal
                                .step_quote_with_output(
                                    now,
                                    profiles.as_deref(),
                                    asked_output,
                                    || {},
                                )
                                .ok()
                        })
                })?;
                Some(
                    first_wait::PaidTerms::new(
                        &proposal,
                        quote,
                        now,
                        choice_digest::Scope {
                            agent: request.agent_id.as_deref(),
                            project: request.project_id.as_deref(),
                        },
                        endpoint
                            .as_ref()
                            .is_ok_and(transport::Endpoint::omits_estimate_for_all_placements),
                    )
                    .with_placement_run(request.run.is_some()),
                )
            });
        if let (Some(terms), Some(omitted)) = (&mut paid, choice_omits) {
            terms.keep_lookup_form(omitted);
        }
        let wait_refusal =
            |terms: Option<&first_wait::PaidTerms>, retry_after_ms, lookup, unpriced| {
                if let Some(echo) = echo {
                    return super::spending_choice::unsettled(retry_after_ms, echo.choice.clone());
                }
                terms
                    .filter(|_| spending_unsettled)
                    .and_then(|terms| {
                        terms.refusal(
                            &original,
                            params,
                            selection,
                            lookup,
                            unpriced,
                            retry_after_ms,
                        )
                    })
                    .unwrap_or_else(|| self.approval_owner_changed(&original, caller))
            };

        // An answer under the run's own id can be about an older key, so look
        // for the hold first and let a question of its own check the new key.
        let mut recovered = None;
        let mut lookup_allowed = false;
        let mut pending = None;
        if let Some((run, _)) = moving.as_ref().filter(|_| recovering) {
            let expected = binding.lock().unwrap().clone();
            let repeated_lookup = previous.as_ref().filter(|prior| {
                expected.effective.is_none() || only_looks_for_hold(&prior.request)
            });
            let (question, mut unpriced_question) = match repeated_lookup {
                Some(prior) => (prior.request.clone(), prior.unpriced),
                None => (recovery_question(&run.1, &request), false),
            };
            let lookup_paid = repeated_lookup.and_then(|prior| prior.paid.as_ref());
            let _extension = if let (Ok(endpoint), Some(hold)) = (&endpoint, &question.hold_id) {
                let Some(pin) = self.pin_extension(store, endpoint.module(), hold) else {
                    return Attempt::Answered(R::refused(unavailable(&|| {
                        self.release_refusal(&original, caller, None)
                    })));
                };
                Some(pin)
            } else {
                None
            };
            let (owner, reply, mut observation) = Box::pin(self.1.guarded_verdict(
                endpoint.clone(),
                &question,
                &mut unpriced_question,
                deadline,
                echo.is_some() || kept_generation.is_some() || question.strict_placement.is_some(),
                attempt_generation,
                hooks,
            ))
            .await;
            if observation.unavailable.as_deref() == Some(transport::CHOICE_CHANGED)
                || older_card_returned.load(Ordering::Relaxed)
                || earlier_card_in_reply(owner.as_ref(), &observation)
            {
                return reproposed_reply
                    .lock()
                    .unwrap()
                    .take()
                    .map(Attempt::Answered)
                    .or_else(retry_choice)
                    .expect("only a choice can veto the send");
            }
            if let Some(Verdict::Wait { retry_after_ms, .. }) =
                reply.as_ref().map(|reply| &reply.verdict)
            {
                observation.wait_for_final_save(deadline).await;
                self.sync_kept_generation();
                self.forget_kept(kept_scope);
                return Attempt::Answered(R::refused(wait_refusal(
                    lookup_paid.or(paid.as_ref()),
                    *retry_after_ms,
                    only_looks_for_hold(&question),
                    unpriced_question,
                )));
            }
            pending = observation.approval.take();
            let lookup_allow = matches!(
                reply.as_ref().map(|reply| &reply.verdict),
                Some(Verdict::Allow { .. })
            );
            let accepted_generation = observation.learning.accepted_generation;
            let current_lookup = owner
                .as_ref()
                .is_some_and(|endpoint| self.1.is_current(endpoint))
                && !self.superseded_allow(caller, accepted_generation);
            if let (
                Some(endpoint),
                Some(Verdict::Allow {
                    hold_id: Some(id),
                    hold_expires_at_ms,
                }),
            ) = (&owner, reply.as_ref().map(|reply| &reply.verdict))
            {
                let hold = BudgetHold::new(id, hold_expires_at_ms.unwrap_or_default())
                    .with_owner(endpoint.module());
                let terms = ApprovedTerms::new(&proposal, &request, unpriced);
                if let Some(refusal) = self
                    .refuse_released_allow(
                        store, &turn, &original, caller, endpoint, &question, &hold, &terms, false,
                    )
                    .await
                {
                    return Attempt::Answered(R::refused(
                        echo.map_or(refusal, |echo| echo.unavailable(self)),
                    ));
                }
            }
            let resolution = lookup_allow
                .then(|| self.verdict_resolution(&owner, &reply, &mut observation))
                .flatten()
                .filter(resolves_own_question);
            let found = match reply.as_ref().map(|reply| &reply.verdict) {
                Some(Verdict::Allow {
                    hold_id,
                    hold_expires_at_ms,
                }) if current_lookup => {
                    let Some(endpoint) = owner.as_ref() else {
                        unreachable!("checked lookup issuer")
                    };
                    let hold = match (hold_id, hold_expires_at_ms) {
                        (Some(id), Some(expires)) => {
                            Some(BudgetHold::new(id, *expires).with_owner(endpoint.module()))
                        }
                        (None, None) => None,
                        _ => {
                            return self.refuse_run_hold(
                                &original,
                                caller,
                                moves::HoldRejected::OtherOwner,
                            )
                        }
                    };
                    Ok((hold, owner))
                }
                Some(Verdict::Allow {
                    hold_id,
                    hold_expires_at_ms,
                }) => {
                    // A superseded first discovery still binds its run, but
                    // cannot change a binding or authorize any later question.
                    if let (None, Some(endpoint), Some(id), Some(expires)) =
                        (&expected.effective, &owner, hold_id, hold_expires_at_ms)
                    {
                        settle_unused!(self.discard_superseded_hold(
                            store,
                            endpoint,
                            ReturnHold::new(
                                BudgetHold::new(id, *expires).with_owner(endpoint.module()),
                                Exposure::MayHaveBeenSent
                            ),
                            &original,
                            &question,
                            Some(run),
                            watch.as_ref(),
                            &turn,
                            ApprovedTerms::new(&proposal, &request, unpriced),
                        ));
                    }
                    return hold_rejected(moves::HoldRejected::OtherOwner);
                }
                _ => Err((owner, reply, observation)),
            };
            match found {
                Ok((hold, owner)) => {
                    if owner
                        .as_ref()
                        .is_some_and(|owner| !check_send(owner.module()))
                    {
                        if let Some(resolution) = resolution {
                            settle_resolution!(self.save_resolution(store, &turn, resolution));
                        }
                        return Attempt::Answered(R::refused(unavailable(&|| {
                            self.approval_owner_changed(&original, caller)
                        })));
                    }
                    let Some(endpoint) = owner.as_ref() else {
                        unreachable!("checked lookup issuer")
                    };
                    let saved = if let (None, Some(first)) = (&expected.effective, &hold) {
                        if !expected.agrees_with(&self.0.lock().unwrap().stamp_binding(store, run))
                        {
                            return hold_rejected(moves::HoldRejected::OtherOwner);
                        }
                        let saved = save_recovered!(self.save_run_hold(
                            store,
                            &turn,
                            run,
                            &original,
                            first,
                            watch.as_ref()
                        ));
                        if let Err(rejected) = self.keep_for_run(
                            store,
                            run,
                            first,
                            Some(endpoint.clone()),
                            watch.as_ref(),
                        ) {
                            return hold_rejected(rejected);
                        }
                        saved
                    } else {
                        save_recovered!(self.change_lookup_binding(
                            store,
                            &turn,
                            run,
                            &expected,
                            endpoint,
                            hold.as_ref(),
                            watch.as_ref()
                        ))
                    };
                    if saved {
                        verdict_window.saved_record();
                    }
                    let kept = {
                        let state = self.0.lock().unwrap();
                        let current = state.stamp_binding(store, run);
                        let settled = hold.as_ref().map_or_else(
                            || {
                                current
                                    .effective
                                    .as_ref()
                                    .is_none_or(|bound| bound.row.hold_id.is_none())
                            },
                            |hold| {
                                current
                                    .effective
                                    .as_ref()
                                    .is_some_and(|bound| bound.matches(hold))
                            },
                        );
                        (settled && self.1.is_current(endpoint)).then(|| {
                            *binding.lock().unwrap() = current;
                            state.live_run_hold(store, run)
                        })
                    };
                    let Some(kept) = kept else {
                        return hold_rejected(moves::HoldRejected::OtherOwner);
                    };
                    lookup_allowed = true;
                    if attempt_generation.is_some() {
                        // A readable reply from one of several owners can itself select
                        // the tracked owner. The next send still checks this generation.
                        attempt_generation = accepted_generation.or(attempt_generation);
                    }
                    recovering = false;
                    let found_hold = hold.as_ref().map(|hold| hold.hold_id.clone());
                    request.hold_id = found_hold.clone();
                    if continuation {
                        existing_hold = kept;
                    } else {
                        run_hold = kept;
                    }
                    if let Some(resolution) = resolution {
                        settle_resolution!(
                            verdict_window.save(self.save_resolution(store, &turn, resolution))
                        );
                    }
                    if let Some(echo) = echo {
                        if !self.choice_separate(
                            store,
                            echo,
                            &proposal,
                            Some(run),
                            endpoint.module(),
                            own_card.as_ref(),
                            found_hold.as_deref(),
                            None,
                        ) {
                            return Attempt::Answered(R::refused(echo.retry()));
                        }
                    }
                    // The run's ID may already name a placement on the old key.
                    // Only ask if the owner can compare the placement terms.
                    if let Some(outdated) = outdated.filter(|_| found_hold.is_none()) {
                        return self.wait_for_update(
                            outdated,
                            continuation,
                            billing,
                            proposal,
                            allocate,
                        );
                    }
                    self.note_allowed(
                        &original.0,
                        &question,
                        owner.as_ref().map(transport::Endpoint::module),
                        found_hold.as_deref(),
                    );
                    self.forget_recovery(&original, &question.request_id);
                    self.sync_kept_generation();
                    if caller.spend_check_wait {
                        self.forget_kept(kept_scope);
                    }
                    if self
                        .1
                        .endpoint()
                        .is_ok_and(|owner| owner_changed(owner.module(), None))
                    {
                        return Attempt::Answered(R::refused(unavailable(&|| {
                            spending_owner_changed(caller.spend_check_wait)
                        })));
                    }
                }
                Err(unanswered) => {
                    if let Some(prior) = lookup_paid {
                        paid = Some(prior.clone());
                    }
                    request = question;
                    unpriced = unpriced_question;
                    recovered = Some(unanswered);
                }
            }
        }

        let places = replay.is_none() && recovered.is_none() && request.hold_id.is_none();
        if places
            && saved_request.is_none()
            && !renews
            // Compare an answer that is already here with the question it got.
            && allowed.as_ref().map_or(strict, |allowed| {
                allowed.asked.strict_placement.is_some()
            })
        {
            request = request.with_strict_placement();
        }
        if let Some((run, step)) = moving
            .as_ref()
            .filter(|_| replay.is_none() && request.hold_id.is_some())
        {
            request.request_id = extension_id(
                run,
                *step,
                &request,
                estimate.nanos,
                proposal.chosen_tier.as_deref(),
                proposal.uses_paid_credits,
            );
        }
        let quoted_estimate = estimate;
        let mut first_step_nanos = if saved_request.is_some() {
            saved_first_step
        } else {
            proposal.asked_first_step(&request, quoted_estimate)
        };
        let _ = sent_terms.set(key_search::QuoteTerms {
            unit_rates,
            first_step_nanos,
            output_tokens: quoted_estimate.output_tokens,
        });
        let asked_unpriced = unpriced;
        let carried_generation = allowed.as_ref().and_then(|allowed| allowed.generation);
        let carried_binding = allowed.as_ref().map(|allowed| allowed.binding.clone());
        let mut run_hold_pin = allowed
            .as_ref()
            .and_then(|allowed| allowed.run_hold_pin.clone());
        let carried_allow = allowed.is_some();
        let carried_ask = allowed.as_ref().map(|allowed| allowed.asked.clone());
        let carried_run = allowed
            .as_ref()
            .and_then(|allowed| allowed.proposal.run_id())
            .map(|id| (original.0.clone(), id.to_owned()));
        let carried_watch = allowed.as_ref().and_then(|allowed| allowed.watch.clone());
        let mut recovery_flight = allowed
            .as_ref()
            .and_then(|allowed| allowed.recovery_flight.clone());

        let carried_unused = allowed.as_ref().is_some_and(|allowed| allowed.releasable);
        let exposure = allowed.as_ref().map_or_else(
            || {
                Exposure::placement(
                    &request,
                    &original,
                    !continuation && !renews && watched_run.is_none() && echo.is_none(),
                    (saved_request.is_none()
                        && replay.is_none()
                        && !open_ordinary_card
                        && !reconstructing_placement)
                        || (saved_request.is_some()
                            && search
                                .as_ref()
                                .is_some_and(|search| search.lock().unwrap().revision.is_some())),
                )
            },
            |allowed| allowed.hold.exposure,
        );
        let mut carried_resolution = None;
        let checks_with_tracker = endpoint.is_ok();
        let (endpoint, mut reply, mut observation) = match (allowed, recovered) {
            (Some(allowed), _) => {
                let terms = ApprovedTerms::new(&allowed.proposal, &allowed.asked, allowed.unpriced);
                if let Some(refusal) = self
                    .refuse_released_allow(
                        store,
                        &turn,
                        &original,
                        caller,
                        &allowed.endpoint,
                        &allowed.asked,
                        &allowed.hold.hold,
                        &terms,
                        allowed.releasable,
                    )
                    .await
                {
                    return Attempt::Answered(R::refused(refusal));
                }
                let change = (!self.superseded_allow(caller, allowed.generation))
                    .then(|| allowed.mismatch(&proposal, &request, unpriced))
                    .flatten();
                if let Some(change) = change {
                    settle_unused!(self.release_unused(store, &turn, &original, Some(allowed)));
                    return Attempt::Answered(R::refused(change.into()));
                }
                let allowed = *allowed;
                carried_resolution = allowed.resolution;
                unpriced = allowed.unpriced;
                estimate = allowed.estimate;
                first_step_nanos = allowed.hold.hold.first_step_nanos;
                let hold = Verdict::Allow {
                    hold_id: Some(allowed.hold.hold.hold_id),
                    hold_expires_at_ms: Some(allowed.hold.hold.expires_at_ms),
                };
                (
                    Some(allowed.endpoint),
                    Some(VerdictReply::new(hold)),
                    transport::Observation::default(),
                )
            }
            (None, Some(answer)) => answer,
            (None, None) => {
                #[cfg(test)]
                self.1.before_final_send();
                let _extension = if let (Ok(endpoint), Some(hold)) = (&endpoint, &request.hold_id) {
                    let Some(pin) = self.pin_extension(store, endpoint.module(), hold) else {
                        return Attempt::Answered(R::refused(unavailable(&|| {
                            self.release_refusal(&original, caller, None)
                        })));
                    };
                    Some(pin)
                } else {
                    None
                };
                Box::pin(self.1.guarded_verdict(
                    endpoint,
                    &request,
                    &mut unpriced,
                    deadline,
                    saved_request.is_some()
                        || echo.is_some()
                        || kept_placement.is_some()
                        || extension_replay.is_some()
                        || replay.is_some_and(|prior| {
                            prior.request.strict_placement.is_some() || prior.request.run.is_some()
                        }),
                    attempt_generation,
                    hooks,
                ))
                .await
            }
        };
        if observation.unavailable.as_deref() == Some(transport::CHOICE_CHANGED)
            || older_card_returned.load(Ordering::Relaxed)
            || earlier_card_in_reply(endpoint.as_ref(), &observation)
        {
            return reproposed_reply
                .lock()
                .unwrap()
                .take()
                .map(Attempt::Answered)
                .or_else(retry_choice)
                .expect("only a choice can veto the send");
        }
        if let Some(Verdict::Wait { retry_after_ms, .. }) =
            reply.as_ref().map(|reply| &reply.verdict)
        {
            observation.wait_for_final_save(deadline).await;
            self.sync_kept_generation();
            self.forget_kept(kept_scope);
            let refusal = wait_refusal(paid.as_ref(), *retry_after_ms, false, unpriced);
            if let Some(search) = &search {
                if after_search_refusal {
                    self.keep_search_choice(&original, &search.lock().unwrap(), &refusal);
                } else {
                    self.forget_search(&original);
                }
            }
            return Attempt::Answered(R::refused(refusal));
        }
        let damage_causes = observation.damage_causes.take();
        let with_damage =
            |refusal| tracker_damage::with_causes(refusal, caller, damage_causes.as_ref());
        if after_search_refusal && reply.is_none() {
            return Attempt::Answered(R::refused(key_search::unavailable_with_causes(
                caller,
                damage_causes.as_ref(),
            )));
        }
        if observation.unavailable.as_deref() == Some(transport::PLACEMENT_DESCRIPTION_CHANGED) {
            return Attempt::Answered(R::refused(spending_owner_changed(caller.spend_check_wait)));
        }
        if observation.requires_tracker_update() {
            return self.wait_for_update(
                Outdated::SpendingTracker,
                continuation,
                billing,
                proposal,
                allocate,
            );
        }
        // A reply about a resolved card is not permission to proceed without a verdict.
        if observation.resolved_approval {
            return Attempt::Answered(R::refused(unavailable(&|| {
                with_damage(self.release_refusal(&original, caller, None))
            })));
        }
        if pending.is_none() {
            pending = observation.approval.take();
        }
        if let (Some(save), Some(owner), Some(Verdict::Pending { card_id, limit })) = (
            &pending,
            &endpoint,
            reply.as_ref().map(|reply| &reply.verdict),
        ) {
            save.verify_terms(Standing {
                terms: QuestionTerms {
                    proposal: proposal.clone(),
                    request: request.clone(),
                    unpriced,
                    estimate: quoted_estimate,
                    paid: paid.clone(),
                    recovery: recovering,
                },
                owner: owner.module().to_owned(),
                card_id: Some(card_id.clone()),
                selection: selection.map(str::to_owned),
                limit_resets_at_ms: limit.resets_at_ms,
            });
        }
        let mut resolution = carried_resolution
            .or_else(|| self.verdict_resolution(&endpoint, &reply, &mut observation))
            .filter(resolves_own_question);
        let unexpected_card = matches!(
            reply.as_ref().map(|reply| &reply.verdict),
            Some(Verdict::Ask { .. })
        );
        let readable =
            observation.learning.accepted_generation.is_some() || observation.learning.superseded;
        let failed_after_save = reply.is_none() && verdict_window.failed_after_save(&observation);
        if readable {
            self.sync_kept_generation();
        }
        let accepted_generation = if carried_allow {
            carried_generation
        } else {
            observation.learning.accepted_generation
        };
        let stale_allow = matches!(
            reply.as_ref().map(|reply| &reply.verdict),
            Some(Verdict::Allow { .. })
        ) && (self.superseded_allow(caller, accepted_generation)
            || ((echo.is_some() || search.is_some())
                && endpoint
                    .as_ref()
                    .is_some_and(|endpoint| !self.1.is_current(endpoint))));
        let mut paid_binding = watched_run.map(|run| {
            let asked = carried_ask.as_ref().unwrap_or(&request);
            bound_hold::Paid {
                stamp: carried_binding.unwrap_or_else(|| binding.lock().unwrap().clone()),
                hold: None,
                exact: asked.hold_id.is_none() && asked.request_id == run.1,
                renewal: renewal && renews && carried_run.as_ref().is_none_or(|old| old == run),
            }
        });
        // A superseded allow can't become a grant by falling through to the
        // usual outage policy, including when it was the earlier lookup.
        let superseded = stale_allow
            || (lookup_allowed && self.superseded_allow(caller, attempt_generation))
            || (kept_generation.is_some() && observation.superseded_before_send);
        let approved_terms = ApprovedTerms::new(
            &proposal,
            carried_ask.as_ref().unwrap_or(&request),
            unpriced,
        );
        if let (
            Some(endpoint),
            Some(Verdict::Allow {
                hold_id: Some(id),
                hold_expires_at_ms,
            }),
        ) = (&endpoint, reply.as_ref().map(|reply| &reply.verdict))
        {
            let hold = BudgetHold::new(id, hold_expires_at_ms.unwrap_or_default())
                .with_owner(endpoint.module());
            if let Some(refusal) = self
                .refuse_released_allow(
                    store,
                    &turn,
                    &original,
                    caller,
                    endpoint,
                    carried_ask.as_ref().unwrap_or(&request),
                    &hold,
                    &approved_terms,
                    if carried_allow {
                        carried_unused
                    } else {
                        watched_run.is_none()
                    },
                )
                .await
            {
                return Attempt::Answered(R::refused(
                    echo.map_or(refusal, |echo| echo.unavailable(self)),
                ));
            }
            let asked = carried_ask.as_ref().unwrap_or(&request);
            if watched_run.is_some() && hold_expires_at_ms.is_none() {
                return hold_rejected(moves::HoldRejected::OtherOwner);
            }
            if let Some(paid) = &mut paid_binding {
                if hold_expires_at_ms.is_some() {
                    paid.hold = Some(hold.clone());
                }
            }
            if let (false, Some(run), Some(paid)) = (stale_allow, watched_run, &paid_binding) {
                let current = self.0.lock().unwrap().stamp_binding(store, run);
                if !paid.stamp.agrees_with(&current)
                    || paid.update(run, current.effective.as_ref()).is_err()
                    || (carried_allow && carried_run.as_ref().is_some_and(|old| old != run))
                {
                    return hold_rejected(moves::HoldRejected::OtherOwner);
                }
                if run_hold_pin.is_none() {
                    // This is the run's hold even if its grant is refused.
                    // Keep a release queued after acceptance from excluding it
                    // before the writer can record the grant or binding.
                    let Some(pin) = self.pin_extension(store, hold.owner(), &hold.hold_id) else {
                        return hold_rejected(moves::HoldRejected::Excluded);
                    };
                    run_hold_pin = Some(Arc::new(pin));
                }
            }
            if let Some(run) = watched_run.filter(|run| {
                !stale_allow
                    && recovery_flight.is_none()
                    && asked.hold_id.is_none()
                    && asked.request_id == run.1
                    && hold_expires_at_ms.is_some()
                    && paid_binding.as_ref().is_some_and(|paid| {
                        paid.stamp
                            .effective
                            .as_ref()
                            .is_none_or(|bound| bound.row.hold_id.is_none())
                    })
            }) {
                match self.accept_paid_recovery(
                    store,
                    run,
                    &original,
                    &hold,
                    endpoint,
                    watch.as_ref(),
                    paid_binding.as_ref().map(|paid| &paid.stamp),
                ) {
                    Ok(flight) => recovery_flight = Some(flight),
                    Err(rejected) => {
                        if matches!(rejected, moves::HoldRejected::RunEnded) {
                            if let Some(resolution) = resolution.take() {
                                settle_resolution!(self.save_resolution(store, &turn, resolution));
                            }
                        }
                        return hold_rejected(rejected);
                    }
                }
            }
        }
        if !stale_allow
            && matches!(
                reply.as_ref().map(|reply| &reply.verdict),
                Some(Verdict::Allow { .. })
            )
        {
            if let (Some(run), Some(paid)) = (watched_run, &paid_binding) {
                if !paid
                    .stamp
                    .agrees_with(&self.0.lock().unwrap().stamp_binding(store, run))
                {
                    return hold_rejected(moves::HoldRejected::OtherOwner);
                }
            }
        }
        observation.wait_for_final_save(deadline).await;
        if stale_allow {
            resolution = None;
            if let (
                Some(endpoint),
                Some(VerdictReply {
                    verdict:
                        Verdict::Allow {
                            hold_id: Some(id),
                            hold_expires_at_ms: Some(expires),
                        },
                    ..
                }),
            ) = (&endpoint, reply.take())
            {
                if !paid_binding
                    .as_ref()
                    .is_some_and(|paid| paid.stamp.effective.is_some())
                {
                    settle_unused!(self.discard_superseded_hold(
                        store,
                        endpoint,
                        ReturnHold::new(
                            BudgetHold::new(id, expires).with_owner(endpoint.module()),
                            exposure
                        ),
                        &original,
                        carried_ask.as_ref().unwrap_or(&request),
                        if carried_allow {
                            if continuation {
                                Some(&original)
                            } else {
                                carried_run.as_ref()
                            }
                        } else {
                            moving.as_ref().map(|(run, _)| run).or(run_key.as_ref())
                        },
                        carried_watch.as_ref().or(watch.as_ref()),
                        &turn,
                        approved_terms.clone(),
                    ));
                }
            }
        }
        let mut failed_refusal_save = false;
        if matches!(
            reply.as_ref().map(|reply| &reply.verdict),
            Some(Verdict::Refuse { .. })
        ) {
            if let Some(resolution) = resolution.take() {
                // A failed resolution must not turn a readable refusal into permission.
                failed_refusal_save = self
                    .save_resolution(store, &turn, resolution)
                    .await
                    .is_err();
            }
        }
        let answered_owner = endpoint.as_ref().map(transport::Endpoint::module);
        let current = self.1.endpoint().ok();
        let approval_conflict = answered_owner.is_some_and(|issuer| {
            if matches!(
                reply.as_ref().map(|reply| &reply.verdict),
                Some(Verdict::Allow { .. })
            ) {
                return !check_send(issuer);
            }
            self.0
                .lock()
                .unwrap()
                .approvals
                .other_issuer(&original, watched_run, issuer)
        });
        let mut change = approval_conflict
            || current.as_ref().is_some_and(|owner| {
                let allowed_owner = reply.as_ref().and_then(|reply| match &reply.verdict {
                    Verdict::Allow {
                        hold_id: Some(_),
                        hold_expires_at_ms: Some(_),
                    }
                    | Verdict::Pending { .. }
                    | Verdict::Ask { .. } => answered_owner,
                    _ => None,
                });
                owner_changed(owner.module(), allowed_owner)
            });
        if failed_refusal_save {
            change = false;
        }
        // A pending continuation stores its answer and issuer together. Other
        // cards must settle here before spending logic can rely on their reply.
        if let Some(save) = pending
            .as_ref()
            .filter(|_| !continuation || change || unexpected_card)
        {
            match verdict_window
                .save(async {
                    if let Some(search) = search
                        .as_ref()
                        .filter(|_| final_search_question && !unexpected_card)
                    {
                        self.save_search_card(store, &turn, &original, search, save)
                            .await
                    } else {
                        self.save_card(store, &turn, save).await
                    }
                })
                .await
            {
                Err(error) => {
                    return Attempt::Answered(R::refused(echo.map_or_else(
                        || self.release_refusal(&original, caller, Some(error)),
                        |echo| echo.unavailable(self),
                    )))
                }
                Ok(false) => {
                    // The card resolved while its pending reply waited for the writer.
                    return Attempt::Answered(R::refused(
                        self.release_refusal(&original, caller, None),
                    ));
                }
                Ok(true) => change |= save.owner_refusal().is_some(),
            }
        }
        if unexpected_card {
            if let (Some(owner), Some(reply)) = (answered_owner, reply.take()) {
                self.withdraw_approval(
                    store,
                    &turn,
                    &original.0,
                    owner,
                    &request.request_id,
                    reply.card_expires_at_ms,
                )
                .await;
            }
        }
        if change
            && !failed_after_save
            && !matches!(
                reply.as_ref().map(|reply| &reply.verdict),
                Some(Verdict::Pending { .. } | Verdict::Ask { .. })
            )
        {
            if let Some(resolution) = resolution.take() {
                settle_resolution!(self.save_resolution(store, &turn, resolution));
            }
            if let (
                false,
                Some(endpoint),
                Some(Verdict::Allow {
                    hold_id: Some(id),
                    hold_expires_at_ms: Some(expires),
                }),
            ) = (
                stale_allow,
                &endpoint,
                reply.as_ref().map(|reply| &reply.verdict),
            ) {
                settle_unused!(self.discard_superseded_hold(
                    store,
                    endpoint,
                    ReturnHold::new(
                        BudgetHold::new(id, *expires).with_owner(endpoint.module()),
                        exposure
                    ),
                    &original,
                    carried_ask.as_ref().unwrap_or(&request),
                    moving.as_ref().map(|(run, _)| run).or(run_key.as_ref()),
                    carried_watch.as_ref().or(watch.as_ref()),
                    &turn,
                    approved_terms.clone(),
                ));
            }
            if search.is_some() {
                return Attempt::Answered(R::refused(key_search::unavailable_with_causes(
                    caller,
                    damage_causes.as_ref(),
                )));
            }
            return Attempt::Answered(R::refused(unavailable(&|| {
                with_damage(self.approval_owner_changed(&original, caller))
            })));
        }
        if caller.spend_check_wait && (readable || reply.is_some()) {
            self.forget_kept(kept_scope);
        }
        if billing && echo.is_none() && checks_with_tracker && reply.is_none() {
            if request.strict_placement.is_some()
                && observation.unavailable.as_deref() == Some(transport::CANNOT_READ_STRICT)
            {
                return self.wait_for_update(
                    Outdated::SpendingTracker,
                    continuation,
                    billing,
                    proposal,
                    allocate,
                );
            }
            // The live replacement needs its own verdict. Silence must not
            // reuse an earlier denial or discard an approval that's still
            // pending with its Tracker.
            if let (true, false, Some(scope), Some(sent)) = (
                caller.spend_check_wait,
                readable,
                kept_scope,
                &observation.question,
            ) {
                self.keep_unanswered(
                    scope,
                    sent,
                    QuestionTerms {
                        proposal,
                        request,
                        unpriced,
                        estimate: quoted_estimate,
                        paid,
                        recovery: recovering,
                    },
                    kept_watch.as_ref(),
                );
            }
            let refusal = if caller.spend_check_wait {
                spend_check_unavailable(caller, damage_causes.as_ref())
            } else {
                Refusal::new(
                    RefusalCode::AccountSelectionUnavailable,
                    "Routing could not check the spending limit. Retry the same account request.",
                )
            };
            return Attempt::Answered(R::refused(refusal));
        }
        let placement = (original.0.clone(), request.request_id.clone());
        let placement_owner = answered_owner.or(current.as_ref().map(transport::Endpoint::module));
        let mismatch = match reply.as_ref().map(|reply| &reply.verdict) {
            Some(Verdict::PlacementMismatch) => true,
            Some(Verdict::Allow { .. } | Verdict::Refuse { .. } | Verdict::Pending { .. }) => false,
            // Silence doesn't take a mismatch back, as it takes back no other
            // refusal. A renewal wasn't part of the dispute.
            _ => {
                request.hold_id.is_none()
                    && !renews
                    && self
                        .0
                        .lock()
                        .unwrap()
                        .disputes
                        .is_open(&placement, placement_owner)
            }
        };
        if mismatch {
            if search.is_some() && !caller.account_final_on_resume {
                self.remember_placement_dispute(&original, &request, placement_owner, false, false);
                return self.wait_for_update(Outdated::Runner, false, false, proposal, allocate);
            }
            return self.refuse_placement(
                &original,
                &request,
                placement_owner,
                moving.is_some(),
                proposal.decision_id,
                continuation,
                allocate,
            );
        }
        if failed_after_save {
            if let (false, Some(scope), Some(sent)) = (
                readable,
                kept_scope.filter(|_| caller.spend_check_wait),
                &observation.question,
            ) {
                self.keep_unanswered(
                    scope,
                    sent,
                    QuestionTerms {
                        proposal,
                        request,
                        unpriced,
                        estimate: quoted_estimate,
                        paid,
                        recovery: recovering,
                    },
                    kept_watch.as_ref(),
                );
            }
            return Attempt::Answered(R::refused(unavailable(&|| {
                self.approval_save_failed(
                &original,
                caller,
                striatum_core::route_state_store::RouteStateStoreError::other(
                    "spending verdict did not settle within the time left after saving spending state",
                ),
            )
            })));
        }
        // An older tracker that took over during the call can't have checked
        // the placement. That isn't the silence of an absent one.
        if !superseded
            && reply.is_none()
            && request.strict_placement.is_some()
            && self
                .1
                .endpoint()
                .is_ok_and(|owner| !owner.accepts_strict_placement())
        {
            return self.wait_for_update(
                Outdated::SpendingTracker,
                continuation,
                billing,
                proposal,
                allocate,
            );
        }
        if let Some(Verdict::Allow {
            hold_id,
            hold_expires_at_ms,
        }) = reply.as_ref().map(|reply| &reply.verdict)
        {
            if extension_replay.is_some()
                && (replay_terms_changed
                    || hold_id
                        .as_ref()
                        .is_some_and(|hold| Some(hold) != request.hold_id.as_ref()))
            {
                if let Some(resolution) = resolution.take() {
                    settle_resolution!(self.save_resolution(store, &turn, resolution));
                }
                let mut state = self.0.lock().unwrap();
                state.refused.remove(&original);
                state.pending_cards.remove(&original, &request.request_id);
                if continuation {
                    state.continuation_pending.remove(&original);
                } else {
                    state.forget_standing(&original);
                }
                return Attempt::Answered(R::refused(Change::Price.into()));
            }
            if let Some(prior) = kept_placement.filter(|_| strict_card.is_none()) {
                let live = live
                    .as_ref()
                    .expect("a kept placement checks the live terms");
                if let Some(refusal) = prior.placement_moved(live, agent_id, project_id, now) {
                    if let Some(resolution) = resolution.take() {
                        settle_resolution!(self.save_resolution(store, &turn, resolution));
                    }
                    // This is the old placement's hold, not an allowance for
                    // the newly chosen login or price. A live run still owns
                    // its own hold even when this particular move fails.
                    if let (Some(endpoint), Some(hold_id), Some(expires)) =
                        (&endpoint, hold_id, hold_expires_at_ms)
                    {
                        if let Some(run) = watched_run.filter(|run| request.request_id == run.1) {
                            let hold =
                                BudgetHold::new(hold_id, *expires).with_owner(endpoint.module());
                            save_recovered!(self.save_run_hold(
                                store,
                                &turn,
                                run,
                                &original,
                                &hold,
                                watch.as_ref()
                            ));
                        }
                        if moving.is_none() && run_key.is_none() && request.request_id == original.1
                        {
                            settle_unused!(self.exclude_unused(
                                store,
                                &turn,
                                &original,
                                &request.request_id,
                                Some(endpoint.clone()),
                                ReturnHold::new(
                                    BudgetHold::new(hold_id, *expires)
                                        .with_owner(endpoint.module()),
                                    exposure
                                ),
                                Some(approved_terms.clone())
                            ));
                        }
                    }
                    self.0.lock().unwrap().refused.remove(&original);
                    return Attempt::Answered(R::refused(refusal));
                }
            }
        }
        if let (
            Some(run),
            Some(endpoint),
            Some(VerdictReply {
                verdict:
                    Verdict::Allow {
                        hold_id: Some(id),
                        hold_expires_at_ms: Some(expires),
                    },
                ..
            }),
        ) = (watched_run, &endpoint, &reply)
        {
            let hold = BudgetHold::new(id, *expires).with_owner(endpoint.module());
            let accepted = if request.hold_id.is_none() && request.request_id == run.1 {
                self.0
                    .lock()
                    .unwrap()
                    .check_arriving_hold(store, run, &hold, watch.as_ref())
            } else {
                self.keep_for_run(store, run, &hold, None, watch.as_ref())
                    .map(|kept| {
                        if continuation {
                            existing_hold = Some(kept);
                        } else {
                            run_hold = Some(kept);
                        }
                    })
            };
            match accepted {
                Ok(()) => {}
                Err(rejected) => {
                    if matches!(rejected, moves::HoldRejected::RunEnded) {
                        if let Some(resolution) = resolution.take() {
                            settle_resolution!(self.save_resolution(store, &turn, resolution));
                        }
                    }
                    return hold_rejected(rejected);
                }
            }
        }
        if estimate.nanos.is_none() && !unpriced {
            estimate = Estimate {
                rule: estimate::UNPRICED_MINIMUM_RULE,
                nanos: Some(estimate::UNPRICED_MINIMUM_NANOS),
                ..estimate
            };
        }
        if let (Some((run, _)), Some(reply), Some(owner)) = (&moving, &reply, answered_owner) {
            // An extension's id names its key, so only the run's own id can
            // have a card for another one.
            recovering |= previous.is_none()
                && request.hold_id.is_none()
                && request.request_id == run.1
                && matches!(reply.verdict, Verdict::Pending { .. })
                && self
                    .0
                    .lock()
                    .unwrap()
                    .is_older_card(&original, &request, reply, owner);
        }
        let (verdict, mut card_expires_at_ms) = reply.map_or((None, None), |reply| {
            (Some(reply.verdict), reply.card_expires_at_ms)
        });
        if (linked || after_search_refusal || (search.is_some() && stale_allow))
            && verdict.is_none()
        {
            return Attempt::Answered(R::refused(key_search::unavailable_with_causes(
                caller,
                damage_causes.as_ref(),
            )));
        }
        if !failed_refusal_save && !change {
            if let (Some(search), Some(Verdict::Refuse { .. })) = (&search, &verdict) {
                let mut progress = search.lock().unwrap().clone();
                let own = match key_search::limit_refusal(verdict.as_ref(), &proposal.credential_id)
                    .map(|limit| progress.refused(&proposal.credential_id, limit))
                    .transpose()
                {
                    Ok(own) => own,
                    Err(_) => {
                        return Attempt::Answered(R::refused(key_search::unavailable(caller)))
                    }
                };
                if final_search_question && !(own == Some(true) && progress.rechecking_final()) {
                    settle_resolution!(Box::pin(
                        self.finish_refused_search(store, &turn, &original, progress, echo)
                    ));
                } else if let Some(own) = own {
                    if !own {
                        return match progress.final_question(card) {
                            Some(final_question) => continue_search(final_question, settings),
                            None => {
                                settle_resolution!(Box::pin(self.finish_refused_search(
                                    store,
                                    &turn,
                                    &original,
                                    progress.clone(),
                                    echo
                                )));
                                Attempt::Answered(progress.finish(caller, None))
                            }
                        };
                    }
                    self.clear_search_choice(&original);
                    let progress = progress.after_own_refusal();
                    if linked && !progress.strict() {
                        settle_resolution!(Box::pin(self.finish_refused_search(
                            store,
                            &turn,
                            &original,
                            progress.clone(),
                            echo
                        )));
                        return Attempt::Answered(progress.finish_legacy(
                            caller,
                            &proposal,
                            settings,
                            &allocate_current,
                        ));
                    }
                    return continue_search(progress, settings);
                }
            }
        }
        let single_placement_exhausted = if search_enabled
            && !on_pin
            && !change
            && search.is_none()
            && caller.reads_spend_keys_exhausted
        {
            match (
                answered_owner,
                key_search::limit_refusal(verdict.as_ref(), &proposal.credential_id),
            ) {
                (Some(issuer), Some(limit @ key_search::LimitRefusal::Own(_))) => {
                    key_search::Progress::first(&proposal, issuer, card, stated_card_never)
                        .is_some_and(|mut progress| {
                            if progress.refused(&proposal.credential_id, limit).is_err() {
                                return false;
                            }
                            let proof = progress.allocation(Some(&proposal.credential_id), None);
                            let current = settings.replaced();
                            let _ = allocate_current(
                                current.as_ref().unwrap_or(settings),
                                Pass::key_search_probe().with_search(Arc::new(proof.clone())),
                            );
                            proof.exhausted.load(Ordering::Relaxed)
                        })
                }
                _ => false,
            }
        } else {
            false
        };
        if let (Some(endpoint), Some(verdict)) = (&endpoint, &verdict) {
            let mut state = self.0.lock().unwrap();
            match verdict {
                Verdict::Allow { .. } => {}
                Verdict::Pending { card_id, .. } | Verdict::Ask { card_id, .. } => {
                    let prior_expiry = state
                        .pending_cards
                        .deadline(&original, &request.request_id, endpoint.module(), card_id)
                        .or_else(|| {
                            let refused = state.refused.get(&original)?;
                            (refused.request_id == request.request_id
                                && refused.limit.card_id.as_ref() == Some(card_id))
                            .then_some(refused.card_expires_at_ms)
                            .flatten()
                        });
                    card_expires_at_ms = prior_expiry.or(card_expires_at_ms);
                    state.pending_cards.insert(
                        original.clone(),
                        request.request_id.clone(),
                        PendingCard {
                            card_id: card_id.clone(),
                            owner: endpoint.module().to_owned(),
                            hold_id: request.hold_id.clone(),
                            run: run_key.clone(),
                            expires_at_ms: card_expires_at_ms,
                        },
                    );
                    state.pending_cards.forget_expired(crate::now_ms());
                }
                _ => {
                    state.pending_cards.remove(&original, &request.request_id);
                }
            }
        }
        let answered = match &verdict {
            Some(Verdict::Refuse { limit }) => Some(SpendLimitReached::new(limit.clone())),
            Some(Verdict::Pending { limit, card_id }) => {
                Some(SpendLimitReached::new(limit.clone()).with_card_id(card_id))
            }
            _ => None,
        };
        let has_answer = answered.is_some() || matches!(verdict, Some(Verdict::Allow { .. }));
        let prior_refusal = change.then(|| self.approval_owner_changed(&original, caller));
        let pending_owner = endpoint
            .as_ref()
            .filter(|_| matches!(verdict, Some(Verdict::Pending { .. })))
            .map(|endpoint| endpoint.module().to_owned());
        let limit = if let Some(limit) = answered {
            if continuation && !change {
                if let Some(save) = &pending {
                    let mut hold = ContinueHold::new(CODE, json!(limit));
                    hold.until_ms = Some(limit.limit.resets_at_ms);
                    let answer = allocate(Pass {
                        search: None,
                        decision_id: proposal.decision_id.clone(),
                        phase: Arc::new(Phase::Continue(
                            ContinueAnswer::Hold(hold),
                            pending_owner.clone(),
                            Some(save.clone()),
                        )),
                    });
                    match verdict_window
                        .save(self.save_card(store, &turn, save))
                        .await
                    {
                        Err(error) => {
                            return Attempt::Answered(R::refused(self.release_refusal(
                                &original,
                                caller,
                                Some(error),
                            )))
                        }
                        Ok(false) => return Attempt::Answered(answer),
                        Ok(true) => {}
                    }
                    if let Some(refusal) = save.owner_refusal().filter(|_| answer.is_error()) {
                        return Attempt::Answered(R::refused(
                            self.last_refusal(&original, crate::now_ms(), caller.spend_check_wait)
                                .map_or(refusal, |limit| self::refusal(&limit, caller)),
                        ));
                    }
                    self.remember_refusal(
                        &original,
                        &request.request_id,
                        &limit,
                        card_expires_at_ms,
                        pending_owner.as_deref(),
                        selection,
                        run_key.clone(),
                        now,
                    );
                    if let Some(owner) = pending_owner {
                        self.0.lock().unwrap().continuation_pending.insert(
                            original,
                            Standing {
                                terms: QuestionTerms {
                                    proposal,
                                    request,
                                    unpriced,
                                    estimate: quoted_estimate,
                                    paid,
                                    recovery: recovering,
                                },
                                owner,
                                card_id: limit.card_id.clone(),
                                selection: selection.map(str::to_owned),
                                limit_resets_at_ms: limit.limit.resets_at_ms,
                            },
                        );
                    }
                    return Attempt::Answered(answer);
                }
            }
            self.remember_refusal(
                &original,
                &request.request_id,
                &limit,
                card_expires_at_ms,
                pending_owner.as_deref(),
                selection,
                run_key.clone(),
                now,
            );
            Some(limit)
        } else if has_answer {
            None
        } else {
            echo.is_none()
                .then(|| self.last_refusal(&original, crate::now_ms(), caller.spend_check_wait))
                .flatten()
        };
        if let Some(echo) = echo.filter(|_| !has_answer) {
            if let (false, Some(scope), Some(sent)) = (readable, kept_scope, &observation.question)
            {
                self.keep_unanswered(
                    scope,
                    sent,
                    QuestionTerms {
                        proposal,
                        request,
                        unpriced,
                        estimate: quoted_estimate,
                        paid,
                        recovery: recovering,
                    },
                    kept_watch.as_ref(),
                );
            }
            return Attempt::Answered(R::refused(echo.unavailable(self)));
        }
        if !has_answer && limit.is_none() {
            // The period of a card's limit is over, so its question is a first
            // one again: nothing keeps this run from going on without an answer.
            let mut state = self.0.lock().unwrap();
            if continuation {
                state.continuation_pending.remove(&original);
            } else {
                state.forget_standing(&original);
            }
        }
        if let Some(limit) = limit {
            // An unpriced extension may have sent the fallback minimum. The
            // card still stands for an unknown price, not a quoted minimum.
            let estimate = if request.hold_id.is_some() {
                quoted_estimate
            } else {
                estimate
            };
            if change {
                if let Some(owner) = pending_owner {
                    let mut state = self.0.lock().unwrap();
                    let standing = Standing {
                        terms: QuestionTerms {
                            proposal,
                            request,
                            unpriced,
                            estimate,
                            paid,
                            recovery: recovering,
                        },
                        owner,
                        card_id: limit.card_id.clone(),
                        selection: selection.map(str::to_owned),
                        limit_resets_at_ms: limit.limit.resets_at_ms,
                    };
                    if continuation {
                        state.continuation_pending.insert(original, standing);
                    } else {
                        state.remember_standing(original, standing);
                    }
                }
                return Attempt::Answered(R::refused(with_damage(
                    prior_refusal
                        .unwrap_or_else(|| spending_owner_changed(caller.spend_check_wait)),
                )));
            }
            if continuation {
                let mut state = self.0.lock().unwrap();
                let issuer = pending_owner.clone().or_else(|| {
                    state
                        .continuation_pending
                        .get(&original)
                        .map(|prior| prior.owner.clone())
                });
                if let Some(owner) = pending_owner {
                    state.continuation_pending.insert(
                        original,
                        Standing {
                            terms: QuestionTerms {
                                proposal: proposal.clone(),
                                request,
                                unpriced,
                                estimate,
                                paid,
                                recovery: recovering,
                            },
                            owner,
                            card_id: limit.card_id.clone(),
                            selection: selection.map(str::to_owned),
                            limit_resets_at_ms: limit.limit.resets_at_ms,
                        },
                    );
                } else if has_answer {
                    state.continuation_pending.remove(&original);
                }
                drop(state);
                let mut hold = ContinueHold::new(CODE, json!(limit));
                hold.until_ms = Some(limit.limit.resets_at_ms);
                return Attempt::Answered(allocate(Pass {
                    search: None,
                    decision_id: proposal.decision_id,
                    phase: Arc::new(Phase::Continue(ContinueAnswer::Hold(hold), issuer, None)),
                }));
            }
            // Without a new answer nothing changes: the runner asks again soon,
            // and that attempt starts under the new settings.
            if let Some(settings) = (has_answer && !failed_refusal_save && search.is_none())
                .then(replaced_settings)
                .flatten()
            {
                // An open card asks about a login that the old settings chose.
                // A missing withdrawal reply or an answer that won the race
                // leaves the original owner responsible for that question.
                if let Some(owner) = pending_owner.as_deref() {
                    let disputed = self
                        .0
                        .lock()
                        .unwrap()
                        .disputes
                        .contains(&(original.0.clone(), request.request_id.clone()), owner);
                    let withdrawn = !disputed
                        && self
                            .withdraw_approval(
                                store,
                                &turn,
                                &original.0,
                                owner,
                                &request.request_id,
                                card_expires_at_ms,
                            )
                            .await;
                    if !withdrawn {
                        self.0.lock().unwrap().remember_standing(
                            original,
                            Standing {
                                terms: QuestionTerms {
                                    proposal,
                                    request,
                                    unpriced,
                                    estimate,
                                    paid,
                                    recovery: recovering,
                                },
                                owner: owner.to_owned(),
                                card_id: limit.card_id.clone(),
                                selection: selection.map(str::to_owned),
                                limit_resets_at_ms: limit.limit.resets_at_ms,
                            },
                        );
                        let error = if self
                            .1
                            .endpoint()
                            .is_ok_and(|current| current.module() != owner)
                        {
                            with_damage(spending_owner_changed(caller.spend_check_wait))
                        } else {
                            refusal(&limit, caller)
                        };
                        return Attempt::Answered(R::refused(error));
                    }
                    self.0
                        .lock()
                        .unwrap()
                        .pending_cards
                        .remove(&original, &request.request_id);
                }
                self.withdraw_question(store, &turn, &original).await;
                return Attempt::SettingsChanged {
                    settings,
                    verdict: Box::new(Reached {
                        search: None,
                        original,
                        turn,
                        allowed: None,
                    }),
                };
            }
            // A run in progress stays on an account that charges credit, for its
            // prompt cache. Once paying is refused, a plan that can take over
            // is better than a stop.
            if let Some(reply) =
                (search.is_none() && echo.is_none() && proposal.on_credit && !failed_refusal_save)
                    .then(|| try_plans(&allocate, &approval_retry))
                    .flatten()
            {
                self.forget_kept(kept_scope);
                self.withdraw_question(store, &turn, &original).await;
                return Attempt::Answered(reply);
            }
            let mut answer = refusal(&limit, caller);
            if single_placement_exhausted
                || (final_search_question
                    && caller.reads_spend_keys_exhausted
                    && search.as_ref().is_some_and(|search| {
                        search.lock().unwrap().final_exhausted(
                            verdict.as_ref(),
                            &proposal,
                            settings,
                            &allocate_current,
                        )
                    }))
            {
                answer.detail.insert("keys_exhausted".into(), true.into());
            }
            let mut state = self.0.lock().unwrap();
            if let Some(owner) = pending_owner {
                state.remember_standing(
                    original,
                    Standing {
                        terms: QuestionTerms {
                            proposal,
                            request,
                            unpriced,
                            estimate,
                            paid,
                            recovery: recovering,
                        },
                        owner,
                        card_id: limit.card_id.clone(),
                        selection: selection.map(str::to_owned),
                        limit_resets_at_ms: limit.limit.resets_at_ms,
                    },
                );
            } else if has_answer {
                state.forget_standing(&original);
            }
            return Attempt::Answered(R::refused(answer));
        }
        if change {
            return Attempt::Answered(R::refused(with_damage(spending_owner_changed(
                caller.spend_check_wait,
            ))));
        }
        if !has_answer && self.approval_blocks(store, &original, watched_run, None) {
            return Attempt::Answered(R::refused(with_damage(
                self.release_refusal(&original, caller, None),
            )));
        }
        if !has_answer
            && watched_run.is_some_and(|run| {
                self.0
                    .lock()
                    .unwrap()
                    .stamp_binding(store, run)
                    .effective
                    .is_some_and(|binding| binding.row.hold_id.is_none())
            })
        {
            return Attempt::Answered(R::refused(with_damage(
                self.approval_owner_changed(&original, caller),
            )));
        }
        if !has_answer
            && caller.spend_check_wait
            && (superseded || !self.may_go_on_without_verdict())
        {
            let on_credit = if kept_generation.is_some() {
                live_on_credit
            } else {
                proposal.on_credit
            };
            if !continuation && on_credit {
                if let Some(reply) = try_plans(&allocate, &approval_retry) {
                    self.forget_kept(kept_scope);
                    return Attempt::Answered(reply);
                }
            }
            if let (false, Some(scope), Some(sent)) = (readable, kept_scope, &observation.question)
            {
                self.keep_unanswered(
                    scope,
                    sent,
                    QuestionTerms {
                        proposal,
                        request,
                        unpriced,
                        estimate: quoted_estimate,
                        paid,
                        recovery: recovering,
                    },
                    kept_watch.as_ref(),
                );
            }
            return Attempt::Answered(R::refused(spend_check_unavailable(
                caller,
                damage_causes.as_ref(),
            )));
        }
        let allowed = matches!(&verdict, Some(Verdict::Allow { .. }));
        let returned_hold_id = match &verdict {
            Some(Verdict::Allow { hold_id, .. }) => hold_id.clone(),
            _ => None,
        };
        let hold = match (verdict, &endpoint) {
            (
                Some(Verdict::Allow {
                    hold_id: Some(id),
                    hold_expires_at_ms: Some(expires),
                }),
                Some(endpoint),
            ) => {
                let mut hold = BudgetHold::new(id, expires).with_owner(endpoint.module());
                if let Some(nanos) =
                    first_step_nanos.filter(|_| !unpriced && request.strict_placement == Some(true))
                {
                    hold = hold.with_first_step_nanos(nanos);
                }
                Some(hold)
            }
            _ => None,
        };
        // Releasing an extension of the still-running original hold would close
        // that hold, not just undo this continuation. The same holds for a
        // renewal that repeated the run's question, and for every hold that a move
        // gets: it is the run's, also when the move fails.
        let releasable = hold
            .as_ref()
            .map(|hold| &hold.hold_id)
            .or_else(|| search.as_ref().and(returned_hold_id.as_ref()))
            .is_some_and(|id| request.hold_id.as_ref() != Some(id))
            && run_key.is_none()
            && moving.is_none();
        let recovery_run = watched_run.filter(|_| recovery_flight.is_some());
        if let Some(settings) = (search.is_none() || !has_answer)
            .then(replaced_settings)
            .flatten()
        {
            let allowed = endpoint.zip(hold).map(|(endpoint, hold)| {
                Box::new(Allowed {
                    binding: paid_binding
                        .as_ref()
                        .map_or_else(bound_hold::Stamp::default, |paid| paid.stamp.clone()),
                    run_hold_pin,
                    endpoint,
                    generation: accepted_generation,
                    hold: ReturnHold::new(hold, exposure),
                    releasable,
                    recovery_run: recovery_run.cloned(),
                    recovery_flight,
                    watch,
                    proposal,
                    asked: request,
                    asked_unpriced,
                    unpriced,
                    estimate,
                    resolution: resolution.take(),
                })
            });
            if let Some(resolution) = resolution.take() {
                settle_resolution!(self.save_resolution(store, &turn, resolution));
            }
            return Attempt::SettingsChanged {
                settings,
                verdict: Box::new(Reached {
                    search: None,
                    original,
                    turn,
                    allowed,
                }),
            };
        }
        let search_grant = search.as_ref().filter(|_| has_answer).map(|search| {
            let progress = search.lock().unwrap();
            progress
                .allocation(None, Some(&proposal.credential_id))
                .for_commit(&progress, &request, unpriced)
        });
        let returned_hold = returned_hold_id.zip(endpoint.as_ref()).map(|(id, issuer)| {
            ReturnHold::new(
                hold.clone()
                    .unwrap_or_else(|| BudgetHold::new(id, 0).with_owner(issuer.module())),
                exposure,
            )
        });
        self.finish_grant(
            finish_grant::Grant {
                store,
                settings,
                search: search_grant,
                choice: echo.filter(|_| saved_request.is_none()).map(|echo| {
                    choice_commit::Request {
                        echo,
                        credentials,
                        generation: accepted_generation,
                        omitted: unpriced,
                        asked_output,
                    }
                }),
                turn: &turn,
                original: original.clone(),
                caller,
                continuation,
                endpoint,
                price_check: extension_replay
                    .map(|prior| prior.estimate)
                    .or_else(|| (billing && has_answer).then_some(quoted_estimate))
                    .map(|estimate| price_check::Check::extension(estimate.nanos, asked_output))
                    .or_else(|| {
                        if !allowed {
                            return None;
                        }
                        if !unpriced && estimate.rule != estimate::UNPRICED_MINIMUM_RULE {
                            return Some(price_check::Check::priced(
                                &proposal,
                                &request,
                                asked_output,
                            ));
                        }
                        // The Tracker allowed a question that had no price,
                        // even if it sent the minimum amount instead. Compare
                        // the grant with what was known when the question was
                        // asked: a price or payer that became known since then
                        // was never approved. A replayed card or a renewal is
                        // different. It repeats an earlier question on purpose,
                        // and its yes stands even if a price is known by now.
                        (!renews && replay.is_none() && request.hold_id.is_none())
                            .then(price_check::Check::unpriced)
                    }),
                proposal,
                request,
                returned_hold,
                hold,
                estimate,
                run_hold,
                existing_hold,
                saved_owner: saved_owner.as_deref(),
                card_owner: card_owner.as_deref(),
                has_answer,
                releasable,
                resolution,
                paid_binding,
                run_key: run_key.clone(),
                watched_run,
                moving: moving.is_some(),
                kept_scope,
                recovery_run,
                recovery_flight,
                watch: watch.as_ref(),
                approved_terms,
                unavailable: observation.unavailable,
            },
            &allocate_current,
        )
        .await
    }

    /// Have paid work wait until the modules can check it safely.
    fn wait_for_update<R: AllocationReply>(
        &self,
        outdated: Outdated,
        continuation: bool,
        billing: bool,
        proposal: Proposal,
        allocate: impl Fn(Pass) -> R,
    ) -> Attempt<R> {
        let retry_ms = (!(billing && matches!(outdated, Outdated::SpendingTracker)))
            .then_some(UPDATE_RETRY_S * 1000);
        let refusal = update_needed(outdated, retry_ms);
        if !continuation {
            let cause = refusal
                .detail
                .get("cause")
                .and_then(Value::as_str)
                .and_then(causes::spending::update_cause);
            return Attempt::Answered(R::refused(causes::accounts::attach(refusal, cause)));
        }
        let mut detail = refusal.detail;
        detail.insert("message".into(), json!(refusal.message));
        let mut hold = ContinueHold::new(refusal.code.as_str(), json!(detail));
        hold.until_ms = retry_ms.map(|delay| crate::now_ms().saturating_add(delay));
        Attempt::Answered(allocate(Pass {
            search: None,
            decision_id: proposal.decision_id,
            phase: Arc::new(Phase::Continue(ContinueAnswer::Hold(hold), None, None)),
        }))
    }
}

impl Allowed {
    /// Why the hold doesn't cover the new proposal. The card policy makes no
    /// difference to an answer that opened no card.
    fn mismatch(
        &self,
        proposal: &Proposal,
        request: &VerdictRequest,
        unpriced: bool,
    ) -> Option<Change> {
        if self.proposal.credential_id != proposal.credential_id
            || self.proposal.account_id != proposal.account_id
        {
            return Some(Change::Login);
        }
        if self.proposal.chosen_tier != proposal.chosen_tier {
            return Some(Change::Tier);
        }
        if self.proposal.run_id() != proposal.run_id() {
            return Some(Change::Run);
        }
        if self.proposal.paid_extra != proposal.paid_extra {
            return Some(Change::Price);
        }
        let mut asked = self.asked.clone();
        asked.card = request.card;
        (asked != *request || self.asked_unpriced != unpriced).then_some(Change::Price)
    }
}

/// How long work waits before it asks whether the update was installed.
const UPDATE_RETRY_S: u64 = 60;

/// The module that has to be updated before a paid placement is safe.
#[derive(Clone, Copy)]
enum Outdated {
    /// The Spending Tracker is too old to look for a run's hold or to compare a
    /// placement with an earlier one. It could take the search for a changed
    /// question and close the card that the run has open, and its answer could
    /// be about another key.
    SpendingTracker,
    /// The runner couldn't stop a resumed run on the final refusal that a
    /// strict placement can get.
    Runner,
}

fn update_needed(outdated: Outdated, retry_ms: Option<u64>) -> Refusal {
    let (module, cause) = match outdated {
        Outdated::SpendingTracker => ("Spending Tracker", causes::spending::TRACKER_UPDATE.code),
        Outdated::Runner => ("runner", causes::spending::RUNNER_UPDATE.code),
    };
    let mut detail = json!({
        "code": "account_selection_unavailable",
        "cause": cause,
        "decision_id": null,
        "exclusions": [],
    });
    let mut message = format!("The {module} needs an update before routing can check the spending limit of the key that this run would use. Update it on the Modules page");
    if let Some(retry_ms) = retry_ms {
        detail["retry_after_s"] = json!(retry_ms / 1000);
        detail["retry_after_ms"] = json!(retry_ms);
        message.push_str("; the run then goes on by itself");
    }
    message.push('.');
    Refusal::with(RefusalCode::AccountSelectionUnavailable, message, &detail)
}

fn missing_quote(tier: &str) -> Refusal {
    Refusal::with(
        RefusalCode::parse("account_selection_unavailable"),
        format!(
            "Routing has no complete {tier} price quote for the chosen login. Retry the admission."
        ),
        &json!({"service_tier":tier}),
    )
}
