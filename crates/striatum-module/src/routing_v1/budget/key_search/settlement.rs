use super::super::{choice_attempt, spending_scope, transport, BudgetHold, Exposure, ReturnHold};
use super::*;

pub(in crate::routing_v1::budget) struct Settlement<'a> {
    pub(in crate::routing_v1::budget) store: &'a SqliteRouteStateStore,
    pub(in crate::routing_v1::budget) turn: &'a Arc<OwnedMutexGuard<()>>,
    pub(in crate::routing_v1::budget) original: &'a Key,
    pub(in crate::routing_v1::budget) caller: &'a Caller,
    pub(in crate::routing_v1::budget) connected: bool,
    pub(in crate::routing_v1::budget) spending_unsettled: bool,
    pub(in crate::routing_v1::budget) stop_after: bool,
    pub(in crate::routing_v1::budget) for_free: bool,
    pub(in crate::routing_v1::budget) echo: Option<choice_attempt::Echo<'a>>,
    pub(in crate::routing_v1::budget) progress: Progress,
}

impl Budget {
    /// Resolve the open placement without trying to allocate it. A changed
    /// listing or an ended source does not cancel an outstanding spending question.
    pub(in crate::routing_v1::budget) async fn settle_unavailable_key(
        &self,
        settlement: Settlement<'_>,
    ) -> Result<Progress, Refusal> {
        let Settlement {
            store,
            turn,
            original,
            caller,
            connected,
            spending_unsettled,
            stop_after,
            for_free,
            echo,
            progress,
        } = settlement;
        let waiting = || unavailable(caller);
        let question = progress.repeated_question().ok_or_else(waiting)?;
        let credential = question.body.credential_id.clone();
        let (request, mut omitted) = saved_request(question).map_err(|_| waiting())?;
        if !self.matches_search_choice(original, &progress, echo) {
            return Err(echo.map_or_else(waiting, |echo| echo.retry()));
        }
        let (agent, project) = spending_scope(caller);
        let (endpoint, generation) = self.1.verdict_endpoint(true);
        let endpoint = endpoint.map_err(|_| waiting())?;
        if !connected
            || request.agent_id.as_deref() != agent
            || request.project_id.as_deref() != project
            || !progress.endpoint_matches(&endpoint)
            || !endpoint.accepts_unchanged(&request, omitted)
        {
            return Err(waiting());
        }

        let progress = Mutex::new(progress);
        let before_send: &transport::SaveQuestion<'_> = &|endpoint, ask| {
            let progress = &progress;
            Box::pin(async move {
                save_send(
                    self,
                    progress,
                    store,
                    turn,
                    original,
                    &endpoint,
                    &ask,
                    echo.is_some(),
                    // This is an exact repeat; stamping keeps the saved quote terms.
                    QuoteTerms::default(),
                )
                .await?;
                self.remember_search(original, &progress.lock().unwrap(), echo);
                if let Some(echo) = echo {
                    self.keep_search_token(
                        original,
                        &progress.lock().unwrap(),
                        echo.choice.clone(),
                    );
                }
                Ok(())
            })
        };
        let deadline = transport::verdict_deadline();
        let (owner, reply, mut observation) = Box::pin(self.1.guarded_verdict(
            Ok(endpoint),
            &request,
            &mut omitted,
            deadline,
            true,
            generation,
            transport::VerdictHooks {
                spending_unsettled,
                reconstructing_placement: false,
                search_run_is_bound: true,
                before_send: Some(before_send),
                check_choice: None,
                can_send: &|issuer, _| !self.approval_blocks(store, original, None, Some(issuer)),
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
                    self.card_arrived(
                        store,
                        original,
                        None,
                        issuer,
                        &request.request_id,
                        reply,
                        caller.spend_check_wait,
                    )
                },
            },
        ))
        .await;
        let mut progress = progress.into_inner().unwrap();
        observation.wait_for_final_save(deadline).await;
        let causes = observation.damage_causes.take();
        let waiting = || unavailable_with_causes(caller, causes.as_ref());
        if let Some(pending) = observation.approval.as_ref() {
            if progress.is_final() {
                let _ = self
                    .save_search_card(store, turn, original, &Mutex::new(progress), pending)
                    .await;
            } else {
                let _ = self.save_card(store, turn, pending).await;
            }
            return Err(waiting());
        }
        let superseded = observation.learning.superseded;
        if superseded
            && !matches!(
                reply.as_ref().map(|reply| &reply.verdict),
                Some(Verdict::Allow { .. })
            )
        {
            return Err(waiting());
        }
        if let Some(resolution) = self.verdict_resolution(&owner, &reply, &mut observation) {
            self.save_resolution(store, turn, resolution)
                .await
                .map_err(|_| waiting())?;
        }
        match reply.map(|reply| reply.verdict) {
            Some(verdict @ Verdict::Refuse { .. }) => {
                let Some(limit) = limit_refusal(Some(&verdict), &credential) else {
                    return Err(waiting());
                };
                let own = progress
                    .refused(&credential, limit)
                    .map_err(|_| waiting())?;
                if !own && !stop_after && !for_free {
                    if let Some(final_question) = progress.final_question(progress.card_policy()) {
                        self.clear_search_choice(original);
                        return Ok(final_question);
                    }
                }
                if stop_after || (!own && !for_free) {
                    self.finish_refused_search(store, turn, original, progress.clone(), echo)
                        .await
                        .map_err(|_| waiting())?;
                }
                if !own && !stop_after && !for_free {
                    return Err(progress.finish_reason(caller, None));
                }
                progress = progress.next();
                progress.final_key = None;
            }
            Some(Verdict::Allow {
                hold_id,
                hold_expires_at_ms,
            }) => {
                let issuer = owner
                    .as_ref()
                    .map(transport::Endpoint::module)
                    .ok_or_else(waiting)?;
                let hold = hold_id.map(|id| {
                    ReturnHold::new(
                        BudgetHold::new(id, hold_expires_at_ms.unwrap_or_default())
                            .with_owner(issuer),
                        Exposure::placement(&request, original, true, progress.revision.is_some()),
                    )
                });
                if let Some(revision) = progress.revision {
                    self.close_search(
                        store,
                        turn,
                        original,
                        revision,
                        hold.as_ref().map(|hold| (hold, None)),
                    )
                    .await
                    .map_err(|_| waiting())?;
                    if !self
                        .return_closed_search(store, turn, original, owner)
                        .await
                        .map_err(|_| waiting())?
                    {
                        return Err(waiting());
                    }
                    let entry = read(store, original)
                        .map_err(|_| waiting())?
                        .ok_or_else(waiting)?;
                    progress = Progress::loaded(entry, crate::now_ms());
                } else if let Some(hold) = hold {
                    let receipt = self
                        .exclude_unused(
                            store,
                            turn,
                            original,
                            &request.request_id,
                            owner.clone(),
                            hold.clone(),
                            None,
                        )
                        .await
                        .map_err(|_| waiting())?;
                    let hold = hold.hold;
                    self.remember_search_return(original, hold.clone());
                    let returned = if let Some(receipt) = receipt {
                        receipt.await.unwrap_or(false)
                    } else if crate::account_state::published_spending_records(store).is_some_and(
                        |records| {
                            records
                                .exclusions()
                                .get(&(hold.owner().to_owned(), hold.hold_id.clone()))
                                .is_some_and(|row| {
                                    row.principal == original.0
                                        && row.request_id == request.request_id
                                })
                        },
                    ) {
                        self.return_excluded_search_hold(hold.owner(), &hold.hold_id, owner)
                            .await
                    } else {
                        false
                    };
                    if !returned {
                        return Err(waiting());
                    }
                }
                progress.resume(crate::now_ms());
                self.forget_search(original);
                if superseded {
                    return Err(waiting());
                }
            }
            _ => return Err(waiting()),
        }
        progress.force_save = true;
        self.clear_search_choice(original);
        Ok(progress)
    }
}
