use cortexkit_role_routing::errors::SpendingChoice;

use super::{choice_digest::Scope, first_wait::PaidTerms, *};

#[derive(Clone, Debug, Default)]
pub(super) struct ProbeInputs {
    continuation: Arc<OnceLock<crate::account_selection::ContinuationChoiceInputs>>,
    continue_request: Arc<OnceLock<cortexkit_role_routing::account_continue::ContinueRequest>>,
    dispatch: bool,
    replay: Arc<AtomicBool>,
}

impl Pass {
    pub(crate) fn choice_probe() -> Self {
        Self {
            search: None,
            decision_id: crate::account_selection::new_id("acd"),
            phase: Arc::new(Phase::Propose {
                output: Arc::default(),
                admission_body: Arc::default(),
                standing: None,
                paid_credits: Arc::default(),
                credit_at_ms: crate::now_ms(),
                run: Arc::default(),
                inheritance: None,
                changed_owner: None,
                plans_only: false,
                probe: true,
                key_search_probe: false,
                needs_live_terms: true,
                choice_probe: true,
                choice_inputs: Some(ProbeInputs::default()),
                approval_retry: None,
            }),
        }
    }

    fn choice_inputs(&self) -> Option<&ProbeInputs> {
        match self.phase.as_ref() {
            Phase::Propose { choice_inputs, .. } => choice_inputs.as_ref(),
            _ => None,
        }
    }

    pub(super) fn for_dispatch(&self) -> Self {
        let mut pass = Self::choice_probe();
        let Phase::Propose { choice_inputs, .. } = Arc::make_mut(&mut pass.phase) else {
            unreachable!()
        };
        *choice_inputs = self.choice_inputs().map(|inputs| ProbeInputs {
            continuation: inputs.continuation.clone(),
            continue_request: inputs.continue_request.clone(),
            dispatch: true,
            replay: Arc::default(),
        });
        pass
    }

    pub(crate) fn at_choice_dispatch(&self) -> bool {
        self.choice_inputs().is_some_and(|inputs| inputs.dispatch)
    }

    pub(crate) fn choice_continuation_inputs(
        &self,
    ) -> Option<&OnceLock<crate::account_selection::ContinuationChoiceInputs>> {
        Some(&self.choice_inputs()?.continuation)
    }

    pub(crate) fn choice_continue_request(
        &self,
    ) -> Option<&OnceLock<cortexkit_role_routing::account_continue::ContinueRequest>> {
        Some(&self.choice_inputs()?.continue_request)
    }

    pub(crate) fn mark_replay(&self) {
        if let Some(inputs) = self.choice_inputs() {
            inputs.replay.store(true, Ordering::Relaxed);
        } else if let Some(choice) = self.choice_commit() {
            choice.mark_replay();
        }
    }

    pub(super) fn did_replay(&self) -> bool {
        self.choice_inputs()
            .is_some_and(|inputs| inputs.replay.load(Ordering::Relaxed))
            || self
                .choice_commit()
                .is_some_and(|choice| choice.did_replay())
    }

    pub(crate) fn is_choice_probe(&self) -> bool {
        matches!(
            self.phase.as_ref(),
            Phase::Propose {
                choice_probe: true,
                ..
            }
        )
    }

    pub(crate) fn has_proposal(&self) -> bool {
        matches!(self.phase.as_ref(), Phase::Propose { output, .. } if output.lock().unwrap().is_some())
    }

    pub(super) fn take_proposal(&self) -> Option<Proposal> {
        match self.phase.as_ref() {
            Phase::Propose { output, .. } => output.lock().unwrap().take(),
            _ => None,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Echo<'a> {
    pub(super) choice: &'a SpendingChoice,
    pub(super) original: &'a Key,
    pub(super) params: &'a Value,
    pub(super) selection: Option<&'a str>,
    pub(super) caller: &'a Caller,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Form {
    pub(super) omitted: bool,
    pub(super) placement_run: bool,
}

impl Form {
    pub(super) fn sent(request: &VerdictRequest, omitted: bool) -> Self {
        Self {
            omitted,
            placement_run: request.run.is_some(),
        }
    }
}

impl Echo<'_> {
    pub(super) fn retry(self) -> Refusal {
        super::super::spending_choice::retry(self.choice)
    }

    pub(super) fn matches(self, terms: &PaidTerms, omitted: bool) -> bool {
        terms
            .choice(self.original, self.params, self.selection, omitted)
            .as_ref()
            == Some(self.choice)
    }

    pub(super) fn kept_matches(self, prior: &QuestionTerms) -> bool {
        prior.paid.as_ref().is_some_and(|terms| {
            self.matches(
                terms,
                if only_looks_for_hold(&prior.request) {
                    terms.lookup_omits()
                } else {
                    prior.unpriced
                },
            )
        })
    }

    /// The lookup is not the work priced by the choice. Bind the paid quote
    /// before the lookup, then validate the exact outgoing form at dispatch.
    pub(super) fn live_form(
        self,
        proposal: &Proposal,
        endpoint: Option<&transport::Endpoint>,
        now: u64,
        asked_output: Option<f64>,
    ) -> Option<Form> {
        if !proposal.requires_verdict
            || self
                .caller
                .attested_module()
                .is_some_and(super::super::consumers::is_media_provider)
        {
            return None;
        }
        let whole = self.selection.is_none()
            && proposal.run.is_none()
            && endpoint.is_none_or(transport::Endpoint::accepts_run_estimate);
        let whole = whole.then(|| proposal.whole_run_quote(now)).flatten();
        let step = (whole.is_none() || endpoint.is_none())
            .then(|| {
                let profiles = crate::task_profile_refresh::cache().published_snapshot();
                proposal
                    .step_quote_with_output(now, profiles.as_deref(), asked_output, || {})
                    .ok()
            })
            .flatten();
        let (agent, project) = spending_scope(self.caller);
        whole.into_iter().chain(step).find_map(|quote| {
            let terms = PaidTerms::new(proposal, quote, now, Scope { agent, project }, false);
            // The token binds what was sent, not what the issuer advertises now.
            let can_name_run =
                quote.task_usd.is_none() && proposal.placement_run(self.caller).is_some();
            [false, true]
                .into_iter()
                .filter(|named| !named || can_name_run)
                .find_map(|placement_run| {
                    let terms = terms.clone().with_placement_run(placement_run);
                    [false, true]
                        .into_iter()
                        .find(|omitted| self.matches(&terms, *omitted))
                        .map(|omitted| Form {
                            omitted,
                            placement_run,
                        })
                })
        })
    }

    pub(super) fn unavailable(self, budget: &Budget) -> Refusal {
        let now = crate::now_ms();
        let older_card = {
            let state = budget.0.lock().unwrap();
            state.refused.get(self.original).is_some_and(|last| {
                last.card_issuer.as_deref().is_some_and(|issuer| {
                    last.selection.as_deref() != self.selection
                        || state
                            .approvals
                            .verified_standing(self.original, self.selection, now)
                            .is_none_or(|own| {
                                own.owner != issuer || own.card_id != last.limit.card_id
                            })
                })
            })
        };
        if older_card {
            return self.retry();
        }
        budget
            .last_refusal(self.original, now, self.caller.spend_check_wait)
            .map_or_else(|| self.retry(), |limit| refusal(&limit, self.caller))
    }
}

/// `missing` names what routing still loads before it can compare a price.
pub(super) fn prices_pending(missing: &str) -> Refusal {
    Refusal::with(
        RefusalCode::AccountSelectionUnavailable,
        format!("Routing is loading {missing}. Retry the same account request in 3 seconds."),
        &json!({"code":"account_selection_unavailable", "cause":"prices_pending",
            "retry_after_s":3, "retry_after_ms":3000, "decision_id":null, "exclusions":[]}),
    )
}

pub(super) enum ChoiceBlocked {
    Refused(Refusal),
    TrackerUpdate,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum CardReply {
    Pending,
    Definitive,
}

impl Budget {
    pub(super) async fn prepare_choice(
        &self,
        store: &striatum_store::SqliteRouteStateStore,
        turn: &Arc<tokio::sync::OwnedMutexGuard<()>>,
        echo: Echo<'_>,
        proposal: &Proposal,
        continuation: bool,
        connected: bool,
        now: u64,
        inheritance_failed: impl FnOnce() -> bool,
        own_card: Option<&(String, String)>,
        card_owner: Option<&str>,
        previous: Option<&QuestionTerms>,
    ) -> Result<Form, ChoiceBlocked> {
        use ChoiceBlocked::Refused;

        let original = echo.original;
        let run = if continuation {
            Some(original.clone())
        } else {
            proposal
                .run_id()
                .map(|run| (original.0.clone(), run.to_owned()))
        };
        let moving = continuation || proposal.run.as_ref().is_some_and(|run| !run.stays);
        let (endpoint, _) = self.1.verdict_endpoint(echo.caller.spend_check_wait);
        let endpoint = endpoint.as_ref().ok().filter(|_| connected);
        let bound_hold = run
            .as_ref()
            .and_then(|run| self.0.lock().unwrap().stamp_binding(store, run).effective)
            .and_then(|bound| bound.row.hold_id);
        if proposal.requires_verdict
            && !proposal.login_prices_loaded
            && endpoint.is_some_and(transport::Endpoint::accepts_strict_placement)
            && (run.is_none() || (moving && bound_hold.is_none()))
        {
            return Err(Refused(prices_pending("login prices")));
        }
        let form = echo
            .live_form(
                proposal,
                endpoint,
                now,
                previous
                    .filter(|prior| !prior.recovery)
                    .and_then(|prior| prior.estimate.output_tokens),
            )
            .ok_or_else(|| Refused(echo.retry()))?;
        if !matches!(
            self.retry_approvals(store, turn, original, run.as_ref())
                .await,
            Ok(true)
        ) || !matches!(
            self.retry_run_hold(store, turn, run.as_ref().unwrap_or(original))
                .await,
            Ok(true)
        ) {
            return Err(Refused(echo.unavailable(self)));
        }
        let endpoint = endpoint.ok_or_else(|| Refused(echo.unavailable(self)))?;
        if inheritance_failed()
            || self.approval_blocks(store, original, run.as_ref(), Some(endpoint.module()))
            || run
                .as_ref()
                .is_some_and(|run| self.hold_owner_changed(store, run, original, endpoint.module()))
            || card_owner.is_some_and(|issuer| issuer != endpoint.module())
        {
            return Err(Refused(echo.unavailable(self)));
        }
        if !self.choice_separate(
            store,
            echo,
            proposal,
            run.as_ref(),
            endpoint.module(),
            own_card,
            bound_hold.as_deref(),
            previous
                .filter(|prior| !prior.recovery)
                .map(|prior| &prior.request),
        ) {
            return Err(Refused(echo.retry()));
        }
        if endpoint.inconsistent_limits() {
            return Err(ChoiceBlocked::TrackerUpdate);
        }
        if previous.is_some_and(|prior| !echo.kept_matches(prior)) {
            return Err(Refused(echo.retry()));
        }
        if !continuation
            && previous.is_some_and(|prior| {
                prior.proposal.fingerprint != proposal.fingerprint
                    || prior.proposal.admission_body != proposal.admission_body
            })
        {
            return Err(Refused(admission_conflict()));
        }
        Ok(form)
    }

    fn older_choice_cards(
        &self,
        store: &striatum_store::SqliteRouteStateStore,
        work: &Key,
        run: Option<&Key>,
        own: Option<&(String, String)>,
        mut test: impl FnMut(&striatum_store::ApprovalIssuer, Option<&str>) -> bool,
    ) -> bool {
        let is_older = |row: &striatum_store::ApprovalIssuer| {
            !row.resolved
                && own.is_none_or(|(issuer, card)| {
                    *issuer != row.key.issuer || *card != row.key.card_id
                })
        };
        let mut test_row = |row: &striatum_store::ApprovalIssuer, request: Option<&str>| {
            is_older(row) && test(row, request)
        };
        let state = self.0.lock().unwrap();
        if state
            .approvals
            .any_choice_question(work, run, &mut test_row)
        {
            return true;
        }
        crate::account_state::published_spending_records(store).is_some_and(|records| {
            records
                .approvals_for_work(work, run)
                .any(|row| test_row(row, row.spending_request_id.as_deref()))
        })
    }

    pub(super) fn choice_separate(
        &self,
        store: &striatum_store::SqliteRouteStateStore,
        echo: Echo<'_>,
        proposal: &Proposal,
        run: Option<&Key>,
        issuer: &str,
        own: Option<&(String, String)>,
        hold: Option<&str>,
        paid_question: Option<&VerdictRequest>,
    ) -> bool {
        let extension = run
            .zip(hold)
            .filter(|_| {
                echo.selection.is_some() || proposal.run.as_ref().is_some_and(|run| !run.stays)
            })
            .and_then(|(run, hold)| {
                // A kept placement still asks under the run's ID, even if a
                // different move found a hold in the meantime.
                if let Some(question) = paid_question {
                    return (question.hold_id.as_deref() == Some(hold))
                        .then(|| question.request_id.clone());
                }
                let mut question = VerdictRequest::new("", Kind::Model, 0);
                let (agent, project) = spending_scope(echo.caller);
                question.agent_id = agent.map(str::to_owned);
                question.project_id = project.map(str::to_owned);
                question.hold_id = Some(hold.to_owned());
                question.credential_id = Some(proposal.credential_id.clone());
                let step = echo.selection.map_or(
                    Move::Reassignment {
                        admission: &echo.original.1,
                    },
                    |selection| Move::Continuation { selection },
                );
                let nanos = proposal
                    .step_quote(
                        crate::now_ms(),
                        crate::task_profile_refresh::cache()
                            .published_snapshot()
                            .as_deref(),
                        || {},
                    )
                    .ok()?
                    .estimate
                    .nanos;
                Some(extension_id(
                    run,
                    step,
                    &question,
                    nanos,
                    proposal.chosen_tier.as_deref(),
                    proposal.uses_paid_credits,
                ))
            });
        !self.older_choice_cards(store, echo.original, run, own, |row, request| {
            if row.key.issuer != issuer {
                return true;
            }
            let Some(request) = request else {
                // Old continuation replies identify the issuer, but not the
                // question. Ask it about the live terms. A card already seen
                // for too many request IDs still cannot be proved separate.
                return row.spending_request_id.is_some();
            };
            extension
                .as_deref()
                .is_none_or(|extension| request == extension)
                || run.is_some_and(|run| request == run.1)
        })
    }

    pub(super) fn returned_older_card(
        &self,
        store: &striatum_store::SqliteRouteStateStore,
        echo: Echo<'_>,
        run: Option<&Key>,
        own: Option<&(String, String)>,
        issuer: &str,
        card: &str,
        reply: CardReply,
    ) -> bool {
        self.older_choice_cards(store, echo.original, run, own, |row, question| {
            // A definitive answer to the live question is usable without
            // recovering the terms of a historical card it happens to name.
            // An open card is not an answer to the live question.
            (reply == CardReply::Pending || row.spending_request_id.is_some() || question.is_some())
                && row.key.issuer == issuer
                && row.key.card_id == card
        })
    }
}
