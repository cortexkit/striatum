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
            decision_id: crate::account_selection::new_id("acd"),
            phase: Phase::Propose {
                output: Arc::default(),
                admission_body: Arc::default(),
                standing: None,
                paid_credits: Arc::default(),
                run: Arc::default(),
                inheritance: None,
                changed_owner: None,
                plans_only: false,
                probe: true,
                needs_live_terms: true,
                choice_probe: true,
                choice_inputs: Some(ProbeInputs::default()),
                approval_retry: None,
            },
        }
    }

    fn choice_inputs(&self) -> Option<&ProbeInputs> {
        match &self.phase {
            Phase::Propose { choice_inputs, .. } => choice_inputs.as_ref(),
            _ => None,
        }
    }

    pub(super) fn for_dispatch(&self) -> Self {
        let mut pass = Self::choice_probe();
        let Phase::Propose { choice_inputs, .. } = &mut pass.phase else {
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
        }
    }

    pub(super) fn did_replay(&self) -> bool {
        self.choice_inputs()
            .is_some_and(|inputs| inputs.replay.load(Ordering::Relaxed))
    }

    pub(crate) fn is_choice_probe(&self) -> bool {
        matches!(
            self.phase,
            Phase::Propose {
                choice_probe: true,
                ..
            }
        )
    }

    pub(crate) fn has_proposal(&self) -> bool {
        matches!(&self.phase, Phase::Propose { output, .. } if output.lock().unwrap().is_some())
    }

    pub(super) fn take_proposal(&self) -> Option<Proposal> {
        match &self.phase {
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
    ) -> Option<bool> {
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
            .then(|| proposal.step_quote(now, || {}).ok())
            .flatten();
        let (agent, project) = spending_scope(self.caller);
        whole.into_iter().chain(step).find_map(|quote| {
            let terms = PaidTerms::new(proposal, quote, now, Scope { agent, project }, false);
            [false, true]
                .into_iter()
                .find(|omitted| self.matches(&terms, *omitted))
        })
    }

    pub(super) fn unavailable(self, budget: &Budget) -> Refusal {
        if budget
            .0
            .lock()
            .unwrap()
            .refused
            .get(self.original)
            .is_some_and(|last| {
                last.card_issuer.is_some() && last.selection.as_deref() != self.selection
            })
        {
            return self.retry();
        }
        budget
            .last_refusal(self.original, crate::now_ms(), self.caller.spend_check_wait)
            .map_or_else(|| self.retry(), |limit| refusal(&limit, self.caller))
    }
}

pub(super) fn prices_pending() -> Refusal {
    Refusal::with(
        RefusalCode::AccountSelectionUnavailable,
        "Routing is loading login prices. Retry the same account request in 3 seconds.",
        &json!({"code":"account_selection_unavailable", "cause":"prices_pending",
            "retry_after_s":3, "retry_after_ms":3000, "decision_id":null, "exclusions":[]}),
    )
}

impl Budget {
    fn older_choice_cards(
        &self,
        store: &striatum_store::SqliteRouteStateStore,
        work: &Key,
        run: Option<&Key>,
        own: Option<&(String, String)>,
        mut test: impl FnMut(&str, &str, Option<&str>) -> bool,
    ) -> bool {
        let is_older = |row: &striatum_store::ApprovalIssuer| {
            !row.resolved
                && own.is_none_or(|(issuer, card)| {
                    *issuer != row.key.issuer || *card != row.key.card_id
                })
        };
        let mut test_row = |row: &striatum_store::ApprovalIssuer| {
            is_older(row)
                && test(
                    &row.key.issuer,
                    &row.key.card_id,
                    row.spending_request_id.as_deref(),
                )
        };
        let state = self.0.lock().unwrap();
        if state.approvals.work_rows(work, run).any(&mut test_row) {
            return true;
        }
        crate::account_state::published_spending_records(store).is_some_and(|records| {
            records.approvals().values().any(|row| {
                let covers = |key: &Key| {
                    row.key.admission_id == key.1 || row.run_admission_id.as_deref() == Some(&key.1)
                };
                row.key.principal == work.0
                    && (covers(work) || run.is_some_and(covers))
                    && test_row(row)
            })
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
    ) -> bool {
        let extension = run
            .zip(hold)
            .filter(|_| {
                echo.selection.is_some() || proposal.run.as_ref().is_some_and(|run| !run.stays)
            })
            .and_then(|(run, hold)| {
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
                    .step_quote(crate::now_ms(), || {})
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
        !self.older_choice_cards(store, echo.original, run, own, |owner, _, request| {
            owner != issuer
                || request.is_none_or(|request| {
                    extension
                        .as_deref()
                        .is_none_or(|extension| request == extension)
                        || run.is_some_and(|run| request == run.1)
                })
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
    ) -> bool {
        self.older_choice_cards(store, echo.original, run, own, |owner, old, _| {
            owner == issuer && old == card
        })
    }
}
