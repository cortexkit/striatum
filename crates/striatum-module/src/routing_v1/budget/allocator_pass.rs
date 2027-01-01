//! Lets the allocator capture a proposal before a spending check and verify it after a verdict.

use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};

use cortexkit_role_routing::account::BudgetHold;
use cortexkit_role_routing::account_continue::ContinueAnswer;
use cortexkit_role_routing::errors::Refusal;
use serde_json::Value;

use super::moves::normalized_tier;
use super::{
    admission_conflict, approval_resolution, approvals, choice_digest, estimate, is_paid_extra,
    key_search, may_pay_by_use, pays_for_use, price_check, same_hold, spending_owner_changed,
    AdmissionError, AllocationReply, Change, Estimate, InheritedHold, Pass, Phase, PriceInputs,
    Proposal, ServedRun,
};
use crate::fusiform_catalog::PlaneCatalog;

pub(super) fn try_plans<R: AllocationReply>(
    allocate: impl Fn(Pass) -> R,
    retry: &approvals::Retry,
) -> Option<R> {
    let reply = allocate(Pass {
        search: None,
        decision_id: crate::account_selection::new_id("acd"),
        phase: Arc::new(Phase::Propose {
            output: Arc::default(),
            admission_body: Arc::new(OnceLock::new()),
            standing: None,
            paid_credits: Arc::default(),
            credit_at_ms: crate::now_ms(),
            run: Arc::default(),
            inheritance: None,
            changed_owner: None,
            plans_only: true,
            probe: false,
            key_search_probe: false,
            needs_live_terms: false,
            choice_probe: false,
            choice_inputs: None,
            approval_retry: Some(retry.clone()),
        }),
    });
    if !reply.is_error() {
        retry.grant_check(None).committed();
    }
    (!reply.is_error()).then_some(reply)
}

impl Pass {
    fn grant_resolution(&self) -> Option<&approval_resolution::GrantResolution> {
        match self.phase.as_ref() {
            Phase::Commit {
                approval_resolution,
                ..
            } => approval_resolution.as_ref(),
            _ => None,
        }
    }

    pub(crate) fn resolve_before_allocation(
        &self,
        tx: &mut crate::account_state::AccountCommand<'_>,
    ) -> Result<(), AdmissionError> {
        if let Some(resolution) = self.grant_resolution() {
            // Queue order decides whether the paid allow still names a usable
            // hold. In particular a release committed earlier in this batch
            // must leave the approval unresolved.
            let Phase::Commit { hold_check, .. } = self.phase.as_ref() else {
                unreachable!()
            };
            resolution.write(tx, hold_check.as_ref())?;
        }
        Ok(())
    }

    pub(crate) fn note_grant_veto(&self, error: &AdmissionError) {
        if let Some(resolution) = self.grant_resolution() {
            if matches!(error, AdmissionError::Budget | AdmissionError::Refusal(_)) {
                resolution.veto.store(true, Ordering::Relaxed);
            }
        }
    }

    pub(crate) fn resolved_despite_veto(&self) -> bool {
        self.grant_resolution()
            .is_some_and(|resolution| resolution.vetoed())
    }

    pub(crate) fn settle_resolution<T>(&self, result: &Result<T, AdmissionError>) {
        if let Some(resolution) = self.grant_resolution() {
            resolution.settled(result);
        }
    }

    pub(crate) fn note_paid_credits(&self, uses_paid_credits: bool) {
        if let Phase::Propose { paid_credits, .. } | Phase::Commit { paid_credits, .. } =
            self.phase.as_ref()
        {
            paid_credits.store(uses_paid_credits, Ordering::Relaxed);
        }
    }

    /// The Spending Tracker refused to pay credit for this request.
    pub(crate) fn plans_only(&self) -> bool {
        matches!(
            self.phase.as_ref(),
            Phase::Propose {
                plans_only: true,
                ..
            }
        )
    }

    /// The run that the answered question was about.
    pub(crate) fn asked_run(&self) -> Option<&ServedRun> {
        match self.phase.as_ref() {
            Phase::Commit { proposal, .. } => proposal.run.as_ref(),
            _ => None,
        }
    }

    /// Whether routing remembers `hold` as the open one of the run that asks
    /// for money under `spending_id`.
    pub(crate) fn is_hold_of_run(&self, spending_id: &str, hold: &BudgetHold) -> bool {
        let Phase::Propose {
            inheritance: Some(probe),
            ..
        } = self.phase.as_ref()
        else {
            return false;
        };
        let run = (probe.original.0.clone(), spending_id.to_owned());
        let state = probe.budget.0.lock().unwrap();
        state.holds.get(&run).is_some_and(|known| {
            same_hold(&known.hold, hold) && known.hold.expires_at_ms > crate::now_ms()
        })
    }

    pub(crate) fn note_run(&self, served: Option<ServedRun>) {
        if let Phase::Propose { run, .. } | Phase::Commit { run, .. } = self.phase.as_ref() {
            *run.lock().unwrap() = served;
        }
    }

    /// Called by the writer after it has validated the predecessor. Even an
    /// expired hold identifies the module that answered for this live run.
    pub(crate) fn note_saved_hold(
        &self,
        tx: &crate::account_state::AccountCommand<'_>,
        saved: impl FnOnce() -> serde_json::Result<Option<(BudgetHold, bool)>>,
        spending_id: Option<&str>,
    ) {
        let Phase::Propose {
            inheritance: Some(probe),
            changed_owner,
            ..
        } = self.phase.as_ref()
        else {
            return;
        };
        if changed_owner.is_some() {
            return;
        }
        let run = spending_id.map_or_else(
            || probe.original.clone(),
            |id| (probe.original.0.clone(), id.to_owned()),
        );
        let now = crate::now_ms();
        let endpoint = std::cell::LazyCell::new(|| probe.budget.1.endpoint().ok());
        let differs = |issuer: &str| {
            endpoint
                .as_ref()
                .is_some_and(|owner| owner.module() != issuer)
        };
        let state = &probe.budget.0;
        let known = {
            let state = state.lock().unwrap();
            if state.has_other_owner(&run, now, probe.spend_check_wait, differs)
                || endpoint
                    .as_ref()
                    .is_some_and(|owner| tx.run_has_other_hold_issuer(&run, owner.module()))
            {
                *probe.found.lock().unwrap() = Err(spending_owner_changed(probe.spend_check_wait));
                return;
            }
            state.holds.contains_key(&run) || tx.run_binding(&run).is_some()
        };
        if known {
            return;
        }
        // Only a missing hold allows a lookup. A malformed one may belong to
        // another tracker, even if the current tracker knows the same ID.
        let Ok(saved) = saved() else {
            *probe.found.lock().unwrap() = Err(spending_owner_changed(probe.spend_check_wait));
            return;
        };
        if let Some((hold, _)) = saved {
            if differs(hold.owner()) {
                *probe.found.lock().unwrap() = Err(spending_owner_changed(probe.spend_check_wait));
                return;
            }
            *probe.found.lock().unwrap() = Ok(Some(InheritedHold { hold }));
        }
    }

    pub(crate) fn owner_refusal(&self) -> Option<Refusal> {
        let Phase::Propose {
            changed_owner,
            inheritance,
            choice_probe,
            ..
        } = self.phase.as_ref()
        else {
            return None;
        };
        if *choice_probe {
            return None;
        }
        changed_owner.clone().or_else(|| {
            inheritance
                .as_ref()
                .and_then(|probe| probe.found.lock().unwrap().as_ref().err().cloned())
        })
    }

    pub(crate) fn rolled_back(&self) -> bool {
        match self.phase.as_ref() {
            Phase::Propose {
                output,
                key_search_probe,
                ..
            } => {
                *key_search_probe
                    || output.lock().unwrap().is_some()
                    || self.owner_refusal().is_some()
            }
            Phase::Commit { changed, .. } => changed.lock().unwrap().is_some(),
            Phase::Continue(..) => false,
        }
    }

    pub(crate) fn admission_body(&self, body: &str) -> Option<Refusal> {
        if let Some(refusal) = self
            .search
            .as_ref()
            .and_then(|search| search.check_body(body))
        {
            return Some(refusal);
        }
        let Phase::Propose {
            output,
            admission_body,
            standing,
            needs_live_terms,
            ..
        } = self.phase.as_ref()
        else {
            return None;
        };
        if let Some(prior) = standing {
            if prior.admission_body.as_deref() != Some(body) {
                return Some(admission_conflict());
            }
            if !needs_live_terms {
                // A paused admission asks the card's original question even when
                // the roster no longer has a suitable login. An allow still has
                // to pass the allocator again before any spend can start.
                *output.lock().unwrap() = Some(prior.clone());
                return Some(Change::Login.into());
            }
        }
        let _ = admission_body.set(body.to_owned());
        None
    }

    pub(crate) fn decision_id(&self) -> &str {
        &self.decision_id
    }

    pub(crate) fn estimate(&self) -> Option<Estimate> {
        match self.phase.as_ref() {
            Phase::Commit { estimate, .. } => Some(*estimate),
            _ => None,
        }
    }

    pub(crate) fn hold(&self) -> Option<&BudgetHold> {
        match self.phase.as_ref() {
            Phase::Commit { hold, .. } => hold.as_ref(),
            _ => None,
        }
    }

    pub(crate) fn check_exclusion(
        &self,
        tx: &crate::account_state::AccountCommand<'_>,
    ) -> Result<(), AdmissionError> {
        if let Phase::Commit {
            hold_check: Some(check),
            ..
        } = self.phase.as_ref()
        {
            check.run(tx)?;
        }
        Ok(())
    }

    pub(crate) fn reset_exclusion_check(&self) {
        if let Phase::Commit {
            hold_check: Some(check),
            ..
        } = self.phase.as_ref()
        {
            check.reset();
        }
    }

    /// Whether the admission placed [`Self::hold`] itself.
    pub(crate) fn places_hold(&self) -> bool {
        matches!(
            self.phase.as_ref(),
            Phase::Commit {
                places_hold: true,
                ..
            }
        )
    }

    pub(crate) fn continuation_answer(&self) -> Option<ContinueAnswer> {
        match self.phase.as_ref() {
            Phase::Continue(answer, ..) => Some(answer.clone()),
            _ => None,
        }
    }

    pub(crate) fn card_issuer(&self) -> Option<&str> {
        match self.phase.as_ref() {
            Phase::Continue(_, owner, _) => owner.as_deref(),
            _ => None,
        }
    }

    pub(crate) fn pending_save(&self) -> Option<approvals::PendingSave> {
        match self.phase.as_ref() {
            Phase::Continue(_, _, pending) => pending.clone(),
            _ => None,
        }
    }

    pub(crate) fn retry_approval(&self) -> Option<Refusal> {
        let Phase::Propose {
            approval_retry: Some(retry),
            run,
            ..
        } = self.phase.as_ref()
        else {
            return None;
        };
        retry.check(
            run.lock()
                .unwrap()
                .as_ref()
                .map(|run| run.admission_id.as_str()),
        )
    }

    pub(crate) fn retry_approval_for(&self, run: &str) -> Option<Refusal> {
        match self.phase.as_ref() {
            Phase::Propose {
                approval_retry: Some(retry),
                ..
            } => retry.check(Some(run)),
            _ => None,
        }
    }

    pub(crate) fn check_approvals(
        &self,
        tx: &mut crate::account_state::AccountCommand<'_>,
    ) -> Result<(), AdmissionError> {
        match self.phase.as_ref() {
            Phase::Propose {
                approval_retry: Some(retry),
                run,
                ..
            } => {
                let run = run
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map(|run| (retry.work.0.clone(), run.admission_id.clone()));
                retry.grant_check(run).apply(tx)?;
            }
            Phase::Commit {
                approval_check: Some(approval_check),
                ..
            } => approval_check.apply(tx)?,
            _ => {}
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn check<'a>(
        &self,
        result: &Value,
        fingerprint: &str,
        select_id: Option<&str>,
        select_task_usd: Option<f64>,
        route_terms: (&str, &str, Option<&str>),
        input_tokens: u64,
        nonpayable: bool,
        subscription_covers: impl FnOnce(&str) -> bool,
        price_inputs: impl FnOnce(Option<u64>) -> PriceInputs<'a>,
    ) -> Result<(), AdmissionError> {
        // A replay didn't run the allocator, and its standing answer needs
        // neither another verdict nor a new ledger entry.
        if result["reason"]["decision_id"] != self.decision_id {
            return Ok(());
        }
        if nonpayable {
            match self.phase.as_ref() {
                Phase::Commit { .. } => return Err(AdmissionError::Budget),
                _ if !self.is_choice_probe() => return Ok(()),
                _ => {}
            }
        }
        let account = &result["account"];
        let credential_id = account["credential_id"].as_str().unwrap_or_default();
        let account_id = account["account_id"].as_str().unwrap_or_default();
        let chosen_tier = result["service_tier_chosen"].as_str();
        let method = account["method"].as_str();
        let metered = may_pay_by_use(method);
        match self.phase.as_ref() {
            Phase::Propose {
                output,
                admission_body,
                paid_credits,
                credit_at_ms,
                run,
                inheritance,
                probe,
                choice_probe,
                approval_retry,
                ..
            } => {
                if let Some(refusal) = self.owner_refusal() {
                    return Err(AdmissionError::Refusal(refusal));
                }
                let uses_paid_credits = paid_credits.load(Ordering::Relaxed);
                let pays = !nonpayable
                    && pays_for_use(method, uses_paid_credits, || {
                        subscription_covers(credential_id)
                    });
                if !probe && !pays {
                    return Ok(());
                }
                let credit_at_ms = (!nonpayable
                    && uses_paid_credits
                    && !method.is_some_and(striatum_core::billing::is_api_metered_auth_method))
                .then_some(*credit_at_ms);
                let PriceInputs {
                    mut fact,
                    time_windows,
                    catalog,
                    credit_rates,
                    first_step,
                } = price_inputs(credit_at_ms);
                let (provider, model, requested_model) = route_terms;
                let explicitly_free = credit_at_ms.is_none()
                    && normalized_tier(chosen_tier) == "standard"
                    && fact.as_ref().is_some_and(estimate::is_explicitly_free);
                if let Some(retry) = approval_retry
                    .as_ref()
                    .filter(|retry| retry.offline && !choice_probe && self.search.is_none())
                {
                    retry
                        .paid
                        .store(pays && !explicitly_free, Ordering::Relaxed);
                    return Ok(());
                }
                if !probe && explicitly_free {
                    return Ok(());
                }
                if let (None, Some(tier), Some(fact), Some(catalog)) =
                    (credit_at_ms, chosen_tier, &mut fact, catalog)
                {
                    estimate::attach_mode_rates(fact, catalog, tier);
                }
                *output.lock().unwrap() = Some(Proposal {
                    requires_verdict: pays && !explicitly_free,
                    decision_id: self.decision_id.clone(),
                    credential_id: credential_id.into(),
                    account_id: account_id.into(),
                    route: choice_digest::RouteTerms::new(provider, model, requested_model, method),
                    fingerprint: fingerprint.into(),
                    chosen_tier: chosen_tier.map(str::to_owned),
                    admission_body: admission_body.get().cloned(),
                    select_id: select_id.map(str::to_owned),
                    select_task_usd,
                    fact: fact.map(Arc::new),
                    login_prices_loaded: catalog.is_some_and(PlaneCatalog::is_loaded),
                    input_tokens,
                    first_step,
                    time_windows,
                    run: run.lock().unwrap().clone(),
                    inherited: inheritance
                        .as_ref()
                        .and_then(|probe| probe.found.lock().unwrap().as_mut().ok()?.take()),
                    on_credit: !metered,
                    uses_paid_credits,
                    paid_extra: is_paid_extra(uses_paid_credits, method.unwrap_or_default()),
                    credit_step: credit_at_ms.map(|at_ms| estimate::CreditStep {
                        at_ms,
                        rates: credit_rates,
                    }),
                });
                Err(AdmissionError::Budget)
            }
            Phase::Commit {
                proposal,
                choice,
                run,
                paid_credits,
                changed,
                price_check,
                ..
            } => {
                let live = run.lock().unwrap().clone();
                let uses_paid_credits = paid_credits.load(Ordering::Relaxed);
                let old_tier = proposal.chosen_tier.as_deref();
                let search_check = self
                    .search
                    .as_deref()
                    .and_then(key_search::Allocation::price_check);
                let price_check = search_check.or(price_check.as_ref());
                let tier_changed = if price_check.is_some_and(price_check::Check::normalizes_tier) {
                    normalized_tier(chosen_tier) != normalized_tier(old_tier)
                } else {
                    chosen_tier != old_tier
                };
                let change = if credential_id != proposal.credential_id
                    || account_id != proposal.account_id
                    || fingerprint != proposal.fingerprint
                {
                    Some(Change::Login)
                } else if tier_changed {
                    Some(Change::Tier)
                } else if live.as_ref().map(|run| run.admission_id.as_str()) != proposal.run_id() {
                    // The hold is the run's. Once it has ended, somebody else
                    // gives that hold back, and this work would spend without one.
                    Some(Change::Run)
                } else if is_paid_extra(uses_paid_credits, method.unwrap_or_default())
                    != proposal.paid_extra
                {
                    Some(Change::Price)
                } else if let Some(choice) = choice.as_ref().filter(|_| search_check.is_none()) {
                    let (provider, model, requested_model) = route_terms;
                    (choice_digest::RouteTerms::new(provider, model, requested_model, method)
                        != proposal.route
                        || input_tokens != proposal.input_tokens
                        || uses_paid_credits != proposal.uses_paid_credits
                        || !pays_for_use(method, uses_paid_credits, || {
                            subscription_covers(credential_id)
                        })
                        || (choice.checks_run_price()
                            && select_task_usd != proposal.select_task_usd))
                        .then_some(Change::Price)
                } else if let Some(check) = price_check {
                    (nonpayable
                        || !check.covers(
                            proposal,
                            price_check::Live {
                                route: route_terms,
                                method,
                                tier: chosen_tier,
                                input_tokens,
                                select_task_usd,
                                paid_credits: uses_paid_credits,
                            },
                            || subscription_covers(credential_id),
                            price_inputs,
                        ))
                    .then_some(Change::Price)
                } else {
                    None
                };
                let rejected = change.is_some();
                *changed.lock().unwrap() = change;
                if rejected {
                    Err(AdmissionError::Budget)
                } else {
                    Ok(())
                }
            }
            Phase::Continue(..) => Err(AdmissionError::Budget),
        }
    }
}
