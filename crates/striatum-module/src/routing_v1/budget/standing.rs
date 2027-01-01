//! Tracks open spending questions by admission and run.
//! Remembers a refusal when a repeated question gets no answer.

use cortexkit_role_budget::SpendLimitReached;

use super::{Budget, Key, LastRefusal, Standing, State, MAX_REFUSED};

impl State {
    fn standings_for_run(&self, run: &Key) -> impl Iterator<Item = &Standing> {
        self.continuation_pending
            .get(run)
            .into_iter()
            .chain(self.standing.get(run))
            .chain(
                self.standing_by_run
                    .get(run)
                    .into_iter()
                    .flatten()
                    .filter_map(|admission| self.standing.get(admission)),
            )
    }

    pub(super) fn has_other_owner(
        &self,
        run: &Key,
        now: u64,
        spend_check_wait: bool,
        mut differs: impl FnMut(&str) -> bool,
    ) -> bool {
        self.holds
            .get(run)
            .is_some_and(|known| differs(known.hold.owner()))
            || self.standings_for_run(run).any(|prior| {
                (!spend_check_wait || prior.limit_resets_at_ms > now) && differs(&prior.owner)
            })
            || self.pending_cards.has_other_owner(run, &mut differs)
            || self.recovered_owner_differs(run, &mut differs)
            || self.superseded_holds.has_other_owner(run, now, differs)
    }

    pub(super) fn remember_standing(&mut self, admission: Key, standing: Standing) {
        self.forget_standing(&admission);
        // A run can end after the card is past its withdrawal deadline. Keep
        // its admissions indexed until their replay questions are retired.
        if let Some(run) = standing.terms.proposal.run_id() {
            self.standing_by_run
                .entry((admission.0.clone(), run.to_owned()))
                .or_default()
                .insert(admission.clone());
        }
        self.standing.insert(admission, standing);
    }

    pub(super) fn forget_standing(&mut self, admission: &Key) {
        let Some(standing) = self.standing.remove(admission) else {
            return;
        };
        if let Some(run) = standing.terms.proposal.run_id() {
            let key = (admission.0.clone(), run.to_owned());
            if let Some(admissions) = self.standing_by_run.get_mut(&key) {
                admissions.remove(admission);
                if admissions.is_empty() {
                    self.standing_by_run.remove(&key);
                }
            }
        }
    }
}

impl Budget {
    pub(super) fn remember_refusal(
        &self,
        original: &Key,
        request_id: &str,
        limit: &SpendLimitReached,
        card_expires_at_ms: Option<u64>,
        card_issuer: Option<&str>,
        selection: Option<&str>,
        run: Option<Key>,
        now: u64,
    ) {
        let mut state = self.0.lock().unwrap();
        let logged = state
            .refused
            .get(original)
            .is_some_and(|refused| refused.logged);
        state.refused.insert(
            original.clone(),
            LastRefusal {
                limit: limit.clone(),
                card_issuer: card_issuer.map(str::to_owned),
                selection: selection.map(str::to_owned),
                request_id: request_id.to_owned(),
                card_expires_at_ms,
                run,
                asked_at_ms: now,
                logged,
            },
        );
        if state.refused.len() > MAX_REFUSED {
            let oldest = state
                .refused
                .iter()
                .min_by_key(|(_, refused)| refused.asked_at_ms)
                .map(|(admission, _)| admission.clone());
            if let Some(oldest) = oldest {
                state.refused.remove(&oldest);
            }
        }
    }

    /// What the Spending Tracker last said about this admission, if that was a
    /// refusal. Its silence is no permission: it holds for the run whatever
    /// login, price or model the run asks for now, until the limit's next period.
    pub(super) fn last_refusal(
        &self,
        original: &Key,
        now: u64,
        spend_check_wait: bool,
    ) -> Option<SpendLimitReached> {
        let (limit, first) = {
            let mut state = self.0.lock().unwrap();
            let refused = state.refused.get_mut(original).filter(|refused| {
                // The period can end while the owner question is in flight.
                !spend_check_wait || refused.limit.limit.resets_at_ms > now
            })?;
            refused.asked_at_ms = now;
            let first = !std::mem::replace(&mut refused.logged, true);
            let mut limit = refused.limit.clone();
            if refused.card_expires_at_ms.is_some_and(|at| at <= now) {
                limit.card_id = None;
            }
            (limit, first)
        };
        if first {
            let answer = if limit.card_id.is_some() {
                "is still waiting for your approval"
            } else {
                "is still stopped by its spending limit"
            };
            crate::warn_operator(format!(
                "[striatum] WARN: the Spending Tracker didn't answer, so its last answer stays: run {:?} {answer}. Routing asks again whenever the run does, and lets it go on after an approval or when the limit starts anew at {}",
                original.1,
                crate::account_selection::rfc3339(limit.limit.resets_at_ms as i64),
            ));
        }
        Some(limit)
    }

    /// The question that looked for the run's hold was allowed. Its card is
    /// closed, and what it once refused says nothing about an open card.
    pub(super) fn forget_recovery(&self, original: &Key, request_id: &str) {
        let mut state = self.0.lock().unwrap();
        let state = &mut *state;
        state.pending_cards.remove(original, request_id);
        let recovery = |prior: Option<&Standing>| prior.is_some_and(|prior| prior.terms.recovery);
        if recovery(state.continuation_pending.get(original)) {
            state.continuation_pending.remove(original);
        }
        if recovery(state.standing.get(original)) {
            state.forget_standing(original);
        }
        if let Some(refused) = state
            .refused
            .get_mut(original)
            .filter(|refused| refused.request_id == request_id)
        {
            refused.limit.card_id = None;
        }
    }
}
