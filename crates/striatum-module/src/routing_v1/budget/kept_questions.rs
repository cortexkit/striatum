use std::collections::HashMap;

use cortexkit_role_budget::VerdictAsk;

use super::{
    normalized_tier, transport, Budget, Change, ContinueRequest, EndWatch, Key, Proposal,
    QuestionTerms, Refusal, RunHold,
};

#[derive(Clone, Copy)]
pub(super) struct Scope<'a> {
    pub(super) original: &'a Key,
    pub(super) continuation: Option<&'a ContinueRequest>,
}

#[derive(Debug, Hash, PartialEq, Eq)]
enum Index {
    Admission(Key),
    Continuation(Key),
}

impl Scope<'_> {
    fn index(self) -> Index {
        match self.continuation {
            Some(request) => {
                Index::Continuation((self.original.0.clone(), request.selection_id.clone()))
            }
            None => Index::Admission(self.original.clone()),
        }
    }

    fn matches(self, entry: &Unanswered) -> bool {
        match (self.continuation, &entry.continuation) {
            (Some(current), Some(saved)) => current.same_question(saved),
            (None, None) => true,
            _ => false,
        }
    }
}

/// A sent question with no answer yet. Unlike a card, this records neither a
/// known remote object to clean up nor any permission to spend.
#[derive(Debug)]
struct Unanswered {
    original: Key,
    continuation: Option<ContinueRequest>,
    terms: QuestionTerms,
    asked_at: u64,
}

#[derive(Debug, Default)]
pub(super) struct KeptQuestions {
    by_scope: HashMap<Index, Vec<Unanswered>>,
    len: usize,
    generation: u64,
}

const MAX_KEPT: usize = 4_096;

impl KeptQuestions {
    pub(super) fn set_generation(&mut self, generation: u64) {
        if self.generation != generation {
            self.by_scope.clear();
            self.len = 0;
            self.generation = generation;
        }
    }

    pub(super) fn get(&self, scope: Scope<'_>) -> Option<&QuestionTerms> {
        self.by_scope
            .get(&scope.index())?
            .iter()
            .find(|entry| scope.matches(entry))
            .map(|entry| &entry.terms)
    }

    pub(super) fn get_at(&self, scope: Scope<'_>, generation: u64) -> Option<&QuestionTerms> {
        (generation == self.generation)
            .then(|| self.get(scope))
            .flatten()
    }

    fn insert(&mut self, scope: Scope<'_>, terms: QuestionTerms, asked_at: u64) {
        self.forget(scope);
        self.by_scope
            .entry(scope.index())
            .or_default()
            .push(Unanswered {
                original: scope.original.clone(),
                continuation: scope.continuation.cloned(),
                terms,
                asked_at,
            });
        self.len += 1;
        if self.len > MAX_KEPT {
            let oldest = self
                .by_scope
                .values()
                .flatten()
                .min_by_key(|entry| entry.asked_at)
                .unwrap();
            let original = oldest.original.clone();
            let continuation = oldest.continuation.clone();
            self.forget(Scope {
                original: &original,
                continuation: continuation.as_ref(),
            });
        }
    }

    pub(super) fn forget(&mut self, scope: Scope<'_>) {
        if let std::collections::hash_map::Entry::Occupied(mut bucket) =
            self.by_scope.entry(scope.index())
        {
            let entries = bucket.get_mut();
            let before = entries.len();
            entries.retain(|entry| !scope.matches(entry));
            self.len -= before - entries.len();
            if entries.is_empty() {
                bucket.remove();
            }
        }
    }

    pub(super) fn end(&mut self, run: &Key) {
        self.by_scope.retain(|_, entries| {
            let before = entries.len();
            entries.retain(|entry| {
                entry.original != *run
                    && (entry.original.0 != run.0
                        || entry.terms.proposal.run_id() != Some(run.1.as_str()))
            });
            self.len -= before - entries.len();
            !entries.is_empty()
        });
    }
}

impl Budget {
    pub(super) fn forget_kept(&self, scope: Option<Scope<'_>>) {
        if let Some(scope) = scope {
            self.0.lock().unwrap().kept_questions.forget(scope);
        }
    }

    pub(super) fn sync_kept_generation(&self) {
        let mut state = self.0.lock().unwrap();
        state
            .kept_questions
            .set_generation(self.1.model_spend().generation());
    }

    pub(super) fn keep_unanswered(
        &self,
        scope: Scope<'_>,
        sent: &transport::SentQuestion,
        mut terms: QuestionTerms,
        run_end: Option<&EndWatch>,
    ) {
        let mut state = self.0.lock().unwrap();
        let generation = self.1.model_spend().generation();
        state.kept_questions.set_generation(generation);
        if sent.stamp.generation != generation || run_end.is_some_and(|watch| watch.get().is_some())
        {
            return;
        }
        terms.unpriced = match &sent.ask {
            VerdictAsk::Priced(request) => {
                terms.request = request.clone();
                false
            }
            VerdictAsk::Unpriced(_) => true,
            _ => return,
        };
        // The priced template carries the same fields as the unpriced send;
        // clearing the estimate again reconstructs the exact question.
        debug_assert_eq!(transport::as_sent(&terms.request, terms.unpriced), sent.ask);
        state
            .kept_questions
            .insert(scope, terms, sent.stamp.asked_at);
    }
}

impl QuestionTerms {
    pub(super) fn matches_billing_move(
        &self,
        live: &Proposal,
        hold: Option<&RunHold>,
        agent: Option<&str>,
        project: Option<&str>,
        now: u64,
    ) -> bool {
        !self.recovery
            && self.request.hold_id.as_deref() == hold.map(|held| held.hold.hold_id.as_str())
            && (hold.is_some() || self.request.strict_placement.is_some())
            && self.proposal.credential_id == live.credential_id
            && self.proposal.account_id == live.account_id
            && normalized_tier(self.proposal.chosen_tier.as_deref())
                == normalized_tier(live.chosen_tier.as_deref())
            && self.proposal.run_id() == live.run_id()
            && self.proposal.uses_paid_credits == live.uses_paid_credits
            && self.request.agent_id.as_deref() == agent
            && self.request.project_id.as_deref() == project
            && live
                .step_quote_with_output(
                    now,
                    crate::task_profile_refresh::cache()
                        .published_snapshot()
                        .as_deref(),
                    self.estimate.output_tokens,
                    || {},
                )
                .is_ok_and(|quote| quote.estimate.nanos == self.estimate.nanos)
    }

    pub(super) fn placement_moved(
        &self,
        live: &Proposal,
        agent: Option<&str>,
        project: Option<&str>,
        now: u64,
    ) -> Option<Refusal> {
        if self.proposal.credential_id != live.credential_id
            || self.proposal.account_id != live.account_id
        {
            return Some(Change::Login.into());
        }
        if self.proposal.chosen_tier != live.chosen_tier {
            return Some(Change::Tier.into());
        }
        if self.proposal.run_id() != live.run_id() {
            return Some(Change::Run.into());
        }
        let estimate = if self.request.est_covers.is_some() {
            live.whole_run_estimate(now)
        } else {
            live.step_quote_with_output(
                now,
                crate::task_profile_refresh::cache()
                    .published_snapshot()
                    .as_deref(),
                self.estimate.output_tokens,
                || {},
            )
            .ok()
            .map(|quote| quote.estimate)
        };
        (self.proposal.paid_extra != live.paid_extra
            || self.request.agent_id.as_deref() != agent
            || self.request.project_id.as_deref() != project
            || !estimate.is_some_and(|live| live.nanos == self.estimate.nanos))
        .then(|| Change::Price.into())
    }
}

#[cfg(test)]
#[path = "kept_questions_tests.rs"]
mod tests;
