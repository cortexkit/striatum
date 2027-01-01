//! What is special about moving a run to another key that is paid by use.
//!
//! The Spending Tracker answers a repeated request id with the hold or the card
//! that this id already has, without a look at the login. So a run's own id can
//! find the run's hold, but it can't check the limit of the key that the run
//! moves to. That takes a question that extends the hold under an id of its own.

use std::sync::{Arc, OnceLock, Weak};

use cortexkit_role_budget::{CardPolicy, Kind, VerdictReply, VerdictRequest};
use cortexkit_role_routing::account::BudgetHold;
use sha2::{Digest, Sha256};

use super::{
    same_hold, AllocationReply, Attempt, Budget, Caller, Change, Key, RunHold, Standing, State,
};

/// How a run moves, with the id that the runner gave this move.
#[derive(Clone, Copy)]
pub(super) enum Move<'a> {
    Continuation { selection: &'a str },
    Reassignment { admission: &'a str },
}

pub(super) fn normalized_tier(tier: Option<&str>) -> &str {
    tier.unwrap_or("standard")
}

pub(super) fn frame(hash: &mut Sha256, part: &[u8]) {
    hash.update((part.len() as u64).to_le_bytes());
    hash.update(part);
}

pub(super) fn frame_optional(hash: &mut Sha256, part: Option<&[u8]>) {
    frame(hash, &[u8::from(part.is_some())]);
    if let Some(part) = part {
        frame(hash, part);
    }
}

/// A repeat is a lookup at the tracker, not a check of the terms it sends now.
/// Keep the same id for the same extension across restarts without sharing
/// answers between different holds, keys, prices, or scopes.
pub(super) fn extension_id(
    run: &Key,
    step: Move<'_>,
    request: &VerdictRequest,
    nanos: Option<u64>,
    tier: Option<&str>,
    paid_credits: bool,
) -> String {
    let (kind, id) = match step {
        Move::Continuation { selection } => ("continuation", selection),
        Move::Reassignment { admission } => ("reassignment", admission),
    };
    let mut hash = Sha256::new();
    for part in [
        "striatum/budget-move/v1",
        &run.0,
        &run.1,
        kind,
        id,
        request
            .credential_id
            .as_deref()
            .expect("extension credential"),
        request.hold_id.as_deref().expect("extension hold"),
    ] {
        frame(&mut hash, part.as_bytes());
    }
    for scope in [&request.agent_id, &request.project_id] {
        frame_optional(&mut hash, scope.as_deref().map(str::as_bytes));
    }
    frame_optional(
        &mut hash,
        nanos
            .map(u64::to_le_bytes)
            .as_ref()
            .map(|nanos| nanos.as_slice()),
    );
    frame(&mut hash, normalized_tier(tier).as_bytes());
    frame(&mut hash, &[u8::from(paid_credits)]);
    format!("move-{:x}", hash.finalize())
}

/// The question that finds the run's hold when routing doesn't know it. It
/// names no login and no cost, so it neither checks nor reserves anything for
/// the key that the run moves to, and it opens no card: a person could only
/// approve nothing with it. `proposed` is the question about that key.
pub(super) fn recovery_question(run: &str, proposed: &VerdictRequest) -> VerdictRequest {
    let mut request = VerdictRequest::new(run, Kind::Model, 0);
    request.agent_id.clone_from(&proposed.agent_id);
    request.project_id.clone_from(&proposed.project_id);
    request.decision_id.clone_from(&proposed.decision_id);
    request.card = Some(CardPolicy::Never);
    request
}

/// Whether `request` is a [`recovery_question`], which proposes no spending.
pub(super) fn only_looks_for_hold(request: &VerdictRequest) -> bool {
    request.credential_id.is_none()
        && request.est_cost_nanos == 0
        && request.card == Some(CardPolicy::Never)
}

/// Filled when a run ends while a move of it still waits for the Spending
/// Tracker, with the hold that the run's own answer named. A reassignment waits
/// under its own admission id, so the end of the run doesn't wait for it.
pub(super) type EndWatch = Arc<OnceLock<Option<BudgetHold>>>;
pub(super) type EndWatches = std::collections::HashMap<Key, Weak<OnceLock<Option<BudgetHold>>>>;

pub(super) enum HoldRejected {
    RunEnded,
    Excluded,
    OtherOwner,
}

impl State {
    pub(super) fn check_arriving_hold(
        &self,
        store: &striatum_store::SqliteRouteStateStore,
        run: &Key,
        hold: &BudgetHold,
        watch: Option<&EndWatch>,
    ) -> Result<(), HoldRejected> {
        if watch.is_some_and(|watch| watch.get().is_some())
            || !crate::account_state::spending_run_is_open(store, &run.0, &run.1)
        {
            return Err(HoldRejected::RunEnded);
        }
        if self.release_excluded(store, hold.owner(), &hold.hold_id) {
            return Err(HoldRejected::Excluded);
        }
        if self.recovered_owner_differs(run, |issuer| issuer != hold.owner())
            || self
                .holds
                .get(run)
                .is_some_and(|known| known.hold.owner() != hold.owner())
            || crate::account_state::published_run_has_other_hold_issuer(store, run, hold.owner())
        {
            return Err(HoldRejected::OtherOwner);
        }
        Ok(())
    }

    pub(super) fn watch_end(&mut self, run: &Key) -> EndWatch {
        self.moving.retain(|_, watch| watch.strong_count() != 0);
        if let Some(watch) = self.moving.get(run).and_then(Weak::upgrade) {
            return watch;
        }
        let watch = EndWatch::default();
        self.moving.insert(run.clone(), Arc::downgrade(&watch));
        watch
    }

    /// Whether the open card in `reply` was there before `request` asked for the
    /// first time about a key under the run's own id. Such a card is about
    /// whatever key that id named first. The owner's first answer about a card
    /// never names its Approvals card or its end, because it files it only then.
    pub(super) fn is_older_card(
        &self,
        admission: &Key,
        request: &VerdictRequest,
        reply: &VerdictReply,
        owner: &str,
    ) -> bool {
        let asks_about_another_key = |(other, prior): (&Key, &Standing)| {
            other != admission
                && other.0 == admission.0
                && prior.owner == owner
                && prior.terms.request.request_id == request.request_id
                && prior.terms.request.credential_id != request.credential_id
        };
        reply.approval.is_some()
            || reply.card_expires_at_ms.is_some()
            || self
                .standing
                .iter()
                .chain(&self.continuation_pending)
                .any(asks_about_another_key)
    }

    /// Tell the moves of `run` that it ended.
    pub(super) fn note_end(&mut self, run: &Key, named: Option<&BudgetHold>) {
        if let Some(watch) = self.moving.remove(run).and_then(|watch| watch.upgrade()) {
            let _ = watch.set(named.cloned());
        }
    }

    /// The hold of a run that is over, if routing found it and no answer told
    /// the runner about it. Nobody else would give it back.
    pub(super) fn take_unannounced(
        &mut self,
        run: &Key,
        named: Option<&BudgetHold>,
    ) -> Option<RunHold> {
        let known = self.holds.get(run)?;
        if !known.unannounced || named.is_some_and(|named| same_hold(named, &known.hold)) {
            return None;
        }
        let ended = self.holds.remove(run)?;
        // A reassignment that was admitted on this hold still needs it, and
        // then gives it back.
        let heir = self
            .holds
            .values_mut()
            .find(|other| same_hold(&other.hold, &ended.hold));
        if let Some(heir) = heir {
            heir.placed_by = heir.placed_by.take().or(ended.placed_by);
            heir.run_owned = true;
            return None;
        }
        Some(ended)
    }
}

impl Budget {
    /// Remember a hold that the Spending Tracker returned for the id of `run`.
    /// The move that asked may still be refused, but the hold stays the run's.
    pub(super) fn keep_for_run(
        &self,
        store: &striatum_store::SqliteRouteStateStore,
        run: &Key,
        hold: &BudgetHold,
        recovered_from: Option<super::transport::Endpoint>,
        watch: Option<&EndWatch>,
    ) -> Result<RunHold, HoldRejected> {
        let mut state = self.0.lock().unwrap();
        state.check_arriving_hold(store, run, hold, watch)?;
        if state.paid_recoveries.contains_key(run) {
            return Err(HoldRejected::OtherOwner);
        }
        if crate::account_state::published_run_binding(store, run)
            .is_some_and(|binding| !binding.matches(hold))
        {
            return Err(HoldRejected::OtherOwner);
        }
        let kept = state
            .holds
            .entry(run.clone())
            .and_modify(|kept| {
                if same_hold(&kept.hold, hold) {
                    kept.hold = hold.clone();
                    kept.run_owned = true;
                }
            })
            .or_insert_with(|| RunHold {
                hold: hold.clone(),
                recovered_from,
                placed_by: Some(hold.owner().to_owned()),
                unannounced: true,
                run_owned: true,
            });
        Ok(kept.clone())
    }
}

impl Budget {
    /// An answer about an ended run can't prove the hold is unused. It stays
    /// with the owner, which also knows about any usage matched to it.
    pub(super) fn refuse_run_hold<R: AllocationReply>(
        &self,
        original: &Key,
        caller: &Caller,
        rejected: HoldRejected,
    ) -> Attempt<R> {
        if matches!(rejected, HoldRejected::Excluded | HoldRejected::OtherOwner) {
            return Attempt::Answered(R::refused(self.release_refusal(original, caller, None)));
        }
        {
            let mut state = self.0.lock().unwrap();
            state.forget_standing(original);
            state.refused.remove(original);
        }
        Attempt::Answered(R::refused(Change::Run.into()))
    }
}
