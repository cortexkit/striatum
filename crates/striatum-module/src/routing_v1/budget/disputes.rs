use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use cortexkit_role_budget::VerdictRequest;
use cortexkit_role_routing::account_continue::{ContinueAnswer, ContinueRefusal};
use cortexkit_role_routing::errors::{AccountUnservableReason, Refusal};
use serde_json::json;

use super::{AllocationReply, Attempt, Budget, Key, Pass, Phase, State};
use crate::causes;

/// Far more than a computer has at once. Only settled history counts against
/// it: a dispute stays while something could still be taken back by mistake.
pub(super) const MAX_DISPUTES: usize = 4_096;

/// Routing keeps the login of a conversation this long after its last use. A
/// run that was silent for longer is over, even if nobody reported its end.
const RUN_SILENCE_MS: u64 = 7 * 24 * 60 * 60 * 1000;

/// Placements whose terms the Spending Tracker's earlier answer doesn't cover.
/// The hold or card under such a request id was made for other terms, and
/// somebody may be using it. So routing never gives it back or withdraws it.
#[derive(Debug, Default)]
pub(super) struct Disputes {
    by_placement: HashMap<Key, HashMap<String, Dispute>>,
    count: usize,
    /// Orders the entries, because several can come in one millisecond.
    recorded: u64,
}

#[derive(Debug)]
struct Dispute {
    order: u64,
    seen_ms: u64,
    /// The tracker hasn't allowed the placement since.
    open: bool,
    /// The id belongs to a run whose end wasn't reported yet. Another move of
    /// it can still get the disputed hold.
    live_run: bool,
    holds: HashSet<String>,
}

/// What routing could still give back or withdraw.
struct InUse {
    placements: HashSet<(Key, String)>,
    holds: HashMap<String, HashSet<String>>,
}

impl Dispute {
    fn is_active(&self, placement: &Key, owner: &str, in_use: &InUse, now: u64) -> bool {
        self.live_run && now.saturating_sub(self.seen_ms) < RUN_SILENCE_MS
            || in_use
                .placements
                .contains(&(placement.clone(), owner.to_owned()))
            || in_use
                .holds
                .get(owner)
                .is_some_and(|holds| !self.holds.is_disjoint(holds))
    }
}

impl Disputes {
    /// The tracker allowed a question under this id. Only a strict one compares
    /// the terms, so only that one settles the dispute. Its hold can still be
    /// the disputed one, which stays untouched.
    pub(super) fn allowed(
        &mut self,
        placement: &Key,
        owner: &str,
        hold: Option<&str>,
        strict: bool,
    ) {
        if let Some(dispute) = self
            .by_placement
            .get_mut(placement)
            .and_then(|by_owner| by_owner.get_mut(owner))
        {
            dispute.open &= !strict;
            dispute.holds.extend(hold.map(str::to_owned));
        }
    }

    pub(super) fn run_is_live(&mut self, run: &Key, now: u64) {
        for dispute in self
            .by_placement
            .get_mut(run)
            .into_iter()
            .flat_map(|by_owner| by_owner.values_mut())
        {
            dispute.live_run = true;
            dispute.seen_ms = now;
        }
    }

    pub(super) fn run_ended(&mut self, run: &Key) {
        for dispute in self
            .by_placement
            .get_mut(run)
            .into_iter()
            .flat_map(|by_owner| by_owner.values_mut())
        {
            dispute.live_run = false;
        }
    }

    pub(super) fn is_open(&self, placement: &Key, owner: Option<&str>) -> bool {
        self.by_placement
            .get(placement)
            .is_some_and(|by_owner| match owner {
                Some(owner) => by_owner.get(owner).is_some_and(|dispute| dispute.open),
                None => by_owner.values().any(|dispute| dispute.open),
            })
    }

    pub(super) fn contains(&self, placement: &Key, owner: &str) -> bool {
        self.by_placement
            .get(placement)
            .is_some_and(|by_owner| by_owner.contains_key(owner))
    }

    pub(super) fn covers_hold(&self, owner: &str, hold_id: &str) -> bool {
        self.by_placement
            .values()
            .filter_map(|by_owner| by_owner.get(owner))
            .any(|dispute| dispute.holds.contains(hold_id))
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.count
    }
}

impl State {
    /// `placement` is the principal and the spending request id. `hold` is the
    /// one that the disputed question named, if any.
    pub(super) fn dispute(
        &mut self,
        placement: Key,
        owner: &str,
        hold: Option<String>,
        live_run: bool,
        now: u64,
    ) {
        let known = self
            .holds
            .get(&placement)
            .filter(|run| run.hold.owner() == owner)
            .map(|run| &run.hold.hold_id);
        let hold = hold.or_else(|| known.cloned());
        let disputes = &mut self.disputes;
        disputes.recorded += 1;
        let dispute = disputes
            .by_placement
            .entry(placement)
            .or_default()
            .entry(owner.to_owned())
            .or_insert_with(|| {
                disputes.count += 1;
                Dispute {
                    order: 0,
                    seen_ms: now,
                    open: true,
                    live_run,
                    holds: HashSet::new(),
                }
            });
        dispute.order = disputes.recorded;
        dispute.seen_ms = now;
        dispute.open = true;
        dispute.live_run |= live_run;
        dispute.holds.extend(hold);
        if disputes.count > MAX_DISPUTES {
            self.forget_a_settled_dispute(now);
        }
    }

    fn forget_a_settled_dispute(&mut self, now: u64) {
        let in_use = self.in_use();
        let settled = self
            .disputes
            .by_placement
            .iter()
            .flat_map(|(placement, by_owner)| {
                by_owner
                    .iter()
                    .map(move |(owner, dispute)| (placement, owner, dispute))
            })
            .filter(|(placement, owner, dispute)| {
                !dispute.is_active(placement, owner, &in_use, now)
            })
            .min_by_key(|(_, _, dispute)| dispute.order)
            .map(|(placement, owner, _)| (placement.clone(), owner.clone()));
        if let Some((placement, owner)) = settled {
            let by_owner = self.disputes.by_placement.get_mut(&placement).unwrap();
            by_owner.remove(&owner);
            if by_owner.is_empty() {
                self.disputes.by_placement.remove(&placement);
            }
            self.disputes.count -= 1;
        }
    }

    fn in_use(&self) -> InUse {
        let mut in_use = InUse {
            placements: self
                .holds
                .iter()
                .map(|(key, run)| (key.clone(), run.hold.owner().to_owned()))
                .collect(),
            holds: HashMap::new(),
        };
        for run in self.holds.values() {
            in_use
                .holds
                .entry(run.hold.owner().to_owned())
                .or_default()
                .insert(run.hold.hold_id.clone());
        }
        in_use.placements.extend(self.pending_cards.placements());
        let questions = self.standing.iter().chain(&self.continuation_pending);
        in_use
            .placements
            .extend(questions.map(|(admission, asked)| {
                (
                    (admission.0.clone(), asked.terms.request.request_id.clone()),
                    asked.owner.clone(),
                )
            }));
        in_use
    }
}

/// The Spending Tracker's earlier answer under this request id was for another
/// login or cost. A repeat gets the same answer, so this must not look like a
/// limit or a pause: only a new request is checked afresh.
fn placement_changed() -> Refusal {
    let mut refusal = Refusal::account_unservable(
        AccountUnservableReason::SpendingPlacementChanged,
        vec![],
        vec![],
    );
    refusal.message = "The spending check made earlier for this request was for another login or cost, so nothing was sent. Start a new request to have it checked again.".into();
    refusal
}

impl Budget {
    /// The Spending Tracker allowed `request`, which may be about a request id
    /// that is disputed.
    pub(super) fn note_allowed(
        &self,
        principal: &str,
        request: &VerdictRequest,
        owner: Option<&str>,
        hold: Option<&str>,
    ) {
        if let Some(owner) = owner.filter(|_| request.hold_id.is_none()) {
            let placement = (principal.to_owned(), request.request_id.clone());
            let strict = request.strict_placement.is_some();
            self.0
                .lock()
                .unwrap()
                .disputes
                .allowed(&placement, owner, hold, strict);
        }
    }

    /// The earlier answer to `request` is for other terms. Forget the question
    /// of `original`, but neither withdraw its card nor give a hold back: they
    /// belong to those terms.
    pub(super) fn refuse_placement<R: AllocationReply>(
        &self,
        original: &Key,
        request: &VerdictRequest,
        owner: Option<&str>,
        for_live_run: bool,
        decision_id: String,
        continuation: bool,
        allocate: impl Fn(Pass) -> R,
    ) -> Attempt<R> {
        self.remember_placement_dispute(original, request, owner, for_live_run, continuation);
        let refusal = placement_changed();
        Attempt::Answered(if continuation {
            allocate(Pass {
                search: None,
                decision_id,
                phase: Arc::new(Phase::Continue(
                    ContinueAnswer::Refuse(ContinueRefusal::new(
                        refusal.code.as_str(),
                        json!(refusal.detail),
                    )),
                    None,
                    None,
                )),
            })
        } else {
            R::refused(causes::accounts::attach(
                refusal,
                causes::accounts::unservable(&AccountUnservableReason::SpendingPlacementChanged),
            ))
        })
    }

    pub(super) fn remember_placement_dispute(
        &self,
        original: &Key,
        request: &VerdictRequest,
        owner: Option<&str>,
        for_live_run: bool,
        continuation: bool,
    ) {
        let mut state = self.0.lock().unwrap();
        state.refused.remove(original);
        state.pending_cards.remove(original, &request.request_id);
        if continuation {
            state.continuation_pending.remove(original);
        } else {
            state.forget_standing(original);
        }
        if let Some(owner) = owner {
            state.dispute(
                (original.0.clone(), request.request_id.clone()),
                owner,
                request.hold_id.clone(),
                for_live_run,
                crate::now_ms(),
            );
        }
    }
}
