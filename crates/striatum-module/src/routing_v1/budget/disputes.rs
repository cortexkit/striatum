use std::collections::{HashMap, HashSet};

use super::{Key, State};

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
    by_placement: HashMap<Key, Dispute>,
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
    placements: HashSet<Key>,
    holds: HashSet<String>,
}

impl Dispute {
    fn is_active(&self, placement: &Key, in_use: &InUse, now: u64) -> bool {
        self.live_run && now.saturating_sub(self.seen_ms) < RUN_SILENCE_MS
            || in_use.placements.contains(placement)
            || !self.holds.is_disjoint(&in_use.holds)
    }
}

impl Disputes {
    /// The tracker allowed a question under this id. Only a strict one compares
    /// the terms, so only that one settles the dispute. Its hold can still be
    /// the disputed one, which stays untouched.
    pub(super) fn allowed(&mut self, placement: &Key, hold: Option<&str>, strict: bool) {
        if let Some(dispute) = self.by_placement.get_mut(placement) {
            dispute.open &= !strict;
            dispute.holds.extend(hold.map(str::to_owned));
        }
    }

    pub(super) fn run_is_live(&mut self, run: &Key, now: u64) {
        if let Some(dispute) = self.by_placement.get_mut(run) {
            dispute.live_run = true;
            dispute.seen_ms = now;
        }
    }

    pub(super) fn run_ended(&mut self, run: &Key) {
        if let Some(dispute) = self.by_placement.get_mut(run) {
            dispute.live_run = false;
        }
    }

    pub(super) fn is_open(&self, placement: &Key) -> bool {
        self.by_placement
            .get(placement)
            .is_some_and(|dispute| dispute.open)
    }

    pub(super) fn contains(&self, placement: &Key) -> bool {
        self.by_placement.contains_key(placement)
    }

    pub(super) fn covers_hold(&self, hold_id: &str) -> bool {
        self.by_placement
            .values()
            .any(|dispute| dispute.holds.contains(hold_id))
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.by_placement.len()
    }
}

impl State {
    /// `placement` is the principal and the spending request id. `hold` is the
    /// one that the disputed question named, if any.
    pub(super) fn dispute(
        &mut self,
        placement: Key,
        hold: Option<String>,
        live_run: bool,
        now: u64,
    ) {
        let known = self.holds.get(&placement).map(|run| &run.hold.hold_id);
        let hold = hold.or_else(|| known.cloned());
        let disputes = &mut self.disputes;
        disputes.recorded += 1;
        let dispute = disputes
            .by_placement
            .entry(placement)
            .or_insert_with(|| Dispute {
                order: 0,
                seen_ms: now,
                open: true,
                live_run,
                holds: HashSet::new(),
            });
        dispute.order = disputes.recorded;
        dispute.seen_ms = now;
        dispute.open = true;
        dispute.live_run |= live_run;
        dispute.holds.extend(hold);
        if disputes.by_placement.len() > MAX_DISPUTES {
            self.forget_a_settled_dispute(now);
        }
    }

    fn forget_a_settled_dispute(&mut self, now: u64) {
        let in_use = self.in_use();
        let settled = self
            .disputes
            .by_placement
            .iter()
            .filter(|(placement, dispute)| !dispute.is_active(placement, &in_use, now))
            .min_by_key(|(_, dispute)| dispute.order)
            .map(|(placement, _)| placement.clone());
        if let Some(settled) = settled {
            self.disputes.by_placement.remove(&settled);
        }
    }

    fn in_use(&self) -> InUse {
        let mut in_use = InUse {
            placements: self.holds.keys().cloned().collect(),
            holds: self
                .holds
                .values()
                .map(|run| run.hold.hold_id.clone())
                .collect(),
        };
        in_use.placements.extend(self.pending_cards.placements());
        let questions = self.standing.iter().chain(&self.continuation_pending);
        in_use
            .placements
            .extend(questions.map(|(admission, asked)| {
                (admission.0.clone(), asked.terms.request.request_id.clone())
            }));
        in_use
    }
}
