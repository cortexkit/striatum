use std::collections::{HashMap, HashSet};

use super::Key;

/// Far more than a computer has at once. A dispute has no end of its own, since
/// a late cancellation can come at any time.
const MAX_DISPUTES: usize = 4_096;

/// Placements that the Spending Tracker answered with `placement_mismatch`. The
/// hold or card under such a request id was made for other terms, and somebody
/// may be using it. So routing never gives it back or withdraws it.
#[derive(Debug, Default)]
pub(super) struct Disputes(HashMap<Key, Dispute>);

#[derive(Debug)]
struct Dispute {
    since_ms: u64,
    /// The tracker hasn't allowed the placement since.
    open: bool,
    holds: HashSet<String>,
}

impl Disputes {
    /// `placement` is the principal and the spending request id. `hold` is the
    /// one that routing knows under it, if any.
    pub(super) fn record(&mut self, placement: Key, hold: Option<String>, now: u64) {
        let dispute = self.0.entry(placement).or_insert_with(|| Dispute {
            since_ms: now,
            open: true,
            holds: HashSet::new(),
        });
        dispute.since_ms = now;
        dispute.open = true;
        dispute.holds.extend(hold);
        if self.0.len() > MAX_DISPUTES {
            let oldest = self
                .0
                .iter()
                .min_by_key(|(_, dispute)| dispute.since_ms)
                .map(|(placement, _)| placement.clone());
            if let Some(oldest) = oldest {
                self.0.remove(&oldest);
            }
        }
    }

    /// The tracker allowed a question under this id. Only a strict one compares
    /// the terms, so only that one settles the dispute. Its hold can still be
    /// the disputed one, which stays untouched.
    pub(super) fn allowed(&mut self, placement: &Key, hold: Option<&str>, strict: bool) {
        if let Some(dispute) = self.0.get_mut(placement) {
            dispute.open &= !strict;
            dispute.holds.extend(hold.map(str::to_owned));
        }
    }

    pub(super) fn is_open(&self, placement: &Key) -> bool {
        self.0.get(placement).is_some_and(|dispute| dispute.open)
    }

    pub(super) fn contains(&self, placement: &Key) -> bool {
        self.0.contains_key(placement)
    }

    pub(super) fn covers_hold(&self, hold_id: &str) -> bool {
        self.0
            .values()
            .any(|dispute| dispute.holds.contains(hold_id))
    }
}
