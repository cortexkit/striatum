//! The additional allowance gate for work that may not cost extra. It does
//! not decide whether a credential is covered or whether ordinary placement
//! would admit the request.

use super::quota_now::{fresh_full, reset_over};
use super::types::model_matches_scope;
use super::{
    block_end, fresh_for_recovery, AllocationContext, AllocatorPolicy, EpochMs, Fence,
    QuotaReading, ResetTime, ScopedList,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AllowanceState {
    Eligible,
    Unknown,
    AwaitingReading { retry_at_ms: EpochMs },
    Blocked { reset_at_ms: Option<EpochMs> },
}

/// Evidence for one serving credential, not an account's merged allocator
/// view. In `credit`, the account entry must come from this login's reading.
pub struct AllowanceEvidence<'a> {
    pub account_id: &'a str,
    pub model: &'a str,
    pub pool: Option<&'a str>,
    pub reading: Option<&'a QuotaReading>,
    pub topology_complete: bool,
    pub credit: &'a AllocationContext,
    /// Standing quota fences, including fences set aside for a due probe.
    pub fences: &'a [Fence],
    /// Other blocks applicable to this login. Entries contain provider resets
    /// only; a probe due date is not a reset.
    pub other_blocks: &'a [Option<EpochMs>],
}

impl AllowanceEvidence<'_> {
    /// Current headroom is a separate question from whether a specific block
    /// can clear, and cannot clear a non-quota refusal.
    pub fn has_current_room(&self, now: EpochMs, policy: &AllocatorPolicy) -> bool {
        self.topology_complete
            && self.reading.is_some_and(|reading| {
                let mut windows = self.windows(reading).peekable();
                // A timestamp without measurements says nothing about room,
                // unless the reading identifies an included unmetered pool.
                let has_evidence = windows.peek().is_some()
                    || super::unmetered::covered_by_included_pool(
                        reading,
                        self.model,
                        &policy.model_pools,
                    );
                fresh_full(reading, now, policy)
                    && has_evidence
                    && windows.all(|window| {
                        window.is_some_and(|(used, reset)| {
                            (0.0..100.0).contains(&used) && !reset_over(reset, now)
                        })
                    })
            })
    }

    pub fn evaluate(&self, now: EpochMs, policy: &AllocatorPolicy) -> AllowanceState {
        if super::unmetered::pay_as_you_go_pool(self.reading, self.model, &policy.model_pools)
            .is_some()
        {
            return AllowanceState::Blocked { reset_at_ms: None };
        }
        let current_room = self.has_current_room(now, policy);
        let can_clear = self
            .reading
            .filter(|reading| self.topology_complete && fresh_full(reading, now, policy));
        let family = policy.family_for_model(self.model);
        let fence_resets = self.fences.iter().filter_map(|fence| {
            (fence.account_id == self.account_id
                && fence.applies_to(self.model, family, self.pool, &policy.model_pools)
                && block_end(fence, can_clear, now, policy).is_none())
            .then(|| fence.reset.at_ms())
        });
        let window_resets = self.reading.into_iter().flat_map(|reading| {
            let fresh = fresh_for_recovery(reading, now, policy);
            self.windows(reading)
                .flatten()
                .filter_map(move |(used, reset)| {
                    // A stale full window is still full until its reset. Only a
                    // limit without a known reset needs a recent reading.
                    (used >= 100.0 && reset.at_ms().map_or(fresh, |at| at > now))
                        .then(|| reset.at_ms())
                })
        });
        let mut blocked = false;
        let mut reset_at_ms = Some(now);
        for reset in self
            .other_blocks
            .iter()
            .copied()
            .chain(fence_resets)
            .chain(window_resets)
        {
            blocked = true;
            reset_at_ms = reset_at_ms
                .zip(reset.filter(|at| *at > now))
                .map(|(a, b)| a.max(b));
        }
        if blocked {
            return AllowanceState::Blocked { reset_at_ms };
        }

        let no_paid_path = !self.credit.older_credit.contains_key(self.account_id)
            && self
                .credit
                .credits
                .get(self.account_id)
                .is_some_and(|credit| !credit.spendable && credit.is_recent_at(now));
        if current_room || no_paid_path {
            AllowanceState::Eligible
        } else {
            AllowanceState::Unknown
        }
    }

    fn windows<'r>(
        &'r self,
        reading: &'r QuotaReading,
    ) -> impl Iterator<Item = Option<(f64, ResetTime)>> + 'r {
        let scoped = match &reading.scoped {
            ScopedList::Missing => &[][..],
            ScopedList::Listed(scoped) => scoped.as_slice(),
        };
        reading
            .general_window_entries()
            .map(|(_, window)| window.map(|window| (window.used_percent, window.resets_at)))
            .chain(scoped.iter().filter_map(|window| {
                model_matches_scope(self.model, &window.scope_id)
                    .then_some(Some((window.used_percent, window.resets_at)))
            }))
    }
}

#[cfg(test)]
#[path = "allowance_tests.rs"]
mod tests;
