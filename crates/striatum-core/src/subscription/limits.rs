//! An account's limits as its last reading stated them, and the figures that
//! prices and the share kept free are worked out from.
//!
//! A pool is built when readings arrive and used until the next build. Its
//! figures are worked out again for every use, because a window can reset and a
//! reading can grow too old in between.

use std::sync::Arc;

use super::{QuotaAccount, QuotaConstraint, SubscriptionPool};
use crate::accounts::quota_now::{reading_now, NextReset, ReadingOrigin, StatedWindow, WindowNow};
use crate::accounts::{AllocatorPolicy, EpochMs};

#[derive(Debug, Clone, PartialEq)]
pub struct AccountLimits {
    pub observed_at_ms: Option<EpochMs>,
    /// Usage Limits keeps serving this reading because it can't get a newer one.
    pub last_good: bool,
    /// The plan's long limit: its week, or its month for a plan without one.
    pub weekly: StatedWindow,
    pub short: Vec<StatedWindow>,
    pub scoped: Vec<(&'static str, StatedWindow)>,
}

impl AccountLimits {
    /// Whether the reading is recent enough to say anything at `now`.
    fn is_recent(&self, now: EpochMs, policy: &AllocatorPolicy) -> bool {
        let origin = ReadingOrigin {
            observed_at_ms: self.observed_at_ms,
            last_good: self.last_good,
            ..Default::default()
        };
        reading_now(Some(origin), now, policy).is_known()
    }

    /// Give `account` the quota that these limits leave at `now`. False when
    /// that isn't known.
    pub fn apply(&self, account: &mut QuotaAccount, now: EpochMs) -> bool {
        // The allocator differs here: it may try an account whose last-good
        // reading is from before a reset, because it learns from the refusal
        // when there is no quota after all. The prices learn nothing from one.
        // They would count a whole new window on a reading that nobody has
        // confirmed since.
        let unconfirmed = |window: &WindowNow| self.last_good && window.reset == NextReset::Passed;
        let weekly = self.weekly.now(now);
        let short: Vec<_> = self.short.iter().map(|window| window.now(now)).collect();
        if unconfirmed(&weekly) || short.iter().any(unconfirmed) {
            return false;
        }
        account.weekly_used = weekly.used_percent;
        account.weekly_remaining_fraction = share_left(&self.weekly, &weekly).clamp(0.0, 1.0);
        account.hours_to_reset = if weekly.reset == NextReset::Ahead {
            weekly.hours_left()
        } else {
            f64::INFINITY
        };
        account.short_windows = self
            .short
            .iter()
            .zip(&short)
            .map(|(stated, left)| constraint(stated, left))
            .collect();
        account.short_walled = account
            .short_windows
            .iter()
            .any(|window| window.remaining_points <= 0.0);
        account.scoped_windows = self
            .scoped
            .iter()
            .map(|(family, stated)| {
                let left = stated.now(now);
                // Only the models of this group lose their quota here.
                let known = !unconfirmed(&left);
                (*family, known.then(|| constraint(stated, &left)))
            })
            .collect();
        true
    }
}

/// The part of the window that is still ahead. A month without a fixed length
/// counts as whole: nothing says how much of it is gone.
fn share_left(stated: &StatedWindow, left: &WindowNow) -> f64 {
    if stated.window_minutes == 0 {
        return 1.0;
    }
    left.left_ms as f64 / (f64::from(stated.window_minutes) * 60_000.0)
}

fn constraint(stated: &StatedWindow, left: &WindowNow) -> QuotaConstraint {
    QuotaConstraint {
        window_minutes: i64::from(stated.window_minutes),
        remaining_points: 100.0 - left.used_percent,
        remaining_fraction: share_left(stated, left),
    }
}

impl SubscriptionPool {
    /// Work out the accounts' quota for `now`. An account whose reading no
    /// longer says what it has leaves its plan; the plan and its value stay.
    pub fn bring_to(&mut self, now: EpochMs, policy: &AllocatorPolicy) {
        self.now_ms = now;
        // The accounts and their limits match by position, which ends here.
        let limits = std::mem::take(&mut self.limits);
        for (index, limits) in limits.iter().enumerate() {
            let Some(plan) = self.plans.get_mut(index) else {
                break;
            };
            let known: Vec<bool> = plan
                .accounts
                .iter_mut()
                .zip(limits)
                .map(|(account, limits)| {
                    limits.is_recent(now, policy) && limits.apply(account, now)
                })
                .collect();
            if known.iter().all(|known| *known) {
                continue;
            }
            keep(&mut plan.accounts, &known);
            // The pace readings match the accounts by position as well.
            if let Some(pace) = &mut self.free_before_reset {
                if let Some(accounts) = Arc::make_mut(&mut pace.plans).get_mut(index) {
                    keep(accounts, &known);
                }
            }
        }
    }
}

fn keep<T>(items: &mut Vec<T>, known: &[bool]) {
    let mut known = known.iter();
    items.retain(|_| known.next().copied().unwrap_or(true));
}
