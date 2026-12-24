//! Windows that reset after the last refresh built the pools.
//!
//! The reading describes the use before the reset. Counting such a window as
//! full would close a pool whose only account just got its quota back, for up to
//! a minute, and exactly when callers that waited for the reset come back. The
//! next refresh leaves the window out as well, so both see the same quota.

use striatum_core::subscription::{QuotaAccount, QuotaConstraint, SubscriptionPool};

/// Move the windows of one plan `elapsed` hours on, and take out those that
/// reset since. An account whose weekly window reset has no known quota left, so
/// it goes as a whole, as it does when a refresh reads it.
pub(super) fn age_plan(pool: &mut SubscriptionPool, plan: usize, elapsed: f64, now: i64) {
    let mut passed = false;
    let weekly_passed: Vec<bool> = pool.plans[plan]
        .accounts
        .iter_mut()
        .map(|account| {
            let weekly_passed = account.hours_to_reset <= elapsed;
            passed |= weekly_passed | age(account, elapsed);
            weekly_passed
        })
        .collect();
    if !passed {
        return;
    }
    keep_unless(&mut pool.plans[plan].accounts, &weekly_passed);
    let Some(pace) = &mut pool.free_before_reset else {
        return;
    };
    // Pace readings are matched with the plan's accounts and windows by
    // position, so the same ones have to go.
    let plans = std::sync::Arc::make_mut(&mut pace.plans);
    if let Some(accounts) = plans.get_mut(plan) {
        for account in accounts.iter_mut() {
            account.short.retain(|window| window.resets_at_ms > now);
            account
                .scoped
                .retain(|(_, window)| window.resets_at_ms > now);
        }
        keep_unless(accounts, &weekly_passed);
    }
}

fn keep_unless<T>(items: &mut Vec<T>, drop: &[bool]) {
    let mut drop = drop.iter();
    items.retain(|_| !drop.next().copied().unwrap_or(false));
}

/// Says whether a window other than the weekly one reset.
fn age(account: &mut QuotaAccount, elapsed: f64) -> bool {
    let stays = |window: &mut QuotaConstraint| {
        // A durationless window has utilization pressure only.
        // Keep it until the next observation rather than inventing decay.
        if window.window_minutes == 0 {
            return true;
        }
        window.remaining_fraction -= (elapsed * 60.0) / window.window_minutes as f64;
        window.remaining_fraction > f64::EPSILON
    };
    let (short, scoped) = (account.short_windows.len(), account.scoped_windows.len());
    account.short_windows.retain_mut(stays);
    let short_passed = account.short_windows.len() < short;
    if short_passed {
        account.short_walled = account
            .short_windows
            .iter()
            .any(|window| window.remaining_points <= 0.0);
    }
    account
        .scoped_windows
        .retain_mut(|(_, window)| window.as_mut().is_none_or(stays));
    if account.hours_to_reset > 0.0 {
        let left = (account.hours_to_reset - elapsed).max(0.0);
        account.weekly_remaining_fraction *= left / account.hours_to_reset;
        account.hours_to_reset = left;
    }
    short_passed || account.scoped_windows.len() < scoped
}
