//! What stands between an account and one more request: the provider's own
//! limit, routing's built-in reserve, or something else. Asked only about a
//! request that would otherwise end.

use super::eligibility::{assess_reading, reserve_for};
use super::types::{
    model_matches_scope, AllocatorPolicy, EpochMs, QuotaReading, ResetTime, ScopedList,
};
use super::ApplicableWindow;

/// How the windows of one reading that count for one model stand.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Limits {
    /// The reading can be used at all: recent, complete and without an error.
    pub known: bool,
    /// At least one window stands at the provider's own limit.
    pub at_limit: bool,
    /// At least one window below the limit is inside routing's built-in reserve.
    pub built_in_reserve: bool,
    /// At least one window below the limit is inside a reserve or a floor that
    /// a person set. A reset doesn't open the account then.
    pub set_reserve: bool,
}

/// The policy with routing's own last percents given up. A weekly reserve that
/// a person set stays.
pub fn without_built_in_reserve(policy: &AllocatorPolicy) -> AllocatorPolicy {
    let mut policy = policy.clone();
    policy.reserve_five_hour = 0.0;
    if !policy.weekly_reserve_set {
        policy.reserve_seven_day = 0.0;
    }
    policy
}

pub fn limits(
    reading: &QuotaReading,
    model: &str,
    now: EpochMs,
    policy: &AllocatorPolicy,
) -> Limits {
    let mut limits = Limits::default();
    if !assess_reading(Some(reading), now, policy)
        .unknown
        .is_empty()
    {
        return limits;
    }
    let family = policy.family_for_model(model);
    let floor = |minutes: u32| {
        policy
            .pool_floors
            .iter()
            .filter(|floor| {
                floor.key.name.is_none()
                    && floor.key.scope.applies_to(model, family)
                    && floor.key.window_minutes == Some(minutes)
            })
            .map(|floor| floor.remaining_percent)
            .chain(policy.soft_quota_remaining_percent)
            .fold(0.0, f64::max)
    };
    let lifted = without_built_in_reserve(policy);
    let general = reading.required_windows().into_iter().filter_map(|id| {
        let window = reading.window(id)?;
        let key = ApplicableWindow::from(id);
        Some((
            window.measured(),
            window.resets_at,
            reserve_for(key, policy),
            reserve_for(key, &lifted).max(floor(window.window_minutes)),
        ))
    });
    let scoped = match &reading.scoped {
        ScopedList::Listed(windows) => windows.as_slice(),
        ScopedList::Missing => &[],
    };
    let scoped = scoped
        .iter()
        .filter(|window| model_matches_scope(model, &window.scope_id))
        .map(|window| {
            (
                window.measured(),
                window.resets_at,
                policy.reserve_scoped,
                policy.reserve_scoped,
            )
        });
    for (used, resets_at, reserve, set_reserve) in general.chain(scoped) {
        limits.known = true;
        if !(0.0..=100.0).contains(&used)
            || matches!(resets_at, ResetTime::At(reset) if reset <= now)
        {
            // Nobody knows how this window stands now.
            return Limits::default();
        }
        if used >= 100.0 {
            limits.at_limit = true;
        } else if set_reserve > 0.0 && 100.0 - used - set_reserve <= 0.0 {
            limits.set_reserve = true;
        } else if 100.0 - used - reserve <= 0.0 {
            limits.built_in_reserve = true;
        }
    }
    limits
}
