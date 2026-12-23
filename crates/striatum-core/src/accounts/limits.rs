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
    /// At least one window below the limit has no more left than a person wants
    /// to keep: a weekly reserve, or a minimum for one quota pool (its floor).
    /// Work may not use that share, so a reset of another window doesn't open
    /// the account.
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

#[cfg(test)]
mod tests {
    use super::super::types::{ObservationSource, QuotaWindow, ScopedWindow};
    use super::super::{PoolFloor, PoolKey, PoolScope};
    use super::*;

    const NOW: EpochMs = 1_798_000_000_000;

    fn reading(five_hours: f64, week: f64) -> QuotaReading {
        let window = |used_percent, window_minutes| QuotaWindow {
            used_percent,
            measured_percent: None,
            raw_utilization: None,
            resets_at: ResetTime::At(NOW + 3_600_000),
            window_minutes,
            window_kind: None,
            source: ObservationSource::Poll,
        };
        QuotaReading {
            observed_at_ms: Some(NOW - 1_000),
            error_class: None,
            stale: None,
            five_hour: None,
            seven_day: None,
            general_windows: Some(vec![window(five_hours, 300), window(week, 10_080)]),
            scoped: ScopedList::Missing,
            pool_windows: None,
            unmetered_pools: Vec::new(),
        }
    }

    fn check(reading: &QuotaReading, policy: &AllocatorPolicy) -> Limits {
        limits(reading, "claude-haiku-5-5", NOW, policy)
    }

    #[test]
    fn windows_are_told_apart_by_what_closes_them() {
        let policy = AllocatorPolicy::default();
        let set = |percent| AllocatorPolicy {
            reserve_seven_day: percent,
            weekly_reserve_set: true,
            ..AllocatorPolicy::default()
        };
        let known = Limits {
            known: true,
            ..Limits::default()
        };
        for (five_hours, week, policy, expected) in [
            (10.0, 98.9, &policy, known),
            (
                10.0,
                99.4,
                &policy,
                Limits {
                    built_in_reserve: true,
                    ..known
                },
            ),
            (
                99.4,
                10.0,
                &policy,
                Limits {
                    built_in_reserve: true,
                    ..known
                },
            ),
            (
                100.0,
                10.0,
                &policy,
                Limits {
                    at_limit: true,
                    ..known
                },
            ),
            (
                10.0,
                99.4,
                &set(1.0),
                Limits {
                    set_reserve: true,
                    ..known
                },
            ),
            (10.0, 99.4, &set(0.0), known),
            (
                100.0,
                96.0,
                &set(5.0),
                Limits {
                    at_limit: true,
                    set_reserve: true,
                    ..known
                },
            ),
        ] {
            assert_eq!(
                check(&reading(five_hours, week), policy),
                expected,
                "{five_hours} {week}"
            );
        }
        let floor = AllocatorPolicy {
            pool_floors: vec![PoolFloor {
                key: PoolKey {
                    window_minutes: Some(10_080),
                    scope: PoolScope::EveryModel,
                    name: None,
                },
                remaining_percent: 20.0,
            }],
            ..AllocatorPolicy::default()
        };
        assert!(check(&reading(100.0, 85.0), &floor).set_reserve);
        assert!(!check(&reading(100.0, 70.0), &floor).set_reserve);
    }

    #[test]
    fn the_providers_own_number_decides() {
        let policy = AllocatorPolicy::default();
        let mut zeroed = reading(10.0, 0.0);
        let windows = zeroed.general_windows.as_mut().unwrap();
        windows[1].measured_percent = Some(100.0);
        assert!(check(&zeroed, &policy).at_limit);
        let windows = zeroed.general_windows.as_mut().unwrap();
        windows[1].measured_percent = Some(99.4);
        assert!(check(&zeroed, &policy).built_in_reserve);
    }

    #[test]
    fn a_models_own_window_counts_for_that_model_only() {
        let policy = AllocatorPolicy::default();
        let mut reading = reading(10.0, 10.0);
        reading.scoped = ScopedList::Listed(vec![ScopedWindow {
            scope_id: "haiku".into(),
            window_minutes: 10_080,
            used_percent: 100.0,
            measured_percent: None,
            resets_at: ResetTime::At(NOW + 3_600_000),
        }]);
        assert!(limits(&reading, "claude-haiku-5-5", NOW, &policy).at_limit);
        assert!(!limits(&reading, "claude-opus-5-5", NOW, &policy).at_limit);
    }

    #[test]
    fn an_unusable_reading_says_nothing() {
        let policy = AllocatorPolicy::default();
        let mut old = reading(10.0, 100.0);
        old.observed_at_ms = Some(NOW - 60 * 60_000);
        let mut failed = reading(10.0, 100.0);
        failed.error_class = Some("credential_unusable".into());
        let mut over = reading(10.0, 100.0);
        over.general_windows.as_mut().unwrap()[1].resets_at = ResetTime::At(NOW);
        for reading in [old, failed, over] {
            assert_eq!(check(&reading, &policy), Limits::default());
        }
    }
}
