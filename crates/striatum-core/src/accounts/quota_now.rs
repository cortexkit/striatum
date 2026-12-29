//! What a reading of an account's limits says at a given time.
//!
//! The allocator, which places work on accounts, and the plan prices, which
//! also decide whether work may use a plan at all, both ask here. So a window
//! that began anew has the same quota for both, and a reading grows too old for
//! both at the same moment.

use super::decision::{AgeBand, ExclusionReason};
use super::types::{AllocatorPolicy, EpochMs, QuotaReading, QuotaWindow, ResetTime, ScopedWindow};

const MS_PER_MINUTE: i64 = 60_000;
const MS_PER_HOUR: f64 = 3_600_000.0;

/// The only `stale.class` value routing knows the meaning of (a preserved
/// reading served through a 429, 5xx or network failure). Any other class is
/// treated as unknown quota until routing's mapping covers it.
const STALE_CLASS_UPSTREAM_FAILED: &str = "upstream_failed";

/// Where a reading comes from: when it was taken, and what Usage Limits said
/// about its failures.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReadingOrigin<'a> {
    pub observed_at_ms: Option<EpochMs>,
    /// The account couldn't be read, so there is no usable reading.
    pub error_class: Option<&'a str>,
    /// An older reading that Usage Limits keeps serving through a failure.
    pub last_good: bool,
    /// Why the newer reading failed, for a `last_good` one that says it.
    pub stale_class: Option<&'a str>,
}

impl<'a> From<&'a QuotaReading> for ReadingOrigin<'a> {
    fn from(reading: &'a QuotaReading) -> Self {
        Self {
            observed_at_ms: reading.observed_at_ms,
            error_class: reading.error_class.as_deref(),
            last_good: reading.stale.is_some(),
            stale_class: reading
                .stale
                .as_ref()
                .and_then(|stale| stale.class.as_deref()),
        }
    }
}

/// Whether a reading can be used now.
#[derive(Debug, Clone, PartialEq)]
pub struct ReadingNow {
    /// Why nobody knows the account's quota now: never read, too old, or the
    /// provider failed. Empty for a usable reading.
    pub unknown: Vec<ExclusionReason>,
    pub age_band: Option<AgeBand>,
    pub age_factor: Option<f64>,
}

impl ReadingNow {
    pub fn is_known(&self) -> bool {
        self.unknown.is_empty()
    }
}

/// Judge a reading's age and failures. `None` is an account that was never read.
pub fn reading_now(
    origin: Option<ReadingOrigin<'_>>,
    now: EpochMs,
    policy: &AllocatorPolicy,
) -> ReadingNow {
    let mut judged = ReadingNow {
        unknown: Vec::new(),
        age_band: None,
        age_factor: None,
    };
    let Some(origin) = origin else {
        judged.unknown.push(ExclusionReason::QuotaMissing);
        return judged;
    };
    if let Some(error_class) = origin.error_class {
        judged.unknown.push(ExclusionReason::EntryErrorClass {
            error_class: error_class.to_owned(),
        });
    }
    if let Some(class) = origin.stale_class {
        if class != STALE_CLASS_UPSTREAM_FAILED {
            judged.unknown.push(ExclusionReason::StaleClassUnknown {
                class: class.to_owned(),
            });
        }
    }
    // A last-good reading may be used for less than 30 minutes from fetchedAt,
    // never from stale.since or local receipt time. Stale is a disclosure, not
    // unknown quota; unrecognized classes still fail closed.
    match reading_age_band(origin.observed_at_ms, origin.last_good, now, policy) {
        Ok((band, factor, age_ms)) => {
            judged.age_band = Some(band);
            if band == AgeBand::Excluded {
                judged.unknown.push(ExclusionReason::AgeExcluded { age_ms });
            } else {
                judged.age_factor = Some(factor);
            }
        }
        Err(reason) => judged.unknown.push(reason),
    }
    judged
}

/// The age band and factor for a reading observed at `observed_at_ms`, or the
/// reason its timestamp is unusable. Age is measured on routing's clock at
/// admission; a timestamp slightly ahead of the clock (within the allowed
/// skew) counts as age 0.
pub fn age_band(
    observed_at_ms: Option<EpochMs>,
    now: EpochMs,
    policy: &AllocatorPolicy,
) -> Result<(AgeBand, f64, i64), ExclusionReason> {
    let Some(observed_at_ms) = observed_at_ms else {
        return Err(ExclusionReason::TimestampMissing);
    };
    if observed_at_ms > now.saturating_add(policy.future_skew_ms) {
        return Err(ExclusionReason::ClockInvalid { observed_at_ms });
    }
    let age = (now - observed_at_ms).max(0);
    if age < policy.full_band_ms {
        Ok((AgeBand::Full, 1.0, age))
    } else if age < policy.excluded_band_ms {
        let span = (policy.excluded_band_ms - policy.full_band_ms) as f64;
        let into = (age - policy.full_band_ms) as f64;
        let factor = 1.0 - (1.0 - policy.discounted_floor_factor) * (into / span);
        Ok((AgeBand::Discounted, factor, age))
    } else {
        Ok((AgeBand::Excluded, 0.0, age))
    }
}

/// A reading disclosed as last-good has its own age limit, measured from
/// fetchedAt just like an ordinary reading.
pub fn reading_age_band(
    observed_at_ms: Option<EpochMs>,
    last_good: bool,
    now: EpochMs,
    policy: &AllocatorPolicy,
) -> Result<(AgeBand, f64, i64), ExclusionReason> {
    if last_good {
        let mut policy = policy.clone();
        policy.excluded_band_ms = crate::quota::LAST_GOOD_MAX_AGE_MS;
        age_band(observed_at_ms, now, &policy)
    } else {
        age_band(observed_at_ms, now, policy)
    }
}

/// One usage window as a reading states it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct StatedWindow {
    pub used_percent: f64,
    pub resets_at: ResetTime,
    /// Zero for a month, which has no fixed length.
    pub window_minutes: u32,
}

impl From<&QuotaWindow> for StatedWindow {
    fn from(window: &QuotaWindow) -> Self {
        Self {
            used_percent: window.used_percent,
            resets_at: window.resets_at,
            window_minutes: window.window_minutes,
        }
    }
}

impl From<&ScopedWindow> for StatedWindow {
    fn from(window: &ScopedWindow) -> Self {
        Self {
            used_percent: window.used_percent,
            resets_at: window.resets_at,
            window_minutes: window.window_minutes,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NextReset {
    /// The provider stated it, and it is still ahead.
    Ahead,
    /// The stated reset has passed, so the window began anew. When it ends is
    /// known only from the next reading.
    Passed,
    NotStated,
}

/// What one window has now.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WindowNow {
    pub used_percent: f64,
    /// Until the stated reset, or else the window's own length.
    pub left_ms: i64,
    pub reset: NextReset,
}

impl WindowNow {
    pub fn hours_left(&self) -> f64 {
        self.left_ms as f64 / MS_PER_HOUR
    }
}

impl StatedWindow {
    /// A window whose reset has passed is empty, with its whole length ahead,
    /// though the reading is from before. A window without a stated reset keeps
    /// its use, and its own length is the longest that it can last.
    pub fn now(&self, now: EpochMs) -> WindowNow {
        let whole = i64::from(self.window_minutes) * MS_PER_MINUTE;
        let (used_percent, left_ms, reset) = match self.resets_at {
            ResetTime::At(_) if reset_over(self.resets_at, now) => (0.0, whole, NextReset::Passed),
            ResetTime::At(at) => (self.used_percent, at - now, NextReset::Ahead),
            ResetTime::Missing | ResetTime::Unparsable => {
                (self.used_percent, whole, NextReset::NotStated)
            }
        };
        WindowNow {
            used_percent,
            left_ms,
            reset,
        }
    }

    /// Whether the use surely belongs to an earlier window, however old the
    /// reading is. Without a stated reset, that is one window length after it.
    pub(super) fn is_over(&self, observed_at_ms: Option<EpochMs>, now: EpochMs) -> bool {
        match self.resets_at {
            ResetTime::At(_) => reset_over(self.resets_at, now),
            ResetTime::Missing | ResetTime::Unparsable => observed_at_ms.is_none_or(|at| {
                at.saturating_add(i64::from(self.window_minutes) * MS_PER_MINUTE) <= now
            }),
        }
    }
}

/// Whether the period that a window's usage was measured in has ended.
pub(super) fn reset_over(resets_at: ResetTime, now: EpochMs) -> bool {
    matches!(resets_at, ResetTime::At(reset) if reset <= now)
}

/// A full-band reading routing can trust: no entry-level error, a valid
/// timestamp under the full-band age, and a covered `stale.class`.
pub(super) fn fresh_full(reading: &QuotaReading, now: EpochMs, policy: &AllocatorPolicy) -> bool {
    let stale_ok = reading
        .stale
        .as_ref()
        .and_then(|stale| stale.class.as_deref())
        .is_none_or(|class| class == "upstream_failed");
    reading.error_class.is_none()
        && stale_ok
        && matches!(
            age_band(reading.observed_at_ms, now, policy),
            Ok((AgeBand::Full, _, _))
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: EpochMs = 1_800_000_000_000;
    const HOUR: i64 = 3_600_000;

    fn week(used_percent: f64, resets_at: ResetTime) -> WindowNow {
        StatedWindow {
            used_percent,
            resets_at,
            window_minutes: 10_080,
        }
        .now(NOW)
    }

    #[test]
    fn a_window_is_judged_by_its_reset() {
        let whole = 168 * HOUR;
        for (resets_at, used_percent, left_ms, reset) in [
            (ResetTime::At(NOW + HOUR), 97.0, HOUR, NextReset::Ahead),
            (ResetTime::At(NOW), 0.0, whole, NextReset::Passed),
            (ResetTime::At(NOW - HOUR), 0.0, whole, NextReset::Passed),
            (ResetTime::Missing, 97.0, whole, NextReset::NotStated),
            (ResetTime::Unparsable, 97.0, whole, NextReset::NotStated),
        ] {
            assert_eq!(
                week(97.0, resets_at),
                WindowNow {
                    used_percent,
                    left_ms,
                    reset,
                },
                "{resets_at:?}"
            );
        }
        assert_eq!(week(97.0, ResetTime::Missing).hours_left(), 168.0);
    }

    #[test]
    fn a_reading_that_cannot_be_used_says_why() {
        let policy = AllocatorPolicy::default();
        let minutes = |minutes: i64| ReadingOrigin {
            observed_at_ms: Some(NOW - minutes * MS_PER_MINUTE),
            ..Default::default()
        };
        let reasons = |origin| reading_now(origin, NOW, &policy).unknown;
        assert_eq!(reasons(None), [ExclusionReason::QuotaMissing]);
        assert!(reasons(Some(minutes(19))).is_empty());
        assert_eq!(
            reasons(Some(minutes(20))),
            [ExclusionReason::AgeExcluded {
                age_ms: 20 * MS_PER_MINUTE
            }]
        );
        let kept = |age| ReadingOrigin {
            last_good: true,
            stale_class: Some("upstream_failed"),
            ..minutes(age)
        };
        assert!(reasons(Some(kept(29))).is_empty());
        assert_eq!(reasons(Some(kept(30))).len(), 1);
        assert_eq!(
            reasons(Some(ReadingOrigin {
                error_class: Some("credential_unusable"),
                ..minutes(1)
            })),
            [ExclusionReason::EntryErrorClass {
                error_class: "credential_unusable".into()
            }]
        );
    }
}
