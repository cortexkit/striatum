//! Time-of-day price schedules served by the model catalog (`time_windows`).
//!
//! Some providers bill a multiple of their base rate during named hours of the
//! week, for example twice the base price on weekday mornings UTC. The catalog
//! serves each such schedule beside the base rates: which provider (and
//! optionally which of its models) it covers, the multiplier, the weekly spans
//! it is active in, dated exceptions such as public holidays, and the era the
//! schedule is in force for. This module decodes those entries and answers the
//! one question callers need: which multiplier applies to a route at an instant.
//!
//! Evaluation is pure: the weekday and minute of day are computed from Unix
//! milliseconds directly, so no calendar library is needed. Only the `UTC`
//! timezone is evaluated; a schedule in any other timezone is ignored rather
//! than evaluated in the wrong zone.

use serde::Deserialize;
use serde_json::Value;

const MS_PER_MINUTE: i64 = 60_000;
const MS_PER_DAY: i64 = 86_400_000;

/// The fraction a schedule multiplies the base rate by while it is active.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub struct TimeWindowMultiplier {
    pub numerator: u64,
    pub denominator: u64,
}

impl TimeWindowMultiplier {
    /// `None` for a zero numerator or denominator: neither describes a price.
    pub fn value(self) -> Option<f64> {
        if self.numerator == 0 || self.denominator == 0 {
            return None;
        }
        Some(self.numerator as f64 / self.denominator as f64)
            .filter(|value| value.is_finite() && *value > 0.0)
    }
}

/// One weekly span: the ISO weekdays it covers (1 = Monday .. 7 = Sunday) and
/// the half-open minute-of-day range `[start_minute, end_minute)` in the
/// schedule's timezone.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct TimeWindowSpan {
    pub weekdays: Vec<u8>,
    pub start_minute: u16,
    pub end_minute: u16,
}

/// A dated interval `[from_ms, until_ms)` in which the schedule does not apply,
/// such as a public holiday on which the provider charges its base rate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub struct TimeWindowException {
    pub from_ms: i64,
    pub until_ms: i64,
}

/// One served `time_windows` entry. Fields the catalog serves for people
/// (`quote`, `source_ref`, `review_by_ms`, exception notes) are not decoded.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct TimeWindowSchedule {
    pub provider: String,
    /// The window's name, the suffix of its rate keys (`rate.input.window.peak`).
    pub window: String,
    /// The provider's models the schedule covers; `None` covers all of them.
    #[serde(default)]
    pub models: Option<Vec<String>>,
    pub multiplier: TimeWindowMultiplier,
    pub timezone: String,
    pub spans: Vec<TimeWindowSpan>,
    #[serde(default)]
    pub exceptions: Vec<TimeWindowException>,
    /// The schedule is in force over `[established_at_ms, until_ms)`; a missing
    /// `until_ms` leaves it open-ended.
    pub established_at_ms: i64,
    #[serde(default)]
    pub until_ms: Option<i64>,
}

impl TimeWindowSchedule {
    /// Whether the schedule covers this provider's model at all, at any time.
    pub fn covers(&self, provider: &str, model_id: &str) -> bool {
        self.provider == provider
            && self
                .models
                .as_ref()
                .is_none_or(|models| models.iter().any(|model| model == model_id))
    }

    /// Whether the schedule is in force and inside one of its spans at `at_ms`.
    pub fn is_active_at(&self, at_ms: i64) -> bool {
        if self.timezone != "UTC" {
            return false;
        }
        if at_ms < self.established_at_ms || self.until_ms.is_some_and(|until| at_ms >= until) {
            return false;
        }
        if self
            .exceptions
            .iter()
            .any(|exception| (exception.from_ms..exception.until_ms).contains(&at_ms))
        {
            return false;
        }
        let (weekday, minute) = utc_weekday_and_minute(at_ms);
        self.spans.iter().any(|span| {
            span.weekdays.contains(&weekday)
                && (span.start_minute..span.end_minute).contains(&minute)
        })
    }
}

/// The ISO weekday (1 = Monday .. 7 = Sunday) and UTC minute of day of a Unix
/// millisecond instant. Day 0 of the Unix epoch, 1970-01-01, was a Thursday.
pub fn utc_weekday_and_minute(at_ms: i64) -> (u8, u16) {
    let day = at_ms.div_euclid(MS_PER_DAY);
    let weekday = (day + 3).rem_euclid(7) + 1;
    let minute = at_ms.rem_euclid(MS_PER_DAY) / MS_PER_MINUTE;
    (weekday as u8, minute as u16)
}

/// Decode a served `time_windows` array. A malformed entry is skipped rather
/// than failing the catalog read it arrived with: losing one schedule costs a
/// price adjustment, losing the catalog costs every route its facts. Anything
/// other than an array (including an absent field) decodes as no schedules.
pub fn decode_time_windows(value: Option<&Value>) -> Vec<TimeWindowSchedule> {
    value
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|entry| TimeWindowSchedule::deserialize(entry).ok())
        .collect()
}

/// The multiplier in force for `provider`'s `model_id` at `at_ms`, or `None`
/// when no usable schedule covering the route is active then. When several are
/// active at once, the highest wins: an estimate that holds money against a
/// spending limit should err towards the larger charge.
pub fn active_multiplier<'a>(
    schedules: impl IntoIterator<Item = &'a TimeWindowSchedule>,
    provider: &str,
    model_id: &str,
    at_ms: i64,
) -> Option<f64> {
    schedules
        .into_iter()
        .filter(|schedule| schedule.covers(provider, model_id) && schedule.is_active_at(at_ms))
        .filter_map(|schedule| schedule.multiplier.value())
        .reduce(f64::max)
}

#[cfg(test)]
#[path = "time_windows_tests.rs"]
mod tests;
