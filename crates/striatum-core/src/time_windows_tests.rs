//! The schedules here are Fusiform's real `time_windows` replies, copied from its
//! served-payloads golden at commit 62368b98 into
//! `tests/fixtures/fusiform-time-windows-62368b98.json` (the fixture's `source`
//! field names the golden and its SHA-256).

use super::*;
use serde_json::json;

const GOLDEN: &str = include_str!("../tests/fixtures/fusiform-time-windows-62368b98.json");

const BOTH_DEEPSEEK: &str = "catalog.get — time windows: DeepSeek peak rates and both schedules";
const EVERY_DAY_CASE: &str =
    "catalog.get — time windows: DeepSeek on Saturday 2026-09-05 02:00Z, every-day schedule";
const WEEKDAY_CASE: &str =
    "catalog.get — time windows: DeepSeek on Saturday 2026-09-12 02:00Z, weekday schedule";
const BEFORE_CASE: &str = "catalog.get — time windows: DeepSeek before its first schedule";
const OLLAMA_CASE: &str = "catalog.get — time windows: Ollama Cloud scoped to its DeepSeek rows";

/// 2026-09-14 is a Monday inside the weekday-only schedule's era.
const MONDAY_0000: i64 = 1_789_344_000_000;
const MINUTE: i64 = 60_000;
const HOUR: i64 = 60 * MINUTE;

fn case(name: &str) -> (Value, Vec<TimeWindowSchedule>) {
    let golden: Value = serde_json::from_str(GOLDEN).unwrap();
    let case = &golden["cases"][name];
    assert!(case.is_object(), "missing golden case {name}");
    let schedules = decode_time_windows(case.get("time_windows"));
    (case["request"].clone(), schedules)
}

fn deepseek() -> Vec<TimeWindowSchedule> {
    let (_, schedules) = case(BOTH_DEEPSEEK);
    assert_eq!(schedules.len(), 2, "both DeepSeek eras decode");
    schedules
}

fn deepseek_at(at_ms: i64) -> Option<f64> {
    active_multiplier(&deepseek(), "deepseek", "deepseek-flash", at_ms)
}

#[test]
fn epoch_arithmetic_names_the_iso_weekday_and_utc_minute() {
    assert_eq!(
        utc_weekday_and_minute(0),
        (4, 0),
        "1970-01-01 was a Thursday"
    );
    assert_eq!(utc_weekday_and_minute(-1), (3, 1439));
    assert_eq!(utc_weekday_and_minute(MONDAY_0000), (1, 0));
    assert_eq!(
        utc_weekday_and_minute(MONDAY_0000 + 6 * 24 * HOUR + 23 * HOUR + 59 * MINUTE),
        (7, 1439)
    );
}

#[test]
fn each_golden_case_answers_at_its_own_requested_instant() {
    let (request, schedules) = case(EVERY_DAY_CASE);
    let at = request["at_ms"].as_i64().unwrap();
    assert_eq!(utc_weekday_and_minute(at), (6, 120), "Saturday 02:00Z");
    assert_eq!(
        active_multiplier(&schedules, "deepseek", "deepseek-flash", at),
        Some(2.0),
        "the first schedule applies every day"
    );

    let (request, schedules) = case(WEEKDAY_CASE);
    let at = request["at_ms"].as_i64().unwrap();
    assert_eq!(utc_weekday_and_minute(at), (6, 120), "Saturday 02:00Z");
    assert_eq!(schedules.len(), 2);
    assert_eq!(
        active_multiplier(&schedules, "deepseek", "deepseek-flash", at),
        None,
        "the second schedule covers weekdays only"
    );

    let (request, schedules) = case(BEFORE_CASE);
    assert!(schedules.is_empty(), "no schedule served before the first");
    let at = request["at_ms"].as_i64().unwrap();
    assert_eq!(deepseek_at(at), None);
}

#[test]
fn deepseek_eras_switch_from_every_day_to_weekdays() {
    assert_eq!(
        deepseek_at(1_788_573_600_000),
        Some(2.0),
        "Sat 2026-09-05 02:00Z"
    );
    assert_eq!(
        deepseek_at(1_789_178_400_000),
        None,
        "Sat 2026-09-12 02:00Z"
    );
    // 02:00Z on 2026-08-16, the day the schedule took effect at 16:00Z, and the
    // next morning.
    assert_eq!(deepseek_at(1_786_845_600_000), None);
    assert_eq!(deepseek_at(1_786_845_600_000 + 24 * HOUR), Some(2.0));
}

#[test]
fn weekday_spans_are_half_open_on_both_peaks() {
    for (offset, expected, label) in [
        (59 * MINUTE, None, "00:59"),
        (HOUR, Some(2.0), "01:00 starts the first peak"),
        (2 * HOUR, Some(2.0), "02:00"),
        (3 * HOUR + 59 * MINUTE, Some(2.0), "03:59"),
        (4 * HOUR, None, "04:00 ends the first peak"),
        (5 * HOUR, None, "05:00"),
        (6 * HOUR, Some(2.0), "06:00 starts the second peak"),
        (9 * HOUR + 59 * MINUTE, Some(2.0), "09:59"),
        (10 * HOUR, None, "10:00 ends the second peak"),
        (15 * HOUR, None, "15:00"),
    ] {
        assert_eq!(
            deepseek_at(MONDAY_0000 + offset),
            expected,
            "Monday {label}"
        );
    }
}

#[test]
fn chinese_public_holidays_are_off_peak() {
    // National Day, Thursday 2026-10-01 02:00Z, and the Mid-Autumn Festival,
    // Friday 2026-09-25 02:00Z.
    assert_eq!(deepseek_at(1_790_820_000_000), None);
    assert_eq!(deepseek_at(1_790_301_600_000), None);
    // The Thursday before the holiday is an ordinary peak.
    assert_eq!(deepseek_at(1_790_820_000_000 - 7 * 24 * HOUR), Some(2.0));
}

#[test]
fn ollama_cloud_schedule_covers_only_its_listed_models() {
    let (_, schedules) = case(OLLAMA_CASE);
    let monday_1500 = 1_791_212_400_000;
    let saturday_1500 = 1_791_039_600_000;
    assert_eq!(
        active_multiplier(
            &schedules,
            "ollama-cloud",
            "deepseek-v4.1-flash",
            monday_1500
        ),
        Some(2.0)
    );
    assert_eq!(
        active_multiplier(&schedules, "ollama-cloud", "kimi-k3", monday_1500),
        None
    );
    assert_eq!(
        active_multiplier(
            &schedules,
            "ollama-cloud",
            "deepseek-v4.1-flash",
            saturday_1500
        ),
        None
    );
    assert_eq!(
        active_multiplier(&schedules, "deepseek", "deepseek-v4.1-flash", monday_1500),
        None,
        "a schedule covers only its own provider"
    );
}

#[test]
fn an_unknown_timezone_is_ignored() {
    let mut schedules = deepseek();
    for schedule in &mut schedules {
        schedule.timezone = "Asia/Shanghai".into();
    }
    assert_eq!(
        active_multiplier(&schedules, "deepseek", "deepseek-flash", 1_788_573_600_000),
        None
    );
}

fn synthetic(numerator: u64, denominator: u64) -> Value {
    json!({
        "provider": "fixture-provider", "window": "peak", "timezone": "UTC",
        "multiplier": {"numerator": numerator, "denominator": denominator},
        "spans": [{"weekdays": [1, 2, 3, 4, 5, 6, 7], "start_minute": 0, "end_minute": 1440}],
        "exceptions": [], "established_at_ms": 0
    })
}

#[test]
fn malformed_and_zero_multiplier_entries_are_skipped_and_the_highest_wins() {
    let served = json!([
        synthetic(3, 2),
        {"provider": "fixture-provider", "window": "peak"},
        synthetic(0, 1),
        synthetic(5, 0),
        synthetic(2, 1),
    ]);
    let schedules = decode_time_windows(Some(&served));
    assert_eq!(
        schedules.len(),
        4,
        "only the entry missing fields is dropped"
    );
    assert_eq!(
        active_multiplier(&schedules, "fixture-provider", "any-model", MONDAY_0000),
        Some(2.0)
    );
    assert_eq!(
        active_multiplier(
            &schedules[1..3],
            "fixture-provider",
            "any-model",
            MONDAY_0000
        ),
        None,
        "a zero numerator or denominator never prices"
    );
    assert!(decode_time_windows(Some(&json!({"not": "an array"}))).is_empty());
    assert!(decode_time_windows(None).is_empty());
}
