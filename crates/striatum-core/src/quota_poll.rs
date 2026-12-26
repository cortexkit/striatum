use std::collections::{BTreeMap, BTreeSet};

use crate::quota::ProviderUsage;
use crate::quota_extract::{extract_windows, fetched_at_ms};
use crate::route_state_store::{
    QuotaReadingLogRow, QuotaStaleDisclosure, RouteStateResult, RouteStateStore,
};

/// Keep three days of recent quota history for interval analysis.
pub const READING_LOG_RETENTION_DAYS: i64 = 3;
pub const READING_INTERVAL_MIN_ELAPSED_MS: i64 = 10 * 60_000;

const DAY_MS: i64 = 24 * 60 * 60_000;

/// The sole account-key rendering shared by quota readings and usage attribution.
pub fn render_account_key(provider_id: &str, account: Option<&str>) -> String {
    format!("{provider_id}/{}", account.unwrap_or_default())
}

/// Normalize one provider entry observed by the local poll into append-only rows.
/// `observed_at` is never derived from producer data; `fetched_at` is never replaced
/// by the poll clock when the producer omitted it.
pub fn reading_log_rows_for_poll(
    entry: &ProviderUsage,
    provider_id: &str,
    capacity_keys: &[String],
    observed_at: i64,
) -> Vec<QuotaReadingLogRow> {
    if !entry.is_healthy() {
        return Vec::new();
    }

    let account_key = render_account_key(provider_id, entry.account_identity());
    let fetched_at = fetched_at_ms(entry).and_then(|value| i64::try_from(value).ok());
    let banked_credit_count = entry
        .saved_resets
        .as_ref()
        .and_then(|saved| saved.available_count);
    let stale = entry.stale.as_ref().map(|disclosure| QuotaStaleDisclosure {
        since: disclosure.since.clone(),
        class: disclosure.class.clone(),
    });

    extract_windows(entry, &entry.provider, capacity_keys)
        .into_iter()
        .map(|window| QuotaReadingLogRow {
            account_key: account_key.clone(),
            window_key: window.window_key,
            observed_at,
            used_percent: window.utilization * 100.0,
            raw_used_percent: window.raw_used_percent,
            resets_at: finite_i64(window.resets_at),
            window_minutes: window
                .window_ms
                .and_then(|millis| finite_i64(Some(millis / 60_000.0))),
            banked_credit_count,
            fetched_at,
            stale: stale.clone(),
        })
        .collect()
}

/// Persist one local poll and apply age retention at the same poll-clock boundary.
pub fn record_reading_log_poll(
    store: &(impl RouteStateStore + ?Sized),
    entry: &ProviderUsage,
    provider_id: &str,
    capacity_keys: &[String],
    observed_at: i64,
) -> RouteStateResult<usize> {
    store.prune_quota_readings(observed_at)?;
    store.append_quota_readings(&reading_log_rows_for_poll(
        entry,
        provider_id,
        capacity_keys,
        observed_at,
    ))
}

fn finite_i64(value: Option<f64>) -> Option<i64> {
    value
        .filter(|value| value.is_finite())
        .map(|value| value as i64)
}

#[derive(Debug, Clone, PartialEq)]
pub struct QuotaReadingInterval {
    pub account_key: String,
    pub window_key: String,
    pub from_observed_at: i64,
    pub to_observed_at: i64,
    pub from_fetched_at: i64,
    pub to_fetched_at: i64,
    pub elapsed_ms: i64,
    pub raw_used_percent_delta: f64,
}

/// Admit anchored source-time intervals independently for every account/window.
/// Missing verification fields clear the anchor. Pair-level discontinuities make
/// the current clean row the new anchor, so no later interval spans the break.
pub fn admit_reading_intervals(rows: &[QuotaReadingLogRow]) -> Vec<QuotaReadingInterval> {
    let mut groups: BTreeMap<(&str, &str), Vec<&QuotaReadingLogRow>> = BTreeMap::new();
    for row in rows {
        groups
            .entry((row.account_key.as_str(), row.window_key.as_str()))
            .or_default()
            .push(row);
    }

    let mut intervals = Vec::new();
    for ((account_key, window_key), mut readings) in groups {
        readings.sort_by_key(|row| row.observed_at);
        let mut anchor: Option<&QuotaReadingLogRow> = None;
        for reading in readings {
            let Some((fetched_at, raw_used_percent, banked_credit_count)) = clean_parts(reading)
            else {
                anchor = None;
                continue;
            };
            let Some(previous) = anchor else {
                anchor = Some(reading);
                continue;
            };
            let Some((previous_fetched_at, previous_raw_used_percent, previous_banked_count)) =
                clean_parts(previous)
            else {
                anchor = Some(reading);
                continue;
            };

            if fetched_at == previous_fetched_at {
                continue;
            }
            if fetched_at < previous_fetched_at
                || raw_used_percent < previous_raw_used_percent
                || banked_credit_count != previous_banked_count
                || reading.resets_at != previous.resets_at
                || reading.window_minutes != previous.window_minutes
            {
                anchor = Some(reading);
                continue;
            }

            let elapsed_ms = fetched_at - previous_fetched_at;
            if elapsed_ms < READING_INTERVAL_MIN_ELAPSED_MS {
                continue;
            }

            intervals.push(QuotaReadingInterval {
                account_key: account_key.to_owned(),
                window_key: window_key.to_owned(),
                from_observed_at: previous.observed_at,
                to_observed_at: reading.observed_at,
                from_fetched_at: previous_fetched_at,
                to_fetched_at: fetched_at,
                elapsed_ms,
                raw_used_percent_delta: raw_used_percent - previous_raw_used_percent,
            });
            anchor = Some(reading);
        }
    }
    intervals.sort_by(|left, right| {
        (
            left.account_key.as_str(),
            left.window_key.as_str(),
            left.from_observed_at,
        )
            .cmp(&(
                right.account_key.as_str(),
                right.window_key.as_str(),
                right.from_observed_at,
            ))
    });
    intervals
}

fn clean_parts(row: &QuotaReadingLogRow) -> Option<(i64, f64, i64)> {
    let fetched_at = row.fetched_at?;
    let raw_used_percent = row.raw_used_percent?;
    if !raw_used_percent.is_finite() {
        return None;
    }
    let banked_credit_count = row.banked_credit_count?;
    (fetched_at >= 0 && banked_credit_count >= 0).then_some((
        fetched_at,
        raw_used_percent,
        banked_credit_count,
    ))
}

pub fn reading_log_retention_cutoff(now_ms: i64) -> i64 {
    now_ms.saturating_sub(READING_LOG_RETENTION_DAYS.saturating_mul(DAY_MS))
}
