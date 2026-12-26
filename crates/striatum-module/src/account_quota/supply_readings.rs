use super::{age_band, identity_for_reading, AccountEntry, AccountQuotaState, StoredReading};
use striatum_core::quota::{RateWindow, Usage};
use striatum_core::quota_extract::{
    antigravity_pool_key_for_window, is_account_pool_window, parse_rfc3339_ms,
};

impl AccountQuotaState {
    fn reopen_binding(&self, reading: &StoredReading, provider: &str) -> Option<&str> {
        let identity = identity_for_reading(self.roster.as_ref()?, reading)?;
        let credential = reading.entry["credentialRef"]
            .as_str()
            .filter(|id| !id.is_empty());
        (!self.binding_conflict(reading)
            && identity.active_credential_ids.iter().any(|id| {
                credential.is_none_or(|named| id == named)
                    && self.vault_credential_serves(identity, id, provider) != Some(false)
            }))
        .then_some(identity.refresh_adapter.as_str())
    }

    pub(crate) fn reading_reopened(
        &self,
        next: &Self,
        old: &StoredReading,
        new: &StoredReading,
        now: i64,
    ) -> bool {
        let Some(provider) = new.routing_provider() else {
            return false;
        };
        if old.provider != new.provider
            || old.account_id != new.account_id
            || old.routing_provider() != Some(provider)
            || old.tombstoned_at_ms.is_some()
            || new.tombstoned_at_ms.is_some()
            || old.entry == new.entry
        {
            return false;
        }
        let Some((old_at, old_usage)) = observed_usage(old, old.received_at_ms) else {
            return false;
        };
        let Some((new_at, new_usage)) = observed_usage(new, now) else {
            return false;
        };
        new_at > old_at
            && windows_reopened(&old_usage, &new_usage, old_at, now.max(new_at))
            && self
                .reopen_binding(old, provider)
                .zip(next.reopen_binding(new, provider))
                .is_some_and(|(old_adapter, new_adapter)| old_adapter == new_adapter)
    }
}

fn observed_usage(reading: &StoredReading, now: i64) -> Option<(i64, Usage)> {
    let entry: AccountEntry = serde_json::from_value(reading.entry.clone()).ok()?;
    let observed = parse_rfc3339_ms(entry.fetched_at.as_deref()?)?;
    (!entry.has_error() && entry.stale.is_none() && age_band(Some(observed), now).factor > 0.0)
        .then_some((observed, entry.usage?))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Meter<'a> {
    General(&'static str),
    Scoped(&'a str),
}

#[derive(Clone, Copy)]
struct Window<'a> {
    meter: Meter<'a>,
    minutes: Option<i64>,
    kind: Option<&'a str>,
    reading: &'a RateWindow,
}

impl Window<'_> {
    fn matches(self, other: Self) -> bool {
        self.meter == other.meter
            && self.minutes == other.minutes
            && self.kind.zip(other.kind).is_none_or(|(a, b)| a == b)
    }

    fn valid(self, at: i64) -> bool {
        self.minutes
            .map_or(self.kind == Some("monthly"), |minutes| minutes > 0)
            && (0.0..=100.0).contains(&self.reading.used_percent)
            && self
                .reading
                .resets_at
                .as_deref()
                .is_none_or(|end| parse_rfc3339_ms(end).is_some_and(|end| end > at))
    }
}

fn windows(usage: &Usage) -> impl Iterator<Item = Window<'_>> {
    let extra = usage.extra_rate_windows.iter().flatten();
    // Pooled readings' aggregate slots do not describe an independent limit.
    let pooled = extra.clone().any(is_account_pool_window);
    [
        ("primary", usage.primary.as_ref()),
        ("secondary", usage.secondary.as_ref()),
        ("tertiary", usage.tertiary.as_ref()),
    ]
    .into_iter()
    .filter(move |_| !pooled)
    .filter_map(|(slot, reading)| {
        let reading = reading?;
        Some(Window {
            meter: Meter::General(slot),
            minutes: reading.window_minutes,
            kind: reading.window_kind.as_deref(),
            reading,
        })
    })
    .chain(extra.filter_map(|extra| {
        let id = extra.id.as_deref().filter(|id| !id.trim().is_empty())?;
        let reading = extra.window.as_ref()?;
        let mut minutes = reading.window_minutes;
        if let Some((_, period)) = antigravity_pool_key_for_window(id) {
            let period = i64::from(period);
            if !is_account_pool_window(extra) || minutes.is_some_and(|minutes| minutes != period) {
                return None;
            }
            minutes = Some(period);
        }
        Some(Window {
            meter: Meter::Scoped(id),
            minutes,
            kind: extra
                .window_kind
                .as_deref()
                .or(reading.window_kind.as_deref()),
            reading,
        })
    }))
}

fn windows_reopened(old: &Usage, new: &Usage, old_at: i64, now: i64) -> bool {
    // The provider's measured percent proves a reset, not the effective value
    // that may include banked capacity. Elapsed time alone is not a reading.
    let old: Vec<_> = windows(old).collect();
    let new: Vec<_> = windows(new).collect();
    old.iter().copied().any(|before| {
        if !before.valid(old_at) || before.reading.measured_percent() != 100.0 {
            return false;
        }
        let mut matches = new.iter().copied().filter(|after| before.matches(*after));
        let Some(after) = matches.next() else {
            return false;
        };
        matches.next().is_none()
            && old.iter().filter(|other| after.matches(**other)).count() == 1
            && after.valid(now)
            && (0.0..100.0).contains(&after.reading.measured_percent())
            && after.reading.used_percent < 100.0
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn supply_quota_reset_recognizes_periods_without_a_minute_count() {
        let usage = |id: &str, kind: &str, used: u8, minutes: Option<i64>| -> Usage {
            serde_json::from_value(json!({"extraRateWindows": [{
                "id": id, "windowKind": kind,
                "window": {"usedPercent": used, "windowMinutes": minutes}
            }]}))
            .unwrap()
        };
        let month = usage("kimi-monthly", "monthly", 100, None);
        let next = usage("kimi-monthly", "monthly", 0, None);
        assert!(windows_reopened(&month, &next, 1, 2));
        let week = usage("gemini-weekly", "weekly", 100, None);
        for minutes in [None, Some(10_080), Some(300)] {
            let next = usage("gemini-weekly", "weekly", 0, minutes);
            assert_eq!(windows_reopened(&week, &next, 1, 2), minutes != Some(300));
        }
    }
}
