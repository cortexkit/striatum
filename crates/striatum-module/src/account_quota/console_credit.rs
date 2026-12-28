use serde::Deserialize;
use serde_json::Value;
use striatum_core::{accounts::CreditExpiry, quota::SpendBalance};

use super::{age_band, parse_rfc3339_ms, AccountQuotaState, AgeBand, StoredReading};

pub(crate) fn org_credit_reading<'a, I>(
    quota: &AccountQuotaState,
    credential: &str,
    readings_for_org: impl FnOnce(&str) -> I,
) -> Option<&'a Value>
where
    I: IntoIterator<Item = &'a StoredReading>,
{
    let org = quota.credential_orgs.get(credential)?;
    // Trust the reading's reported org, not just the cache key. If more than
    // one reading claims the org, there is no basis to pick one balance.
    let mut matching = readings_for_org(org).into_iter().filter(|reading| {
        reading.tombstoned_at_ms.is_none()
            && reading.account_id == *org
            && reading.entry.get("account").and_then(Value::as_str) == Some(org.as_str())
    });
    let reading = matching.next()?;
    matching.next().is_none().then_some(&reading.entry)
}

/// `None` means there is no usable Console credit reading, not a zero balance.
pub(crate) fn live_total_micros(
    quota: &AccountQuotaState,
    credential: &str,
    now_ms: i64,
) -> Option<i64> {
    let reading = org_credit_reading(quota, credential, |_| quota.readings.readings.values())?;
    live_reading_total_micros(reading, now_ms)
}

pub(crate) fn live_reading_total_micros(reading: &Value, now_ms: i64) -> Option<i64> {
    live_reading_pools(reading, now_ms)?
        .iter()
        .filter_map(|pool| live_credit(pool, now_ms))
        .try_fold(0_i64, |total, credit| {
            total.checked_add(usd_micros(&credit.remaining)?)
        })
}

fn live_reading_pools(reading: &Value, now_ms: i64) -> Option<&[Value]> {
    let fetched_at = reading
        .get("fetchedAt")
        .and_then(Value::as_str)
        .and_then(parse_rfc3339_ms);
    if ["error", "errorClass"]
        .into_iter()
        .any(|field| reading.get(field).is_some_and(|value| !value.is_null()))
        || reading
            .get("stale")
            .and_then(|stale| stale.get("class"))
            .is_some_and(|class| !class.is_null() && class != super::UNDERSTOOD_STALE_CLASS)
        || !matches!(
            age_band(fetched_at, now_ms).band,
            AgeBand::Full | AgeBand::Discounted
        )
    {
        return None;
    }
    Some(reading.get("spend")?.as_array()?)
}

/// A live total of zero is not proof of exhaustion if the reading has a pool
/// without a reported expiry. The recovery snapshot still sums expiring pools
/// only, since it must compare the same balances before and after a refusal.
pub(crate) fn continuation_credit(
    reading: &Value,
    now_ms: i64,
) -> Option<(bool, Option<CreditExpiry>)> {
    let pools = live_reading_pools(reading, now_ms)?;
    let mut unexpiring_credit = false;
    let mut unreadable_pool = false;
    for pool in pools {
        let expires_at = pool.get("expiresAt").filter(|value| !value.is_null());
        if let Some(expires_at) = expires_at {
            match expires_at.as_str().and_then(parse_rfc3339_ms) {
                Some(at) if at <= now_ms => continue,
                Some(_) => {}
                None => {
                    unreadable_pool = true;
                    continue;
                }
            }
        }
        match pool
            .get("remaining")
            .and_then(|v| SpendBalance::deserialize(v).ok())
        {
            Some(balance) if balance.unit == "USD" => {
                unexpiring_credit |= expires_at.is_none() && !balance.is_non_positive();
            }
            _ => unreadable_pool = true,
        }
    }
    let total = live_reading_total_micros(reading, now_ms)?;
    if total > 0 || unexpiring_credit {
        let earliest = pools
            .iter()
            .filter_map(|pool| live_credit(pool, now_ms))
            .min_by_key(|credit| credit.expires_at_ms);
        Some((true, earliest))
    } else {
        (!unreadable_pool).then_some((false, None))
    }
}

fn usd_micros(balance: &SpendBalance) -> Option<i64> {
    if balance.unit != "USD" {
        return None;
    }
    // Compare exact sums so changing the order or scale of the pools cannot
    // make an unchanged balance look like a top-up.
    let shift = 6_i32.checked_sub(balance.exponent)?;
    let scale = 10_i64.checked_pow(shift.unsigned_abs())?;
    if shift >= 0 {
        balance.minor.checked_mul(scale)
    } else {
        (balance.minor % scale == 0).then_some(balance.minor / scale)
    }
}

pub(crate) fn live_credit(pool: &Value, now_ms: i64) -> Option<CreditExpiry> {
    let expires_at_ms = parse_rfc3339_ms(pool.get("expiresAt")?.as_str()?)?;
    if expires_at_ms <= now_ms {
        return None;
    }
    let remaining = SpendBalance::deserialize(pool.get("remaining")?).ok()?;
    (!remaining.is_non_positive()).then_some(CreditExpiry {
        expires_at_ms,
        remaining,
    })
}
