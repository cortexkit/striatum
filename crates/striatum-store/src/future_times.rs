//! Setting stored times right after the computer's clock ran ahead.
//!
//! A block records when it was seen and when it may be tested again. Both are
//! wall-clock times, so what is stored while the clock is a day ahead still
//! lies in the future once the clock is corrected: a pause of 30 seconds would
//! last a day, and no reading or report would count as newer than the block.
//! Such times become the present moment here, in one place, so that no
//! comparison of stored times has to consider a wrong clock.
//!
//! A provider's own reset stays as it was reported.

use rusqlite::Connection;
use striatum_core::fence_lifetimes::{NON_QUOTA_FENCE_MAX_MS, QUOTA_FENCE_RECHECK_MS};
use striatum_core::RouteStateResult;

use crate::block_storage::{Deadline, Meta, StoredBlock};
use crate::{err, AccountTx, BlockState};

/// How far ahead a stored time may lie without being wrong: reports and
/// readings carry the clocks of other programs and providers.
pub const CLOCK_SKEW_MS: i64 = 5 * 60_000;

/// What a correction changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FutureTimes {
    pub rows: usize,
    /// How far ahead of now the latest of the times was.
    pub ahead_ms: i64,
}

const POOL_ORDERING_TIMES: &[&str] = &[
    "updated_at",
    "last_used_at",
    "wall_observed_at",
    "cooldown_observed_at",
];

/// The time columns that order evidence, by table. Blocks have a separate
/// recheck deadline; see [`block_ahead`].
const ORDERING_TIMES: [(&str, &[&str]); 9] = [
    ("probe_authorization", &["evidence_at", "claimed_at"]),
    ("success_proof", &["evidence_at", "healed_at"]),
    ("retirement_tombstone", &["evidence_at", "retired_at"]),
    ("pool_key_state", POOL_ORDERING_TIMES),
    (
        "provider_cooldown_state",
        &["updated_at", "last_error_at", "wall_observed_at"],
    ),
    (
        "model_route_state",
        &[
            "updated_at",
            "last_error_at",
            "wall_observed_at",
            "failure_observed_at",
        ],
    ),
    ("account_eligibility", &["observed_at"]),
    ("model_retired_block", &["observed_at_ms"]),
    // Quota readings up to this time are history already. Later ones would be
    // dropped as repeated until the clock got there.
    ("quota_reading_moved", &["moved_through_observed_at"]),
];

pub(crate) fn pool_ordering_latest_sql() -> String {
    let columns = POOL_ORDERING_TIMES
        .iter()
        .map(|column| format!("COALESCE({column}, {})", i64::MIN))
        .collect::<Vec<_>>()
        .join(",");
    format!("MAX({columns})")
}

const BLOCK_TIMES: [&str; 6] = [
    "evidence_at",
    "observed_at",
    "created_at",
    "recorded_at",
    "last_reported_at",
    "last_claimed_at",
];

/// The longest wait that routing itself sets before it tests a block again.
fn longest_wait_ms(quota: bool) -> i64 {
    if quota {
        QUOTA_FENCE_RECHECK_MS
    } else {
        NON_QUOTA_FENCE_MAX_MS
    }
}

pub(crate) fn block_ahead(row: &StoredBlock, now: i64) -> bool {
    let latest = now.saturating_add(CLOCK_SKEW_MS);
    let quota = row.block.lifetime == striatum_core::blocks::LifetimeClass::Quota;
    row.block.evidence_at > latest
        || [
            row.observed_at,
            row.created_at,
            row.recorded_at,
            row.last_reported_at,
            row.block.last_claimed_at,
        ]
        .into_iter()
        .flatten()
        .any(|at| at > latest)
        || row.block.next_recheck_at > latest.saturating_add(longest_wait_ms(quota))
}

pub(crate) fn pull_back_block(row: &mut StoredBlock, now: i64) -> RouteStateResult<()> {
    row.block.evidence_at = row.block.evidence_at.min(now);
    for time in [
        &mut row.observed_at,
        &mut row.created_at,
        &mut row.recorded_at,
        &mut row.last_reported_at,
        &mut row.block.last_claimed_at,
    ] {
        *time = time.map(|at| at.min(now));
    }
    row.block.next_recheck_at = row.block.next_recheck_at.min(now);
    if row.block.lifetime != striatum_core::blocks::LifetimeClass::Quota {
        let latest = now.saturating_add(CLOCK_SKEW_MS);
        let limit = latest.saturating_add(NON_QUOTA_FENCE_MAX_MS);
        if row.deadline.is_some_and(|at| match at {
            Deadline::Integer(at) => at > limit,
            Deadline::Real(at) => at.as_f64() > limit as f64,
        }) {
            row.deadline = Some(Deadline::Integer(now));
        }
        for time in [&mut row.cooldown_until, &mut row.quota_exhausted_until] {
            if time.is_some_and(|at| at.as_f64() > limit as f64) {
                *time = Some((now as f64).into());
            }
        }
    }
    if let Meta::Account(meta) = &mut row.meta {
        pull_back_fence_time(&mut meta.fence_json, now)?;
    }
    Ok(())
}

fn pull_back_fence_time(fence: &mut String, now: i64) -> RouteStateResult<()> {
    use serde_json::value::RawValue;

    #[derive(serde::Deserialize)]
    struct FenceTime<'a> {
        #[serde(borrow)]
        observed_at_ms: Option<&'a RawValue>,
    }
    if !fence.trim_start().starts_with('{') {
        serde_json::from_str::<&RawValue>(fence).map_err(err)?;
        return Ok(());
    }
    let time: FenceTime<'_> = serde_json::from_str(fence).map_err(err)?;
    if let Some(raw) = time.observed_at_ms.map(RawValue::get) {
        if raw.parse::<i64>().is_ok_and(|at| at > now) {
            // The borrowed value points inside the stored JSON. Change the
            // ordering time while leaving the rest of the JSON unchanged.
            let start = raw.as_ptr() as usize - fence.as_ptr() as usize;
            fence.replace_range(start..start + raw.len(), &now.to_string());
        }
    }
    Ok(())
}

impl BlockState {
    /// Whether a block was stored by a clock that was ahead of `now`.
    pub fn has_future_times(&self, now: i64) -> bool {
        self.block_rows().any(|row| block_ahead(row, now))
    }
}

/// [`block_ahead`] in SQL. `?1` is the latest time that isn't wrong.
fn block_condition() -> String {
    let times = BLOCK_TIMES
        .map(|column| format!("{column}>?1"))
        .join(" OR ");
    format!(
        "({times} OR next_recheck_at>?1+CASE WHEN quota=1 THEN {QUOTA_FENCE_RECHECK_MS} ELSE {NON_QUOTA_FENCE_MAX_MS} END)"
    )
}

fn table_condition(columns: &[&str]) -> String {
    columns
        .iter()
        .map(|column| format!("{column}>?1"))
        .collect::<Vec<_>>()
        .join(" OR ")
}

/// Every table with its condition and the columns that can be too late.
fn tables(conn: &Connection) -> rusqlite::Result<Vec<(&'static str, String, Vec<&'static str>)>> {
    let mut known = Vec::new();
    let mut exists = conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
    )?;
    if !exists.query_row(["block"], |row| row.get::<_, bool>(0))? {
        return Ok(known);
    }
    known.push(("block", block_condition(), BLOCK_TIMES.to_vec()));
    for (table, columns) in ORDERING_TIMES {
        if exists.query_row([table], |row| row.get::<_, bool>(0))? {
            known.push((table, table_condition(columns), columns.to_vec()));
        }
    }
    Ok(known)
}

fn find(conn: &Connection, now: i64) -> rusqlite::Result<Option<FutureTimes>> {
    let latest = now.saturating_add(CLOCK_SKEW_MS);
    let mut found = FutureTimes {
        rows: 0,
        ahead_ms: 0,
    };
    for (table, condition, columns) in tables(conn)? {
        let newest = columns
            .iter()
            .map(|column| format!("COALESCE(MAX({column}),0)"))
            .collect::<Vec<_>>()
            .join(",");
        // With a second argument, the outer MAX() compares within the one row.
        let (rows, at): (i64, i64) = conn
            .prepare_cached(&format!(
                "SELECT count(*),MAX(0,{newest}) FROM {table} WHERE {condition}"
            ))?
            .query_row([latest], |row| Ok((row.get(0)?, row.get(1)?)))?;
        if rows > 0 {
            found.rows += usize::try_from(rows).unwrap_or(usize::MAX);
            found.ahead_ms = found.ahead_ms.max(at.saturating_sub(now));
        }
    }
    Ok((found.rows > 0).then_some(found))
}

impl AccountTx<'_> {
    /// Set every stored time that lies ahead of `now` to `now`. A block is
    /// then due for a test, and whatever is reported next is newer.
    pub fn pull_back_future_times(&self, now: i64) -> RouteStateResult<Option<FutureTimes>> {
        #[cfg(any(test, feature = "test-support"))]
        let _writer_entry =
            crate::writer_entry_trace::enter("account_tx::future_times::pull_back_future_times");
        let Some(found) = find(self.conn, now).map_err(err)? else {
            return Ok(None);
        };
        // A new block has no test clock of its own until the next maintenance
        // pass. Its first test is due a while after the refusal, which would be
        // counted from now again.
        crate::fence_rechecks::sync_on(self, now).map_err(err)?;
        let latest = now.saturating_add(CLOCK_SKEW_MS);
        for (table, condition, columns) in tables(self.conn).map_err(err)? {
            // MIN() of a missing time stays missing.
            let mut set: Vec<_> = columns
                .iter()
                .map(|column| format!("{column}=MIN({column},?2)"))
                .collect();
            if table == "block" {
                // The end of a pause is as wrong as its beginning. Used-up
                // quota ends at the provider's reset, which isn't.
                set.push("next_recheck_at=MIN(next_recheck_at,?2)".into());
                set.extend(["deadline", "cooldown_until", "quota_exhausted_until"].map(|column| {
                    format!(
                        "{column}=CASE WHEN quota=0 AND {column}>?1+{NON_QUOTA_FENCE_MAX_MS} THEN ?2 ELSE {column} END"
                    )
                }));
                // The account's block keeps its evidence as JSON inside JSON.
                // `||''` makes the inner one text again.
                set.push(
                    "source_metadata_json=CASE WHEN json_type(source_metadata_json,'$.fence_json')='text'
                       AND json_extract(json_extract(source_metadata_json,'$.fence_json'),'$.observed_at_ms')>?2
                     THEN json_set(source_metadata_json,'$.fence_json',
                       json_set(json_extract(source_metadata_json,'$.fence_json'),'$.observed_at_ms',?2)||'')
                     ELSE source_metadata_json END"
                        .into(),
                );
            }
            self.conn
                .execute(
                    &format!("UPDATE {table} SET {} WHERE {condition}", set.join(",")),
                    [latest, now],
                )
                .map_err(err)?;
        }
        Ok(Some(found))
    }
}

#[cfg(test)]
#[path = "future_times_tests.rs"]
mod tests;
