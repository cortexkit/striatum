//! How often each task asked for each difficulty in the last days.
//!
//! The settings page replays these demands against edited settings on every
//! click. The decision ledger holds over a hundred thousand rows with large
//! score payloads, so the counts stay in memory: the first call reads the
//! window through the creation-time index, one UTC day at a time so shutdown
//! can stop between queries. Later calls read only the rows added since.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::Ordering;

use rusqlite::{params, Connection};
use striatum_core::RouteStateResult;

use super::classification_demand::{difficulty_is_real, has_asked_difficulty};
use super::{err, SqliteRouteStateStore};

const DAY_MS: i64 = 24 * 60 * 60 * 1_000;

/// The longest window [`SqliteRouteStateStore::recorded_demands`] answers.
pub const RECORDED_DEMAND_DAYS: u32 = 14;

/// The first line of the explanation a selection records when the request or
/// the settings named its model. Rows from before [`crate::MODEL_CHOSEN_BY`] have
/// no other mark of a named model.
pub const NAMED_MODEL_EXPLANATION: &str = "model pinned by head: ";

/// Requests of one task for one difficulty, rounded to whole numbers.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct RecordedDemand {
    pub consumer: String,
    pub iq: u8,
    pub eq: u8,
    pub requests: u64,
}

type Demand = (String, u8, u8);

#[derive(Default)]
pub(crate) struct DemandCounts {
    /// The newest ledger row counted. Rowids follow the order of the commits,
    /// while creation times are taken before a write waits for the writer, so a
    /// cursor on the time could skip a row.
    last_row: Option<i64>,
    /// The first UTC day for which rows through `last_row` are accounted for.
    first_complete_day: Option<i64>,
    /// Counts by UTC day.
    days: BTreeMap<i64, HashMap<Demand, u64>>,
    #[cfg(any(test, feature = "test-support"))]
    rows_read: u64,
}

/// The columns and the conditions both reads share.
///
/// A row counts when routing chose the model for one request. Left out are
/// panels and media engines (`decision_kind`), account switches that copy an
/// earlier decision (`previous_decision_id`), and requests whose model was
/// named. Older rows don't say who chose the model; there a named one records
/// either [`NAMED_MODEL_EXPLANATION`] or, when refused, the whole `refusal`,
/// which an automatic selection never records.
///
/// [`read_demands`] also leaves out classification requests whose recorded
/// difficulty isn't the one asked for, see [`super::classification_demand`].
///
/// The demand comes first: SQLite reads a row's columns in order, and the
/// others lie behind the score payload.
macro_rules! demand_rows {
    ($source:literal) => {
        concat!(
            "SELECT rowid, created_at, \
             CASE WHEN json_valid(requirements_json) \
                  THEN json_extract(requirements_json, '$.iq') END, \
             CASE WHEN json_valid(requirements_json) \
                  THEN json_extract(requirements_json, '$.eq') END, \
             COALESCE(consumer, target_agent), ",
            has_asked_difficulty!(),
            " FROM model_route_decisions ",
            $source,
            " AND decision_kind = 'single' AND previous_decision_id IS NULL \
             AND COALESCE( \
                 CASE WHEN json_valid(requirements_json) \
                      THEN json_extract(requirements_json, '$.model_chosen_by') = 'routing' END, \
                 CASE WHEN explanation_json IS NULL OR NOT json_valid(explanation_json) THEN 1 \
                      WHEN json_type(explanation_json) = 'array' \
                      THEN instr(COALESCE(json_extract(explanation_json, '$[0]'), ''), ?3) != 1 \
                      ELSE json_type(explanation_json, '$.refusal') IS NULL END)"
        )
    };
}

/// A day in the initial read window, up to the newest row seen before the read began.
const WINDOW_SQL: &str = demand_rows!(
    "INDEXED BY model_route_decisions_created_at_idx WHERE created_at BETWEEN ?1 AND ?4 AND rowid <= ?2"
);

/// Rows added since the last read, in the table's own order.
const NEWER_SQL: &str = demand_rows!("WHERE rowid > ?1 AND rowid <= ?2");

fn day(at_ms: i64) -> i64 {
    at_ms.div_euclid(DAY_MS)
}

fn whole(value: f64) -> u8 {
    value.clamp(0.0, 100.0).round() as u8
}

impl DemandCounts {
    fn refresh(
        &mut self,
        store: &SqliteRouteStateStore,
        today: i64,
        only_if_present: bool,
        mut stopped: impl FnMut() -> bool,
    ) -> RouteStateResult<()> {
        let stopping = || err("recorded demand reads stopped");
        if stopped() {
            return Err(stopping());
        }
        let newest = store
            .store
            .with_read(|conn| {
                if only_if_present
                    && !crate::block_state::model_retirement::table_exists(
                        conn,
                        "model_route_decisions",
                    )?
                {
                    return Ok(None);
                }
                let newest: Option<i64> =
                    conn.query_row("SELECT MAX(rowid) FROM model_route_decisions", [], |row| {
                        row.get(0)
                    })?;
                Ok(Some(newest.unwrap_or(0)))
            })
            .map_err(err)?;
        let Some(newest) = newest else { return Ok(()) };
        let first_day = today - i64::from(RECORDED_DEMAND_DAYS) + 1;
        // A ledger that shrank below the cursor is another ledger. A clock
        // correction can also expose days that the cache no longer covers.
        let known = self.last_row.filter(|last| {
            *last <= newest && self.first_complete_day.is_some_and(|day| day <= first_day)
        });
        if known == Some(newest) {
            self.keep_from(first_day);
            return Ok(());
        }
        // Collected apart, so a read that fails halfway counts nothing twice.
        let mut found: Vec<(i64, Demand)> = Vec::new();
        let mut read = 0;
        let mut query = |sql, from, through| {
            if stopped() {
                return Err(stopping());
            }
            read += store
                .store
                .with_read(|conn| read_demands(conn, sql, from, newest, through, &mut found))
                .map_err(err)?;
            Ok(())
        };
        if let Some(last) = known {
            query(NEWER_SQL, last, None)?;
        } else if newest != 0 {
            for at in first_day..=today {
                // Include rows dated ahead of the current clock so advancing
                // the rowid cursor cannot lose them when the clock catches up.
                let through = if at == today {
                    i64::MAX
                } else {
                    (at + 1) * DAY_MS - 1
                };
                query(WINDOW_SQL, at.saturating_mul(DAY_MS), Some(through))?;
            }
        }
        if stopped() {
            return Err(stopping());
        }
        if known.is_none() {
            self.days.clear();
        }
        for (day, demand) in found {
            if day >= first_day {
                *self.days.entry(day).or_default().entry(demand).or_default() += 1;
            }
        }
        self.last_row = Some(newest);
        self.keep_from(first_day);
        #[cfg(any(test, feature = "test-support"))]
        {
            self.rows_read += read;
        }
        #[cfg(not(any(test, feature = "test-support")))]
        let _ = read;
        Ok(())
    }

    fn keep_from(&mut self, first_day: i64) {
        self.days = self.days.split_off(&first_day);
        self.first_complete_day = Some(first_day);
    }
}

fn read_demands(
    conn: &Connection,
    sql: &str,
    from: i64,
    newest: i64,
    through: Option<i64>,
    found: &mut Vec<(i64, Demand)>,
) -> rusqlite::Result<u64> {
    let mut statement = conn.prepare(sql)?;
    let mut rows = match through {
        Some(through) => {
            statement.query(params![from, newest, NAMED_MODEL_EXPLANATION, through])?
        }
        None => statement.query(params![from, newest, NAMED_MODEL_EXPLANATION])?,
    };
    let mut read = 0;
    while let Some(row) = rows.next()? {
        read += 1;
        let created: i64 = row.get(1)?;
        let Some(iq) = row.get::<_, Option<f64>>(2)? else {
            continue;
        };
        let eq: Option<f64> = row.get(3)?;
        let consumer: String = row.get(4)?;
        if !difficulty_is_real(&consumer, row.get(5)?) {
            continue;
        }
        found.push((
            day(created),
            (consumer, whole(iq), whole(eq.unwrap_or(0.0))),
        ));
    }
    Ok(read)
}

impl SqliteRouteStateStore {
    /// Cancel demand reads between queries when the serving connection closes.
    pub fn stop_recorded_demand_reads(&self) {
        self.recorded_demand_reads_stopped
            .store(true, Ordering::Release);
    }

    pub fn recorded_demand_reads_stopped(&self) -> bool {
        self.recorded_demand_reads_stopped.load(Ordering::Acquire)
    }

    /// Fill the same cache as the page, without building a reply. A store
    /// without a decision ledger has nothing to warm.
    pub fn warm_recorded_demands(&self, now_ms: i64) -> RouteStateResult<()> {
        self.demand_counts().refresh(self, day(now_ms), true, || {
            self.recorded_demand_reads_stopped()
        })
    }

    fn demand_counts(&self) -> std::sync::MutexGuard<'_, DemandCounts> {
        // Held across the read, so a warmup and a page never both scan the ledger.
        self.recorded_demands
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The demands recorded today and on the `days - 1` UTC days before, at most
    /// [`RECORDED_DEMAND_DAYS`] days in all, for requests in which routing chose
    /// the model.
    ///
    /// The first call reads the whole window, which takes seconds on a large
    /// ledger that isn't cached. Run it on a thread that may block. It uses a
    /// pooled read-only connection, so it never holds up a write.
    pub fn recorded_demands(
        &self,
        now_ms: i64,
        days: u32,
    ) -> RouteStateResult<Vec<RecordedDemand>> {
        let today = day(now_ms);
        let first_day = |days: u32| today - i64::from(days.min(RECORDED_DEMAND_DAYS)) + 1;
        let mut counts = self.demand_counts();
        counts.refresh(self, today, false, || self.recorded_demand_reads_stopped())?;
        let mut total: BTreeMap<&Demand, u64> = BTreeMap::new();
        for (demand, requests) in counts
            .days
            .range(first_day(days)..today + 1)
            .flat_map(|(_, day)| day)
        {
            *total.entry(demand).or_default() += requests;
        }
        Ok(total
            .into_iter()
            .map(|((consumer, iq, eq), requests)| RecordedDemand {
                consumer: consumer.clone(),
                iq: *iq,
                eq: *eq,
                requests,
            })
            .collect())
    }

    /// How many ledger rows [`Self::recorded_demands`] has read so far.
    #[cfg(any(test, feature = "test-support"))]
    pub fn recorded_demand_rows_read_for_test(&self) -> u64 {
        self.recorded_demands.lock().unwrap().rows_read
    }
}

#[cfg(test)]
#[path = "recorded_demands_tests.rs"]
mod tests;
