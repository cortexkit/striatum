//! How often each task asked for each difficulty in the last days.
//!
//! The settings page replays these demands against edited settings on every
//! click. The decision ledger holds over a hundred thousand rows with large
//! score payloads, so the counts stay in memory: the first call reads the
//! window through the creation-time index, and later calls read only the rows
//! added since.

use std::collections::{BTreeMap, HashMap};

use rusqlite::{params, Connection};
use striatum_core::RouteStateResult;

use super::{err, SqliteRouteStateStore};

const DAY_MS: i64 = 24 * 60 * 60 * 1_000;

/// The longest window [`SqliteRouteStateStore::recorded_demands`] answers.
pub const RECORDED_DEMAND_DAYS: u32 = 14;

/// The first line of the explanation a selection records when the request or
/// the settings named its model. It is the only mark of a named model that the
/// ledger keeps for a selection that succeeded.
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
/// named: those record either [`NAMED_MODEL_EXPLANATION`] or, when refused, the
/// whole `refusal`, which an automatic selection never records.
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
             COALESCE(consumer, target_agent) \
             FROM model_route_decisions ",
            $source,
            " AND decision_kind = 'single' AND previous_decision_id IS NULL \
             AND CASE WHEN explanation_json IS NULL OR NOT json_valid(explanation_json) THEN 1 \
                      WHEN json_type(explanation_json) = 'array' \
                      THEN instr(COALESCE(json_extract(explanation_json, '$[0]'), ''), ?3) != 1 \
                      ELSE json_type(explanation_json, '$.refusal') IS NULL END"
        )
    };
}

/// The whole window, up to the newest row seen before it.
const WINDOW_SQL: &str = demand_rows!(
    "INDEXED BY model_route_decisions_created_at_idx WHERE created_at >= ?1 AND rowid <= ?2"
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
    fn refresh(&mut self, conn: &Connection, first_day: i64) -> rusqlite::Result<()> {
        let newest: Option<i64> =
            conn.query_row("SELECT MAX(rowid) FROM model_route_decisions", [], |row| {
                row.get(0)
            })?;
        let newest = newest.unwrap_or(0);
        // A ledger that shrank below the cursor is another ledger.
        let known = self.last_row.filter(|last| *last <= newest);
        if known == Some(newest) {
            return Ok(());
        }
        let (sql, from) = match known {
            Some(last) => (NEWER_SQL, last),
            None => (WINDOW_SQL, first_day * DAY_MS),
        };
        // Collected apart, so a read that fails halfway counts nothing twice.
        let mut found: Vec<(i64, Demand)> = Vec::new();
        let mut read = 0_u64;
        let mut statement = conn.prepare(sql)?;
        let mut rows = statement.query(params![from, newest, NAMED_MODEL_EXPLANATION])?;
        while let Some(row) = rows.next()? {
            read += 1;
            let created: i64 = row.get(1)?;
            let Some(iq) = row.get::<_, Option<f64>>(2)? else {
                continue;
            };
            let eq: Option<f64> = row.get(3)?;
            found.push((
                day(created),
                (row.get(4)?, whole(iq), whole(eq.unwrap_or(0.0))),
            ));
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
        #[cfg(any(test, feature = "test-support"))]
        {
            self.rows_read += read;
        }
        #[cfg(not(any(test, feature = "test-support")))]
        let _ = read;
        Ok(())
    }
}

impl SqliteRouteStateStore {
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
        // Held across the read, so that two pages opened together read once.
        let mut counts = self
            .recorded_demands
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let kept_from = first_day(RECORDED_DEMAND_DAYS);
        self.store
            .with_read(|conn| counts.refresh(conn, kept_from))
            .map_err(err)?;
        counts.days = counts.days.split_off(&kept_from);
        let mut total: BTreeMap<&Demand, u64> = BTreeMap::new();
        for (demand, requests) in counts
            .days
            .range(first_day(days)..)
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
