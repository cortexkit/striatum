use rusqlite::params;
use std::sync::Arc;

use super::SpendingRecords;
use crate::{err, AccountTx, RouteStateResult, SqliteRouteStateStore};

#[derive(Clone, Copy)]
pub enum SpendingRetention {
    ReleasedHolds,
    RecoveredHolds,
}

impl SpendingRetention {
    fn table(self) -> &'static str {
        match self {
            Self::ReleasedHolds => "spending_release_exclusion",
            Self::RecoveredHolds => "spending_recovered_run_hold",
        }
    }

    fn order(self) -> &'static str {
        match self {
            Self::ReleasedHolds => "retain_until_ms, id",
            Self::RecoveredHolds => "principal, admission_id",
        }
    }

    fn returning(self) -> &'static str {
        match self {
            Self::ReleasedHolds => "issuer, hold_id",
            Self::RecoveredHolds => "principal, admission_id",
        }
    }

    fn candidates(self, key_filter: &str) -> String {
        let table = self.table();
        let (age, replay) = match self {
            Self::ReleasedHolds => (
                "AND s.retain_until_ms < ?1",
                "AND NOT EXISTS (
                    SELECT 1 FROM account_continue a
                    WHERE a.principal IN (c.allocator, c.legacy_allocator)
                      AND a.admission_id = c.allocator_id
                )
                AND NOT EXISTS (
                    SELECT 1 FROM account_continue a
                    WHERE a.principal IN (c.allocator, c.legacy_allocator)
                      AND a.reservation_id = c.allocator_id
                )",
            ),
            // Both the planner and the writer must preserve an outstanding
            // return, even if admission history was pruned first.
            Self::RecoveredHolds => (
                "AND (s.return_until_ms IS NULL OR s.return_until_ms <= ?1)",
                "",
            ),
        };
        // Spending keys use the public admission ID and the recorded session
        // principal. Allocator rows use the owner and a session-scoped ID.
        // Some historical allocator rows stored that owner without JSON quotes.
        format!(
            "WITH candidates AS (
                SELECT s.rowid AS id, s.*,
                    CASE WHEN substr(s.principal, 1, 8) = 'session:'
                         AND json_valid(substr(s.principal, 9))
                         THEN json_extract(substr(s.principal, 9), '$[0]') END AS owner,
                    CASE WHEN substr(s.principal, 1, 8) = 'session:'
                         AND json_valid(substr(s.principal, 9))
                         THEN json_extract(substr(s.principal, 9), '$[1]') END AS session
                FROM {table} s
                WHERE {key_filter} {age}
            ), allocation AS (
                SELECT candidates.*,
                    CASE WHEN owner IS NULL THEN principal
                         ELSE 'session-owner:' || json_quote(owner) END AS allocator,
                    'session-owner:' || owner AS legacy_allocator,
                    CASE WHEN session IS NULL THEN admission_id
                         ELSE json_array(session, admission_id) END AS allocator_id
                FROM candidates
            )
            SELECT c.id FROM allocation c
            WHERE NOT EXISTS (
                SELECT 1 FROM routing_v1_admission a
                WHERE a.principal = c.principal AND a.admission_id = c.admission_id
            ) AND NOT EXISTS (
                SELECT 1 FROM account_admission a
                WHERE a.principal IN (c.allocator, c.legacy_allocator)
                  AND a.admission_id = c.allocator_id
            ) {replay}"
        )
    }
}

impl SqliteRouteStateStore {
    pub fn plan_spending_retention(
        &self,
        table: SpendingRetention,
        now_ms: i64,
        limit: usize,
    ) -> RouteStateResult<Vec<i64>> {
        self.account_read(|tx| {
            #[cfg(any(test, feature = "test-support"))]
            if super::historical_fixture_has_no_spending_tables(tx.conn).map_err(err)? {
                return Ok(Vec::new());
            }
            let query = format!(
                "{} ORDER BY {} LIMIT ?2",
                table.candidates("1"),
                table.order()
            );
            let mut statement = tx.conn.prepare(&query).map_err(err)?;
            let keys = statement
                .query_map(
                    params![now_ms, i64::try_from(limit).unwrap_or(i64::MAX)],
                    |row| row.get(0),
                )
                .map_err(err)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(err)?;
            Ok(keys)
        })
    }
}

impl SpendingRecords {
    pub fn prune_holds(
        &mut self,
        tx: &AccountTx<'_>,
        table: SpendingRetention,
        now_ms: i64,
        planned: &[i64],
    ) -> RouteStateResult<usize> {
        let query = format!(
            "DELETE FROM {} WHERE rowid IN ({}) RETURNING {}",
            table.table(),
            table.candidates("s.rowid IN (SELECT value FROM json_each(?2))"),
            table.returning(),
        );
        let keys = serde_json::to_string(planned).map_err(err)?;
        let mut statement = tx.conn.prepare(&query).map_err(err)?;
        let deleted: Vec<(String, String)> = statement
            .query_map(params![now_ms, keys], |row| Ok((row.get(0)?, row.get(1)?)))
            .map_err(err)?
            .collect::<Result<_, _>>()
            .map_err(err)?;
        if !deleted.is_empty() {
            match table {
                SpendingRetention::ReleasedHolds => {
                    let rows = Arc::make_mut(&mut self.exclusions);
                    for key in &deleted {
                        rows.remove(key);
                    }
                }
                SpendingRetention::RecoveredHolds => {
                    let rows = Arc::make_mut(&mut self.recovered);
                    for key in &deleted {
                        rows.remove(key);
                    }
                }
            }
        }
        Ok(deleted.len())
    }
}
