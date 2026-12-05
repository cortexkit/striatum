use super::{err, limit_param, SqliteRouteStateStore, LIVE_ADMISSION_STATES};
use rusqlite::{params, Connection};
use striatum_core::RouteStateResult;

#[cfg(test)]
#[path = "v1_tests.rs"]
mod tests;

#[derive(Clone, Copy)]
pub(super) enum Replay {
    Decision,
    Admission,
    Report,
    Delivery,
}

impl Replay {
    fn table(self) -> &'static str {
        match self {
            Self::Decision => "routing_v1_decision",
            Self::Admission => "routing_v1_admission",
            Self::Report => "routing_v1_report",
            Self::Delivery => "routing_v1_report_delivery",
        }
    }

    // Both phases use these rules so a reference added after the read can
    // still protect the row when the writer checks the planned keys.
    fn eligible(self) -> String {
        match self {
            Self::Decision => format!(
                "v.expires_at_ms < ?1 \
                 AND NOT EXISTS (SELECT 1 FROM account_admission a \
                   WHERE a.model_decision_id = v.decision_id AND a.state IN {LIVE_ADMISSION_STATES}) \
                 AND NOT EXISTS (SELECT 1 FROM account_continue c WHERE c.decision_id = v.decision_id) \
                 AND NOT EXISTS (SELECT 1 FROM account_continue c WHERE c.previous_decision_id = v.decision_id)"
            ),
            Self::Admission => format!(
                "NOT EXISTS (SELECT 1 FROM account_admission a \
                   WHERE a.principal = v.principal AND a.admission_id = v.admission_id \
                     AND a.state IN {LIVE_ADMISSION_STATES}) \
                 AND NOT EXISTS (SELECT 1 FROM account_admission a \
                   WHERE a.model_decision_id = CASE WHEN json_valid(v.body_json) \
                       THEN json_extract(v.body_json, '$.decision_id') END \
                     AND a.state IN {LIVE_ADMISSION_STATES})"
            ),
            Self::Report | Self::Delivery => String::from(
                "NOT EXISTS (SELECT 1 FROM routing_v1_decision d WHERE d.decision_id = v.decision_id)",
            ),
        }
    }

    fn plan_sql(self) -> String {
        let table = self.table();
        format!(
            "SELECT v.rowid FROM {table} AS v INDEXED BY {table}_by_created \
             WHERE v.created_at_ms < ?1 AND {} ORDER BY v.created_at_ms LIMIT ?2",
            self.eligible()
        )
    }

    fn recheck_sql(self, select_or_delete: &str) -> String {
        format!(
            "{select_or_delete} FROM {} AS v WHERE v.rowid IN (SELECT value FROM json_each(?2)) \
             AND v.created_at_ms < ?1 AND {}",
            self.table(),
            self.eligible()
        )
    }

    pub(super) fn decision_ids(
        conn: &Connection,
        before: i64,
        keys: &[i64],
    ) -> rusqlite::Result<Vec<String>> {
        let mut stmt = conn.prepare_cached(&Self::Decision.recheck_sql("SELECT v.decision_id"))?;
        let ids = stmt.query_map(params![before, encode_keys(keys)?], |row| row.get(0))?;
        ids.collect()
    }

    pub(super) fn delete_keys(
        self,
        conn: &Connection,
        before: i64,
        keys: &[i64],
    ) -> rusqlite::Result<usize> {
        conn.prepare_cached(&self.recheck_sql("DELETE"))?
            .execute(params![before, encode_keys(keys)?])
    }
}

fn encode_keys(keys: &[i64]) -> rusqlite::Result<String> {
    serde_json::to_string(keys)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

impl SqliteRouteStateStore {
    pub(super) fn plan_v1_retention(
        &self,
        replay: Replay,
        before: i64,
        limit: usize,
    ) -> RouteStateResult<Vec<i64>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        self.store
            .with_read(|conn| {
                let mut stmt = conn.prepare_cached(&replay.plan_sql())?;
                let keys = stmt.query_map(params![before, limit_param(limit)], |row| row.get(0))?;
                keys.collect()
            })
            .map_err(err)
    }

    pub(super) fn prune_orphan_v1_replays(
        &self,
        replay: Replay,
        before: i64,
        limit: usize,
    ) -> RouteStateResult<usize> {
        let keys = self.plan_v1_retention(replay, before, limit)?;
        if keys.is_empty() {
            return Ok(0);
        }
        self.retention_write(|tx| replay.delete_keys(tx, before, &keys))
    }
}
