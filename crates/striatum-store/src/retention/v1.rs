use super::{err, limit_param, SqliteRouteStateStore, LIVE_ADMISSION_STATES};
use rusqlite::{params, Connection};
use striatum_core::RouteStateResult;

#[cfg(test)]
#[path = "v1_tests.rs"]
mod tests;

// Match the recorded reply by its primary key. Session allocation keys are
// (owner, [reference, id]); v1 keys are ([owner, reference], id). Keep the JSON
// string tokens when moving them between the two keys so escaping is unchanged.
pub(super) const ALLOCATION_WITHOUT_V1_REPLAY: &str = "NOT EXISTS (
    SELECT 1 FROM routing_v1_admission v
    WHERE v.principal = CASE WHEN substr(a.principal,1,14)='session-owner:'
                              AND json_valid(a.admission_id)
        THEN 'session:[' || substr(a.principal,15) || ',' || (a.admission_id -> '$[0]') || ']'
        ELSE a.principal END
      AND v.admission_id = CASE WHEN substr(a.principal,1,14)='session-owner:'
                                 AND json_valid(a.admission_id)
        THEN a.admission_id ->> '$[1]' ELSE a.admission_id END)";

const REPLAY_ALLOCATION_KEY: &str = "
    a.principal = CASE WHEN substr(v.principal,1,8)='session:'
                        AND json_valid(substr(v.principal,9))
        THEN 'session-owner:' || (substr(v.principal,9) -> '$[0]') ELSE v.principal END
    AND a.admission_id = CASE WHEN substr(v.principal,1,8)='session:'
                               AND json_valid(substr(v.principal,9))
        THEN '[' || (substr(v.principal,9) -> '$[1]') || ',' || json_quote(v.admission_id) || ']'
        ELSE v.admission_id END";

// Retention, not the idle sweep, removes abandoned started rows. An old
// state label cannot keep both records forever, but a recent observation or
// renewed deadline still protects the reply to a run that began long ago.
// Use the history cutoff itself so the reply does not keep its allocation
// beyond the minimum history window after all of the run's clocks age out.
const REPLAY_ACTIVITY: &str = "MAX(a.committed_at, a.admission_valid_until,
    a.lease_valid_until, COALESCE(a.started_at,0), COALESCE(a.last_observed_at,0))
    >= ?1";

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
                   WHERE {REPLAY_ALLOCATION_KEY} \
                     AND a.state IN {LIVE_ADMISSION_STATES} AND {REPLAY_ACTIVITY}) \
                 AND NOT EXISTS (SELECT 1 FROM account_admission a \
                   WHERE a.model_decision_id = CASE WHEN json_valid(v.body_json) \
                       THEN json_extract(v.body_json, '$.decision_id') END \
                      AND a.state IN {LIVE_ADMISSION_STATES} AND {REPLAY_ACTIVITY})"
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
