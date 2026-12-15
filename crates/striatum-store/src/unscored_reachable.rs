use std::collections::BTreeMap;

use rusqlite::{params, Connection};

use super::{err, RouteStateResult, SqliteRouteStateStore};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReachableModelSighting {
    pub first_seen_ms: i64,
    pub last_seen_ms: i64,
}

impl ReachableModelSighting {
    const REFRESH_MS: i64 = 3_600_000;

    pub fn refresh_due(self, now_ms: i64) -> bool {
        self.last_seen_ms <= now_ms.saturating_sub(Self::REFRESH_MS)
    }
}

pub(super) fn remove_graded_sightings(conn: &Connection) -> rusqlite::Result<()> {
    // Catalog migration rehearsals also apply snapshots to older stores, which
    // can replace grades but cannot have any reachability sightings yet.
    let exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'routing_unscored_reachable_models' AND type = 'table')",
        [],
        |row| row.get(0),
    )?;
    if exists {
        conn.execute(
            "DELETE FROM routing_unscored_reachable_models
             WHERE model IN (SELECT model FROM routing_operator_quality)
                OR model IN (SELECT route_key FROM routing_operator_quality)",
            [],
        )?;
    }
    Ok(())
}

impl SqliteRouteStateStore {
    pub fn unscored_reachable_model_sightings(
        &self,
    ) -> RouteStateResult<BTreeMap<String, ReachableModelSighting>> {
        self.store
            .with_read(|conn: &Connection| {
                let mut stmt = conn.prepare(
                    "SELECT model, first_seen_ms, last_seen_ms FROM routing_unscored_reachable_models",
                )?;
                let rows = stmt.query_map([], |row| {
                    Ok((
                        row.get(0)?,
                        ReachableModelSighting {
                            first_seen_ms: row.get(1)?,
                            last_seen_ms: row.get(2)?,
                        },
                    ))
                })?;
                rows.collect()
            })
            .map_err(err)
    }

    pub fn observe_unscored_reachable_models(
        &self,
        models: &[&str],
        now_ms: i64,
    ) -> RouteStateResult<()> {
        if models.is_empty() {
            return Ok(());
        }
        self.store
            .with_conn(|conn: &Connection| {
                let tx = crate::write_transaction(conn)?;
                {
                    let mut stmt = tx.prepare_cached(
                        "INSERT INTO routing_unscored_reachable_models (model, first_seen_ms, last_seen_ms)
                         SELECT ?1, ?2, ?2
                         WHERE NOT EXISTS (SELECT 1 FROM routing_operator_quality WHERE model = ?1 OR route_key = ?1)
                         ON CONFLICT(model) DO UPDATE SET last_seen_ms = excluded.last_seen_ms
                         WHERE last_seen_ms <= ?3",
                    )?;
                    let due_before = now_ms.saturating_sub(ReachableModelSighting::REFRESH_MS);
                    for model in models {
                        stmt.execute(params![model, now_ms, due_before])?;
                    }
                }
                tx.commit()
            })
            .map_err(err)
    }
}

#[cfg(test)]
#[path = "unscored_reachable_tests.rs"]
mod tests;
