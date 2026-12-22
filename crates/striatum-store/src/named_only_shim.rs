//! Test support for stores opened at an older schema version.
//!
//! Current code reads and writes `model_facts.named_only` in every catalog
//! query, but migration 109 is what adds that column. Tests open stores at
//! versions 102 to 108 to use rows a later migration removes, and then call
//! current code on them. Production never does: it always migrates first.
//! So the test-only open adds the column early, and the next upgrade drops it
//! again so that the real migration 109 runs on the schema it was written for.

use rusqlite::Connection;

const ADDED_BY: u32 = 109;
/// Below this version `model_facts` lacks other columns current code needs,
/// so adding this one alone would help no test.
const FIRST_READABLE: u32 = 102;

pub(super) fn add_column(conn: &Connection, version: u32) -> rusqlite::Result<()> {
    if (FIRST_READABLE..ADDED_BY).contains(&version) && !has_column(conn)? {
        conn.execute_batch(
            "ALTER TABLE model_facts ADD COLUMN named_only INTEGER NOT NULL DEFAULT 0",
        )?;
    }
    Ok(())
}

pub(super) fn drop_column_before_upgrade(
    conn: &Connection,
    recorded: u32,
    target: u32,
) -> rusqlite::Result<()> {
    if recorded < ADDED_BY && target >= ADDED_BY && has_column(conn)? {
        conn.execute_batch("ALTER TABLE model_facts DROP COLUMN named_only")?;
    }
    Ok(())
}

fn has_column(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('model_facts') WHERE name = 'named_only')",
        [],
        |row| row.get(0),
    )
}

#[cfg(test)]
mod tests {
    use striatum_core::RouteStateStore;

    use super::*;
    use crate::{dev_descriptor, route_state_migrations, SqliteRouteStateStore};

    /// Uses the real version 108 chain, not the test-only open, so the early
    /// column can't hide a broken upgrade.
    #[test]
    fn migration_109_adds_the_mark_to_a_real_version_108_store() {
        let scratch = cortexkit_test_support::ScratchDir::new("named-only-upgrade");
        let path = scratch.path().join("store.db");
        let descriptor = dev_descriptor("striatum", path.to_string_lossy());
        let older: Vec<_> = route_state_migrations()
            .into_iter()
            .filter(|migration| migration.version < ADDED_BY)
            .collect();
        assert_eq!(older.last().unwrap().version, 108);
        drop(SqliteRouteStateStore::open_with_migrations(&descriptor, &older).unwrap());

        let raw = Connection::open(&path).unwrap();
        assert!(!has_column(&raw).unwrap());
        raw.execute(
            "INSERT INTO model_facts (route_key, capacity_key, provider_id, model_id, scores_json,
               confidence, excluded, source, updated_at)
             VALUES ('test/old', 'test/old', 'test', 'old',
               '{\"elo\":1500,\"eq\":1500,\"speed\":50}', 'curated', 0, 'override', 1)",
            [],
        )
        .unwrap();
        drop(raw);

        let store = SqliteRouteStateStore::open(&descriptor).unwrap();
        let fact = store.get_fact_by_route_key("test/old").unwrap().unwrap();
        assert!(!fact.named_only);
        drop(store);
        let raw = Connection::open(&path).unwrap();
        assert!(has_column(&raw).unwrap());
        assert_eq!(
            crate::history::version(&raw, crate::ROUTE_STATE_NAMESPACE).unwrap(),
            SqliteRouteStateStore::latest_migration_version_for_test()
        );
    }
}
