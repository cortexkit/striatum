//! Test support for stores opened at an older schema version.
//!
//! Current code reads and writes these columns in every catalog query and in
//! every decision it records, but only the migration named beside each one adds
//! it. Tests open stores at versions 102 and later to use rows a later migration
//! removes, and then call current code on them. Production never does: it always
//! migrates first.
//! So the test-only open adds the columns early, and the next upgrade drops them
//! again so that each real migration runs on the schema it was written for.

use rusqlite::Connection;

struct Column {
    added_by: u32,
    table: &'static str,
    name: &'static str,
    kind: &'static str,
}

const COLUMNS: [Column; 5] = [
    Column {
        added_by: 109,
        table: "model_facts",
        name: "named_only",
        kind: "INTEGER NOT NULL DEFAULT 0",
    },
    Column {
        added_by: 110,
        table: "fusiform_catalog_cursor",
        name: "trust_id",
        kind: "TEXT",
    },
    Column {
        added_by: 110,
        table: "fusiform_catalog_cursor",
        name: "trust_withdrawn",
        kind: "INTEGER",
    },
    Column {
        added_by: 112,
        table: "model_route_decisions",
        name: "detail_z",
        kind: "BLOB",
    },
    Column {
        added_by: 113,
        table: "routing_v1_decision",
        name: "facts_json",
        kind: "TEXT",
    },
];
/// Below this version `model_facts` lacks other columns current code needs,
/// so adding these alone would help no test.
const FIRST_READABLE: u32 = 102;

pub(super) fn add(conn: &Connection, version: u32) -> rusqlite::Result<()> {
    for column in &COLUMNS {
        if (FIRST_READABLE..column.added_by).contains(&version) && !column.exists(conn)? {
            conn.execute_batch(&format!(
                "ALTER TABLE {} ADD COLUMN {} {}",
                column.table, column.name, column.kind
            ))?;
        }
    }
    Ok(())
}

pub(super) fn drop_before_upgrade(
    conn: &Connection,
    recorded: u32,
    target: u32,
) -> rusqlite::Result<()> {
    for column in &COLUMNS {
        if recorded < column.added_by && target >= column.added_by && column.exists(conn)? {
            conn.execute_batch(&format!(
                "ALTER TABLE {} DROP COLUMN {}",
                column.table, column.name
            ))?;
        }
    }
    Ok(())
}

pub(super) fn add_fixture_index(
    conn: &Connection,
    migration: u32,
    index: &str,
) -> rusqlite::Result<()> {
    let ddl = crate::route_state_migrations()
        .into_iter()
        .find(|entry| entry.version == migration)
        .and_then(|entry| {
            entry.statements.split(';').find(|statement| {
                statement.lines().any(|line| {
                    line.trim_start()
                        .strip_prefix("CREATE INDEX ")
                        .and_then(|rest| rest.split_whitespace().next())
                        == Some(index)
                })
            })
        })
        .unwrap_or_else(|| panic!("missing fixture index {index} in migration {migration}"));
    conn.execute_batch(ddl)
}

impl Column {
    fn exists(&self, conn: &Connection) -> rusqlite::Result<bool> {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1) WHERE name = ?2)",
            [self.table, self.name],
            |row| row.get(0),
        )
    }
}

#[cfg(test)]
mod tests {
    use striatum_core::RouteStateStore;

    use super::*;
    use crate::{dev_descriptor, route_state_migrations, SqliteRouteStateStore};

    /// Uses the real migration chain, not the test-only open, so the early
    /// columns can't hide a broken upgrade.
    #[test]
    fn migrations_109_and_110_add_their_columns_in_order_to_a_real_version_108_store() {
        let scratch = cortexkit_test_support::ScratchDir::new("later-columns-upgrade");
        let path = scratch.path().join("store.db");
        let descriptor = dev_descriptor("striatum", path.to_string_lossy());
        let open_at = |version| {
            let chain: Vec<_> = route_state_migrations()
                .into_iter()
                .filter(|migration| migration.version <= version)
                .collect();
            assert_eq!(chain.last().unwrap().version, version);
            SqliteRouteStateStore::open_with_migrations(&descriptor, &chain).unwrap()
        };
        let present = || {
            let raw = Connection::open(&path).unwrap();
            (
                crate::history::version(&raw, crate::ROUTE_STATE_NAMESPACE).unwrap(),
                COLUMNS
                    .iter()
                    .filter(|column| column.added_by <= 110)
                    .map(|column| column.exists(&raw).unwrap())
                    .collect::<Vec<_>>(),
            )
        };
        drop(open_at(108));
        assert_eq!(present(), (108, vec![false, false, false]));

        let raw = Connection::open(&path).unwrap();
        raw.execute(
            "INSERT INTO model_facts (route_key, capacity_key, provider_id, model_id, scores_json,
               confidence, excluded, source, updated_at)
             VALUES ('test/old', 'test/old', 'test', 'old',
               '{\"elo\":1500,\"eq\":1500,\"speed\":50}', 'curated', 0, 'override', 1)",
            [],
        )
        .unwrap();
        raw.execute(
            "INSERT INTO fusiform_catalog_cursor VALUES (1, 7, 700, 1)",
            [],
        )
        .unwrap();
        drop(raw);

        drop(open_at(109));
        assert_eq!(present(), (109, vec![true, false, false]));

        let store = SqliteRouteStateStore::open(&descriptor).unwrap();
        let fact = store.get_fact_by_route_key("test/old").unwrap().unwrap();
        assert!(!fact.named_only);
        let cursor = store.fusiform_catalog_cursor().unwrap().unwrap();
        assert_eq!((cursor.catalog_version, cursor.trust_id), (7, None));
        assert!(!store.fusiform_catalog_withdrawn().unwrap());
        drop(store);
        assert_eq!(
            present(),
            (
                SqliteRouteStateStore::latest_migration_version_for_test(),
                vec![true, true, true]
            )
        );
    }
}
