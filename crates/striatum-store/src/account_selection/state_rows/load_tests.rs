//! How the account state load reads `account_admission`: which indexes its two
//! statements use, that they return what a read of the whole table returns, and
//! the migration that adds the indexes to a store with admissions in it.

use super::*;
use rusqlite::types::Value;

fn descriptor(scratch: &cortexkit_test_support::ScratchDir) -> crate::StorageDescriptor {
    crate::dev_descriptor(
        "admission-load",
        scratch.path().join("store.db").to_string_lossy(),
    )
}

/// `count` admissions over 40 conversations, one in `open_every` of them open.
/// Between them they cover each state, charged and not, started and not, with
/// and without `input_size_class` and `model_decision_id`, on the
/// conversation's current pin, on an older one, and in a conversation that no
/// longer has a current pin. Commit times are not in rowid order and repeat.
fn seed(conn: &Connection, count: usize, open_every: usize) -> rusqlite::Result<()> {
    conn.execute_batch(&format!(
        "WITH RECURSIVE c(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM c WHERE i<39),
              g(generation) AS (VALUES (1),(2))
         INSERT INTO account_pin (pin_id, principal, conversation_hash, provider, pin_generation,
           affinity_model, account_id, credential_id, pin_mode, decision_id, created_at)
         SELECT 'pin-'||i||'-'||generation, 'p'||(i%3), 'h'||i, 'prov'||(i%2), generation, 'model',
           'a'||(i%5), 'key'||(i%5), 'conversation_lease', 'd', 1 FROM c, g;
         INSERT INTO account_affinity (principal, conversation_hash, provider, affinity_model,
           pin_id, pin_generation, account_id, credential_id, credential_binding_revision,
           policy_version, initial_demand_bytes, created_at, last_used_at, expires_at,
           lease_valid_until)
         SELECT principal, conversation_hash, provider, 'model', pin_id, 2, account_id,
           credential_id, 1, 1, 10, 1, 1, 100, 100
         FROM account_pin WHERE pin_generation=2 AND CAST(substr(conversation_hash,2) AS INT)<30;
         WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<{count}-1)
         INSERT INTO account_admission (principal, admission_id, request_fingerprint, request_mode,
           decision_id, conversation_hash, provider, model, account_id, credential_id, pin_id,
           pin_generation, state, charged, request_bytes, request_bytes_estimated, committed_at,
           admission_valid_until, lease_valid_until, reply_json, run_id, started_at, released_at,
           finished_at, last_observed_at, input_size_class, model_decision_id)
         SELECT 'p'||(i%40%3), 'adm-'||i, 'fp', 'admit', 'd-'||i, 'h'||(i%40), 'prov'||(i%2),
           'model', 'a'||(i%5), 'key'||(i%5), 'pin-'||(i%40)||'-'||(1+(i/40)%2), 1+(i/40)%2,
           CASE WHEN i%{open_every}=0
             THEN CASE (i/{open_every})%3 WHEN 0 THEN 'reserved' WHEN 1 THEN 'started' ELSE 'expired' END
             ELSE CASE (i/3)%2 WHEN 0 THEN 'finished' ELSE 'released' END END,
           (i/7)%2, i, 0, (i*7919)%97, 1000+i, 2000+i, '{{\"pad\":\"'||printf('%.*c',900,'x')||'\"}}',
           'run-'||i, CASE WHEN (i/2)%3=0 THEN NULL ELSE 50+i END, NULL, NULL, NULL,
           CASE WHEN i%4=0 THEN 3 END, CASE WHEN i%4=1 THEN 'md-'||i END
         FROM n;"
    ))
}

fn plan(conn: &Connection, sql: &str) -> Vec<String> {
    conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .unwrap()
        .query_map([], |row| row.get(3))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn raw_rows(conn: &Connection, sql: &str) -> Vec<Vec<Value>> {
    let mut statement = conn.prepare(sql).unwrap();
    let width = statement.column_count();
    statement
        .query_map([], |row| (0..width).map(|i| row.get(i)).collect())
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

/// `None` when the plan finds the open rowids in their partial index and
/// fetches just those rows without sorting them.
fn open_plan_problem(plan: &[String]) -> Option<String> {
    let reads: Vec<&String> = plan
        .iter()
        .filter(|line| line.contains("account_admission"))
        .collect();
    let good = matches!(reads.as_slice(), [outer, inner]
        if *outer == "SEARCH account_admission USING INTEGER PRIMARY KEY (rowid=?)"
            && inner.contains("USING COVERING INDEX account_admission_open"))
        && !plan.iter().any(|line| line.contains("TEMP B-TREE"));
    (!good).then(|| format!("{plan:?}"))
}

/// `None` when the plan reads the history index and never the table.
fn history_plan_problem(plan: &[String]) -> Option<String> {
    (plan != ["SCAN account_admission USING COVERING INDEX account_admission_history"])
        .then(|| format!("{plan:?}"))
}

/// SQLite chooses with whatever statistics the store has: none, which is how
/// routing leaves it, or those of an `ANALYZE` somebody ran before or after the
/// indexes were added.
#[test]
fn both_load_statements_use_their_indexes_with_and_without_statistics() {
    let scratch = cortexkit_test_support::ScratchDir::new("admission-load-plan");
    let store = SqliteRouteStateStore::open(&descriptor(&scratch)).unwrap();
    store
        .with_writer_for_test(|conn| seed(conn, 4_000, 100))
        .unwrap();
    for (statistics, sql) in [
        ("no statistics", "SELECT 1;"),
        ("statistics of every index", "ANALYZE;"),
        (
            "statistics from before the indexes",
            "DELETE FROM sqlite_stat1 WHERE idx IN ('account_admission_open','account_admission_history');
             DELETE FROM sqlite_stat4 WHERE idx IN ('account_admission_open','account_admission_history');",
        ),
    ] {
        store
            .with_writer_for_test(|conn| conn.execute_batch(sql))
            .unwrap();
        // A new connection reads the statistics as they are now.
        let conn = Connection::open(scratch.path().join("store.db")).unwrap();
        for scope in ["input_size_class, model_decision_id", "NULL, NULL"] {
            assert_eq!(
                open_plan_problem(&plan(&conn, &open_admissions_sql(scope, NORMALIZED_REQUEST_SQL))),
                None,
                "open admissions with {statistics}"
            );
        }
        let history = admission_history_sql();
        assert_eq!(
            history_plan_problem(&plan(&conn, &history)),
            None,
            "admission history with {statistics}"
        );
        // The check itself notices a column the index doesn't hold.
        let wider = history.replace(" FROM ", ", run_id FROM ");
        assert!(
            history_plan_problem(&plan(&conn, &wider)).is_some(),
            "{wider}"
        );
    }
}

/// Both statements return exactly the rows of a plain read of the table.
#[test]
fn both_load_statements_return_what_a_table_scan_returns() {
    let scratch = cortexkit_test_support::ScratchDir::new("admission-load-rows");
    let store = SqliteRouteStateStore::open(&descriptor(&scratch)).unwrap();
    store
        .with_writer_for_test(|conn| seed(conn, 500, 2))
        .unwrap();
    store
        .with_reader_for_test(|conn| {
            let scope = "input_size_class, model_decision_id";
            let open = raw_rows(conn, &open_admissions_sql(scope, NORMALIZED_REQUEST_SQL));
            assert_eq!(open.len(), 250);
            assert_eq!(
                open,
                raw_rows(
                    conn,
                    &format!(
                        "SELECT {ADMISSION_COLUMNS}, {scope}, rowid, NULL, NULL, NULL \
                         FROM account_admission NOT INDEXED \
                         WHERE state IN ('reserved', 'started', 'expired') ORDER BY rowid"
                    )
                )
            );
            let table = raw_rows(
                conn,
                &format!(
                    "SELECT {LATEST_COLUMNS}, charged, request_bytes, started_at IS NOT NULL \
                     FROM account_admission NOT INDEXED"
                ),
            );
            let mut history = raw_rows(conn, &admission_history_sql());
            assert_ne!(history, table, "the index returns rows in commit order");
            let rowid = LATEST_COLUMNS
                .split(',')
                .position(|column| column.trim() == "rowid")
                .unwrap();
            history.sort_by_key(|row| match row[rowid] {
                Value::Integer(rowid) => rowid,
                ref other => panic!("rowid {other:?}"),
            });
            assert_eq!(history.len(), 500);
            assert_eq!(history, table);
            Ok(())
        })
        .unwrap();
}

/// A store from before the indexes keeps its admissions, gets both indexes in
/// agreement with the table, and loads the same account state.
#[test]
fn migration_111_indexes_the_admissions_of_a_version_110_store() {
    let scratch = cortexkit_test_support::ScratchDir::new("admission-load-migration");
    let load = |store: &SqliteRouteStateStore| {
        let mut rows = store.account_read(|tx| tx.load_admission_group()).unwrap();
        rows.admissions.sort_by_key(|row| row.latest.rowid);
        rows
    };
    let table = |conn: &Connection| {
        Ok(raw_rows(
            conn,
            "SELECT rowid, * FROM account_admission NOT INDEXED ORDER BY rowid",
        ))
    };
    let indexes = |conn: &Connection| {
        conn.prepare(
            "SELECT name FROM sqlite_schema WHERE type='index' AND name IN \
             ('account_admission_history','account_admission_open') ORDER BY name",
        )?
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<Vec<String>>>()
    };

    let old = SqliteRouteStateStore::open_at_version_for_test(&descriptor(&scratch), 110).unwrap();
    old.with_writer_for_test(|conn| seed(conn, 500, 2)).unwrap();
    assert!(old.with_reader_for_test(indexes).unwrap().is_empty());
    let (old_table, old_rows) = (old.with_reader_for_test(table).unwrap(), load(&old));
    assert_eq!((old_rows.open.len(), old_rows.admissions.len()), (250, 500));
    drop(old);

    let new = SqliteRouteStateStore::open(&descriptor(&scratch)).unwrap();
    assert_eq!(
        new.with_reader_for_test(indexes).unwrap(),
        ["account_admission_history", "account_admission_open"]
    );
    assert_eq!(new.with_reader_for_test(table).unwrap(), old_table);
    assert_eq!(load(&new), old_rows);
    new.with_reader_for_test(|conn| {
        // Checks each index entry against its table row, and the counts.
        let verdict: String =
            conn.query_row("PRAGMA integrity_check('account_admission')", [], |row| {
                row.get(0)
            })?;
        assert_eq!(verdict, "ok");
        Ok(())
    })
    .unwrap();
}
