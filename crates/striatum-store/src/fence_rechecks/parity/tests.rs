//! Schema-aware entry points for the parity tests. The independent SQL reader
//! is separate from this adapter-versus-reference comparison driver.

use super::*;
use std::collections::BTreeSet;

#[path = "functions/tests.rs"]
mod functions;
#[path = "native_reference/tests.rs"]
mod native_reference;

pub(super) use functions::compare as compare_functions;

pub(super) fn native(conn: &Connection) -> rusqlite::Result<bool> {
    native_reference::enabled(conn)
}

pub(super) fn times(
    conn: &Connection,
    now: i64,
) -> rusqlite::Result<std::collections::BTreeSet<i64>> {
    native_reference::times(conn, now)
}

pub(super) fn identities(conn: &Connection) -> rusqlite::Result<Vec<[String; 4]>> {
    native_reference::identities(conn)
}

impl SqliteRouteStateStore {
    /// Include every source deadline and persisted retry boundary, with the
    /// original millisecond neighbours, even when a managed retry capped it.
    pub fn block_parity_times(&self, now: i64) -> RouteStateResult<Vec<i64>> {
        self.store
            .with_read(|conn| Ok(parity_times(conn, now)?.into_iter().collect()))
            .map_err(err)
    }

    pub fn block_parity_identities(&self) -> RouteStateResult<Vec<[String; 4]>> {
        self.store.with_read(parity_identities).map_err(err)
    }

    pub fn effective_blocks_oracle_for_test(
        &self,
        now: i64,
    ) -> RouteStateResult<Vec<FenceRecheck>> {
        self.store
            .with_read(|conn| {
                if native(conn)? {
                    native_reference::effective(conn, now)
                } else {
                    legacy::read_effective_at(conn, now)
                }
            })
            .map_err(err)
    }

    /// Compare reference SQL and the actual adapter in one read snapshot.
    /// The reference reader never calls the adapter whose output is checked.
    pub fn block_parity(&self, now: i64) -> RouteStateResult<BlockParity> {
        self.block_parity_with_domain(now, None)
    }

    /// Also test coordinates preserved from an older fixture schema, even if
    /// those coordinates can no longer be derived from its native rows.
    pub fn block_parity_for_domain_for_test(
        &self,
        now: i64,
        times: &BTreeSet<i64>,
        identities: &[[String; 4]],
    ) -> RouteStateResult<BlockParity> {
        self.block_parity_with_domain(now, Some((times, identities)))
    }

    fn block_parity_with_domain(
        &self,
        now: i64,
        domain: Option<(&BTreeSet<i64>, &[[String; 4]])>,
    ) -> RouteStateResult<BlockParity> {
        self.store.with_read(|conn| {
            let current=native(conn)?;
            let started=std::time::Instant::now();
            let loaded=if current {load_blocks(conn,now)?} else {legacy::load_blocks(conn,now)?};
            let load_time=started.elapsed();
            let rows=if current {native_reference::effective(conn,now)?} else {legacy::read_effective_at(conn,now)?};
            let mut report=BlockParity {load_time,active:loaded.blocks.len(),cleared_evidence:loaded.cleared_evidence.len(),
                identities:0,combinations_per_identity:0,function_comparisons:0,differences:Vec::new()};
            let canonical=|rows:Vec<FenceRecheck>|->std::collections::BTreeMap<_,_> {
                rows.into_iter().map(|mut row| {
                    row.cleared_models.sort();
                    ((row.kind.clone(),row.origin_key.clone()),row)
                }).collect()
            };
            let expected=canonical(rows);
            let actual=canonical(loaded.blocks.iter().map(FenceRecheck::from).collect());
            for key in expected.keys().chain(actual.keys()).collect::<std::collections::BTreeSet<_>>() {
                if expected.get(key)!=actual.get(key) {
                    report.differences.push(format!("row {key:?}: SQL={:?}, block={:?}",expected.get(key),actual.get(key)));
                }
            }
            let generations=if current {native_reference::generations(conn)?} else {
                conn.prepare("SELECT kind,origin_key,evidence,claim_generation FROM fence_recheck")?
                    .query_map([],|row|Ok(((row.get(0)?,row.get(1)?),(row.get(2)?,row.get(3)?))))?
                    .collect::<rusqlite::Result<std::collections::BTreeMap<(String,String),(String,i64)>>>()?
            };
            for block in &loaded.blocks {
                if let Some((evidence,generation))=generations.get(&(block.kind.clone(),block.origin_key.clone())) {
                    if evidence==&block.evidence && generation!=&block.claim_generation {
                        report.differences.push(format!("claim generation {} {}: clock={generation}, block={}",block.kind,block.origin_key,block.claim_generation));
                    }
                }
            }
            if let Some((times, identities)) = domain {
                functions::compare_domain(times, identities, &expected, &loaded.blocks, &mut report);
            } else {
                compare_block_functions(conn,now,&expected,&loaded.blocks,&mut report)?;
            }
            Ok(report)
        }).map_err(err)
    }
}

fn fixture_columns(conn: &Connection, table: &str) -> rusqlite::Result<Vec<String>> {
    conn.prepare("SELECT name FROM pragma_table_xinfo(?1) WHERE hidden=0 ORDER BY cid")?
        .query_map([table], |row| row.get::<_, String>(0))?
        .collect()
}

impl SqliteRouteStateStore {
    /// Upgrade a separate copy of the active fixture. The opener rejects old
    /// stores with rows in tables now kept in the history database. Empty only
    /// those tables on the copy, leaving the archived fixture intact.
    pub fn open_active_block_fixture_for_test(
        &self,
        descriptor: &crate::StorageDescriptor,
    ) -> RouteStateResult<Self> {
        let crate::StorageBackend::Sqlite { path } = &descriptor.backend else {
            return Err(err("an active block fixture needs a SQLite file"));
        };
        let original = self.with_writer_for_test(|conn| {
            conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                assert_eq!(row.get::<_, i64>(0)?, 0, "checkpoint the archived fixture");
                Ok(())
            })?;
            Ok(conn.path().expect("an on-disk fixture").to_owned())
        })?;
        {
            let mut input = std::fs::File::open(&original).map_err(err)?;
            let mut output = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path)
                .map_err(err)?;
            std::io::copy(&mut input, &mut output).map_err(err)?;
        }
        let copy = Connection::open(path).map_err(err)?;
        while let Some(table) = crate::history::pair::moved_table_with_rows(&copy).map_err(err)? {
            copy.execute(&format!("DELETE FROM {table}"), [])
                .map_err(err)?;
        }
        copy.execute("ATTACH DATABASE ?1 AS original", [&original])
            .map_err(err)?;
        for table in crate::block_state::BLOCK_TABLES {
            let exists: bool = copy.query_row(
                "SELECT EXISTS(SELECT 1 FROM original.sqlite_schema WHERE type='table' AND name=?1)",
                [table],
                |row| row.get(0),
            ).map_err(err)?;
            if !exists {
                continue;
            }
            for (left, right) in [("main", "original"), ("original", "main")] {
                let same: bool = copy
                    .query_row(
                        &format!(
                            "SELECT NOT EXISTS(SELECT rowid,* FROM {left}.{table}
                         EXCEPT SELECT rowid,* FROM {right}.{table})"
                        ),
                        [],
                        |row| row.get(0),
                    )
                    .map_err(err)?;
                assert!(
                    same,
                    "active fixture rows changed in {table} before upgrade"
                );
            }
        }
        drop(copy);
        Self::open(descriptor)
    }

    /// Copy a fixture on the destination schema through a maintenance command
    /// so the destination's in-memory state sees the new rows. SQLite recomputes
    /// generated keys and allocates rowids beside the benchmark's unrelated rows.
    pub fn import_native_block_fixture_for_test(&self, source: &Self) -> RouteStateResult<()> {
        let tables = source
            .store
            .with_read(|conn| {
                let mut tables = Vec::new();
                for table in crate::block_state::BLOCK_TABLES {
                    let columns = fixture_columns(conn, table)?;
                    assert!(
                        !columns.is_empty(),
                        "fixture is missing native table {table}"
                    );
                    let mut statement = conn.prepare(&format!(
                        "SELECT {} FROM {table} ORDER BY rowid",
                        columns.join(",")
                    ))?;
                    let rows = statement
                        .query_map([], |row| {
                            (0..columns.len())
                                .map(|column| row.get::<_, rusqlite::types::Value>(column))
                                .collect::<rusqlite::Result<Vec<_>>>()
                        })?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    tables.push((table.to_string(), columns, rows));
                }
                Ok(tables)
            })
            .map_err(err)?;
        self.account_command(crate::AccountCommandKind::Maintenance, move |tx| {
            for (table, columns, rows) in &tables {
                if *columns != fixture_columns(tx.conn, table).map_err(err)? {
                    return Err(err(format!(
                        "fixture and destination must share the writable columns of {table}"
                    )));
                }
                let params = (1..=columns.len())
                    .map(|index| format!("?{index}"))
                    .collect::<Vec<_>>()
                    .join(",");
                let mut insert = tx
                    .conn
                    .prepare(&format!(
                        "INSERT OR REPLACE INTO {table}({}) VALUES ({params})",
                        columns.join(",")
                    ))
                    .map_err(err)?;
                for row in rows {
                    insert
                        .execute(rusqlite::params_from_iter(row.iter()))
                        .map_err(err)?;
                }
            }
            Ok(())
        })
    }
}
