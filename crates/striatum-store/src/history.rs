//! History has its own writer and migration namespace. State writes put typed
//! rows in the outbox; moving a committed batch never enlists both file writers.

use super::*;
use close_diagnostics::ReaderClose;
use rusqlite::{config::DbConfig, types::Value, OpenFlags};
use std::path::{Path, PathBuf};
use std::time::Instant;

pub(super) mod damage;
pub(super) mod pair;
pub(super) mod set_aside;
pub(super) mod stray_journal;
pub(super) use damage::Archive;
pub(super) use pair::{migrate_split, refuse_moved_rows, state_binding, version};
pub(super) use set_aside::open_paired;

pub(super) const STATE_MIGRATION: Migration = Migration {
    version: 98,
    statements: include_str!("../migrations/098_history_outbox.sql"),
};
pub(super) const NAMESPACE: &str = "route_history";
const CHAIN: [Migration; 1] = [Migration {
    version: 1,
    statements: include_str!("../history-migrations/001_split_baseline.sql"),
}];

pub(super) fn latest_migration_version() -> u32 {
    CHAIN.last().unwrap().version
}
pub(super) const TABLES: &str = include_str!("../history-migrations/tables.txt");
const BATCH: usize = 64;
const QUOTA_PENDING_MS: i64 = 60 * 60 * 1000;

pub(super) struct History {
    writer: SqliteStore,
    reader: Option<Mutex<Connection>>,
    /// The reader has the archive that stands in for a damaged one attached.
    reader_is_empty: AtomicBool,
    pub(super) archive: Arc<Archive>,
    /// The module id the archive is claimed under.
    owner: String,
    state_path: String,
    // Serializes copy/ack with history retention, not with state requests.
    mover: Mutex<()>,
}

fn file_uri(path: &Path) -> String {
    let mut uri = String::from("file:");
    for byte in path.to_string_lossy().bytes() {
        if byte.is_ascii_alphanumeric() || b"/-._~".contains(&byte) {
            uri.push(byte as char);
        } else {
            use std::fmt::Write;
            write!(&mut uri, "%{byte:02X}").unwrap();
        }
    }
    uri
}

pub(super) fn path_for(state: &Path) -> PathBuf {
    let name = state.file_name().unwrap_or_default();
    if name == "state.db" || name == "store.db" {
        state.with_file_name("history.db")
    } else {
        let mut name = name.to_os_string();
        name.push(".history.db");
        state.with_file_name(name)
    }
}

/// Look at the store's file before a start takes its lease.
pub(super) fn inspect_state(path: &str) -> RouteStateResult<Option<pair::Binding>> {
    pair::inspect_state(path, set_aside::open_to_judge)
}

/// If the journal has no rollback header, check that SQLite can read the schema
/// before giving it a connection that can modify the files. A real rollback
/// journal may be needed to read the schema, so leave that case to SQLite.
pub(super) fn check_before_rollback(path: &str) -> RouteStateResult<()> {
    let file = Path::new(path);
    if !file.exists()
        || !set_aside::beside(file, "-journal").exists()
        || stray_journal::has_rollback_header(file).map_err(err)?
    {
        return Ok(());
    }
    let read = open_offline(file).and_then(|conn| version(&conn, ROUTE_STATE_NAMESPACE));
    match read {
        Err(error) if cortexkit_store::sqlite_error_is_damaged(&error) => {
            Err(err(error).within(path))
        }
        _ => Ok(()),
    }
}

impl History {
    pub(super) fn suppress_startup_checkpoint(&self) {
        super::store_open::suppress_writer_checkpoint(&self.writer);
    }
}

fn has_split_layout(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row("SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE type='table' AND name='history_layout')", [], |row| row.get(0))
}

pub fn open_offline(path: &Path) -> rusqlite::Result<Connection> {
    Connection::open_with_flags(
        format!("{}?mode=ro&immutable=1", file_uri(path)),
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )
}

const HOLD_UNION: &str = "SELECT * FROM main.pending_account_hold
    UNION ALL SELECT h.* FROM archive.account_hold h
    WHERE NOT EXISTS (SELECT 1 FROM main.pending_account_hold p WHERE p.decision_id=h.decision_id)";

fn attach_reader(conn: &Connection, uri: &str) -> rusqlite::Result<()> {
    conn.execute("ATTACH DATABASE ?1 AS archive", [uri])?;
    conn.execute_batch(&format!(
        "CREATE TEMP VIEW visible_account_holds AS {HOLD_UNION};
         CREATE TEMP VIEW visible_quota_readings AS
           SELECT * FROM main.pending_quota_reading_log
           UNION ALL SELECT h.* FROM archive.quota_reading_log h
           WHERE NOT EXISTS (SELECT 1 FROM main.pending_quota_reading_log p
             WHERE (p.account_key,p.window_key,p.observed_at)=(h.account_key,h.window_key,h.observed_at));"
    ))
}

fn detach(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch("DETACH DATABASE archive")
}

pub(super) fn with_archive<T>(
    conn: &Connection,
    archive: Option<&Archive>,
    f: impl FnOnce() -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    let Some(archive) = archive else { return f() };
    archive.watch(conn.execute("ATTACH DATABASE ?1 AS archive", [archive.uri()]))?;
    // Even a panic must detach after the transaction has rolled back; the
    // state connection may still be used by non-account writers afterward.
    struct Attached<'a>(&'a Connection, bool);
    impl Drop for Attached<'_> {
        fn drop(&mut self) {
            if self.1 {
                detach(self.0).expect("detach history after unwinding");
            }
        }
    }
    let mut guard = Attached(conn, true);
    let result = f();
    detach(conn).expect("detach history before releasing state writer");
    guard.1 = false;
    archive.watch(result)
}

impl History {
    /// How the archive of the store at `path` is opened and leased, and the URI
    /// it is attached with.
    pub(super) fn descriptor(
        path: &str,
        memory: bool,
        module_id: &str,
    ) -> (StorageDescriptor, String) {
        static NEXT_MEMORY: AtomicU64 = AtomicU64::new(0);
        let (source, attachment) = if memory {
            let next = NEXT_MEMORY.fetch_add(1, Ordering::Relaxed);
            let uri = format!("file:striatum-history-{next}?mode=memory&cache=shared");
            (uri.clone(), uri)
        } else {
            let state_path = Path::new(path);
            let history = path_for(state_path);
            (
                history.to_string_lossy().into_owned(),
                format!("{}?mode=ro", file_uri(&history)),
            )
        };
        let lease_id = if memory {
            format!("{module_id}-history")
        } else {
            // The shared runner keys leases by module, not by the basename.
            // Alternate state basenames in one directory have separate archives.
            let filename = Path::new(&source)
                .file_name()
                .unwrap_or_default()
                .to_string_lossy();
            format!("striatum-history-{filename}")
        };
        let mut descriptor = dev_descriptor(&lease_id, source);
        descriptor.storage_namespace = NAMESPACE.into();
        (descriptor, attachment)
    }

    pub(super) fn open(path: &str, memory: bool, module_id: &str) -> RouteStateResult<Self> {
        let (descriptor, attachment) = Self::descriptor(path, memory, module_id);
        let file = path_for(Path::new(path));
        let named = |error: RouteStateStoreError| error.within(file.display());
        let writer = open_sqlite(&descriptor).map_err(|error| named(err(error)))?;
        writer
            .with_conn(|conn| {
                // A state acknowledgement must never outlive its archive
                // copy after power loss. State can still commit at NORMAL.
                conn.pragma_update(None, "synchronous", "FULL")?;
                conn.pragma_update(
                    None,
                    "journal_size_limit",
                    crate::sql_integer::bind_u64(WAL_SIZE_CAP_BYTES)?,
                )?;
                conn.pragma_update(None, "wal_autocheckpoint", 0)
            })
            .map_err(|error| named(err(error)))?;
        let migration = writer
            .migrate(NAMESPACE, &CHAIN)
            .map_err(|error| named(err(error)))?;
        if migration.store_ahead() {
            return Err(named(RouteStateStoreError::new(StoreErrorKind::NewerSchema, format!("store_ahead: namespace {NAMESPACE} is at version {} but this binary's chain ends at {}", migration.recorded,migration.chain_max))));
        }
        Ok(Self {
            writer,
            reader: None,
            reader_is_empty: AtomicBool::new(false),
            archive: Arc::new(Archive::new(file, attachment)),
            owner: descriptor.module_id,
            state_path: path.to_owned(),
            mover: Mutex::new(()),
        })
    }

    fn connect_reader(&self) -> rusqlite::Result<Connection> {
        let conn = Connection::open_with_flags(&self.state_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        conn.busy_timeout(WAL_TRUNCATE_WAIT_BOUND)?;
        // Closing either read-only pager should release handles, not try for
        // SQLite's last-connection checkpoint. The writers own WAL cleanup.
        conn.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
        attach_reader(&conn, self.archive.uri())?;
        Ok(conn)
    }

    pub(super) fn open_reader(&mut self) -> RouteStateResult<()> {
        self.reader = Some(Mutex::new(self.connect_reader().map_err(err)?));
        Ok(())
    }

    /// The reader, moved over to the empty archive once the file is damaged.
    fn lock_reader<'a>(
        &self,
        reader: &'a Mutex<Connection>,
    ) -> rusqlite::Result<std::sync::MutexGuard<'a, Connection>> {
        let mut conn = reader.lock().unwrap_or_else(|p| p.into_inner());
        if self.archive.is_damaged() && !self.reader_is_empty.load(Ordering::Acquire) {
            *conn = self.connect_reader()?;
            self.reader_is_empty.store(true, Ordering::Release);
        }
        Ok(conn)
    }

    pub(super) fn checkpoint(&self) -> RouteStateResult<()> {
        if self.archive.is_damaged() {
            return Ok(());
        }
        self.writer
            .with_conn(|conn| {
                self.archive.watch(conn.query_row(
                    "PRAGMA main.wal_checkpoint(PASSIVE)",
                    [],
                    |_| Ok(()),
                ))
            })
            .map_err(err)
    }

    pub(super) fn checkpoint_after_migrations(&self) -> RouteStateResult<()> {
        self.writer
            .with_conn(checkpoint_after_migrations)
            .map_err(|error| err(error).within("checkpointing migrated routing history"))
    }

    pub(super) fn close_reader_and_checkpoint(&mut self, progress: Option<&StoreCloseProgress>) {
        if let Some(progress) = progress {
            progress.step("close attached history reader");
        }
        if let Some(reader) = self.reader.take() {
            let conn = reader.into_inner().unwrap_or_else(|p| p.into_inner());
            if let Some(progress) = progress {
                progress.reader_close(ReaderClose::DetachingArchive);
            }
            let started = Instant::now();
            let detached = detach(&conn);
            let archive = started.elapsed();
            if let Some(progress) = progress {
                progress.reader_close(ReaderClose::ClosingMain { archive });
            }
            let started = Instant::now();
            drop(conn);
            if let Some(progress) = progress {
                progress.reader_close(ReaderClose::Closed {
                    archive,
                    main: started.elapsed(),
                });
            }
            if let Err(error) = detached {
                tracing::warn!(%error, "could not detach routing history separately from reader close");
            }
            if let Some(progress) = progress {
                progress.step("checkpoint history through history writer");
            }
            if let Err(error) = self.writer.with_conn(|conn| {
                conn.busy_timeout(WAL_TRUNCATE_WAIT_BOUND)?;
                truncate_wal(conn, progress)
            }) {
                tracing::warn!(%error, "could not checkpoint routing history on shutdown");
            }
        }
    }
}

impl SqliteRouteStateStore {
    pub(super) fn with_history_reader<T>(
        &self,
        f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> RouteStateResult<T> {
        self.with_history_reader_pins(|| {}, f)
    }

    fn with_history_reader_pins<T>(
        &self,
        between_pins: impl FnOnce(),
        f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> RouteStateResult<T> {
        match &self.history {
            Some(history) => match &history.reader {
                Some(reader) => {
                    let conn = history.lock_reader(reader).map_err(err)?;
                    let read = || {
                        let tx = conn.unchecked_transaction()?;
                        // Pin the store first even if the query planner starts
                        // with the archive arm. A snapshot in which the store has
                        // let go of moved rows must also show them in the archive.
                        tx.query_row("SELECT count(*) FROM main.sqlite_schema", [], |_| Ok(()))?;
                        between_pins();
                        tx.query_row("SELECT count(*) FROM archive.sqlite_schema", [], |_| Ok(()))?;
                        let result = f(&tx)?;
                        tx.commit()?;
                        Ok(result)
                    };
                    history.archive.watch(read()).map_err(err)
                }
                // Test-only memory stores have no independent file reader.
                // Use a disk fixture for tests exercising archived data.
                None => Err(err("history reads require a file-backed store")),
            },
            None => self.store.with_read(f).map_err(err),
        }
    }

    /// Copy at most one batch from each outbox. Quota samples stay pending for
    /// an hour, so slightly out-of-order deliveries can still fill gaps.
    pub fn move_history_batch(&self, now_ms: i64) -> RouteStateResult<usize> {
        self.move_history_batch_status(now_ms)
            .map(|(moved, _, _)| moved)
    }

    /// Return rows moved, whether either lane filled its batch, and whether
    /// the reader saw an eligible row beyond the batch limit.
    pub fn move_history_batch_status(&self, now_ms: i64) -> RouteStateResult<(usize, bool, bool)> {
        self.move_history_batch_after_commit(now_ms, || Ok(()))
    }

    fn move_history_batch_after_commit(
        &self,
        now_ms: i64,
        after_commit: impl FnOnce() -> RouteStateResult<()>,
    ) -> RouteStateResult<(usize, bool, bool)> {
        let Some(history) = self.history.as_ref() else {
            return Ok((0, false, false));
        };
        let _guard = history.mover.lock().unwrap_or_else(|p| p.into_inner());
        if history.archive.is_damaged() {
            // Pending rows stay in the store for the archive the next start
            // opens. Retention still deletes the ones that get too old.
            return Ok((0, false, false));
        }
        let mut holds = self.pending_batch(Kind::Hold, i64::MAX, BATCH + 1)?;
        let mut readings = self.pending_batch(
            Kind::Quota,
            now_ms.saturating_sub(QUOTA_PENDING_MS),
            BATCH + 1,
        )?;
        if holds.is_empty() && readings.is_empty() {
            return Ok((0, false, false));
        }
        let more = holds.len() > BATCH || readings.len() > BATCH;
        let full = holds.len() >= BATCH || readings.len() >= BATCH;
        holds.truncate(BATCH);
        readings.truncate(BATCH);
        let generation = history.copy(&holds, &readings)?;
        after_commit()?;
        self.delete_pending(&holds, &readings, Some(generation))?;
        Ok((holds.len() + readings.len(), full, more))
    }

    fn pending_batch(
        &self,
        kind: Kind,
        before: i64,
        limit: usize,
    ) -> RouteStateResult<Vec<Vec<Value>>> {
        self.store
            .with_read(|conn| {
                let mut statement = conn.prepare(kind.pending_sql())?;
                let columns = statement.column_count();
                let rows = statement.query_map(params![before, limit as i64], |row| {
                    (0..columns).map(|idx| row.get(idx)).collect()
                })?;
                rows.collect()
            })
            .map_err(err)
    }

    fn delete_pending(
        &self,
        holds: &[Vec<Value>],
        readings: &[Vec<Value>],
        generation: Option<i64>,
    ) -> RouteStateResult<()> {
        self.store.with_conn(|conn| {
            let tx = write_transaction(conn)?;
            {
                let mut delete_hold = tx.prepare("DELETE FROM pending_account_hold WHERE decision_id=?1")?;
                for row in holds { delete_hold.execute([&row[0]])?; }
                let mut delete_quota = tx.prepare("DELETE FROM pending_quota_reading_log WHERE (account_key,window_key,observed_at)=(?1,?2,?3)")?;
                let mut advance = tx.prepare("INSERT INTO quota_reading_moved VALUES (?1,?2,?3)
                    ON CONFLICT(account_key,window_key) DO UPDATE SET moved_through_observed_at = max(excluded.moved_through_observed_at, moved_through_observed_at)")?;
                for row in readings {
                    let key = [&row[0],&row[1],&row[2]];
                    delete_quota.execute(key)?;
                    if generation.is_some() { advance.execute(key)?; }
                }
            }
            if let Some(generation) = generation {
                tx.execute("UPDATE history_layout SET move_generation=?1 WHERE singleton=1", [generation])?;
            }
            tx.commit()
        }).map_err(err)
    }
}

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Hold,
    Quota,
}

impl Kind {
    fn pending_sql(self) -> &'static str {
        match self {
            Self::Hold => "SELECT * FROM pending_account_hold WHERE created_at<?1 ORDER BY created_at LIMIT ?2",
            // Picking a prefix by observed_at also picks a prefix within each window.
            Self::Quota => "SELECT * FROM pending_quota_reading_log WHERE observed_at<?1 ORDER BY observed_at,account_key,window_key LIMIT ?2",
        }
    }
}

impl History {
    fn copy(&self, holds: &[Vec<Value>], readings: &[Vec<Value>]) -> RouteStateResult<i64> {
        self.write_file(|conn| {
            let tx = write_transaction(conn)?;
            {
                for (sql, rows) in [
                    ("INSERT INTO account_hold VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12) ON CONFLICT(decision_id) DO NOTHING", holds),
                    ("INSERT INTO quota_reading_log VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12) ON CONFLICT(account_key,window_key,observed_at) DO NOTHING", readings),
                ] {
                    let mut insert = tx.prepare(sql)?;
                    for row in rows { insert.execute(rusqlite::params_from_iter(row))?; }
                }
            }
            let generation = tx.query_row(
                "UPDATE history_binding SET move_generation=move_generation+1 WHERE singleton=1 RETURNING move_generation",
                [], |row| row.get(0),
            )?;
            tx.commit()?;
            Ok(generation)
        })
    }

    fn write_file<T>(
        &self,
        f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> RouteStateResult<T> {
        self.writer
            .with_conn(|conn| self.archive.watch(f(conn)))
            .map_err(err)
    }
}

const QUOTA_WATERMARK: &str = "SELECT moved_through_observed_at FROM quota_reading_moved
    WHERE account_key=?1 AND window_key=?2";
const APPEND_QUOTA: &str = "INSERT INTO pending_quota_reading_log
    VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)
    ON CONFLICT(account_key,window_key,observed_at) DO NOTHING";
const APPEND_LEGACY_QUOTA: &str =
    "INSERT OR IGNORE INTO quota_reading_log VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)";

pub(super) fn append_quota(
    conn: &Connection,
    split: bool,
    rows: &[QuotaReadingLogRow],
) -> rusqlite::Result<usize> {
    if rows.is_empty() {
        return Ok(0);
    }
    let mut insert = conn.prepare_cached(if split {
        APPEND_QUOTA
    } else {
        APPEND_LEGACY_QUOTA
    })?;
    let mut read_watermark = split
        .then(|| conn.prepare_cached(QUOTA_WATERMARK))
        .transpose()?;
    let mut watermarks = HashMap::new();
    let mut inserted = 0;
    for row in rows {
        if row.account_key.is_empty()
            || row.window_key.is_empty()
            || row.observed_at < 0
            || !row.used_percent.is_finite()
            || row.raw_used_percent.is_some_and(|value| !value.is_finite())
        {
            continue;
        }
        if let Some(statement) = read_watermark.as_mut() {
            use std::collections::hash_map::Entry;
            let key = (row.account_key.as_str(), row.window_key.as_str());
            let moved_through: i64 = match watermarks.entry(key) {
                Entry::Occupied(value) => *value.get(),
                Entry::Vacant(entry) => *entry.insert(
                    statement
                        .query_row(params![key.0, key.1], |r| r.get(0))
                        .optional()?
                        .unwrap_or(-1),
                ),
            };
            // A delivery over an hour late can fall behind a sample already
            // moved for its window. Treat it as a replay: live quota ignores
            // older readings too, though the log could otherwise retain one.
            if row.observed_at <= moved_through {
                continue;
            }
        }
        let (is_stale, stale_since, stale_class) = match row.stale.as_ref() {
            Some(stale) => (1_i64, stale.since.as_deref(), stale.class.as_deref()),
            None => (0_i64, None, None),
        };
        inserted += insert.execute(params![
            row.account_key,
            row.window_key,
            row.observed_at,
            row.used_percent,
            row.raw_used_percent,
            row.resets_at,
            row.window_minutes,
            row.banked_credit_count,
            row.fetched_at,
            is_stale,
            stale_since,
            stale_class
        ])?;
    }
    Ok(inserted)
}

pub(super) fn hold_sink(conn: &Connection) -> &'static str {
    #[cfg(any(test, feature = "test-support"))]
    if conn
        .prepare("SELECT 1 FROM main.pending_account_hold LIMIT 0")
        .is_err()
    {
        return "account_hold";
    }
    let _ = conn;
    "pending_account_hold"
}

pub(super) fn hold_source(conn: &Connection) -> rusqlite::Result<String> {
    // Historical migration rehearsals select their old schema deliberately.
    // In the split layout, missing attachment is an error, not an empty table.
    Ok(if has_split_layout(conn)? {
        format!("({HOLD_UNION})")
    } else {
        "account_hold".into()
    })
}

pub(super) fn checkpoint_after_migrations(conn: &Connection) -> rusqlite::Result<()> {
    let serving_timeout = conn.pragma_query_value(None, "busy_timeout", |row| {
        crate::sql_integer::get_u64(row, 0)
    })?;
    conn.busy_timeout(WAL_TRUNCATE_WAIT_BOUND)?;
    let result = truncate_wal(conn, None);
    conn.busy_timeout(std::time::Duration::from_millis(serving_timeout))?;
    match result {
        Err(error) if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy) => {
            tracing::warn!(
                path = conn.path().unwrap_or("<unknown>"),
                "skipped WAL checkpoint after migrations because another connection held the WAL"
            );
            Ok(())
        }
        result => result,
    }
}

pub(super) fn truncate_wal(
    conn: &Connection,
    progress: Option<&StoreCloseProgress>,
) -> rusqlite::Result<()> {
    let result = conn.query_row("PRAGMA main.wal_checkpoint(TRUNCATE)", [], |row| {
        Ok(close_diagnostics::Checkpoint {
            busy: row.get(0)?,
            wal_frames: row.get(1)?,
            backfilled_frames: row.get(2)?,
        })
    })?;
    if let Some(progress) = progress {
        progress.checkpoint(result);
    }
    if result.busy != 0 {
        return Err(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
            Some("WAL truncate blocked by another connection".into()),
        ));
    }
    Ok(())
}

const HOLD_PRUNE_KEYS: &str = "SELECT decision_id,
      EXISTS(SELECT 1 FROM main.pending_account_hold p WHERE p.decision_id=keys.decision_id)
    FROM (
      SELECT decision_id,created_at FROM main.pending_account_hold INDEXED BY pending_account_hold_by_created WHERE created_at<?1
      UNION ALL
      SELECT h.decision_id,h.created_at FROM archive.account_hold h INDEXED BY account_hold_by_created
      WHERE h.created_at<?1 AND NOT EXISTS(SELECT 1 FROM main.pending_account_hold p WHERE p.decision_id=h.decision_id)
      ORDER BY created_at LIMIT ?2
    ) AS keys";
const QUOTA_PRUNE_KEYS: &str = "SELECT account_key,window_key,observed_at,
      EXISTS(SELECT 1 FROM main.pending_quota_reading_log p WHERE
        (p.account_key,p.window_key,p.observed_at)=(keys.account_key,keys.window_key,keys.observed_at))
    FROM (SELECT account_key,window_key,observed_at FROM visible_quota_readings
      WHERE observed_at<?1 ORDER BY observed_at LIMIT ?2) AS keys";

impl SqliteRouteStateStore {
    pub(super) fn prune_history(
        &self,
        kind: Kind,
        before: i64,
        limit: usize,
    ) -> RouteStateResult<Option<usize>> {
        self.prune_history_after_archive_delete(kind, before, limit, || Ok(()))
    }

    fn prune_history_after_archive_delete(
        &self,
        kind: Kind,
        before: i64,
        limit: usize,
        mut after_archive_delete: impl FnMut() -> RouteStateResult<()>,
    ) -> RouteStateResult<Option<usize>> {
        let Some(history) = &self.history else {
            return Ok(None);
        };
        let _guard = history.mover.lock().unwrap_or_else(|p| p.into_inner());
        let mut total = 0;
        let (candidates, delete) = match kind {
            Kind::Hold => (HOLD_PRUNE_KEYS,"DELETE FROM account_hold WHERE decision_id=?1"),
            Kind::Quota => (QUOTA_PRUNE_KEYS,"DELETE FROM quota_reading_log WHERE (account_key,window_key,observed_at)=(?1,?2,?3)"),
        };
        while total < limit {
            let size = (limit - total).min(BATCH);
            let keys: Vec<(Vec<Value>, bool)> = self.with_history_reader(|conn| {
                let mut statement = conn.prepare(candidates)?;
                let columns = statement.column_count() - 1;
                let rows = statement.query_map(params![before, size as i64], |row| {
                    Ok((
                        (0..columns)
                            .map(|index| row.get(index))
                            .collect::<rusqlite::Result<_>>()?,
                        row.get(columns)?,
                    ))
                })?;
                rows.collect()
            })?;
            if keys.is_empty() {
                break;
            }
            // Beside a damaged archive, only pending rows were found.
            if !history.archive.is_damaged() {
                history.write_file(|conn| {
                    let tx = write_transaction(conn)?;
                    {
                        let mut statement = tx.prepare(delete)?;
                        for (key, _) in &keys {
                            statement.execute(rusqlite::params_from_iter(key))?;
                        }
                    }
                    tx.commit()
                })?;
            }
            after_archive_delete()?;
            // The archive copy is deleted first. If we stop before the pending
            // copy is deleted too, the reading is still pending, so a replay of
            // it is recognised as already stored. That matters for a reading
            // newer than its window's moved-through mark in quota_reading_moved,
            // which is the only other way a replay is recognised. Retention
            // never advances that mark.
            let batch_size = keys.len();
            let pending: Vec<_> = keys
                .into_iter()
                .filter_map(|(key, pending)| pending.then_some(key))
                .collect();
            if !pending.is_empty() {
                let (holds, quota) = match kind {
                    Kind::Hold => (pending.as_slice(), &[][..]),
                    Kind::Quota => (&[][..], pending.as_slice()),
                };
                self.delete_pending(holds, quota, None)?;
            }
            total += batch_size;
            if batch_size < size {
                break;
            }
        }
        Ok(Some(total))
    }
}

#[cfg(any(test, feature = "test-support"))]
impl SqliteRouteStateStore {
    pub fn with_history_reader_for_test<T>(
        &self,
        f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> RouteStateResult<T> {
        self.with_history_reader(f)
    }

    pub fn history_tables_in_state_empty_for_test(&self) -> RouteStateResult<bool> {
        self.store
            .with_read(|conn| {
                for name in TABLES.lines() {
                    if conn.query_row(
                        "SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE type='table' AND name=?1)",
                        [name],
                        |row| row.get::<_, bool>(0),
                    )? {
                        return Ok(false);
                    }
                }
                Ok(true)
            })
            .map_err(err)
    }
}

#[cfg(test)]
mod tests;

#[cfg(any(test, feature = "test-support"))]
impl SqliteRouteStateStore {
    pub fn watch_history_reads_for_test(&self) -> RouteStateResult<Arc<AtomicU64>> {
        use rusqlite::hooks::{AuthContext, Authorization};
        let reads = Arc::new(AtomicU64::new(0));
        self.reader_authorizer.set(Some(Arc::clone(&reads)));
        let install = |conn: &mut Connection, writer: bool| {
            let watch = self.reader_authorizer.clone();
            conn.authorizer(Some(move |context: AuthContext<'_>| {
                let verdict = watch.authorize(context);
                if verdict != Authorization::Allow {
                    return verdict;
                }
                if writer {
                    crate::connection_store::writer_authorization(context)
                } else {
                    Authorization::Allow
                }
            }))
        };
        self.store
            .with_conn_mut(|conn| install(conn, true))
            .map_err(err)?;
        self.flush_history_test_pool()?;
        if let Some(reader) = self.history.as_ref().and_then(|h| h.reader.as_ref()) {
            install(&mut reader.lock().unwrap_or_else(|p| p.into_inner()), false).map_err(err)?;
        }
        Ok(reads)
    }

    fn flush_history_test_pool(&self) -> RouteStateResult<()> {
        // A changed watch must also check statements prepared before it was set.
        fn each(
            store: &connection_store::ConnectionStore,
            remaining: usize,
        ) -> RouteStateResult<()> {
            if remaining == 0 {
                return Ok(());
            }
            let mut nested = Ok(());
            store
                .with_read(|conn| {
                    conn.flush_prepared_statement_cache();
                    nested = each(store, remaining - 1);
                    Ok(())
                })
                .map_err(err)?;
            nested
        }
        if self
            .history
            .as_ref()
            .is_some_and(|history| history.reader.is_some())
        {
            each(
                &self.store,
                cortexkit_store::SqliteOpenOptions::default().read_pool_size,
            )?;
        }
        Ok(())
    }

    pub fn stop_watching_history_reads_for_test(&self) -> RouteStateResult<()> {
        self.reader_authorizer.set(None);
        let clear = |conn: &mut Connection| {
            conn.authorizer(
                None::<fn(rusqlite::hooks::AuthContext<'_>) -> rusqlite::hooks::Authorization>,
            )
        };
        self.store
            .with_conn_mut(|conn| {
                conn.authorizer(Some(crate::connection_store::writer_authorization))
            })
            .map_err(err)?;
        if let Some(reader) = self.history.as_ref().and_then(|h| h.reader.as_ref()) {
            clear(&mut reader.lock().unwrap_or_else(|p| p.into_inner())).map_err(err)?;
        }
        Ok(())
    }
}

impl SqliteRouteStateStore {
    /// Checkpoint the archive on its own connection, never on the state writer.
    pub fn checkpoint_history_wal(&self) -> RouteStateResult<()> {
        self.history.as_ref().map_or(Ok(()), History::checkpoint)
    }
}
