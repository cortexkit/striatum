use super::*;
use crate::{dev_descriptor, SqliteRouteStateStore};
use cortexkit_test_support::ScratchDir;
use rusqlite::Connection;

/// The fault that the error's type tells, which is also what remains of it once
/// the store library has turned it into text.
fn fault(error: impl std::error::Error + 'static) -> Option<StorageFault> {
    let typed = StorageFault::of(kind_of(&error));
    let library = StoreError::Backend(error.to_string());
    assert_eq!(StorageFault::of(kind_of(&library)), typed, "{error}");
    typed
}

/// The messages come from SQLite, so provoke each fault instead of trusting a
/// copy of its text.
#[test]
fn sqlites_own_errors_are_recognized() {
    let dir = ScratchDir::new("storage-fault");
    let path = dir.path().join("file.db");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE t(a)")
        .unwrap();
    let write = |conn: &Connection| {
        conn.execute("INSERT INTO t VALUES (randomblob(100000))", [])
            .unwrap_err()
    };

    let other = Connection::open(&path).unwrap();
    other.busy_timeout(std::time::Duration::ZERO).unwrap();
    conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert_eq!(fault(write(&other)), Some(StorageFault::Locked));
    conn.execute_batch("ROLLBACK").unwrap();

    let pages: i64 = other
        .query_row("PRAGMA page_count", [], |row| row.get(0))
        .unwrap();
    other
        .execute_batch(&format!("PRAGMA max_page_count={pages}"))
        .unwrap();
    assert_eq!(fault(write(&other)), Some(StorageFault::DiskFull));

    other.execute_batch("PRAGMA query_only=1").unwrap();
    assert_eq!(fault(write(&other)), Some(StorageFault::NoAccess));

    let missing = Connection::open_with_flags(
        dir.path().join("missing.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    );
    assert_eq!(fault(missing.unwrap_err()), Some(StorageFault::NoAccess));

    let garbage = dir.path().join("garbage.db");
    std::fs::write(&garbage, [0x5a; 8192]).unwrap();
    let read = Connection::open(&garbage)
        .unwrap()
        .query_row("SELECT * FROM t", [], |_| Ok(()));
    let damaged = fault(read.unwrap_err()).unwrap();
    assert_eq!(damaged, StorageFault::Damaged);
    assert!(!damaged.can_pass());
}

#[test]
fn startup_requires_typed_damage_even_when_a_message_matches() {
    for code in [
        rusqlite::ffi::SQLITE_CORRUPT,
        rusqlite::ffi::SQLITE_CORRUPT_INDEX,
        rusqlite::ffi::SQLITE_NOTADB,
    ] {
        let error = crate::err(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(code),
            None,
        ));
        assert!(
            StorageFault::sqlite_reported_damage(error.kind, error.cause.as_deref()),
            "{error}"
        );
    }
    let text_only = crate::err(StoreError::Backend("file is not a database".into()));
    assert_eq!(text_only.kind, StoreErrorKind::Damaged);
    assert!(!StorageFault::sqlite_reported_damage(
        text_only.kind,
        text_only.cause.as_deref()
    ));
}

#[test]
fn the_store_of_a_running_process_is_recognized() {
    let dir = ScratchDir::new("storage-fault-lease");
    let path = dir.path().join("store.db");
    let descriptor = dev_descriptor("storage-fault", path.to_str().unwrap());
    let _running = SqliteRouteStateStore::open(&descriptor).unwrap();
    let error = SqliteRouteStateStore::open(&descriptor).err().unwrap();
    assert_eq!(fault(error), Some(StorageFault::OtherProcess));
}

/// SQLite has its own message for a table definition that it can't read, so
/// only the error's code says that the file is damaged.
#[test]
fn a_broken_table_definition_is_noted_as_damage() {
    let dir = ScratchDir::new("storage-fault-schema");
    let path = dir.path().join("store.db");
    let store =
        SqliteRouteStateStore::open(&dev_descriptor("storage-fault", path.to_str().unwrap()))
            .unwrap();
    let other = Connection::open(&path).unwrap();
    other
        .execute_batch(
            "CREATE TABLE extra(a);
             PRAGMA writable_schema=1;
             UPDATE sqlite_schema SET sql='CREATE TABLE extra(' WHERE name='extra';",
        )
        .unwrap();
    let schema: i64 = other
        .query_row("PRAGMA schema_version", [], |row| row.get(0))
        .unwrap();
    other
        .execute_batch(&format!("PRAGMA schema_version={}", schema + 1))
        .unwrap();

    let error = store
        .with_writer_for_test(|conn| conn.execute("DELETE FROM account_pin", []))
        .unwrap_err();
    assert_eq!(StorageFault::in_text(&error.to_string()), None, "{error}");
    assert_eq!(store.failed_write(), Some(StorageFault::Damaged), "{error}");
}

#[test]
fn an_operating_system_error_is_recognized_by_its_number() {
    #[cfg(unix)]
    let numbers = [
        (28, StorageFault::DiskFull),
        (13, StorageFault::NoAccess),
        (5, StorageFault::Disk),
    ];
    #[cfg(windows)]
    let numbers = [
        (112, StorageFault::DiskFull),
        (5, StorageFault::NoAccess),
        (1117, StorageFault::Disk),
    ];
    for (number, expected) in numbers {
        let error = std::io::Error::from_raw_os_error(number);
        assert_eq!(StorageFault::of(kind_of(&error)), Some(expected), "{error}");
        let error = error.to_string();
        assert_eq!(
            StorageFault::in_library_text(&error),
            Some(expected),
            "{error}"
        );
        // Such a number in another message is about something else, such as a
        // connection.
        assert_eq!(StorageFault::in_text(&error), None, "{error}");
    }
}

#[test]
fn faults_in_routing_itself_are_not_storage_faults() {
    for error in [
        "no such table: account_hold",
        "UNIQUE constraint failed: account_pin.pin_id",
        "poisoned lock: another task failed inside",
        "store.db: the store was upgraded by a newer routing build",
        "database ownership mismatch: recorded owner (\"a\", \"b\")",
    ] {
        assert_eq!(StorageFault::in_library_text(error), None, "{error}");
    }
}

/// An error passes through several layers before anybody decides on it. Each of
/// them adds words or another type around it.
#[test]
fn an_error_keeps_its_kind_through_sql_and_added_words() {
    let diverged = RouteStateStoreError::new(StoreErrorKind::Diverged, "rows differ");
    let through_sql = crate::err(carried(diverged));
    assert_eq!(through_sql.kind, StoreErrorKind::Diverged);
    assert_eq!(through_sql.text, "rows differ");
    let worded = crate::err(through_sql).within("reload account state");
    assert_eq!(worded.kind, StoreErrorKind::Diverged);
    assert_eq!(
        worded.text,
        "reload account state: route-state store: rows differ"
    );

    let dir = ScratchDir::new("storage-fault-kept");
    let path = dir.path().join("store.db");
    let store =
        SqliteRouteStateStore::open(&dev_descriptor("storage-fault", path.to_str().unwrap()))
            .unwrap();
    let error = store
        .with_reader_for_test(|_| -> rusqlite::Result<()> {
            Err(carried(RouteStateStoreError::new(
                StoreErrorKind::RefusedInput,
                "quotes: database is locked",
            )))
        })
        .unwrap_err();
    assert_eq!(error.kind, StoreErrorKind::RefusedInput, "{error}");
}
