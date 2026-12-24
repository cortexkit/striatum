use super::*;
use crate::{dev_descriptor, SqliteRouteStateStore};
use cortexkit_test_support::ScratchDir;
use rusqlite::Connection;

fn fault(error: impl std::fmt::Display) -> Option<StorageFault> {
    StorageFault::in_text(&format!("route-state store: storage backend: {error}"))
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
        let error = std::io::Error::from_raw_os_error(number).to_string();
        assert_eq!(StorageFault::at_open(&error), Some(expected), "{error}");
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
        assert_eq!(StorageFault::at_open(error), None, "{error}");
    }
}
