use super::super::set_aside::tests::{leave_unfinished_creation, readings, Folder};
use super::*;

/// How a restored database can have been made.
const FORMS: [(&str, u8); 2] = [("a copy of the file", 2), ("VACUUM INTO", 1)];

/// Put a database made in `form` at `file`, beside the journal of a creation
/// that was cut short before.
fn restore_over_unfinished_creation(file: &Path, form: &str) -> Vec<u8> {
    let backup = file.with_file_name("backup");
    match form {
        "a copy of the file" => {
            std::fs::copy(file, &backup).unwrap();
        }
        "VACUUM INTO" => {
            Connection::open(file)
                .unwrap()
                .execute("VACUUM INTO ?1", [backup.to_str().unwrap()])
                .unwrap();
        }
        _ => panic!("unknown form {form}"),
    }
    leave_unfinished_creation(file);
    std::fs::rename(&backup, file).unwrap();
    std::fs::read(beside(file, "-journal")).unwrap()
}

fn log_format(file: &Path) -> u8 {
    std::fs::read(file).unwrap()[LOG_FORMAT]
}

#[test]
fn a_restored_database_is_kept_and_the_journal_beside_it_moved_aside() {
    for (form, header) in FORMS {
        for archive in [false, true] {
            let case = format!("{form}, archive: {archive}");
            let folder = Folder::used("stray-journal-restored");
            let pair = folder.pair();
            let file = if archive {
                folder.archive()
            } else {
                folder.state()
            };
            let journal = restore_over_unfinished_creation(&file, form);
            assert_eq!(log_format(&file), header, "{case}");

            drop(folder.open());
            assert_eq!(folder.pair(), pair, "{case}");
            assert_eq!(readings(&folder.archive()), 1, "{case}");
            assert!(!beside(&file, "-journal").exists(), "{case}");
            assert_eq!(
                std::fs::read(beside(&file, MOVED)).unwrap(),
                journal,
                "{case}"
            );
            folder.assert_works(&case);
        }
    }
}

/// A new store whose process died soon after the switch to the log: its file
/// shows only that switch, and the log holds what was written since.
#[test]
fn a_store_with_its_newest_changes_only_in_the_log_is_no_unfinished_creation() {
    let running = Folder::new("stray-journal-log-source");
    let store = open_sqlite(&running.descriptor()).unwrap();
    store
        .with_conn(|conn| conn.execute_batch("CREATE TABLE committed (value)"))
        .unwrap();
    let folder = Folder::new("stray-journal-log");
    leave_unfinished_creation(&folder.state());
    for suffix in ["", "-wal", "-shm"] {
        std::fs::copy(
            beside(&running.state(), suffix),
            beside(&folder.state(), suffix),
        )
        .unwrap();
    }
    assert!(!has_more_than_the_owner(&folder.state()).unwrap());

    move_aside(&folder.state(), || Ok(())).unwrap();
    let kept: bool = Connection::open(folder.state())
        .unwrap()
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='committed')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(kept);
}

/// The process can die before, while and after SQLite writes the two pages of
/// the first transaction, as long as the journal is still there.
#[test]
fn an_unfinished_creation_is_undone_wherever_it_stopped() {
    const PAGE: u64 = 4096;
    for archive in [false, true] {
        for length in [None, Some(0), Some(PAGE / 2), Some(PAGE), Some(2 * PAGE)] {
            let case = format!("{length:?} bytes, archive: {archive}");
            let folder = Folder::new("stray-journal-unfinished");
            let file = if archive {
                drop(folder.open());
                std::fs::remove_file(folder.archive()).unwrap();
                folder.archive()
            } else {
                folder.state()
            };
            leave_unfinished_creation(&file);
            // The first transaction as the store library makes it.
            let claimed = file.with_file_name("claimed");
            Connection::open(&claimed)
                .unwrap()
                .execute_batch(
                    "BEGIN IMMEDIATE;
                     CREATE TABLE cortexkit_owner (
                         id INTEGER PRIMARY KEY CHECK (id = 1),
                         module_id TEXT NOT NULL,
                         storage_namespace TEXT NOT NULL);
                     INSERT INTO cortexkit_owner VALUES (1, 'cut-short', 'cut-short');
                     COMMIT;",
                )
                .unwrap();
            assert_eq!(std::fs::metadata(&claimed).unwrap().len(), 2 * PAGE);
            std::fs::rename(&claimed, &file).unwrap();
            match length {
                Some(length) => std::fs::File::options()
                    .write(true)
                    .open(&file)
                    .unwrap()
                    .set_len(length)
                    .unwrap(),
                None => std::fs::remove_file(&file).unwrap(),
            }

            assert!(!is_beside(&file).unwrap(), "{case}");
            // With the claim of another module left in the file, the start would
            // be refused, or the archive set aside.
            drop(folder.open());
            assert!(!beside(&file, "-journal").exists(), "{case}");
            assert!(!beside(&file, MOVED).exists(), "{case}");
            assert!(folder.copies().is_empty(), "{case}");
            folder.assert_works(&case);
        }
    }
}

#[test]
fn a_later_unfinished_transaction_is_undone_as_before() {
    for archive in [false, true] {
        let folder = Folder::used("stray-journal-later");
        let pair = folder.pair();
        let file = if archive {
            folder.archive()
        } else {
            folder.state()
        };
        let source = file.with_file_name("rollback-mode");
        Connection::open(&file)
            .unwrap()
            .execute("VACUUM INTO ?1", [source.to_str().unwrap()])
            .unwrap();
        // A small cache makes SQLite write to the file before the commit.
        let conn = Connection::open(&source).unwrap();
        conn.execute_batch(
            "PRAGMA cache_size=1; BEGIN IMMEDIATE;
             CREATE TABLE unfinished (id INTEGER PRIMARY KEY, text);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<2000)
             INSERT INTO unfinished SELECT i, printf('%.200c','x') FROM n;",
        )
        .unwrap();
        for suffix in ["", "-journal"] {
            std::fs::copy(beside(&source, suffix), beside(&file, suffix)).unwrap();
        }
        let journal = std::fs::read(beside(&file, "-journal")).unwrap();
        assert!(journal.starts_with(&MAGIC));
        assert_ne!(journal[PAGES_BEFORE], [0; 4]);
        assert!(!is_beside(&file).unwrap());

        drop(folder.open());
        assert_eq!(folder.pair(), pair, "archive: {archive}");
        assert_eq!(readings(&folder.archive()), 1, "archive: {archive}");
        assert!(!beside(&file, "-journal").exists());
        assert!(!beside(&file, MOVED).exists());
        let left: bool = Connection::open(&file)
            .unwrap()
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='unfinished')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(!left, "archive: {archive}");
    }
}

#[test]
fn nothing_is_moved_while_another_process_has_the_lease() {
    let folder = Folder::used("stray-journal-leased");
    let pair = folder.pair();
    let journal = restore_over_unfinished_creation(&folder.state(), "a copy of the file");
    let before = std::fs::read(folder.state()).unwrap();
    let lease = cortexkit_store::acquire_store_lease(&folder.descriptor()).unwrap();
    let refusal = SqliteRouteStateStore::open(&folder.descriptor())
        .err()
        .expect("the store must be refused");
    assert_eq!(refusal.kind, StoreErrorKind::OtherProcess, "{refusal}");
    assert_eq!(std::fs::read(folder.state()).unwrap(), before);
    assert_eq!(
        std::fs::read(beside(&folder.state(), "-journal")).unwrap(),
        journal
    );
    drop(lease);
    drop(folder.open());
    assert_eq!(folder.pair(), pair);
}
