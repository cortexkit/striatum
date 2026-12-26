use super::*;
use cortexkit_test_support::ScratchDir;
use striatum_core::RouteStateStore;

const NOW: i64 = 1_800_000_000_000;
const ACCOUNT: &str = "provider/account";

pub(in crate::history) struct Folder {
    pub(in crate::history) dir: ScratchDir,
}

impl Folder {
    /// A folder without a store.
    pub(in crate::history) fn new(name: &str) -> Self {
        Self {
            dir: ScratchDir::new(name),
        }
    }

    /// A store whose archive holds one reading, at move generation 1.
    pub(in crate::history) fn used(name: &str) -> Self {
        let folder = Self::new(name);
        folder.move_reading(&folder.open(), 3);
        folder
    }

    pub(in crate::history) fn state(&self) -> PathBuf {
        self.dir.path().join("store.db")
    }

    pub(in crate::history) fn archive(&self) -> PathBuf {
        self.dir.path().join("history.db")
    }

    pub(in crate::history) fn descriptor(&self) -> StorageDescriptor {
        dev_descriptor("set-aside-test", self.state().to_str().unwrap())
    }

    pub(in crate::history) fn open(&self) -> SqliteRouteStateStore {
        SqliteRouteStateStore::open(&self.descriptor()).unwrap()
    }

    pub(in crate::history) fn refusal(&self) -> String {
        SqliteRouteStateStore::open(&self.descriptor())
            .err()
            .expect("the store must be refused")
            .to_string()
    }

    fn move_reading(&self, store: &SqliteRouteStateStore, minutes_too_old: i64) {
        let reading = QuotaReadingLogRow {
            account_key: ACCOUNT.into(),
            window_key: "window".into(),
            observed_at: NOW - QUOTA_PENDING_MS - minutes_too_old * 60_000,
            used_percent: 15.0,
            raw_used_percent: None,
            resets_at: None,
            window_minutes: Some(60),
            banked_credit_count: None,
            fetched_at: None,
            stale: None,
        };
        assert_eq!(store.append_quota_readings(&[reading]).unwrap(), 1);
        assert_eq!(store.move_history_batch(NOW).unwrap(), 1);
    }

    /// Every file that belongs to a set-aside copy, by name.
    pub(in crate::history) fn copies(&self) -> Vec<String> {
        let mut names: Vec<_> = std::fs::read_dir(self.dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name.contains(SET_ASIDE))
            .collect();
        names.sort();
        names
    }

    pub(in crate::history) fn pair(&self) -> (Binding, Binding) {
        let read = |path: &Path, table: &str| {
            Connection::open(path)
                .unwrap()
                .query_row(
                    &format!("SELECT split_identity, move_generation FROM {table}"),
                    [],
                    |row| {
                        Ok(Binding {
                            id: row.get(0)?,
                            generation: row.get(1)?,
                        })
                    },
                )
                .unwrap()
        };
        (
            read(&self.state(), "history_layout"),
            read(&self.archive(), "history_binding"),
        )
    }

    /// The store and its archive belong together, new history can be moved, and
    /// a restart finds nothing left to repair.
    pub(in crate::history) fn assert_works(&self, case: &str) {
        let store = self.open();
        self.move_reading(&store, 1);
        drop(store);
        let (state, archive) = self.pair();
        assert_eq!(state, archive, "{case}");
        let copies = self.copies();
        drop(self.open());
        assert_eq!(self.copies(), copies, "{case}: a restart moved files again");
        assert!(!beside(&self.archive(), CHECK_MARK).exists(), "{case}");
    }
}

/// Leave `file` as a process does that dies while SQLite is creating it.
pub(in crate::history) fn leave_unfinished_creation(file: &Path) {
    // SQLite hasn't switched to a write-ahead log yet. A small cache makes it
    // write pages, and so the journal, before the commit.
    let source = file.with_file_name("unfinished");
    let conn = Connection::open(&source).unwrap();
    conn.execute_batch(
        "PRAGMA cache_size=1; BEGIN IMMEDIATE;
         CREATE TABLE cortexkit_owner (id INTEGER PRIMARY KEY, module_id TEXT);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<2000)
         INSERT INTO cortexkit_owner SELECT i, printf('%.200c','x') FROM n;",
    )
    .unwrap();
    for suffix in ["", "-journal"] {
        let copied = std::fs::copy(beside(&source, suffix), beside(file, suffix)).unwrap();
        assert!(copied > 0, "the unfinished file has nothing to undo");
    }
}

pub(in crate::history) fn readings(path: &Path) -> i64 {
    Connection::open(path)
        .unwrap()
        .query_row("SELECT count(*) FROM quota_reading_log", [], |row| {
            row.get(0)
        })
        .unwrap()
}

/// Overwrite everything on page 1 behind the file header, which is the root of
/// the schema.
fn damage_schema(path: &Path) {
    let mut bytes = std::fs::read(path).unwrap();
    bytes[100..4096].fill(0xff);
    std::fs::write(path, bytes).unwrap();
}

/// SQLite reports a disk that fails to read for a moment as a damaged file.
#[test]
fn a_history_file_is_read_twice_before_it_counts_as_damaged() {
    let folder = Folder::used("set-aside-second-look");
    let state = folder.state();
    let owner = History::descriptor(state.to_str().unwrap(), false, "set-aside-test")
        .0
        .module_id;
    let binding = inspect_state(state.to_str().unwrap()).unwrap();
    for (failures, sound) in [(1, true), (2, false)] {
        let looks = std::cell::Cell::new(0);
        let found = look_at(&folder.archive(), &owner, binding.as_ref(), false, |file| {
            looks.set(looks.get() + 1);
            if looks.get() > failures {
                return open_to_judge(file);
            }
            Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CORRUPT),
                None,
            ))
        })
        .unwrap();
        assert_eq!(looks.get(), 2);
        assert_eq!(matches!(found, Found::Paired), sound, "{found:?}");
        assert_eq!(
            matches!(found, Found::Unusable(Problem::Damaged(_))),
            !sound,
            "{found:?}"
        );
    }
}

#[test]
fn an_unusable_archive_is_set_aside_unchanged_and_routing_starts() {
    type Spoil = fn(&Folder);
    let cases: [(&str, Spoil); 7] = [
        ("it is not a database", |folder| {
            std::fs::write(folder.archive(), vec![0x5a; 8192]).unwrap();
        }),
        ("it is damaged", |folder| damage_schema(&folder.archive())),
        ("it belongs to another routing store", |folder| {
            let other = Folder::used("set-aside-other-store");
            std::fs::copy(other.archive(), folder.archive()).unwrap();
        }),
        ("it is an older copy than the store", |folder| {
            let older = folder.dir.path().join("older");
            std::fs::copy(folder.archive(), &older).unwrap();
            folder.move_reading(&folder.open(), 2);
            std::fs::rename(older, folder.archive()).unwrap();
        }),
        ("it is not laid out as a routing history file", |folder| {
            Connection::open(folder.archive())
                .unwrap()
                .execute_batch("DROP TABLE history_binding")
                .unwrap();
        }),
        ("it is not laid out as a routing history file", |folder| {
            Connection::open(folder.archive())
                .unwrap()
                .execute_batch("DROP TABLE quota_reading_log")
                .unwrap();
        }),
        ("it belongs to another routing store", |folder| {
            // The archive of a store that is gone.
            std::fs::remove_file(folder.state()).unwrap();
        }),
    ];
    for (reason, spoil) in cases {
        let folder = Folder::used("set-aside-unusable");
        spoil(&folder);
        let before = std::fs::read(folder.archive()).unwrap();
        let state_generation = folder.state().exists().then(|| {
            Connection::open(folder.state())
                .unwrap()
                .query_row("SELECT move_generation FROM history_layout", [], |row| {
                    row.get::<_, i64>(0)
                })
                .unwrap()
        });

        let found = look_at(
            &folder.archive(),
            &History::descriptor(folder.state().to_str().unwrap(), false, "set-aside-test")
                .0
                .module_id,
            inspect_state(folder.state().to_str().unwrap())
                .unwrap()
                .as_ref(),
            false,
            open_to_judge,
        )
        .unwrap();
        let Found::Unusable(problem) = found else {
            panic!("{reason}: {found:?}");
        };
        assert!(problem.to_string().starts_with(reason), "{problem}");

        drop(folder.open());
        let copies = folder.copies();
        assert_eq!(copies.len(), 1, "{reason}: {copies:?}");
        assert_eq!(
            std::fs::read(folder.dir.path().join(&copies[0])).unwrap(),
            before,
            "{reason}"
        );
        assert_eq!(readings(&folder.archive()), 0, "{reason}");
        let (state, archive) = folder.pair();
        assert_eq!(state, archive, "{reason}");
        assert_eq!(state.generation, state_generation.unwrap_or(0), "{reason}");
        folder.assert_works(reason);
    }
}

#[test]
fn a_missing_archive_index_is_recreated_without_losing_history() {
    let folder = Folder::used("set-aside-missing-index");
    let initial_pair = folder.pair();
    Connection::open(folder.archive())
        .unwrap()
        .execute_batch("DROP INDEX account_hold_by_created")
        .unwrap();

    for (minutes_too_old, retained) in [(2, 1), (1, 2)] {
        let store = folder.open();
        assert!(folder.copies().is_empty());
        assert_eq!(readings(&folder.archive()), retained);
        // Even when there are no holds to prune, this needs the named index.
        assert_eq!(store.prune_history(Kind::Hold, NOW, 1).unwrap(), Some(0));
        folder.move_reading(&store, minutes_too_old);
    }
    let (state, archive) = folder.pair();
    assert_eq!(state, archive);
    assert_eq!(archive.id, initial_pair.1.id);
    assert_eq!(readings(&folder.archive()), 3);
}

/// The first look at the archive finds only the index missing. Creating it
/// reads the damaged table.
#[test]
fn damage_that_only_an_index_repair_meets_sets_the_archive_aside() {
    let folder = Folder::used("set-aside-damaged-index-repair");
    let conn = Connection::open(folder.archive()).unwrap();
    conn.execute_batch("DROP INDEX account_hold_by_created")
        .unwrap();
    let number = |sql: &str| conn.query_row(sql, [], |row| row.get::<_, i64>(0)).unwrap() as usize;
    let page_size = number("PRAGMA page_size");
    let page = number("SELECT rootpage FROM sqlite_schema WHERE name='account_hold'");
    drop(conn);
    let mut bytes = std::fs::read(folder.archive()).unwrap();
    bytes[(page - 1) * page_size..page * page_size].fill(0xff);
    std::fs::write(folder.archive(), bytes).unwrap();

    drop(folder.open());
    assert!(!folder.copies().is_empty());
    assert_eq!(readings(&folder.archive()), 0);
    folder.assert_works("damage found by an index repair");
}

/// An object that has the index's name stands in for a fault outside the file,
/// such as a full disk: the index can't be created, but nothing is damaged.
#[test]
fn a_sound_archive_is_used_without_the_index_that_cannot_be_created() {
    let folder = Folder::used("set-aside-index-not-created");
    let change = |sql: &str| {
        Connection::open(folder.archive())
            .unwrap()
            .execute_batch(sql)
            .unwrap();
    };
    change(
        "DROP INDEX account_hold_by_created;
         CREATE VIEW account_hold_by_created AS SELECT 1;",
    );
    let store = folder.open();
    folder.move_reading(&store, 2);
    drop(store);
    assert!(folder.copies().is_empty());
    assert_eq!(readings(&folder.archive()), 2);

    change("DROP VIEW account_hold_by_created");
    let store = folder.open();
    // This needs the named index.
    assert_eq!(store.prune_history(Kind::Hold, NOW, 1).unwrap(), Some(0));
    assert!(folder.copies().is_empty());
}

#[test]
fn a_missing_archive_is_started_again_at_the_stores_generation() {
    let folder = Folder::used("set-aside-missing");
    std::fs::remove_file(folder.archive()).unwrap();
    drop(folder.open());
    let (state, archive) = folder.pair();
    assert_eq!((state.generation, archive.generation), (1, 1));
    assert_eq!(state, archive);
    assert!(folder.copies().is_empty());
    folder.assert_works("missing");
}

#[test]
fn side_files_go_with_the_archive_they_belong_to() {
    let folder = Folder::used("set-aside-side-files");
    let other = Folder {
        dir: ScratchDir::new("set-aside-live-log"),
    };
    let running = other.open();
    other.move_reading(&running, 1);
    for suffix in ["", "-wal", "-shm"] {
        std::fs::copy(
            beside(&other.archive(), suffix),
            beside(&folder.archive(), suffix),
        )
        .unwrap();
    }
    drop(folder.open());
    let copies = folder.copies();
    assert_eq!(copies.len(), 3, "{copies:?}");
    // The reading was only in the log, so the copy is complete only with it.
    assert_eq!(readings(&folder.dir.path().join(&copies[0])), 1);
    assert_eq!(readings(&folder.archive()), 0);
}

#[test]
fn only_the_newest_copy_is_kept_even_after_the_clock_was_set_back() {
    let folder = Folder::used("set-aside-twice");
    let later_than_now = 9_000_000_000_000_u64;
    let older = copy_name(&folder.archive(), later_than_now);
    for suffix in ["", "-wal", "-shm"] {
        std::fs::write(beside(&older, suffix), b"older").unwrap();
    }
    let unrelated = beside(&folder.archive(), ".set-aside-by-hand");
    std::fs::write(&unrelated, b"kept").unwrap();
    std::fs::write(folder.archive(), b"newer, and not a database at all").unwrap();
    drop(folder.open());
    let newest = copy_name(&folder.archive(), later_than_now + 1);
    assert_eq!(
        std::fs::read(newest).unwrap(),
        b"newer, and not a database at all"
    );
    assert_eq!(folder.copies().len(), 2, "{:?}", folder.copies());
    assert!(unrelated.exists());
}

/// The files a process leaves behind when it dies between two steps. Each case
/// starts with an archive that belongs to another store and holds one reading.
#[test]
fn a_start_continues_after_every_point_where_the_one_before_it_died() {
    const STAMP: u64 = 1_700_000_000_000;
    type Leave = fn(&Folder);
    fn moved(folder: &Folder) {
        finish_copy(&folder.archive(), &copy_name(&folder.archive(), STAMP)).unwrap();
    }
    fn create(folder: &Folder) -> History {
        History::open(folder.state().to_str().unwrap(), false, "set-aside-test").unwrap()
    }
    let cases: [(&str, Leave); 6] = [
        ("before the side files moved", |_| {}),
        ("after the copy was complete", moved),
        ("after the new file appeared", |folder| {
            moved(folder);
            std::fs::write(folder.archive(), b"").unwrap();
        }),
        ("while the new file was claimed", |folder| {
            moved(folder);
            leave_unfinished_creation(&folder.archive());
        }),
        ("before the new file was bound", |folder| {
            moved(folder);
            drop(create(folder));
        }),
        ("after the new file was bound", |folder| {
            moved(folder);
            let state = inspect_state(folder.state().to_str().unwrap()).unwrap();
            create(folder)
                .bind(&folder.archive(), state.as_ref())
                .unwrap();
        }),
    ];
    for (point, leave) in cases {
        let folder = Folder::used("set-aside-crash");
        let other = Folder {
            dir: ScratchDir::new("set-aside-crash-other"),
        };
        let running = other.open();
        other.move_reading(&running, 1);
        std::fs::remove_file(folder.archive()).unwrap();
        for (suffix, name) in [
            ("", beside(&copy_name(&folder.archive(), STAMP), UNFINISHED)),
            ("-wal", beside(&folder.archive(), "-wal")),
            ("-shm", beside(&folder.archive(), "-shm")),
        ] {
            std::fs::copy(beside(&other.archive(), suffix), name).unwrap();
        }
        leave(&folder);

        drop(folder.open());
        let copy = copy_name(&folder.archive(), STAMP);
        assert!(copy.exists(), "{point}: {:?}", folder.copies());
        assert_eq!(folder.copies().len(), 3, "{point}: {:?}", folder.copies());
        assert_eq!(
            readings(&copy),
            1,
            "{point}: the copy lost what was in its log"
        );
        assert_eq!(readings(&folder.archive()), 0, "{point}");
        folder.assert_works(point);
    }
}

#[test]
fn a_store_whose_creation_was_cut_short_opens_at_the_next_start() {
    let folder = Folder {
        dir: ScratchDir::new("first-start-cut-short"),
    };
    leave_unfinished_creation(&folder.state());
    drop(folder.open());
    assert!(!beside(&folder.state(), "-journal").exists());
    folder.assert_works("after a creation that was cut short");
}

#[test]
fn a_failure_that_can_pass_refuses_names_the_file_and_changes_nothing() {
    let refused = |folder: &Folder, expected: &str| {
        let error = folder.refusal();
        assert!(
            error.contains(folder.archive().to_str().unwrap()) && error.contains(expected),
            "{expected}: {error}"
        );
        assert!(folder.copies().is_empty(), "{expected}");
    };

    let locked = Folder::used("set-aside-locked");
    let holder = Connection::open(locked.archive()).unwrap();
    holder
        .execute_batch(
            "PRAGMA locking_mode=EXCLUSIVE; BEGIN IMMEDIATE; SELECT * FROM history_binding;",
        )
        .unwrap();
    refused(&locked, "locked");
    drop(holder);
    drop(locked.open());
    assert_eq!(readings(&locked.archive()), 1);

    let leased = Folder::used("set-aside-leased");
    let lease = cortexkit_store::acquire_store_lease(
        &History::descriptor(leased.state().to_str().unwrap(), false, "set-aside-test").0,
    )
    .unwrap();
    std::fs::write(leased.archive(), b"in use, whatever it looks like").unwrap();
    refused(&leased, "lease");
    drop(lease);

    let folder = Folder::used("set-aside-not-a-file");
    std::fs::remove_file(folder.archive()).unwrap();
    std::fs::create_dir(folder.archive()).unwrap();
    refused(&folder, "not a regular file");

    #[cfg(unix)]
    {
        let unmounted = Folder::used("set-aside-dangling-link");
        std::fs::remove_file(unmounted.archive()).unwrap();
        std::os::unix::fs::symlink(
            unmounted.dir.path().join("not-mounted/history.db"),
            unmounted.archive(),
        )
        .unwrap();
        refused(&unmounted, "the file this link points to is not there");
    }

    let newer = Folder::used("set-aside-newer-build");
    Connection::open(newer.archive())
        .unwrap()
        .execute(
            "INSERT INTO cortexkit_schema_version VALUES ('route_history', 99, 0)",
            [],
        )
        .unwrap();
    refused(&newer, "store_ahead");
}

#[test]
fn only_damage_and_a_wrong_layout_count_against_the_file() {
    use rusqlite::ffi;
    let failure = |code| rusqlite::Error::SqliteFailure(ffi::Error::new(code), None);
    for code in [ffi::SQLITE_CORRUPT, ffi::SQLITE_CORRUPT_INDEX] {
        assert!(matches!(problem_in(failure(code)), Ok(Problem::Damaged(_))));
    }
    assert_eq!(
        problem_in(failure(ffi::SQLITE_NOTADB)).unwrap(),
        Problem::NotADatabase
    );
    assert_eq!(
        problem_in(failure(ffi::SQLITE_ERROR)).unwrap(),
        Problem::Incomplete
    );
    for code in [
        ffi::SQLITE_BUSY,
        ffi::SQLITE_LOCKED,
        ffi::SQLITE_PERM,
        ffi::SQLITE_AUTH,
        ffi::SQLITE_READONLY,
        ffi::SQLITE_CANTOPEN,
        ffi::SQLITE_FULL,
        ffi::SQLITE_NOMEM,
        ffi::SQLITE_PROTOCOL,
        ffi::SQLITE_IOERR,
        ffi::SQLITE_IOERR_READ,
        ffi::SQLITE_IOERR_SHORT_READ,
        ffi::SQLITE_IOERR_CORRUPTFS,
    ] {
        assert!(
            problem_in(failure(code)).is_err(),
            "{code} would set a good file aside"
        );
    }
}

#[test]
fn damage_in_the_store_itself_still_refuses_and_names_the_file() {
    let folder = Folder::used("set-aside-damaged-store");
    let archive = std::fs::read(folder.archive()).unwrap();
    damage_schema(&folder.state());
    let error = folder.refusal();
    assert!(error.contains(folder.state().to_str().unwrap()), "{error}");
    assert_eq!(std::fs::read(folder.archive()).unwrap(), archive);
    assert!(folder.copies().is_empty());
}
