use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, Seek, SeekFrom, Write};
use std::process::{Child, Stdio};

use cortexkit_doctor::FixClass;
use cortexkit_test_support::ScratchDir;
use rusqlite::Connection;
use sha2::{Digest, Sha256};
use striatum_store::{dev_descriptor, SqliteRouteStateStore};

use super::*;

struct Homes {
    scratch: ScratchDir,
    data: PathBuf,
    config: PathBuf,
}

impl Homes {
    fn new() -> Self {
        let scratch = ScratchDir::new("striatum-doctor");
        let data = scratch.join("data # home");
        let config = scratch.join("config home");
        fs::create_dir_all(config.join("cortexkit")).unwrap();
        fs::create_dir_all(data.join("cortexkit/striatum")).unwrap();
        Self {
            scratch,
            data,
            config,
        }
    }

    fn with_migrated_store() -> Self {
        let homes = Self::new();
        drop(open_store(&homes).unwrap());
        homes
    }

    /// The files of a process that was killed after `change` committed to them.
    fn left_by_a_killed_process(change: impl FnOnce(&Self)) -> Self {
        let running = Self::with_migrated_store();
        let left = Self::new();
        let store = open_store(&running).unwrap();
        change(&running);
        for name in ["store.db", "history.db"] {
            for suffix in ["", "-wal", "-shm"] {
                let name = format!("{name}{suffix}");
                fs::copy(running.database(&name), left.database(&name)).unwrap();
            }
        }
        // Windows refuses to read a lease file while its lease is held.
        drop(store);
        let leases = running.leases();
        assert!(!leases.is_empty());
        for lease in leases {
            fs::copy(&lease, left.database(lease.file_name().unwrap())).unwrap();
        }
        left
    }

    fn leases(&self) -> Vec<PathBuf> {
        fs::read_dir(self.database(""))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|name| name == "lease"))
            .collect()
    }

    fn settings(&self) -> PathBuf {
        self.config.join("cortexkit/striatum.jsonc")
    }

    fn database(&self, name: impl AsRef<Path>) -> PathBuf {
        self.data.join("cortexkit/striatum").join(name)
    }

    fn check(&self, mode: Mode) -> Vec<Finding> {
        let before = snapshot(&self.scratch);
        let findings = check(&self.data, &self.config, mode);
        assert_eq!(
            snapshot(&self.scratch),
            before,
            "doctor changed files in its scratch homes"
        );
        let findings = findings.unwrap();
        for finding in &findings {
            assert_eq!(finding.fix().class(), FixClass::None);
            assert!(!finding.fix().needs_stop());
        }
        findings
    }
}

// Directory entries are recorded as well, so creation of even an empty file
// or directory breaks the before-and-after comparison. A file has its size and
// a hash of its content.
type Snapshot = BTreeMap<PathBuf, Option<(u64, Option<[u8; 32]>)>>;

fn snapshot(root: &Path) -> Snapshot {
    fn walk(root: &Path, path: &Path, entries: &mut Snapshot) {
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let kind = entry.file_type().unwrap();
            let state = if kind.is_dir() {
                walk(root, &path, entries);
                None
            } else {
                assert!(kind.is_file(), "unexpected entry in fixture: {path:?}");
                let hash = match fs::read(&path) {
                    Ok(content) => Some(Sha256::digest(content).into()),
                    // ERROR_LOCK_VIOLATION: Windows refuses to read what a
                    // running process has locked, such as its lease file.
                    Err(error) if cfg!(windows) && error.raw_os_error() == Some(33) => None,
                    Err(error) => panic!("{}: {error}", path.display()),
                };
                Some((fs::metadata(&path).unwrap().len(), hash))
            };
            entries.insert(path.strip_prefix(root).unwrap().to_path_buf(), state);
        }
    }
    let mut entries = BTreeMap::new();
    walk(root, root, &mut entries);
    entries
}

fn single<'a>(findings: &'a [Finding], id: &str, severity: Severity) -> &'a Finding {
    let [finding] = findings else {
        panic!("expected one finding, got {findings:?}")
    };
    assert_eq!(finding.id().as_str(), id);
    assert_eq!(finding.severity(), severity);
    finding
}

const DAMAGED_DATABASE: &str = r#"{"code":"database_damaged","group":"disk","module":"cortexkit-store","values":{"module":{"id":"striatum"}}}"#;
const NEWER_DATABASE: &str = r#"{"code":"database_newer","group":"update","module":"cortexkit-store","values":{"module":{"id":"striatum"}}}"#;
const HISTORY_REPAIR: &str = r#"{"code":"history_repair_pending","group":"disk"}"#;

fn assert_causes(finding: &Finding, expected: &[&str]) {
    if crate::causes::coverage_tests::capturing() {
        let output = cortexkit_doctor::CheckOutput::new(vec![finding.clone()]).unwrap();
        crate::causes::coverage_tests::record_document(&serde_json::to_value(output).unwrap());
    }
    let bytes: Vec<_> = finding
        .causes()
        .iter()
        .map(|cause| {
            cause.check().unwrap();
            match cause.module.as_deref() {
                None => crate::causes::registered_list().allows(cause).unwrap(),
                Some("cortexkit-doctor") => cortexkit_doctor::causes::LIST
                    .to_list()
                    .allows(cause)
                    .unwrap(),
                Some("cortexkit-store") => cortexkit_causes::CauseList::parse(
                    SqliteRouteStateStore::shared_causes_json_for_test(),
                )
                .unwrap()
                .allows(cause)
                .unwrap(),
                owner => panic!("unexpected cause owner: {owner:?}"),
            }
            serde_json::to_string(cause).unwrap()
        })
        .collect();
    assert_eq!(bytes, expected, "{}", finding.id());
}

fn path_value(category: PathCategory, path: &Path) -> EvidenceValue {
    EvidenceValue::Path {
        category,
        path: path.to_str().unwrap().into(),
    }
}

fn simulate_future_migration(path: &Path, namespace: &str) -> u32 {
    let conn = Connection::open(path).unwrap();
    let supported: u32 = conn
        .query_row(
            "SELECT max(version) FROM cortexkit_schema_version WHERE namespace=?1",
            [namespace],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        conn.execute(
            "UPDATE cortexkit_schema_version SET version=?1 WHERE namespace=?2 AND version=?3",
            rusqlite::params![supported + 1, namespace, supported],
        )
        .unwrap(),
        1
    );
    // Advance the namespace in cortexkit_schema_version without stamping the
    // SQLite header, just as the migration runner does.
    let header: u32 = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .unwrap();
    assert_eq!(header, 0);
    supported
}

#[test]
fn settings_invalid_reports_only_path_and_validation_kind() {
    let homes = Homes::new();
    let file = homes.settings();
    fs::write(&file, r#"{"catalog":{"poll_ms":"private-setting-value"}}"#).unwrap();
    let findings = homes.check(Mode::Quick);
    let finding = single(&findings, "settings.invalid", Severity::Error);
    assert!(finding.summary().contains("`ck config status`"));
    assert_eq!(
        finding.evidence(),
        [
            Evidence::new("path", path_value(PathCategory::Config, &file)).unwrap(),
            Evidence::new("code", EvidenceValue::Code("invalid_routing_config".into())).unwrap(),
        ]
    );
    assert!(!serde_json::to_string(finding)
        .unwrap()
        .contains("private-setting-value"));
    assert_causes(
        finding,
        &[r#"{"code":"settings_check_failed","group":"settings"}"#],
    );
}

#[test]
fn a_settings_path_that_cannot_be_read_has_an_access_cause() {
    let homes = Homes::new();
    fs::create_dir(homes.settings()).unwrap();
    let findings = homes.check(Mode::Quick);
    let finding = single(&findings, "settings.invalid", Severity::Error);
    assert_eq!(finding.evidence()[1], code_evidence("read_failed"));
    assert_causes(
        finding,
        &[r#"{"code":"settings_unreadable","group":"disk"}"#],
    );
}

#[test]
fn reports_newer_schema_for_each_migration_namespace() {
    let homes = Homes::with_migrated_store();
    let store = homes.database("store.db");
    let history = homes.database("history.db");
    let state_version = simulate_future_migration(&store, "route_state");
    let history_version = simulate_future_migration(&history, "route_history");
    for mode in [Mode::Quick, Mode::Full] {
        let findings = homes.check(mode);
        assert_eq!(findings.len(), 2);
        for (finding, (id, path, version)) in findings.iter().zip([
            ("store.newer_than_build", &store, state_version),
            ("history.newer_than_build", &history, history_version),
        ]) {
            assert_eq!(finding.id().as_str(), id);
            assert_eq!(finding.severity(), Severity::Error);
            assert_eq!(
                finding.evidence(),
                [
                    Evidence::new("path", path_value(PathCategory::Data, path)).unwrap(),
                    Evidence::new(
                        "store_version",
                        EvidenceValue::Count(u64::from(version + 1))
                    )
                    .unwrap(),
                    Evidence::new("build_version", EvidenceValue::Count(u64::from(version)))
                        .unwrap(),
                ]
            );
            assert_causes(finding, &[NEWER_DATABASE]);
        }
    }
}

/// The path evidence of a finding about files that weren't read.
fn unread(homes: &Homes, names: &[&str]) -> Vec<Evidence> {
    names
        .iter()
        .map(|name| {
            let path = homes.database(format!("{name}.db"));
            Evidence::new(
                format!("{name}_path"),
                path_value(PathCategory::Data, &path),
            )
            .unwrap()
        })
        .collect()
}

/// What `sql` reads from the database file without its write-ahead log.
fn without_log(database: &Path, sql: &str) -> i64 {
    let scratch = ScratchDir::new("striatum-doctor-without-log");
    let alone = scratch.join("alone.db");
    fs::copy(database, &alone).unwrap();
    Connection::open(&alone)
        .unwrap()
        .query_row(sql, [], |row| row.get(0))
        .unwrap()
}

#[test]
fn a_newer_schema_only_in_the_log_of_a_killed_process_is_found() {
    for (name, namespace) in [("store", "route_state"), ("history", "route_history")] {
        let file = format!("{name}.db");
        let mut supported = 0;
        let homes = Homes::left_by_a_killed_process(|running| {
            supported = simulate_future_migration(&running.database(&file), namespace);
        });
        assert_eq!(
            without_log(
                &homes.database(&file),
                &format!("SELECT max(version) FROM cortexkit_schema_version WHERE namespace='{namespace}'"),
            ),
            i64::from(supported),
            "the newer version must be in the log only"
        );
        for mode in [Mode::Quick, Mode::Full] {
            let findings = homes.check(mode);
            let id = format!("{name}.newer_than_build");
            let finding = single(&findings, &id, Severity::Error);
            assert_eq!(
                finding.evidence()[1].value(),
                &EvidenceValue::Count(u64::from(supported + 1))
            );
        }
    }
}

#[test]
fn a_pair_left_by_a_killed_process_is_judged_with_the_changes_in_both_logs() {
    fn advance(homes: &Homes, file: &str, table: &str) {
        let changed = Connection::open(homes.database(file))
            .unwrap()
            .execute(
                &format!("UPDATE {table} SET move_generation=move_generation+1"),
                [],
            )
            .unwrap();
        assert_eq!(changed, 1);
    }
    let generation = |homes: &Homes, file: &str, table: &str| {
        let sql = format!("SELECT move_generation FROM {table}");
        without_log(&homes.database(file), &sql)
    };

    // Without the store's log, both files would seem to fit.
    let homes = Homes::left_by_a_killed_process(|running| {
        advance(running, "store.db", "history_layout");
    });
    assert_eq!(generation(&homes, "store.db", "history_layout"), 0);
    for mode in [Mode::Quick, Mode::Full] {
        let findings = homes.check(mode);
        let finding = single(&findings, "history.unusable", Severity::Info);
        assert_eq!(finding.evidence()[1], code_evidence("older_than_store"));
    }

    // Without the history file's log, it would seem older than the store.
    let homes = Homes::left_by_a_killed_process(|running| {
        advance(running, "store.db", "history_layout");
        advance(running, "history.db", "history_binding");
    });
    assert_eq!(generation(&homes, "history.db", "history_binding"), 0);
    for mode in [Mode::Quick, Mode::Full] {
        let findings = homes.check(mode);
        assert!(findings.is_empty(), "{findings:?}");
    }
}

const HOLDER: &str = "STRIATUM_TEST_DOCTOR_HOLDER";
const HELD_FILE: &str = "STRIATUM_TEST_DOCTOR_HELD_FILE";

/// Not a test of its own: other tests start this binary again as the process
/// that has a database open. It ends when it is killed or its stdin closes.
#[test]
fn hold_a_database_open() {
    let Ok(holder) = std::env::var(HOLDER) else {
        return;
    };
    let file = PathBuf::from(std::env::var_os(HELD_FILE).unwrap());
    let wait = || {
        println!("\nready");
        std::io::stdout().flush().unwrap();
        std::io::stdin().read_line(&mut String::new()).unwrap();
    };
    match holder.as_str() {
        "routing" => {
            let descriptor = dev_descriptor(DEFAULT_MODULE_ID, file.to_str().unwrap());
            let _store = SqliteRouteStateStore::open(&descriptor).unwrap();
            simulate_future_migration(&file, "route_state");
            wait();
        }
        // A person with `sqlite3`, or a backup: takes no lease.
        "sqlite" => {
            let conn = Connection::open(&file).unwrap();
            conn.query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()))
                .unwrap();
            wait();
        }
        _ => panic!("unknown holder {holder}"),
    }
}

/// A process that has a database open. Dropping it kills only that process.
struct Holder {
    child: Child,
    _home: ScratchDir,
}

impl Holder {
    fn start(holder: &str, file: &Path) -> Self {
        let home = ScratchDir::new("striatum-doctor-holder");
        let program = crate::test_exe::current_test_exe().unwrap();
        let mut command = cortexkit_test_support::fenced_command(&program, home.path());
        #[cfg(windows)]
        command
            .env("TEMP", home.join("tmp"))
            .env("TMP", home.join("tmp"));
        let child = command
            .args(["--exact", "doctor::tests::hold_a_database_open"])
            .arg("--nocapture")
            .env(HOLDER, holder)
            .env(HELD_FILE, file)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut holder = Self { child, _home: home };
        let ready = BufReader::new(holder.child.stdout.as_mut().unwrap())
            .lines()
            .any(|line| line.unwrap() == "ready");
        assert!(ready, "the process ended before it had the database open");
        holder
    }
}

impl Drop for Holder {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn a_running_routing_has_both_databases_in_use_until_it_is_killed() {
    let homes = Homes::with_migrated_store();
    let routing = Holder::start("routing", &homes.database("store.db"));
    for mode in [Mode::Quick, Mode::Full] {
        let findings = homes.check(mode);
        let finding = single(&findings, "store.in_use", Severity::Info);
        assert_eq!(finding.evidence(), unread(&homes, &["store", "history"]));
        assert_eq!(
            finding.commands(),
            [
                "ck module stop striatum",
                "ck doctor --full",
                "ck module start striatum"
            ]
        );
        assert!(
            finding.summary().starts_with("AI Model Routing's store "),
            "{}",
            finding.summary()
        );
        assert_causes(
            finding,
            &[r#"{"code":"not_checked_in_use","group":"wait","module":"cortexkit-doctor"}"#],
        );
    }

    drop(routing);
    assert!(homes.database("store.db-wal").metadata().unwrap().len() > 0);
    for mode in [Mode::Quick, Mode::Full] {
        single(
            &homes.check(mode),
            "store.newer_than_build",
            Severity::Error,
        );
    }
}

#[test]
fn only_the_database_that_another_program_has_open_is_in_use() {
    let homes = Homes::with_migrated_store();
    simulate_future_migration(&homes.database("store.db"), "route_state");
    let sqlite = Holder::start("sqlite", &homes.database("history.db"));
    let findings = homes.check(Mode::Full);
    let [newer, in_use] = &findings[..] else {
        panic!("expected two findings, got {findings:?}")
    };
    assert_eq!(newer.id().as_str(), "store.newer_than_build");
    assert_eq!(in_use.id().as_str(), "store.in_use");
    assert_eq!(in_use.evidence(), unread(&homes, &["history"]));
    assert!(
        in_use
            .summary()
            .starts_with("AI Model Routing's history file "),
        "{}",
        in_use.summary()
    );
    drop(sqlite);
    single(
        &homes.check(Mode::Full),
        "store.newer_than_build",
        Severity::Error,
    );
}

/// Whoever wrote the log may keep the lease in a folder that routing doesn't
/// know, and still run.
#[test]
fn a_log_without_any_lease_file_may_be_in_use() {
    let homes = Homes::with_migrated_store();
    simulate_future_migration(&homes.database("store.db"), "route_state");
    for lease in homes.leases() {
        fs::remove_file(lease).unwrap();
    }
    let mut unread_files = Vec::new();
    for name in ["store", "history"] {
        fs::write(homes.database(format!("{name}.db-wal")), b"a log").unwrap();
        unread_files.push(name);
        for mode in [Mode::Quick, Mode::Full] {
            let findings = homes.check(mode);
            let finding = single(&findings, "store.in_use", Severity::Info);
            assert_eq!(finding.evidence(), unread(&homes, &unread_files));
        }
    }
}

/// SQLite would have to create the `-shm` file.
#[test]
fn a_log_that_only_a_write_makes_readable_is_not_checked() {
    let homes = Homes::left_by_a_killed_process(|running| {
        simulate_future_migration(&running.database("history.db"), "route_history");
    });
    fs::remove_file(homes.database("history.db-shm")).unwrap();
    for mode in [Mode::Quick, Mode::Full] {
        let findings = homes.check(mode);
        let finding = single(&findings, "store.not_checked", Severity::Info);
        assert_eq!(finding.evidence(), unread(&homes, &["history"]));
    }
}

/// A start takes such a log for an empty one, but a read-only connection would
/// retry for longer than a check may take, and fail.
#[test]
fn a_log_that_stalls_a_read_only_connection_is_not_checked() {
    let killed = Homes::left_by_a_killed_process(|running| {
        simulate_future_migration(&running.database("store.db"), "route_state");
    });
    let log = fs::read(killed.database("store.db-wal")).unwrap();
    let mut wrong_page_size = log.clone();
    wrong_page_size[8..12].copy_from_slice(&1000_u32.to_be_bytes());
    for (case, log) in [
        ("not a log", vec![0x5a; 8192]),
        ("wrong page size", wrong_page_size),
    ] {
        for name in ["store", "history"] {
            let homes = Homes::with_migrated_store();
            fs::write(homes.database(format!("{name}.db-wal")), &log).unwrap();
            fs::write(homes.database(format!("{name}.db-shm")), b"shared memory").unwrap();
            for mode in [Mode::Quick, Mode::Full] {
                let findings = homes.check(mode);
                let finding = single(&findings, "store.not_checked", Severity::Info);
                assert_eq!(finding.evidence(), unread(&homes, &[name]), "{case}");
                assert!(
                    !finding.summary().to_lowercase().contains("restore"),
                    "{case}: {}",
                    finding.summary()
                );
            }
            assert!(open_store(&homes).is_ok(), "{case}: a start takes it");
        }
    }
}

/// As a start does, the check then judges the database without the log.
#[test]
fn a_database_beside_a_log_without_content_is_checked() {
    let killed = Homes::left_by_a_killed_process(|running| {
        simulate_future_migration(&running.database("store.db"), "route_state");
    });
    let log = fs::read(killed.database("store.db-wal")).unwrap();
    let mut wrong_checksum = log.clone();
    wrong_checksum[24] ^= 0xff;
    let homes = Homes::with_migrated_store();
    let supported = simulate_future_migration(&homes.database("store.db"), "route_state");
    for (case, log) in [
        ("shared memory alone", Vec::new()),
        ("shorter than a header", b"a log".to_vec()),
        // As a process leaves it that dies before it has written a page.
        ("only a header", log[..32].to_vec()),
        ("zeros", vec![0; 8192]),
        ("wrong checksum", wrong_checksum),
    ] {
        fs::write(homes.database("store.db-wal"), log).unwrap();
        fs::write(homes.database("store.db-shm"), b"shared memory").unwrap();
        for mode in [Mode::Quick, Mode::Full] {
            let findings = homes.check(mode);
            let finding = single(&findings, "store.newer_than_build", Severity::Error);
            assert_eq!(
                finding.evidence()[1].value(),
                &EvidenceValue::Count(u64::from(supported + 1)),
                "{case}"
            );
        }
    }

    // The newer version that is only in the log doesn't count here either.
    let mut log = fs::read(killed.database("store.db-wal")).unwrap();
    log[24] ^= 0xff;
    fs::write(killed.database("store.db-wal"), log).unwrap();
    assert!(killed.check(Mode::Full).is_empty());
}

#[test]
fn an_interrupted_write_is_reported_once_and_left_to_the_next_start() {
    // The first bytes of every journal that SQLite may still have to undo.
    const JOURNAL: [u8; 8] = [0xd9, 0xd5, 0x05, 0xf9, 0x20, 0xa1, 0x63, 0xd7];
    let homes = Homes::with_migrated_store();
    fs::write(homes.database("history.db-journal"), b"").unwrap();
    assert!(homes.check(Mode::Full).is_empty(), "nothing was written");

    fs::write(homes.database("history.db-journal"), JOURNAL).unwrap();
    let findings = homes.check(Mode::Full);
    let finding = single(&findings, "store.not_checked", Severity::Info);
    assert_eq!(finding.evidence(), unread(&homes, &["history"]));
    assert!(
        finding
            .summary()
            .contains("AI Model Routing's history file")
            && !finding.summary().contains("the store"),
        "{}",
        finding.summary()
    );

    fs::write(homes.database("store.db-journal"), JOURNAL).unwrap();
    for mode in [Mode::Quick, Mode::Full] {
        let findings = homes.check(mode);
        let finding = single(&findings, "store.not_checked", Severity::Info);
        assert_eq!(finding.evidence(), unread(&homes, &["store", "history"]));
    }

    // Two files that weren't read for reasons with different ids.
    fs::remove_file(homes.database("store.db-journal")).unwrap();
    fs::write(homes.database("store.db-wal"), b"a log").unwrap();
    for lease in homes.leases() {
        fs::remove_file(lease).unwrap();
    }
    let findings = homes.check(Mode::Full);
    let told: Vec<_> = findings
        .iter()
        .map(|finding| (finding.id().as_str(), finding.evidence().to_vec()))
        .collect();
    assert_eq!(
        told,
        [
            ("store.in_use", unread(&homes, &["store"])),
            ("store.not_checked", unread(&homes, &["history"])),
        ]
    );
}

/// The journal of a creation that was cut short, beside files that were put
/// there later: a start doesn't undo anything in them.
#[test]
fn an_old_journal_beside_a_restored_database_is_told_from_an_interrupted_write() {
    // Behind its first bytes, all zeros: the database had no pages before.
    let mut journal = vec![0; 512];
    journal[..8].copy_from_slice(&[0xd9, 0xd5, 0x05, 0xf9, 0x20, 0xa1, 0x63, 0xd7]);
    for name in ["store", "history"] {
        let homes = Homes::with_migrated_store();
        let file = homes.database(format!("{name}.db"));
        let side_file = homes.database(format!("{name}.db-journal"));
        fs::write(&side_file, &journal).unwrap();
        let before = fs::read(&file).unwrap();
        for mode in [Mode::Quick, Mode::Full] {
            let findings = homes.check(mode);
            let id = format!("{name}.old_journal");
            let finding = single(&findings, &id, Severity::Info);
            assert_eq!(
                finding.evidence(),
                [Evidence::new("path", path_value(PathCategory::Data, &file)).unwrap()]
            );
            assert!(!finding.summary().contains("undone"));
            let cause = format!(
                r#"{{"code":"unrelated_journal","group":"disk","values":{{"file":"{name}"}}}}"#
            );
            assert_causes(finding, &[&cause]);
        }

        // The start does what the finding promised.
        drop(open_store(&homes).unwrap());
        assert!(!side_file.exists());
        assert_eq!(fs::read(&file).unwrap().len(), before.len());
        assert!(homes.check(Mode::Full).is_empty());

        // An empty file is a creation that is undone.
        fs::write(&file, b"").unwrap();
        fs::write(&side_file, &journal).unwrap();
        let findings = homes.check(Mode::Quick);
        let finding = single(&findings, "store.not_checked", Severity::Info);
        assert!(finding.summary().contains("undone"));
    }
}

fn damage_table_page(path: &Path, table: &str) {
    let conn = Connection::open(path).unwrap();
    let page_size: i64 = conn
        .query_row("PRAGMA page_size", [], |row| row.get(0))
        .unwrap();
    let page: i64 = conn
        .query_row(
            "SELECT rootpage FROM sqlite_schema WHERE name=?1",
            [table],
            |row| row.get(0),
        )
        .unwrap();
    assert!(page > 1, "damage a table, not the database header");
    drop(conn);
    let mut file = fs::OpenOptions::new().write(true).open(path).unwrap();
    let offset = u64::try_from((page - 1) * page_size).unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.write_all(&[0]).unwrap(); // Invalid b-tree page type.
}

#[test]
fn full_check_reports_damage_to_either_database() {
    let homes = Homes::with_migrated_store();
    damage_table_page(&homes.database("store.db"), "model_facts");
    damage_table_page(&homes.database("history.db"), "history_binding");
    // A start reads the binding as well, so the quick check meets that damage.
    let findings = homes.check(Mode::Quick);
    let quick_history = single(&findings, "history.unusable", Severity::Info);
    assert_causes(quick_history, &[HISTORY_REPAIR, DAMAGED_DATABASE]);
    let findings = homes.check(Mode::Full);
    assert_eq!(findings.len(), 2);
    for (finding, (id, severity, advice)) in findings.iter().zip([
        (
            "store.corrupt",
            Severity::Error,
            "Stop routing, move `store.db`",
        ),
        ("history.corrupt", Severity::Info, "Nothing has to be done"),
    ]) {
        assert_eq!(finding.id().as_str(), id);
        assert_eq!(finding.severity(), severity);
        assert!(finding.summary().contains(advice));
        let [evidence] = finding.evidence() else {
            panic!("expected only a code")
        };
        assert_eq!(evidence.name(), "code");
        assert!(matches!(evidence.value(), EvidenceValue::Code(code)
            if code == "integrity_errors" || code == "quick_check_failed"));
    }
    assert_causes(&findings[0], &[DAMAGED_DATABASE]);
    assert_causes(&findings[1], &[HISTORY_REPAIR, DAMAGED_DATABASE]);
}

#[test]
fn damage_found_only_by_the_integrity_check_does_not_prove_history_replacement() {
    let homes = Homes::with_migrated_store();
    damage_table_page(&homes.database("history.db"), "account_hold");
    assert!(homes.check(Mode::Quick).is_empty());
    let findings = homes.check(Mode::Full);
    assert_causes(
        single(&findings, "history.corrupt", Severity::Info),
        &[DAMAGED_DATABASE],
    );
}

#[test]
fn clean_and_missing_stores_have_no_findings() {
    let clean = Homes::with_migrated_store();
    fs::write(clean.settings(), "// Use defaults\n{}\n").unwrap();
    let fresh = Homes::new();
    for mode in [Mode::Quick, Mode::Full] {
        assert!(clean.check(mode).is_empty());
        assert!(fresh.check(mode).is_empty());
    }
}

fn open_store(homes: &Homes) -> Result<SqliteRouteStateStore, String> {
    let path = homes.database("store.db");
    SqliteRouteStateStore::open(&dev_descriptor(DEFAULT_MODULE_ID, path.to_str().unwrap()))
        .map_err(|error| error.to_string())
}

#[test]
fn a_history_file_that_the_next_start_replaces_needs_no_action() {
    let cases: [(&str, fn(&Homes)); 3] = [
        ("missing", |homes| {
            fs::remove_file(homes.database("history.db")).unwrap();
        }),
        ("other_store", |homes| {
            let other = Homes::with_migrated_store();
            fs::copy(other.database("history.db"), homes.database("history.db")).unwrap();
        }),
        ("not_a_database", |homes| {
            fs::write(homes.database("history.db"), [0x5a; 8192]).unwrap();
        }),
    ];
    for (code, spoil) in cases {
        let homes = Homes::with_migrated_store();
        spoil(&homes);
        let findings = homes.check(Mode::Quick);
        let finding = single(&findings, "history.unusable", Severity::Info);
        assert!(finding.summary().contains("Nothing has to be done"));
        assert_eq!(
            finding.evidence(),
            [
                Evidence::new(
                    "path",
                    path_value(PathCategory::Data, &homes.database("history.db"))
                )
                .unwrap(),
                Evidence::new("code", EvidenceValue::Code(code.into())).unwrap(),
            ]
        );

        // The start does what the finding promised.
        drop(open_store(&homes).unwrap());
        let findings = homes.check(Mode::Full);
        if code == "missing" {
            assert!(findings.is_empty(), "{findings:?}");
        } else {
            let finding = single(&findings, "history.set_aside", Severity::Info);
            assert_eq!(finding.summary(), COPY_FOUND);
        }
    }
}

#[test]
fn a_store_that_a_start_refuses_is_an_error() {
    let homes = Homes::with_migrated_store();
    Connection::open(homes.database("store.db"))
        .unwrap()
        .execute_batch("DROP TABLE history_layout")
        .unwrap();
    let findings = homes.check(Mode::Quick);
    let refused = single(&findings, "store.refused", Severity::Error);
    assert_causes(refused, &[]);
    assert!(open_store(&homes).is_err());
}

#[test]
#[cfg(target_os = "linux")]
fn a_store_denied_by_the_filesystem_does_not_get_a_damage_cause() {
    use std::os::unix::fs::PermissionsExt;

    let homes = Homes::with_migrated_store();
    let store = homes.database("store.db");
    let permissions = store.metadata().unwrap().permissions();
    let before = snapshot(&homes.scratch);
    fs::set_permissions(&store, fs::Permissions::from_mode(0)).unwrap();
    let opened = fs::File::open(&store);
    let quick = check(&homes.data, &homes.config, Mode::Quick);
    let full = check(&homes.data, &homes.config, Mode::Full);
    fs::set_permissions(&store, permissions).unwrap();
    assert_eq!(snapshot(&homes.scratch), before);

    let (quick, full) = (quick.unwrap(), full.unwrap());
    match opened {
        Ok(_) => {
            // A privileged reader can still open the healthy store.
            assert!(quick.is_empty());
            assert!(full.is_empty());
        }
        Err(error) => {
            assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
            for findings in [quick, full] {
                let finding = single(&findings, "store.not_checked", Severity::Info);
                assert_eq!(finding.evidence(), unread(&homes, &["store"]));
                assert_causes(
                    finding,
                    &[
                        r#"{"code":"not_checked_unreadable","group":"disk","module":"cortexkit-doctor"}"#,
                    ],
                );
            }
        }
    }
}

#[test]
fn a_store_that_a_start_refuses_is_an_error_although_the_history_file_was_not_read() {
    fn ids(findings: &[Finding]) -> Vec<&str> {
        findings
            .iter()
            .map(|finding| finding.id().as_str())
            .collect()
    }
    let not_a_database = |homes: &Homes| {
        fs::write(homes.database("store.db"), [0x5a; 8192]).unwrap();
    };
    let without_layout = |homes: &Homes| {
        Connection::open(homes.database("store.db"))
            .unwrap()
            .execute_batch("DROP TABLE history_layout")
            .unwrap();
    };

    let homes = Homes::with_migrated_store();
    let sqlite = Holder::start("sqlite", &homes.database("history.db"));
    without_layout(&homes);
    for mode in [Mode::Quick, Mode::Full] {
        let findings = homes.check(mode);
        assert_eq!(ids(&findings), ["store.refused", "store.in_use"]);
        assert_eq!(findings[0].severity(), Severity::Error);
        assert_eq!(findings[1].evidence(), unread(&homes, &["history"]));
        assert_causes(&findings[0], &[]);
    }
    not_a_database(&homes);
    let findings = homes.check(Mode::Quick);
    assert_eq!(ids(&findings), ["store.refused", "store.in_use"]);
    assert_causes(&findings[0], &[DAMAGED_DATABASE]);
    // The integrity check has reported the same file already.
    let findings = homes.check(Mode::Full);
    assert_eq!(ids(&findings), ["store.corrupt", "store.in_use"]);
    assert_causes(&findings[0], &[DAMAGED_DATABASE]);
    drop(sqlite);

    // The same if the history file can't be read for another reason.
    let homes = Homes::with_migrated_store();
    without_layout(&homes);
    fs::write(homes.database("history.db-journal"), b"interrupted").unwrap();
    let findings = homes.check(Mode::Quick);
    assert_eq!(ids(&findings), ["store.refused", "store.not_checked"]);
}

#[test]
fn a_history_file_that_a_start_cannot_judge_is_an_error() {
    let homes = Homes::with_migrated_store();
    let lost = homes.scratch.join("not mounted");
    fs::remove_file(homes.database("history.db")).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&lost, homes.database("history.db")).unwrap();
    #[cfg(windows)]
    std::os::windows::fs::symlink_file(&lost, homes.database("history.db")).unwrap();
    let findings = check(&homes.data, &homes.config, Mode::Quick).unwrap();
    let finding = single(&findings, "history.unreadable", Severity::Error);
    assert_causes(finding, &[r#"{"code":"history_access","group":"disk"}"#]);
    assert!(open_store(&homes).is_err());
}

#[test]
fn a_check_marker_is_not_a_promise_of_history_replacement() {
    let homes = Homes::with_migrated_store();
    fs::write(homes.database("history.db.check-at-start"), b"").unwrap();
    for mode in [Mode::Quick, Mode::Full] {
        let findings = homes.check(mode);
        let finding = single(&findings, "history.check_due", Severity::Info);
        assert_eq!(
            finding.summary(),
            "AI Model Routing will check its history file the next time it starts."
        );
        assert_causes(finding, &[r#"{"code":"history_check_due","group":"disk"}"#]);
    }
    drop(open_store(&homes).unwrap());
    assert!(homes.check(Mode::Full).is_empty());
}

const COPY_FOUND: &str = "AI Model Routing found a separate history file. Keep it. This check cannot confirm that a new history file is in use.";

#[test]
fn an_old_history_copy_does_not_prove_a_replacement_started() {
    let homes = Homes::with_migrated_store();
    fs::copy(
        homes.database("history.db"),
        homes.database("history.db.set-aside-1"),
    )
    .unwrap();
    for mode in [Mode::Quick, Mode::Full] {
        let findings = homes.check(mode);
        let finding = single(&findings, "history.set_aside", Severity::Info);
        assert_eq!(finding.summary(), COPY_FOUND);
        assert_causes(
            finding,
            &[r#"{"code":"history_copy_found","group":"disk"}"#],
        );
    }
}

#[test]
fn an_interrupted_history_replacement_can_leave_just_the_old_file() {
    let homes = Homes::with_migrated_store();
    let history = homes.database("history.db");
    let old = homes.database("history.db.set-aside-1");
    let original = fs::read(&history).unwrap();
    fs::rename(&history, &old).unwrap();
    for mode in [Mode::Quick, Mode::Full] {
        let findings = homes.check(mode);
        let copy = findings
            .iter()
            .find(|f| f.id().as_str() == "history.set_aside")
            .unwrap();
        assert_eq!(copy.summary(), COPY_FOUND);
        assert_eq!(
            copy.evidence(),
            [Evidence::new("path", path_value(PathCategory::Data, &old)).unwrap()]
        );
        assert!(!history.exists());
        assert_eq!(fs::read(&old).unwrap(), original);
    }
}

#[test]
fn a_mark_for_the_next_start_is_reported_while_routing_runs() {
    let homes = Homes::with_migrated_store();
    let _routing = Holder::start("routing", &homes.database("store.db"));
    fs::write(homes.database("history.db.check-at-start"), b"").unwrap();
    let ids: Vec<_> = homes
        .check(Mode::Quick)
        .iter()
        .map(|finding| (finding.id().as_str().to_owned(), finding.severity()))
        .collect();
    assert_eq!(
        ids,
        [
            ("store.in_use".to_owned(), Severity::Info),
            ("history.check_due".to_owned(), Severity::Info)
        ]
    );
}
