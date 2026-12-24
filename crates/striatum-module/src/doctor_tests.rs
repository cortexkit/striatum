use std::collections::BTreeMap;
use std::fs;
use std::io::{Seek, SeekFrom, Write};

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
        let path = homes.database("store.db");
        let descriptor = dev_descriptor(DEFAULT_MODULE_ID, path.to_str().unwrap());
        drop(SqliteRouteStateStore::open(&descriptor).unwrap());
        homes
    }

    fn settings(&self) -> PathBuf {
        self.config.join("cortexkit/striatum.jsonc")
    }

    fn database(&self, name: &str) -> PathBuf {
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
// or directory breaks the before-and-after comparison.
fn snapshot(root: &Path) -> BTreeMap<PathBuf, Option<[u8; 32]>> {
    fn walk(root: &Path, path: &Path, entries: &mut BTreeMap<PathBuf, Option<[u8; 32]>>) {
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let kind = entry.file_type().unwrap();
            let hash = if kind.is_dir() {
                walk(root, &path, entries);
                None
            } else {
                assert!(kind.is_file(), "unexpected entry in fixture: {path:?}");
                Some(Sha256::digest(fs::read(&path).unwrap()).into())
            };
            entries.insert(path.strip_prefix(root).unwrap().to_path_buf(), hash);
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
    assert!(finding.summary().contains("ck-striatum --check-config"));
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
        }
    }
}

#[test]
fn a_wal_defers_even_the_newer_schema_check() {
    let homes = Homes::with_migrated_store();
    let store = homes.database("store.db");
    simulate_future_migration(&store, "route_state");
    fs::write(homes.database("store.db-wal"), b"wal sidecar").unwrap();
    for mode in [Mode::Quick, Mode::Full] {
        let findings = homes.check(mode);
        let finding = single(&findings, "store.in_use", Severity::Info);
        assert_eq!(
            finding.evidence(),
            [Evidence::new("store_path", path_value(PathCategory::Data, &store)).unwrap(),]
        );
    }
}

#[test]
fn in_use_is_reported_once_including_history_only() {
    let homes = Homes::with_migrated_store();
    let store = Evidence::new(
        "store_path",
        path_value(PathCategory::Data, &homes.database("store.db")),
    )
    .unwrap();
    let history = Evidence::new(
        "history_path",
        path_value(PathCategory::Data, &homes.database("history.db")),
    )
    .unwrap();
    fs::write(homes.database("history.db-shm"), b"shm sidecar").unwrap();
    let findings = homes.check(Mode::Full);
    assert_eq!(
        single(&findings, "store.in_use", Severity::Info).evidence(),
        std::slice::from_ref(&history)
    );

    fs::write(homes.database("store.db-wal"), b"wal sidecar").unwrap();
    let findings = homes.check(Mode::Full);
    assert_eq!(
        single(&findings, "store.in_use", Severity::Info).evidence(),
        [store, history]
    );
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
    single(&findings, "history.unusable", Severity::Info);
    let findings = homes.check(Mode::Full);
    assert_eq!(findings.len(), 2);
    for (finding, (id, severity, advice)) in findings.iter().zip([
        ("store.corrupt", Severity::Error, "Backup & Restore"),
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

fn open_store(homes: &Homes) -> Result<(), String> {
    let path = homes.database("store.db");
    SqliteRouteStateStore::open(&dev_descriptor(DEFAULT_MODULE_ID, path.to_str().unwrap()))
        .map(drop)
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
        open_store(&homes).unwrap();
        let findings = homes.check(Mode::Full);
        if code == "missing" {
            assert!(findings.is_empty(), "{findings:?}");
        } else {
            let finding = single(&findings, "history.set_aside", Severity::Info);
            assert!(finding.summary().contains("Nothing has to be done"));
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
    single(&homes.check(Mode::Quick), "store.refused", Severity::Error);
    assert!(open_store(&homes).is_err());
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
    single(&findings, "history.unreadable", Severity::Error);
    assert!(open_store(&homes).is_err());
}

#[test]
fn a_mark_for_the_next_start_is_reported_while_routing_runs() {
    let homes = Homes::with_migrated_store();
    fs::write(homes.database("history.db.check-at-start"), b"").unwrap();
    fs::write(homes.database("store.db-wal"), b"wal sidecar").unwrap();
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
