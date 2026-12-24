use super::*;
use cortexkit_test_support::ScratchDir;
use striatum_core::RouteStateStore;

const NOW: i64 = 1_800_000_000_000;
const DAY: i64 = 24 * 60 * 60 * 1000;

fn open(folder: &ScratchDir) -> SqliteRouteStateStore {
    SqliteRouteStateStore::open(&dev_descriptor(
        "damage-test",
        folder.path().join("store.db").to_str().unwrap(),
    ))
    .unwrap()
}

fn reading(window: &str, at: i64) -> QuotaReadingLogRow {
    QuotaReadingLogRow {
        account_key: "provider/account".into(),
        window_key: window.into(),
        observed_at: at,
        used_percent: 15.0,
        raw_used_percent: None,
        resets_at: None,
        window_minutes: Some(60),
        banked_credit_count: None,
        fetched_at: None,
        stale: None,
    }
}

fn set_aside_files(folder: &ScratchDir) -> usize {
    std::fs::read_dir(folder.path())
        .unwrap()
        .filter(|entry| {
            let name = entry.as_ref().unwrap().file_name();
            name.to_string_lossy().contains(".set-aside-")
        })
        .count()
}

fn mark(folder: &ScratchDir) -> PathBuf {
    folder.path().join("history.db.check-at-start")
}

/// Overwrite the first page of each named table or index. Opening the archive
/// doesn't read these pages.
fn damage_pages(folder: &ScratchDir, names: &[&str]) {
    let path = folder.path().join("history.db");
    let conn = Connection::open(&path).unwrap();
    let page_size = conn
        .query_row("PRAGMA page_size", [], |row| row.get::<_, i64>(0))
        .unwrap() as usize;
    let pages: Vec<usize> = names
        .iter()
        .map(|name| {
            conn.query_row(
                "SELECT rootpage FROM sqlite_schema WHERE name=?1",
                [name],
                |row| row.get::<_, i64>(0),
            )
            .unwrap() as usize
        })
        .collect();
    drop(conn);
    let mut bytes = std::fs::read(&path).unwrap();
    for page in pages {
        bytes[(page - 1) * page_size..page * page_size].fill(0xff);
    }
    std::fs::write(path, bytes).unwrap();
}

#[test]
fn damage_found_while_running_is_worked_around_and_repaired_by_the_next_start() {
    let folder = ScratchDir::new("history-damage-running");
    let old = NOW - 30 * DAY;
    let store = open(&folder);
    store
        .with_writer_for_test(|conn| {
            conn.execute_batch(&format!(
                "INSERT INTO account_pin (pin_id, principal, conversation_hash, provider,
                   pin_generation, affinity_model, account_id, credential_id, pin_mode,
                   decision_id, created_at)
                 VALUES ('free', 'p', 'c1', 'provider', 1, 'm', 'a', 'cred', 'run_frozen', 'd1', {old}),
                        ('held', 'p', 'c2', 'provider', 1, 'm', 'a', 'cred', 'run_frozen', 'd2', {old});"
            ))
        })
        .unwrap();
    store
        .append_quota_readings(&[reading("moved", NOW - DAY)])
        .unwrap();
    assert_eq!(store.move_history_batch(NOW).unwrap(), 1);
    drop(store);
    damage_pages(
        &folder,
        &["quota_reading_log", "account_hold_by_pin", "account_hold"],
    );

    let store = open(&folder);
    assert_eq!(
        set_aside_files(&folder),
        0,
        "opening doesn't read those pages"
    );
    store
        .append_quota_readings(&[reading("waiting", NOW - DAY), reading("expired", old)])
        .unwrap();
    let error = store.move_history_batch(NOW).unwrap_err().to_string();
    assert!(error.contains("malformed"), "{error}");
    assert!(mark(&folder).exists());

    // From here on nothing fails any more. A hold that hasn't been moved keeps
    // protecting its pin, and what nothing names can be deleted.
    store
        .with_writer_for_test(|conn| {
            conn.execute(
                "INSERT INTO pending_account_hold VALUES
                   ('d2','p','c2','provider','held',1,'a','cred','five_hour',?1,60,?1)",
                [NOW],
            )
        })
        .unwrap();
    assert_eq!(store.move_history_batch(NOW).unwrap(), 0);
    store.checkpoint_history_wal().unwrap();
    assert_eq!(store.prune_account_pins(NOW - DAY, 10).unwrap(), 1);
    let pins: Vec<String> = store
        .with_reader_for_test(|conn| {
            conn.prepare("SELECT pin_id FROM account_pin")?
                .query_map([], |row| row.get(0))?
                .collect()
        })
        .unwrap();
    assert_eq!(pins, ["held"]);
    assert_eq!(store.prune_quota_reading_log(NOW - 2 * DAY, 10).unwrap(), 1);
    assert_eq!(store.prune_account_holds(NOW - DAY, 10).unwrap(), 0);
    let damaged = std::fs::read(folder.path().join("history.db")).unwrap();
    drop(store);

    let store = open(&folder);
    assert_eq!(set_aside_files(&folder), 1);
    assert!(!mark(&folder).exists());
    assert_eq!(store.move_history_batch(NOW).unwrap(), 2);
    let kept = store.get_quota_readings("provider/account").unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].window_key, "waiting");
    let copy = std::fs::read_dir(folder.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.to_string_lossy().contains(".set-aside-"))
        .unwrap();
    assert_eq!(std::fs::read(copy).unwrap(), damaged);
}

#[test]
fn a_read_that_meets_damage_also_moves_to_the_empty_archive() {
    let folder = ScratchDir::new("history-damage-read");
    let store = open(&folder);
    store
        .append_quota_readings(&[reading("moved", NOW - DAY)])
        .unwrap();
    assert_eq!(store.move_history_batch(NOW).unwrap(), 1);
    drop(store);
    damage_pages(&folder, &["account_hold"]);
    let store = open(&folder);
    assert!(store.diagnostic_account_holds(NOW).is_err());
    assert_eq!(store.diagnostic_account_holds(NOW).unwrap().len(), 0);
    assert!(mark(&folder).exists());
}

#[test]
fn a_mark_beside_a_sound_file_costs_one_check_and_changes_nothing() {
    let folder = ScratchDir::new("history-damage-false-alarm");
    let store = open(&folder);
    store
        .append_quota_readings(&[reading("moved", NOW - DAY)])
        .unwrap();
    assert_eq!(store.move_history_batch(NOW).unwrap(), 1);
    drop(store);
    std::fs::write(mark(&folder), b"").unwrap();
    let store = open(&folder);
    assert!(!mark(&folder).exists());
    assert_eq!(set_aside_files(&folder), 0);
    assert_eq!(
        store.get_quota_readings("provider/account").unwrap().len(),
        1
    );
}
