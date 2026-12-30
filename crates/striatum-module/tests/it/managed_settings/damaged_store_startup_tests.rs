use std::fs;

use super::*;

const DATA: &str = "data/cortexkit/striatum";
const STORE_FILES: [&str; 4] = [
    "store.db",
    "store.db-wal",
    "store.db-shm",
    "store.db-journal",
];

struct Fixture {
    home: ScratchDir,
    binary: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let home = ScratchDir::new("routing-damaged-store");
        let config = home.join("conf/cortexkit");
        fs::create_dir_all(&config).unwrap();
        fs::write(config.join("striatum.jsonc"), "{}").unwrap();
        fs::create_dir_all(home.join(DATA)).unwrap();
        copy_migrated_store(&home.join(DATA));
        let binary = stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-striatum")));
        Self { home, binary }
    }

    async fn start(self) -> Rig {
        Rig::launch_at(
            self.home,
            false,
            &self.binary,
            StartupTrace::new(),
            Path::new(DATA),
        )
        .await
    }
}

fn files(home: &Path) -> Vec<(String, Vec<u8>)> {
    let mut files: Vec<_> = fs::read_dir(home.join(DATA))
        .unwrap()
        .map(Result::unwrap)
        .filter_map(|entry| {
            let name = entry.file_name().into_string().unwrap();
            name.starts_with("store.db")
                .then(|| (name, fs::read(entry.path()).unwrap()))
        })
        .collect();
    files.sort_by(|(left, _), (right, _)| left.cmp(right));
    files
}

async fn failing_health(rig: &mut Rig) -> Value {
    timeout(DEADLINE, async {
        loop {
            let report = health(&mut rig.peer, rig.ver).await;
            assert_eq!(report["metrics"]["serving"], false, "{report}");
            if report["status"] == "failing" {
                return report;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("routing did not report the damaged database")
}

fn assert_unchanged(home: &Path, expected: &[(String, Vec<u8>)]) {
    let actual = files(home);
    assert_eq!(
        actual.iter().map(|(name, _)| name).collect::<Vec<_>>(),
        expected.iter().map(|(name, _)| name).collect::<Vec<_>>()
    );
    for ((name, bytes), (_, saved)) in actual.iter().zip(expected) {
        assert!(bytes == saved, "routing changed {name}");
    }
}

#[tokio::test]
async fn random_bytes_keep_routing_registered_and_leave_the_database_set_alone() {
    let fixture = Fixture::new();
    let backup = fs::read(fixture.home.join(DATA).join("store.db")).unwrap();
    for (i, name) in STORE_FILES.into_iter().enumerate() {
        fs::write(
            fixture.home.join(DATA).join(name),
            vec![0x71 + i as u8; 8192],
        )
        .unwrap();
    }
    let before = files(&fixture.home);
    let mut rig = fixture.start().await;
    let report = failing_health(&mut rig).await;
    let summary = report["summary"].as_str().unwrap();
    assert!(
        summary.contains("can't choose models or accounts"),
        "{summary}"
    );
    assert!(summary.contains("database is damaged"), "{summary}");
    assert!(summary.ends_with("Run `ck doctor`."), "{summary}");
    rig.ping().await;
    rig.bind().await;
    let explain = rig.explain_missing().await;
    assert_eq!(explain["code"], "store_error", "{explain}");
    rig.send_on(
        FrameType::Request,
        CHANNEL,
        EPOCH,
        83,
        json!({"method":"route.account_for", "params":{"decision_id":"absent"}}),
    )
    .await;
    let reply = rig
        .receive(DEADLINE, "module did not refuse account selection")
        .await;
    assert_eq!((reply.header.ty, reply.header.corr), (FrameType::Error, 83));
    let account = body(&reply);
    assert_eq!(
        account["code"], "account_selection_unavailable",
        "{account}"
    );
    for refusal in [explain, account] {
        assert_eq!(refusal["detail"]["retryable"], false, "{refusal}");
        assert!(
            refusal["detail"].get("retry_after_ms").is_none(),
            "{refusal}"
        );
        assert!(
            refusal["detail"].get("retry_after_s").is_none(),
            "{refusal}"
        );
        assert!(
            refusal["message"]
                .as_str()
                .unwrap()
                .contains("database is damaged"),
            "{refusal}"
        );
    }
    assert_unchanged(&rig._scratch, &before);

    // Replacing the store while the old process is alive must not recover it
    // in place, or leave stale connections that later touch the backup.
    for name in STORE_FILES {
        fs::rename(rig._scratch.join(DATA).join(name), rig._scratch.join(name)).unwrap();
    }
    fs::write(rig._scratch.join(DATA).join("store.db"), backup).unwrap();
    failing_health(&mut rig).await;
    let (home, _) = rig.stop().await;
    let binary = stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-striatum")));
    let mut restarted = Fixture { home, binary }.start().await;
    wait_until_serving(&mut restarted.peer, restarted.ver).await;
    restarted.bind().await;
    assert_eq!(restarted.explain_missing().await["code"], "not_found");
    restarted.finish().await;
}

fn overwrite_table_page(path: &Path, table: &str) {
    use std::io::{Seek, SeekFrom, Write};

    let (page, size) = {
        let conn = rusqlite::Connection::open(path).unwrap();
        let page: u32 = conn
            .query_row(
                "SELECT rootpage FROM sqlite_schema WHERE name=?1",
                [table],
                |row| row.get(0),
            )
            .unwrap();
        let size: u32 = conn
            .pragma_query_value(None, "page_size", |row| row.get(0))
            .unwrap();
        (page, size)
    };
    let mut file = fs::OpenOptions::new().write(true).open(path).unwrap();
    file.seek(SeekFrom::Start(u64::from(page - 1) * u64::from(size)))
        .unwrap();
    file.write_all(&vec![0x4c; size as usize]).unwrap();
}

#[tokio::test]
async fn overwritten_page_in_saved_state_is_reported_by_the_running_module_and_doctor() {
    let fixture = Fixture::new();
    let path = fixture.home.join(DATA).join("store.db");
    overwrite_table_page(&path, "model_spend_state");
    let before = fs::read(&path).unwrap();
    let binary = fixture.binary.clone();
    let mut rig = fixture.start().await;
    failing_health(&mut rig).await;

    let output = fenced_command(&binary, &rig._scratch)
        .env("XDG_DATA_HOME", rig._scratch.join("data"))
        .env("XDG_CONFIG_HOME", rig._scratch.join("conf"))
        .env("CORTEXKIT_DOCTOR_READS", "finding-extras/v1")
        .args(["doctor", "check", "--full", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let findings = serde_json::from_slice::<Value>(&output.stdout).unwrap();
    let findings = findings["findings"].as_array().unwrap();
    assert!(
        findings
            .iter()
            .all(|finding| finding["id"] != "store.in_use"),
        "{findings:?}"
    );
    let damage = findings
        .iter()
        .find(|finding| finding["id"] == "store.corrupt")
        .expect("doctor did not find the damaged page");
    assert_eq!(damage["severity"], "error");
    assert!(damage["detail"].as_str().unwrap().contains("backup"));
    rig.ping().await;
    let (home, _) = rig.stop().await;
    assert!(
        fs::read(path).unwrap() == before,
        "routing rewrote the state file after finding damage"
    );
    assert!(!files(&home)
        .iter()
        .any(|(name, _)| name.contains("set-aside")));
}

#[tokio::test]
async fn an_unreadable_quota_snapshot_does_not_prevent_serving() {
    let fixture = Fixture::new();
    overwrite_table_page(&fixture.home.join(DATA).join("store.db"), "quota_snapshot");
    let mut rig = fixture.start().await;
    timeout(DEADLINE, async {
        loop {
            let report = health(&mut rig.peer, rig.ver).await;
            assert_ne!(report["status"], "failing", "{report}");
            if report["metrics"]["serving"] == true {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("routing did not start without its saved quota reading");
    rig.bind().await;
    assert_eq!(rig.explain_missing().await["code"], "not_found");
    let logs = rig.finish().await;
    assert!(
        logs.contains("quota snapshot unreadable; starting with no reading"),
        "{logs}"
    );
}

#[tokio::test]
async fn empty_store_from_interrupted_creation_is_not_damage() {
    let fixture = Fixture::new();
    fs::write(fixture.home.join(DATA).join("store.db"), []).unwrap();
    let mut rig = fixture.start().await;
    wait_until_serving(&mut rig.peer, rig.ver).await;
    rig.finish().await;
}

#[tokio::test]
async fn a_store_from_a_newer_build_still_exits() {
    let fixture = Fixture::new();
    let conn = rusqlite::Connection::open(fixture.home.join(DATA).join("store.db")).unwrap();
    assert_eq!(conn.execute(
        "UPDATE cortexkit_schema_version SET version=version+1 WHERE namespace='route_state'
         AND version=(SELECT max(version) FROM cortexkit_schema_version WHERE namespace='route_state')",
        [],
    ).unwrap(), 1);
    drop(conn);
    let mut rig = fixture.start().await;
    let output = timeout(DEADLINE, rig.child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(stderr.contains("newer"), "{stderr}");
}
