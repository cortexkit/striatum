//! Start the programs from the two release archives, not a local test build.

use super::*;
use rusqlite::{Connection, OpenFlags};

fn store_identity(root: &Path) -> (String, u32) {
    let open = |name| {
        Connection::open_with_flags(root.join(name), OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
    };
    let state = open("store.db");
    let history = open("history.db");
    let identity: String = state
        .query_row("SELECT split_identity FROM history_layout", [], |row| {
            row.get(0)
        })
        .unwrap();
    let other: String = history
        .query_row("SELECT split_identity FROM history_binding", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(identity, other);
    let version = state
        .query_row(
            "SELECT max(version) FROM cortexkit_schema_version WHERE namespace='route_state'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    (identity, version)
}

async fn run_once(scratch: ScratchDir, program: &Path) -> ScratchDir {
    let mut rig = Rig::launch(scratch, false, program, StartupTrace::new()).await;
    rig.bind().await;
    wait_until_serving(&mut rig.peer, rig.ver).await;
    let reply = rig.explain_missing().await;
    assert_eq!(reply["code"], "not_found", "{reply}");
    assert!(
        reply["message"]
            .as_str()
            .unwrap()
            .contains("retention is 37 days"),
        "{reply}"
    );
    rig.stop().await.0
}

#[tokio::test]
#[ignore = "the release workflow provides both unpacked Linux programs"]
async fn upgrade_from_previous_public_release() {
    let binary = |key| {
        PathBuf::from(std::env::var_os(key).unwrap())
            .canonicalize()
            .unwrap()
    };
    let previous = binary("STRIATUM_UPGRADE_FROM");
    let candidate = binary("STRIATUM_UPGRADE_TO");
    assert_ne!(previous, candidate);

    // The service owns the file. Routing must read the same non-default value
    // on either side of the upgrade without rewriting the person's settings.
    let scratch = ScratchDir::new("routing-package-upgrade");
    let config = scratch.join("conf/cortexkit/striatum.jsonc");
    let settings = r#"{"retention":{"model_route_decisions_days":37}}"#;
    std::fs::create_dir_all(config.parent().unwrap()).unwrap();
    std::fs::write(&config, settings).unwrap();
    let scratch = run_once(scratch, &previous).await;
    let (identity, before) = store_identity(&scratch);
    // Preserve the stopped pair, including any committed pages still in the WAL.
    // An undo must never let a newer journal replay against the restored pair.
    let backup = ScratchDir::new("routing-package-undo");
    let files = ["store.db", "store.db-wal", "history.db", "history.db-wal"];
    for file in files {
        if scratch.join(file).exists() {
            std::fs::copy(scratch.join(file), backup.join(file)).unwrap();
        }
    }
    let scratch = run_once(scratch, &candidate).await;
    let (after_id, after) = store_identity(&scratch);
    assert_eq!(identity, after_id, "the upgrade replaced the database pair");
    assert!(after >= before);
    assert_eq!(
        after,
        striatum_store::SqliteRouteStateStore::latest_migration_version_for_test()
    );
    assert_eq!(std::fs::read_to_string(&config).unwrap(), settings);
    eprintln!("Upgrade kept both stores and settings: schema {before} to {after}");

    if after > before {
        for name in ["store.db", "history.db"] {
            for suffix in ["-wal", "-shm", "-journal"] {
                let path = scratch.join(format!("{name}{suffix}"));
                if path.exists() {
                    std::fs::remove_file(path).unwrap();
                }
            }
        }
        for file in files {
            if backup.join(file).exists() {
                std::fs::copy(backup.join(file), scratch.join(file)).unwrap();
            }
        }
    }
    let scratch = run_once(scratch, &previous).await;
    assert_eq!(store_identity(&scratch), (identity, before));
    assert_eq!(std::fs::read_to_string(config).unwrap(), settings);
    eprintln!("Undo opened both stores and settings on the previous program: schema {before}");
}
