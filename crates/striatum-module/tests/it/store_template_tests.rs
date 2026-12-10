use std::{
    fs::{self, OpenOptions},
    path::{Path, PathBuf},
    sync::OnceLock,
};

use cortexkit_test_support::{scratch_root, shared_scratch_root, ScratchDir};
use striatum_store::{dev_descriptor, SqliteRouteStateStore};

#[path = "../support/store_pair_tests.rs"]
mod store_pair_tests;

pub(super) fn copy_migrated_store(directory: &Path) {
    static SHARED_TEMPLATE: OnceLock<PathBuf> = OnceLock::new();
    static LOCAL_TEMPLATE: OnceLock<ScratchDir> = OnceLock::new();
    let template = match std::env::var("NEXTEST_RUN_ID") {
        Ok(run_id) => SHARED_TEMPLATE
            .get_or_init(|| nextest_template(&run_id))
            .as_path(),
        Err(std::env::VarError::NotPresent) => LOCAL_TEMPLATE
            .get_or_init(|| {
                let scratch = ScratchDir::new("striatum-it-store-template");
                create_template(&scratch);
                scratch
            })
            .path(),
        Err(error) => panic!("read NEXTEST_RUN_ID: {error}"),
    };
    store_pair_tests::copy_store_pair(&template.join("store.db"), directory)
        .expect("copy the migrated routing store pair");
}

fn nextest_template(run_id: &str) -> PathBuf {
    assert!(
        !run_id.is_empty() && run_id.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-'),
        "NEXTEST_RUN_ID must be a UUID"
    );
    let version = SqliteRouteStateStore::latest_migration_version_for_test();
    let directory = shared_scratch_root().join(format!("striatum-it-template-{version}-{run_id}"));
    let ready = directory.join("ready");
    if ready.is_dir() {
        return ready;
    }

    // Nextest runs every case in a separate process. Only the lock holder may
    // migrate, and a process that exits early cannot publish half of the pair.
    fs::create_dir_all(&directory).unwrap();
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(directory.join("build.lock"))
        .unwrap();
    lock.lock().expect("lock the routing store template");
    if !ready.is_dir() {
        let process_scratch = scratch_root();
        let building = directory.join(process_scratch.file_name().unwrap());
        fs::create_dir(&building).unwrap();
        create_template(&building);
        fs::rename(building, &ready).expect("publish the migrated routing store pair");
    }
    ready
}

fn create_template(directory: &Path) {
    let descriptor = dev_descriptor("striatum", directory.join("store.db").to_str().unwrap());
    drop(SqliteRouteStateStore::open(&descriptor).expect("migrate the routing store template"));
    // Copy only main files, and only after SQLite has flushed and closed both.
    for db in ["store.db", "history.db"] {
        assert!(directory.join(db).is_file(), "missing migrated {db}");
        for suffix in ["-wal", "-shm", "-journal"] {
            let sidecar = directory.join(format!("{db}{suffix}"));
            assert!(
                !sidecar.try_exists().unwrap(),
                "routing store template was not closed cleanly: {}",
                sidecar.display()
            );
        }
    }
}
