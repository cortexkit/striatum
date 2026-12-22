//! `scripts/release/assets.py` names both databases in the release manifest,
//! each with the number of its newest migration file. An installer copies a
//! database by that name and compares the number, so both must be what the
//! program really creates.

use cortexkit_test_support::ScratchDir;
use rusqlite::Connection;
use striatum_store::{dev_descriptor, SqliteRouteStateStore};

fn newest_migration(folder: &str) -> u32 {
    let folder = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(folder);
    std::fs::read_dir(&folder)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".sql"))
        .map(|name| name.split('_').next().unwrap().parse().unwrap())
        .max()
        .unwrap()
}

#[test]
fn a_new_install_has_the_databases_and_schema_numbers_of_the_release_manifest() {
    let scratch = ScratchDir::new("release-stores");
    let descriptor = dev_descriptor(
        "striatum",
        scratch.path().join("store.db").to_string_lossy(),
    );
    drop(SqliteRouteStateStore::open(&descriptor).unwrap());

    let mut found = Vec::new();
    for entry in std::fs::read_dir(scratch.path()).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|extension| extension == "db") {
            let version: u32 = Connection::open(&path)
                .unwrap()
                .query_row(
                    "SELECT max(version) FROM cortexkit_schema_version",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            found.push((name, version));
        }
    }
    found.sort();
    assert_eq!(
        found,
        [
            ("history.db".into(), newest_migration("history-migrations")),
            ("store.db".into(), newest_migration("migrations")),
        ]
    );
}
