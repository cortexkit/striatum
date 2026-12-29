use std::{fs, path::Path};

use cortexkit_test_support::ScratchDir;
use rusqlite::Connection;
use striatum_core::route_state_store::StoreErrorKind;
use striatum_store::{
    dev_descriptor, ModelSpendCatalog, ModelSpendLimits, ModelSpendState, SqliteRouteStateStore,
    StorageFault,
};

fn limits_state() -> ModelSpendState {
    ModelSpendState {
        catalog: Some(ModelSpendCatalog::LimitsKnown),
        owner_module_id: Some("fixture-budget".into()),
        limits: ModelSpendLimits::None,
        multiple_owners: true,
    }
}

fn schema_version(db: &Path) -> u32 {
    Connection::open(db)
        .unwrap()
        .query_row(
            "SELECT MAX(version) FROM cortexkit_schema_version",
            [],
            |row| row.get(0),
        )
        .unwrap()
}

#[test]
fn model_spend_state_offline_upgrade_reopen_and_undo_restore_the_117_backup() {
    let scratch = ScratchDir::new("model-spend-upgrade-undo");
    let active = scratch.path().join("active");
    let backup = scratch.path().join("backup");
    fs::create_dir(&active).unwrap();
    fs::create_dir(&backup).unwrap();
    let db = active.join("store.db");
    let archive = active.join("history.db");
    let descriptor = dev_descriptor("striatum", db.to_string_lossy());

    let old = SqliteRouteStateStore::open_at_version_for_test(&descriptor, 117).unwrap();
    old.put_quota_snapshot(r#"{"fixture":true}"#, 12).unwrap();
    let previous_quota = old.quota_snapshot().unwrap().unwrap();
    drop(old);
    assert_eq!(schema_version(&db), 117);
    assert_eq!(schema_version(&archive), 1);
    // Both files are offline. Move any committed WAL pages into the database
    // first so the backup consists of the same two databases named by the release.
    for path in [&db, &archive] {
        let conn = Connection::open(path).unwrap();
        let busy: i64 = conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))
            .unwrap();
        assert_eq!(busy, 0);
        drop(conn);
        fs::copy(path, backup.join(path.file_name().unwrap())).unwrap();
    }

    let upgraded = SqliteRouteStateStore::open_at_version_for_test(&descriptor, 120).unwrap();
    assert_eq!(
        upgraded.model_spend_state().unwrap(),
        ModelSpendState::default()
    );
    assert_eq!(upgraded.quota_snapshot().unwrap().unwrap(), previous_quota);
    upgraded.put_model_spend_state(&limits_state()).unwrap();
    drop(upgraded);
    let reopened = SqliteRouteStateStore::open_at_version_for_test(&descriptor, 120).unwrap();
    assert_eq!(reopened.model_spend_state().unwrap(), limits_state());
    drop(reopened);
    assert_eq!(schema_version(&db), 120);
    assert_eq!(schema_version(&archive), 1);

    let refusal = SqliteRouteStateStore::open_at_version_for_test(&descriptor, 117)
        .err()
        .expect("a 117 chain requires the backup before undo");
    assert_eq!(refusal.kind, StoreErrorKind::NewerSchema);
    assert!(refusal.text.contains("at version 120"), "{refusal}");
    assert!(refusal.text.contains("chain ends at 117"), "{refusal}");

    fs::rename(&active, scratch.path().join("upgraded")).unwrap();
    fs::rename(&backup, &active).unwrap();
    let undone = SqliteRouteStateStore::open_at_version_for_test(&descriptor, 117).unwrap();
    assert_eq!(undone.quota_snapshot().unwrap().unwrap(), previous_quota);
    assert_eq!(schema_version(&db), 117);
    assert_eq!(schema_version(&archive), 1);
    drop(undone);
    // Upgrading again after undo does not resurrect the discarded `none`.
    let new = SqliteRouteStateStore::open(&descriptor).unwrap();
    assert_eq!(new.model_spend_state().unwrap(), ModelSpendState::default());
}

#[test]
fn model_spend_state_schema_has_only_one_bounded_row_and_upserts_all_fields() {
    let scratch = ScratchDir::new("model-spend-schema");
    let descriptor = dev_descriptor(
        "striatum",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let store = SqliteRouteStateStore::open(&descriptor).unwrap();
    assert_eq!(
        store.model_spend_state().unwrap(),
        ModelSpendState::default()
    );

    store.put_model_spend_state(&limits_state()).unwrap();
    let changed = ModelSpendState {
        catalog: Some(ModelSpendCatalog::Legacy),
        owner_module_id: Some("fixture-second-budget".into()),
        limits: ModelSpendLimits::Set,
        multiple_owners: false,
    };
    store.put_model_spend_state(&changed).unwrap();
    assert_eq!(store.model_spend_state().unwrap(), changed);
    store
        .with_writer_for_test(|conn| {
            let mut query = conn.prepare("SELECT * FROM model_spend_state")?;
            assert_eq!(
                query.column_names().collect::<Vec<_>>(),
                [
                    "singleton",
                    "catalog",
                    "owner_module_id",
                    "limits",
                    "multiple_owners",
                ]
            );
            let rows = query
                .query_map([], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, i64>(4)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(
                rows,
                [(
                    1,
                    "legacy".into(),
                    "fixture-second-budget".into(),
                    "set".into(),
                    0
                )]
            );
            for invalid in [
                "INSERT INTO model_spend_state VALUES (2, NULL, NULL, 'unknown', 0)",
                "UPDATE model_spend_state SET catalog = 'incomplete'",
                "UPDATE model_spend_state SET owner_module_id = ''",
                "UPDATE model_spend_state SET owner_module_id = NULL",
                "UPDATE model_spend_state SET limits = 'unrecognized-word'",
                "UPDATE model_spend_state SET multiple_owners = 2",
            ] {
                let error = conn.execute(invalid, []).unwrap_err();
                assert_eq!(
                    error.sqlite_error_code(),
                    Some(rusqlite::ErrorCode::ConstraintViolation),
                    "{invalid}: {error}"
                );
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(store.model_spend_state().unwrap(), changed);
    let removed = ModelSpendState {
        catalog: Some(ModelSpendCatalog::CompleteWithoutProvider),
        ..ModelSpendState::default()
    };
    store.put_model_spend_state(&removed).unwrap();
    assert_eq!(store.model_spend_state().unwrap(), removed);
}

#[test]
fn model_spend_state_failed_write_reports_the_fault_and_keeps_the_old_row() {
    let scratch = ScratchDir::new("model-spend-failed-write");
    let descriptor = dev_descriptor(
        "striatum",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let store = SqliteRouteStateStore::open(&descriptor).unwrap();
    let previous = limits_state();
    let tightened = ModelSpendState {
        limits: ModelSpendLimits::Set,
        ..previous.clone()
    };
    store.put_model_spend_state(&previous).unwrap();

    store
        .with_writer_for_test(|conn| conn.pragma_update(None, "query_only", true))
        .unwrap();
    let failure = store.put_model_spend_state(&tightened).unwrap_err();
    assert_eq!(failure.kind, StoreErrorKind::ReadOnly);
    assert_eq!(store.failed_write(), Some(StorageFault::NoAccess));
    assert_eq!(store.model_spend_state().unwrap(), previous);

    store
        .with_writer_for_test(|conn| conn.pragma_update(None, "query_only", false))
        .unwrap();
    store.put_model_spend_state(&tightened).unwrap();
    assert_eq!(store.failed_write(), None);
    assert_eq!(store.model_spend_state().unwrap(), tightened);
}
