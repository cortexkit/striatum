use cortexkit_test_support::ScratchDir;
use rusqlite::Connection;
use striatum_store::{
    dev_descriptor, AccountCommandKind, ApprovalIssuer, ApprovalIssuerKey, RecoveredRunHold,
    ReleaseExclusion, SpendingRecords, SpendingRetention, SqliteRouteStateStore,
};

fn approval(card: &str) -> ApprovalIssuer {
    ApprovalIssuer {
        key: ApprovalIssuerKey {
            issuer: "fixture-owner".into(),
            principal: "runner:fixture".into(),
            admission_id: "selection-fixture".into(),
            card_id: card.into(),
        },
        spending_request_id: None,
        run_admission_id: Some("run-admission".into()),
        resolved: false,
    }
}

#[test]
fn recovered_hold_retention_preserves_an_unexpired_return_duty() {
    let scratch = ScratchDir::new("spending-return-retention");
    let db = scratch.path().join("store.db");
    let descriptor = dev_descriptor("striatum", db.to_string_lossy());
    let store = SqliteRouteStateStore::open(&descriptor).unwrap();
    let row = RecoveredRunHold {
        run: ("runner:fixture".into(), "fixture-removed-admission".into()),
        issuer: "fixture-owner".into(),
        hold_id: Some("fixture-held".into()),
        inherited: false,
        return_until_ms: Some(20_000),
    };
    let table = SpendingRetention::RecoveredHolds;
    let saved = row.clone();
    store
        .account_command(AccountCommandKind::Repair, move |tx| {
            assert!(tx
                .load_spending_records()?
                .insert_recovered_run_hold(tx, &saved)?);
            Ok(())
        })
        .unwrap();
    assert!(store
        .plan_spending_retention(table, 19_999, 1)
        .unwrap()
        .is_empty());
    let planned = store.plan_spending_retention(table, 20_000, 1).unwrap();
    assert_eq!(planned.len(), 1);
    store
        .account_command(AccountCommandKind::Repair, move |tx| {
            let mut records = tx.load_spending_records()?;
            assert!(records.replace_recovered_run_hold(
                tx,
                &row,
                row.hold_id.clone(),
                false,
                Some(21_000)
            )?);
            assert_eq!(records.prune_holds(tx, table, 20_000, &planned)?, 0);
            assert_eq!(records.prune_holds(tx, table, 21_000, &planned)?, 1);
            assert!(records.recovered().is_empty());
            Ok(())
        })
        .unwrap();
}

#[test]
fn spending_records_upgrade_real_120_and_survive_reopen() {
    let scratch = ScratchDir::new("spending-records-upgrade");
    let db = scratch.path().join("store.db");
    let descriptor = dev_descriptor("striatum", db.to_string_lossy());
    let schema = |sql| {
        Connection::open(&db)
            .unwrap()
            .query_row(sql, [], |row| row.get::<_, i64>(0))
            .unwrap()
    };
    let version = "SELECT MAX(version) FROM cortexkit_schema_version";
    let old = SqliteRouteStateStore::open_at_version_for_test(&descriptor, 120).unwrap();
    old.put_quota_snapshot(r#"{"fixture":true}"#, 12).unwrap();
    let quota = old.quota_snapshot().unwrap().unwrap();
    drop(old);
    assert_eq!(schema(version), 120);
    assert_eq!(
        schema("SELECT count(*) FROM sqlite_schema WHERE name GLOB 'spending_*'"),
        0
    );

    let upgraded = SqliteRouteStateStore::open(&descriptor).unwrap();
    assert_eq!(schema(version), 121);
    assert_eq!(upgraded.quota_snapshot().unwrap().unwrap(), quota);
    assert_eq!(
        upgraded
            .account_read(|tx| tx.load_spending_records())
            .unwrap(),
        SpendingRecords::default()
    );

    let older = approval("card-older");
    let mut newer = approval("card-newer");
    newer.spending_request_id = Some("request-newer".into());
    let original_hold = RecoveredRunHold {
        run: (older.key.principal.clone(), "run-admission".into()),
        issuer: older.key.issuer.clone(),
        hold_id: Some("fixture-hold".into()),
        inherited: false,
        return_until_ms: None,
    };
    let mut exclusion = ReleaseExclusion {
        issuer: older.key.issuer.clone(),
        hold_id: "already-released".into(),
        principal: older.key.principal.clone(),
        request_id: "initial-request".into(),
        admission_id: "initial-admission".into(),
        written_at_ms: 1,
        retain_until_ms: 1_800_001,
    };
    let writer_older = older.clone();
    let writer_newer = newer.clone();
    let writer_hold = original_hold.clone();
    let writer_exclusion = exclusion.clone();
    upgraded
        .account_command(AccountCommandKind::Admit, move |tx| {
            let mut records = tx.load_spending_records()?;
            assert!(records.exclude_release(tx, &writer_exclusion)?);
            assert!(!records.exclude_release(
                tx,
                &ReleaseExclusion {
                    request_id: "other-request".into(),
                    ..writer_exclusion.clone()
                }
            )?);
            let other_issuer = ReleaseExclusion {
                issuer: "other-owner".into(),
                ..writer_exclusion.clone()
            };
            assert!(records.exclude_release(tx, &other_issuer)?);
            assert!(records.save_approval_issuer(tx, &writer_older)?);
            assert!(!records.save_approval_issuer(tx, &writer_older)?);
            assert!(records.save_approval_issuer(tx, &writer_newer)?);
            assert_eq!(records.approvals().len(), 2);
            let filled_older = ApprovalIssuer {
                spending_request_id: Some("request-older".into()),
                run_admission_id: Some("other-run".into()),
                resolved: true,
                ..writer_older.clone()
            };
            assert!(records.save_approval_issuer(tx, &filled_older)?);
            assert!(!records.save_approval_issuer(
                tx,
                &ApprovalIssuer {
                    spending_request_id: Some("different-request".into()),
                    ..filled_older
                }
            )?);
            assert!(records.resolve_approval_issuer(tx, &writer_newer.key, true)?);
            assert!(!records.save_approval_issuer(tx, &writer_newer)?);
            let other_admission = ApprovalIssuer {
                key: ApprovalIssuerKey {
                    admission_id: "different-admission".into(),
                    ..writer_newer.key.clone()
                },
                ..writer_newer.clone()
            };
            assert!(records.save_approval_issuer(tx, &other_admission)?);
            assert!(records.resolve_approval_issuer(tx, &other_admission.key, false)?);
            assert!(records.insert_recovered_run_hold(tx, &writer_hold)?);
            assert!(!records.insert_recovered_run_hold(tx, &writer_hold)?);
            let conflict = RecoveredRunHold {
                issuer: "other-owner".into(),
                ..writer_hold.clone()
            };
            assert!(!records.insert_recovered_run_hold(tx, &conflict)?);
            assert!(!records.replace_recovered_run_hold(tx, &conflict, None, false, None)?);
            assert!(records.replace_recovered_run_hold(tx, &writer_hold, None, false, None)?);
            assert!(!records.replace_recovered_run_hold(
                tx,
                &writer_hold,
                Some("stale-hold".into()),
                false,
                None,
            )?);
            Ok(())
        })
        .unwrap();
    drop(upgraded);

    let reopened = SqliteRouteStateStore::open(&descriptor).unwrap();
    let records = reopened
        .account_read(|tx| tx.load_spending_records())
        .unwrap();
    assert_eq!(records.exclusions().len(), 2);
    assert_eq!(
        records
            .exclusions()
            .get(&(exclusion.issuer.clone(), exclusion.hold_id.clone())),
        Some(&exclusion)
    );
    exclusion.issuer = "other-owner".into();
    assert_eq!(
        records
            .exclusions()
            .get(&(exclusion.issuer.clone(), exclusion.hold_id.clone())),
        Some(&exclusion)
    );
    assert_eq!(records.approvals().len(), 2);
    assert_eq!(
        records.approvals()[&older.key],
        ApprovalIssuer {
            spending_request_id: Some("request-older".into()),
            ..older.clone()
        }
    );
    assert_eq!(
        records.approvals()[&newer.key],
        ApprovalIssuer {
            resolved: true,
            ..newer.clone()
        }
    );
    assert_eq!(records.recovered().len(), 1);
    assert_eq!(
        records.recovered()[&original_hold.run],
        RecoveredRunHold {
            hold_id: None,
            ..original_hold.clone()
        }
    );
}

#[test]
fn spending_records_only_accept_absent_tables_on_a_verified_historical_fixture() {
    let scratch = ScratchDir::new("spending-records-historical-fixture");
    let db = scratch.path().join("store.db");
    let descriptor = dev_descriptor("striatum", db.to_string_lossy());
    let historical = SqliteRouteStateStore::open_at_version_for_test(&descriptor, 116).unwrap();
    assert_eq!(
        historical
            .account_read(|tx| tx.load_spending_records())
            .unwrap(),
        SpendingRecords::default()
    );
    drop(historical);

    let upgraded = SqliteRouteStateStore::open(&descriptor).unwrap();
    let external = Connection::open(&db).unwrap();
    external
        .execute_batch(
            "DROP TABLE spending_release_exclusion;
         DROP TABLE spending_approval_issuer;
         DROP TABLE spending_recovered_run_hold;",
        )
        .unwrap();
    assert!(upgraded
        .account_read(|tx| tx.load_spending_records())
        .is_err());

    external
        .execute_batch(
            "DELETE FROM cortexkit_schema_version WHERE namespace='route_state' AND version >= 121;
         CREATE TABLE spending_approval_issuer (unrelated_column TEXT);",
        )
        .unwrap();
    assert!(upgraded
        .account_read(|tx| tx.load_spending_records())
        .is_err());

    external
        .execute_batch(
            "DROP TABLE spending_approval_issuer;
         DROP TABLE cortexkit_schema_version;",
        )
        .unwrap();
    assert!(upgraded
        .account_read(|tx| tx.load_spending_records())
        .is_err());
}
