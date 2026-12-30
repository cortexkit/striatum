use std::sync::mpsc;

use cortexkit_test_support::ScratchDir;
use rusqlite::{params, Connection};
use striatum_core::RouteStateStoreError;
use striatum_store::{
    dev_descriptor, AccountCommandKind, ReleaseExclusion, SpendingRecords, SqliteRouteStateStore,
};

use super::{record_writer, Budget};
use crate::SharedStore;
use std::sync::Arc;

pub(super) fn fixture() -> (ScratchDir, SharedStore) {
    let scratch = ScratchDir::new("budget-durable-records");
    let store = open(&scratch);
    (scratch, store)
}

fn open(scratch: &ScratchDir) -> SharedStore {
    Arc::new(
        SqliteRouteStateStore::open(&dev_descriptor(
            "striatum",
            scratch.path().join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    )
}

#[test]
fn budget_spending_records_restore_and_reload_the_writer() {
    let (scratch, store) = fixture();
    let loads = crate::account_state::initialize_counted_at(&store, 1).unwrap();
    Budget::restore(&store).unwrap();
    assert_eq!(
        crate::account_state::published_spending_records(&store).unwrap(),
        SpendingRecords::default()
    );
    let before = loads.load(std::sync::atomic::Ordering::Relaxed);
    Connection::open(scratch.path().join("store.db")).unwrap().execute_batch(
        "INSERT INTO spending_release_exclusion VALUES ('fixture-owner','hold','runner:fixture','request','admission',1,1800001);
         INSERT INTO spending_approval_issuer VALUES ('fixture-owner','runner:fixture','selection','card','request','run-admission',0);
         INSERT INTO spending_recovered_run_hold VALUES ('runner:fixture','run-admission','fixture-owner',NULL,0,NULL);",
    ).unwrap();
    store.reload_account_state_for_test().unwrap();
    assert!(loads.load(std::sync::atomic::Ordering::Relaxed) > before);
    let working = crate::account_writer::execute(&store, AccountCommandKind::Admit, |cmd| {
        Ok(cmd.spending_records()?.into_owned())
    })
    .unwrap();
    assert_eq!(working.exclusions().len(), 1);
    assert_eq!(working.approvals().len(), 1);
    assert_eq!(working.recovered().len(), 1);
    let hold = &working.recovered()[&("runner:fixture".into(), "run-admission".into())];
    assert_eq!(hold.issuer, "fixture-owner");
    assert!(hold.hold_id.is_none());
    drop(store);
    let reopened = open(&scratch);
    Budget::restore(&reopened).unwrap();
    assert_eq!(
        crate::account_state::published_spending_records(&reopened).unwrap(),
        working
    );
}

#[test]
fn budget_spending_records_restore_rejects_malformed_rows() {
    let (scratch, store) = fixture();
    let db = Connection::open(scratch.path().join("store.db")).unwrap();
    let recovered = "(principal, admission_id, issuer, hold_id, inherited, return_until_ms)";
    for (table, columns, sql) in [
        (
            "spending_release_exclusion",
            "",
            "VALUES ('','hold','runner:fixture','request','admission',1,1800001)",
        ),
        (
            "spending_approval_issuer",
            "",
            "VALUES ('','runner:fixture','selection','card',NULL,NULL,0)",
        ),
        (
            "spending_recovered_run_hold",
            recovered,
            "VALUES ('runner:fixture','admission','','hold',0,NULL)",
        ),
        (
            "spending_recovered_run_hold",
            recovered,
            "VALUES ('runner:fixture','admission','fixture-owner','',0,NULL)",
        ),
        (
            "spending_recovered_run_hold",
            recovered,
            "VALUES ('runner:fixture','admission','fixture-owner',NULL,2,NULL)",
        ),
        (
            "spending_recovered_run_hold",
            recovered,
            "VALUES ('runner:fixture','admission','fixture-owner',NULL,0,1800001)",
        ),
    ] {
        db.execute_batch(&format!(
            "PRAGMA ignore_check_constraints=ON; INSERT INTO {table} {columns} {sql};"
        ))
        .unwrap();
        assert!(Budget::restore(&store).is_err(), "restored {table} {sql}");
        db.execute(&format!("DELETE FROM {table}"), []).unwrap();
    }
    assert!(Budget::restore(&store).is_ok());
}

#[test]
fn budget_spending_records_translate_a_legacy_session_continuation() {
    let (scratch, store) = fixture();
    let db = Connection::open(scratch.path().join("store.db")).unwrap();
    for reference in ["session-one", "session-two"] {
        db.execute(
            "INSERT INTO account_pin (pin_id, principal, conversation_hash, provider,
                pin_generation, affinity_model, account_id, credential_id, pin_mode,
                decision_id, created_at)
             VALUES (?1, 'session-owner:fixture', ?1, 'provider', 1, 'model', 'account',
                'credential', 'run_frozen', 'decision', 1)",
            [reference],
        )
        .unwrap();
        db.execute(
            "INSERT INTO account_admission (principal, admission_id, request_fingerprint,
                request_mode, decision_id, conversation_hash, provider, model, account_id,
                credential_id, pin_id, pin_generation, state, charged, request_bytes,
                request_bytes_estimated, committed_at, admission_valid_until, lease_valid_until,
                reply_json, run_id, started_at)
             VALUES ('session-owner:fixture', ?1, 'fp', 'admit', 'decision', ?2,
                'provider', 'model', 'account', 'credential', ?2, 1, 'started', 0, 0, 0, 1,
                100, 100, '{}', ?2, 1)",
            params![
                serde_json::to_string(&(reference, "same-id")).unwrap(),
                reference
            ],
        )
        .unwrap();
    }
    db.execute(
        "INSERT INTO account_continue (principal, selection_id, request_json, answer_json,
            run_id, admission_id, previous_decision_id)
         VALUES ('session-owner:fixture', 'selection', ?1, ?2, 'session-one', ?3, 'decision')",
        params![
            r#"{"routing_card_owner":"fixture-owner"}"#,
            r#"{"routing_code":"spend_limit_reached","detail":{"card_id":"fixture-card"}}"#,
            r#"["session-one","same-id"]"#
        ],
    )
    .unwrap();
    drop(db);
    drop(store);

    let store = open(&scratch);
    let budget = Budget::restore(&store).unwrap();
    let state = budget.0.lock().unwrap();
    assert!(state.approvals.other_issuer(
        &(
            r#"session:["fixture","session-one"]"#.into(),
            "same-id".into()
        ),
        None,
        "replacement"
    ));
    assert!(!state.approvals.other_issuer(
        &(
            r#"session:["fixture","session-two"]"#.into(),
            "same-id".into()
        ),
        None,
        "replacement"
    ));
}

#[tokio::test(start_paused = true)]
async fn budget_spending_records_keep_the_flight_after_the_waiter_leaves() {
    let (_scratch, store) = fixture();
    crate::account_state::initialize(&store).unwrap();
    let budget = Budget::restore(&store).unwrap();
    let key = ("runner:fixture".into(), "admission".into());
    let guard = Arc::new(budget.flight(&key).lock_owned().await);
    let (started, writer_started) = tokio::sync::oneshot::channel();
    let (resume, writer_resume) = mpsc::channel();
    let (settled, writer_settled) = tokio::sync::oneshot::channel();
    let mut started = Some(started);
    let exclusion = ReleaseExclusion {
        issuer: "fixture-owner".into(),
        hold_id: "hold".into(),
        principal: key.0.clone(),
        request_id: "request".into(),
        admission_id: key.1.clone(),
        written_at_ms: 1,
        retain_until_ms: 1_800_001,
    };
    let result = record_writer::queue(
        &store,
        AccountCommandKind::Release,
        &guard,
        move |cmd| {
            assert!(cmd.exclude_release(&exclusion)?);
            if let Some(started) = started.take() {
                started.send(()).unwrap();
                writer_resume.recv().unwrap();
            }
            Ok(())
        },
        move |result| {
            settled.send(result.clone()).unwrap();
        },
    )
    .unwrap();
    writer_started.await.unwrap();
    tokio::time::advance(std::time::Duration::from_secs(60)).await;
    assert!(!result.is_finished());
    drop(result);
    drop(guard);
    assert!(budget.flight(&key).try_lock().is_err());
    assert!(store
        .account_read(|tx| tx.load_spending_records())
        .unwrap()
        .exclusions()
        .is_empty());
    resume.send(()).unwrap();
    writer_settled.await.unwrap().unwrap();
    let flight = budget.flight(&key);
    let _next = flight.lock().await;
    assert_eq!(
        store
            .account_read(|tx| tx.load_spending_records())
            .unwrap()
            .exclusions()
            .len(),
        1
    );
}

#[test]
fn budget_spending_records_rollback_leaves_no_exclusion_in_working_state() {
    let (_scratch, store) = fixture();
    let result = crate::account_writer::execute(&store, AccountCommandKind::Release, |cmd| {
        assert!(cmd.exclude_release(&ReleaseExclusion {
            issuer: "fixture-owner".into(),
            hold_id: "hold".into(),
            principal: "runner:fixture".into(),
            request_id: "request".into(),
            admission_id: "admission".into(),
            written_at_ms: 1,
            retain_until_ms: 1_800_001,
        })?);
        Err::<(), _>(RouteStateStoreError::other("fixture rollback"))
    });
    assert!(result.unwrap_err().text.contains("fixture rollback"));
    let working = crate::account_writer::execute(&store, AccountCommandKind::Admit, |cmd| {
        Ok(cmd.spending_records()?.into_owned())
    })
    .unwrap();
    assert_eq!(working, SpendingRecords::default());
    Budget::restore(&store).unwrap();
    assert_eq!(
        crate::account_state::published_spending_records(&store).unwrap(),
        working
    );
}
