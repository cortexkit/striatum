use std::sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc,
};

use serde_json::json;
use striatum_core::route_state_store::{RouteStateStoreError, StoreErrorKind};
use striatum_store::{
    AccountAdmissionRow, AccountCommandKind, RecoveredRunHold, ReleaseExclusion,
    SqliteRouteStateStore, STATE_DIVERGED,
};

use super::{
    release::CommitHoldCheck, spending_records_tests::fixture, Budget, BudgetHold, Exposure, Key,
    ReturnHold,
};
use crate::account_state::{AccountCommand, ReleaseWrite};

const PRINCIPAL: &str = "runner:fixture";
const OWNER: &str = "fixture-owner";
const HOLD: &str = "fixture-hold";

fn key(principal: &str, id: &str) -> Key {
    (principal.to_owned(), id.to_owned())
}

fn hold() -> BudgetHold {
    BudgetHold::new(HOLD, crate::now_ms() + 60_000).with_owner(OWNER)
}

fn returning() -> ReturnHold {
    ReturnHold::new(hold(), Exposure::MayHaveBeenSent)
}

fn excluded(store: &SqliteRouteStateStore) -> bool {
    store
        .account_read(|tx| Ok(tx.load_spending_records()?.release_is_excluded(OWNER, HOLD)))
        .unwrap()
}

pub(super) fn reservation(
    store: &SqliteRouteStateStore,
    principal: &str,
    id: &str,
    reply: serde_json::Value,
) -> AccountAdmissionRow {
    store.with_writer_for_test(|conn| conn.execute(
        "INSERT INTO account_pin (pin_id, principal, conversation_hash, provider, pin_generation,
             affinity_model, account_id, credential_id, pin_mode, decision_id, created_at)
         VALUES (?1, ?2, 'other-conversation', 'provider', 1, 'model', 'account', 'credential', 'run_frozen', 'decision', 1)",
        [id, principal],
    )).unwrap();
    let now = crate::now_ms() as i64;
    AccountAdmissionRow {
        principal: principal.to_owned(),
        admission_id: id.to_owned(),
        request_fingerprint: "fixture-request".into(),
        request_mode: "admit".into(),
        decision_id: "decision".into(),
        conversation_hash: "other-conversation".into(),
        provider: "provider".into(),
        model: "model".into(),
        account_id: "account".into(),
        credential_id: "credential".into(),
        pin_id: id.to_owned(),
        pin_generation: 1,
        state: "reserved".into(),
        charged: false,
        request_bytes: 0,
        request_bytes_estimated: false,
        committed_at: now,
        admission_valid_until: now + 60_000,
        lease_valid_until: now + 60_000,
        reply_json: reply.to_string(),
        replay_cost_fact: None,
        run_id: None,
        started_at: None,
        started_late: false,
        released_at: None,
        finished_at: None,
        last_observed_at: None,
    }
}

#[tokio::test]
async fn release_exclusion_order_follows_the_writer_queue_when_a_batch_runs_again() {
    for grant_first in [false, true] {
        let (_scratch, store) = fixture();
        let row = reservation(
            &store,
            "runner:other",
            "successor",
            json!({"budget_hold":hold()}),
        );
        crate::account_state::initialize(&store).unwrap();
        let budget = Budget::restore(&store).unwrap();
        let admission = key(PRINCIPAL, "cleanup");
        let turn = Arc::new(budget.flight(&admission).lock_owned().await);
        let (entered, entered_rx) = tokio::sync::oneshot::channel();
        let (resume, resume_rx) = mpsc::channel();
        let mut entered = Some(entered);
        let blocked = store
            .enqueue_account_state_command(AccountCommandKind::Repair, move |_, _| {
                entered.take().unwrap().send(()).unwrap();
                let _ = resume_rx.recv();
                Ok(())
            })
            .unwrap();
        entered_rx.await.unwrap();

        let runs = Arc::new(AtomicUsize::new(0));
        let enqueue_grant = || {
            let runs = Arc::clone(&runs);
            let row = row.clone();
            let budget = budget.clone();
            let check_store = store.clone();
            let check = CommitHoldCheck::new(OWNER, Some(HOLD), None, true).unwrap();
            store
                .enqueue_account_state_command_with_error(
                    AccountCommandKind::Admit,
                    move |tx, state| {
                        runs.fetch_add(1, Ordering::Relaxed);
                        assert!(budget.0.lock().unwrap().release_excluded(
                            &check_store,
                            OWNER,
                            HOLD
                        ));
                        let mut cmd = AccountCommand::new(tx, state);
                        check.run(&cmd)?;
                        cmd.insert_admission(&row)?;
                        Ok::<_, super::AdmissionError>(())
                    },
                )
                .unwrap()
        };
        let first = grant_first.then(&enqueue_grant);
        let saving = tokio::spawn({
            let (store, budget, turn) = (store.clone(), budget.clone(), turn.clone());
            async move {
                budget
                    .exclude_unused(
                        &store,
                        &turn,
                        &admission,
                        "cleanup",
                        None,
                        returning(),
                        None,
                    )
                    .await
            }
        });
        while !budget
            .0
            .lock()
            .unwrap()
            .release_excluded(&store, OWNER, HOLD)
        {
            tokio::task::yield_now().await;
        }
        let grant = first.unwrap_or_else(enqueue_grant);

        let (diverged, diverged_rx) = tokio::sync::oneshot::channel();
        let (retry, retry_rx) = mpsc::channel();
        let mut diverged = Some(diverged);
        let last = store
            .enqueue_account_state_command(AccountCommandKind::Repair, move |_, _| {
                if let Some(diverged) = diverged.take() {
                    diverged.send(()).unwrap();
                    let _ = retry_rx.recv();
                    return Err(RouteStateStoreError::new(
                        StoreErrorKind::Diverged,
                        STATE_DIVERGED,
                    ));
                }
                Ok(())
            })
            .unwrap();
        resume.send(()).unwrap();
        diverged_rx.await.unwrap();
        assert!(!saving.is_finished());
        assert!(
            !excluded(&store),
            "the exclusion cannot publish from a rolled-back batch"
        );
        retry.send(()).unwrap();
        let receipt = saving.await.unwrap().unwrap();
        assert_eq!(receipt.is_some(), !grant_first);
        assert_eq!(grant.wait().is_ok(), grant_first);
        assert_eq!(runs.load(Ordering::Relaxed), 2);
        assert_eq!(excluded(&store), !grant_first);
        last.wait().unwrap();
        blocked.wait().unwrap();
        assert_eq!(store.account_writer_batch_sizes_for_test().last(), Some(&3));
        store.reload_account_state_for_test().unwrap();
        let after_reload =
            crate::account_writer::execute_with_error(&store, AccountCommandKind::Admit, |cmd| {
                CommitHoldCheck::new(OWNER, Some(HOLD), None, true)
                    .unwrap()
                    .run(cmd)
            });
        assert_eq!(after_reload.is_ok(), grant_first);
    }
}

#[tokio::test]
async fn release_exclusion_order_prevents_adopting_a_marked_hold() {
    let (_scratch, store) = fixture();
    let admission = key(PRINCIPAL, "cleanup");
    let run = key(PRINCIPAL, "run-that-looked-up-its-hold");
    let open_run = reservation(&store, &run.0, &run.1, json!({}));
    crate::account_writer::execute(&store, AccountCommandKind::Admit, move |cmd| {
        cmd.insert_admission(&open_run)
    })
    .unwrap();
    let budget = Budget::restore(&store).unwrap();
    let turn = Arc::new(budget.flight(&admission).lock_owned().await);
    assert!(budget
        .keep_for_run(&store, &run, &hold(), None, None)
        .is_ok());
    assert!(budget
        .exclude_unused(
            &store,
            &turn,
            &admission,
            "cleanup",
            None,
            returning(),
            None
        )
        .await
        .unwrap()
        .is_none());
    assert!(!excluded(&store), "recovery got the hold first");
    budget.0.lock().unwrap().holds.remove(&run);
    let extension = budget.pin_extension(&store, OWNER, HOLD).unwrap();
    assert!(budget
        .exclude_unused(
            &store,
            &turn,
            &admission,
            "cleanup",
            None,
            returning(),
            None
        )
        .await
        .unwrap()
        .is_none());
    assert!(
        !excluded(&store),
        "an outstanding extension still needs the hold"
    );
    drop(extension);

    let (resume, resume_rx) = mpsc::channel();
    let blocked = store
        .enqueue_account_state_command(AccountCommandKind::Repair, move |_, _| {
            let _ = resume_rx.recv();
            Ok(())
        })
        .unwrap();
    let saving = tokio::spawn({
        let (store, budget, turn) = (store.clone(), budget.clone(), turn.clone());
        async move {
            budget
                .exclude_unused(
                    &store,
                    &turn,
                    &admission,
                    "cleanup",
                    None,
                    returning(),
                    None,
                )
                .await
        }
    });
    while !budget
        .0
        .lock()
        .unwrap()
        .release_excluded(&store, OWNER, HOLD)
    {
        tokio::task::yield_now().await;
    }
    assert!(!excluded(&store), "the mark must precede the commit");
    assert!(matches!(
        budget.keep_for_run(&store, &run, &hold(), None, None),
        Err(super::HoldRejected::Excluded)
    ));
    assert!(budget.0.lock().unwrap().holds.get(&run).is_none());
    assert!(budget.pin_extension(&store, OWNER, HOLD).is_none());
    resume.send(()).unwrap();
    saving.await.unwrap().unwrap().unwrap().await.unwrap();
    blocked.wait().unwrap();
    assert!(excluded(&store));
}

#[test]
fn release_exclusion_order_honors_a_reloaded_inherited_use_and_scopes_unreadable_holds() {
    let (_scratch, store) = fixture();
    let inherited = reservation(
        &store,
        "session-owner:fixture",
        r#"["one","same-id"]"#,
        json!({}),
    );
    let unreadable = reservation(
        &store,
        PRINCIPAL,
        "unreadable",
        json!({"budget_hold": true}),
    );
    let excluded_id = |principal: &str, id: &str| ReleaseExclusion {
        principal: principal.to_owned(),
        issuer: OWNER.into(),
        hold_id: id.to_owned(),
        request_id: "release-attempt".into(),
        admission_id: id.to_owned(),
        written_at_ms: 1,
        retain_until_ms: 1_800_001,
    };
    crate::account_writer::execute(&store, AccountCommandKind::Admit, move |cmd| {
        cmd.insert_admission(&inherited)?;
        cmd.insert_admission(&unreadable)?;
        cmd.insert_recovered_run_hold(&RecoveredRunHold {
            run: key(r#"session:["fixture","one"]"#, "same-id"),
            issuer: OWNER.into(),
            hold_id: Some(HOLD.into()),
            inherited: true,
        })?;
        // A different session's row with the same public ID isn't associated
        // with the open admission above.
        cmd.insert_recovered_run_hold(&RecoveredRunHold {
            run: key(r#"session:["fixture","two"]"#, "same-id"),
            issuer: OWNER.into(),
            hold_id: Some("fixture-not-in-use".into()),
            inherited: true,
        })?;
        Ok(())
    })
    .unwrap();
    store.reload_account_state_for_test().unwrap();
    crate::account_writer::execute(&store, AccountCommandKind::Release, move |cmd| {
        assert!(cmd.hold_in_use("runner:other", OWNER, HOLD));
        assert_eq!(
            cmd.exclude_unused_hold(&excluded_id("runner:other", HOLD))?,
            ReleaseWrite::InUse
        );
        assert_eq!(
            cmd.exclude_unused_hold(&excluded_id(PRINCIPAL, "fixture-not-in-use"))?,
            ReleaseWrite::InUse
        );
        assert_eq!(
            cmd.exclude_unused_hold(&excluded_id("runner:other", "fixture-not-in-use"))?,
            ReleaseWrite::Saved
        );
        Ok(())
    })
    .unwrap();
    assert!(!excluded(&store));
}

#[test]
fn release_exclusion_order_matches_the_allocator_key_of_a_scoped_run() {
    let (_scratch, store) = fixture();
    let run = key(r#"session:["reserved:fixture","one"]"#, "same-id");
    let other = key(r#"session:["reserved:fixture","two"]"#, "same-id");
    let admission = reservation(
        &store,
        r#"session-owner:"reserved:fixture""#,
        r#"["one","same-id"]"#,
        json!({}),
    );
    let recovered = RecoveredRunHold {
        run: run.clone(),
        issuer: OWNER.into(),
        hold_id: Some(HOLD.into()),
        inherited: true,
    };
    crate::account_writer::execute(&store, AccountCommandKind::Admit, move |cmd| {
        cmd.insert_admission(&admission)?;
        cmd.insert_recovered_run_hold(&recovered)?;
        assert!(cmd.hold_in_use(PRINCIPAL, OWNER, HOLD));
        Ok(())
    })
    .unwrap();
    assert!(crate::account_state::spending_run_is_open(
        &store, &run.0, &run.1,
    ));
    assert!(!crate::account_state::spending_run_is_open(
        &store, &other.0, &other.1,
    ));
}
