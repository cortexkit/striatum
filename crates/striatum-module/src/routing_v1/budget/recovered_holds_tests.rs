use serde_json::json;
use striatum_store::{AccountCommandKind, RecoveredRunHold};

use super::{release_order_tests::reservation, spending_records_tests::fixture, BudgetHold};

#[tokio::test]
async fn a_dropped_paid_flight_leaves_a_guard_until_the_recovered_hold_commits() {
    use super::{
        moves::HoldRejected,
        transport::send_tests::{provider, silent_consumer},
        Budget,
    };
    use std::{
        sync::{mpsc, Arc},
        time::Duration,
    };

    let (scratch, store) = fixture();
    let run: super::Key = ("runner:fixture".into(), "fixture-run".into());
    let work = (run.0.clone(), "fixture-renewal".into());
    let other = (run.0.clone(), "fixture-reassignment".into());
    let owner = "fixture-owner";
    let hold =
        BudgetHold::new("fixture-provisional-hold", crate::now_ms() + 60_000).with_owner(owner);
    let row = reservation(&store, &run.0, &run.1, json!({}));
    crate::account_writer::execute(&store, AccountCommandKind::Repair, move |tx| {
        tx.insert_admission(&row)
    })
    .unwrap();
    let budget = Budget::restore(&store).unwrap();
    let (consumer, _stream) = silent_consumer(&scratch).await;
    budget.replace_catalog(&json!([provider(owner, "running")]), &consumer);
    let endpoint = budget.1.endpoint().unwrap();

    let (entered, waiting) = tokio::sync::oneshot::channel();
    let mut entered = Some(entered);
    let (resume, blocked) = mpsc::channel();
    let occupied = store
        .enqueue_account_state_command(AccountCommandKind::Repair, move |_, _| {
            entered.take().unwrap().send(()).unwrap();
            blocked.recv_timeout(Duration::from_secs(8)).unwrap();
            Ok(())
        })
        .unwrap();
    waiting.await.unwrap();
    let marker = budget
        .accept_paid_recovery(&store, &run, &work, &hold, &endpoint, None, None)
        .ok()
        .unwrap();
    assert!(!budget.hold_owner_changed(&store, &run, &work, owner));
    assert!(budget.hold_owner_changed(&store, &run, &other, owner));
    assert!(matches!(
        budget.keep_for_run(&store, &run, &hold, None, None),
        Err(HoldRejected::OtherOwner)
    ));
    {
        let state = budget.0.lock().unwrap();
        assert!(state.provisional_hold(&hold));
        assert!(!state.holds.contains_key(&run));
    }
    drop(marker);
    let flight = budget.flight(&other);
    let retry = tokio::spawn({
        let (budget, store, run, flight) =
            (budget.clone(), store.clone(), run.clone(), flight.clone());
        async move {
            let turn = Arc::new(flight.lock_owned().await);
            budget.retry_run_hold(&store, &turn, &run).await
        }
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while !budget.0.lock().unwrap().unsaved_holds.contains_key(&run) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(store
        .account_read(|tx| Ok(tx.load_spending_records()?.recovered().is_empty()))
        .unwrap());
    retry.abort();
    assert!(retry.await.unwrap_err().is_cancelled());
    assert!(
        flight.try_lock().is_err(),
        "the save must keep the retry's flight"
    );
    resume.send(()).unwrap();
    occupied.wait().unwrap();
    let _turn = tokio::time::timeout(Duration::from_secs(2), flight.lock())
        .await
        .unwrap();
    let records = store.account_read(|tx| tx.load_spending_records()).unwrap();
    assert_eq!(
        records.recovered()[&run].hold_id.as_deref(),
        Some(hold.hold_id.as_str())
    );
    assert!(!budget.0.lock().unwrap().provisional_hold(&hold));
}

#[test]
fn closing_move_retains_all_possible_predecessors_without_overwriting_other_owners() {
    for used in [false, true] {
        let (_scratch, store) = fixture();
        let hold = |issuer| {
            BudgetHold::new("same-opaque-hold", crate::now_ms() + 60_000).with_owner(issuer)
        };
        let principal = "runner:fixture";
        let a = "fixture-owner-a";
        let b = "fixture-owner-b";
        let seed = reservation(&store, principal, "older-one", json!({}));
        let row = |id: &str, answer: serde_json::Value| {
            let mut row = seed.clone();
            row.admission_id = id.into();
            row.reply_json = answer.to_string();
            row
        };
        let mut unrelated = row("unrelated", json!({}));
        unrelated.conversation_hash = "unrelated-conversation".into();
        let mut moved = row("move", json!({"budget_hold":hold(a)}));
        moved.request_mode = "renew".into();
        let rows = [
            seed.clone(),
            row("older-two", json!({})),
            row("has-stored-hold", json!({"budget_hold":hold(b)})),
            row("has-recovered-hold", json!({})),
            unrelated,
            reservation(&store, "runner:other", "another-principal", json!({})),
            moved,
            row("newer", json!({})),
        ];
        let prior = RecoveredRunHold {
            run: (principal.into(), "has-recovered-hold".into()),
            issuer: b.into(),
            hold_id: Some("same-opaque-hold".into()),
            inherited: false,
            return_until_ms: None,
        };
        let expected = prior.clone();
        crate::account_writer::execute(&store, AccountCommandKind::Repair, move |tx| {
            let now = crate::now_ms() as i64;
            for row in &rows {
                tx.insert_admission(row)?;
                if row.admission_id != "move" || used {
                    tx.mark_admission_started(
                        &row.principal,
                        &row.admission_id,
                        Some("distinct-start"),
                        now,
                        false,
                    )?;
                }
            }
            tx.insert_recovered_run_hold(&prior)?;
            assert!(tx.run_has_other_hold_issuer(&(principal.into(), "older-one".into()), b));
            assert!(!tx.run_has_other_hold_issuer(&(principal.into(), "older-one".into()), a));
            assert!(!tx.run_has_other_hold_issuer(&(principal.into(), "unrelated".into()), b));
            if used {
                assert!(tx.mark_admission_finished(principal, "move", now)?);
            } else {
                assert!(tx.mark_admission_released(principal, "move", now)?);
            }
            assert!(tx.hold_in_use(principal, a, "same-opaque-hold"));
            Ok(())
        })
        .unwrap();
        let records = store.account_read(|tx| tx.load_spending_records()).unwrap();
        let rows = records.recovered();
        assert_eq!(rows.len(), 3, "{rows:?}");
        assert_eq!(rows[&expected.run], expected);
        for id in ["older-one", "older-two"] {
            let retained = &rows[&(principal.into(), id.into())];
            assert_eq!(retained.issuer, a);
            assert_eq!(retained.hold_id.as_deref(), Some("same-opaque-hold"));
        }
    }
}
