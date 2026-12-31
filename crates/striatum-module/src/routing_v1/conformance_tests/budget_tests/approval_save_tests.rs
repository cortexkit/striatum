use super::account_change_tests::{started, under_pin};
use super::wait_answer_tests::{assert_wait, capable, opted_in, tracked};
use super::*;
use striatum_store::{AccountCommandKind, ApprovalIssuer};

fn card(id: &str) -> Value {
    json!({"decision":"pending", "limit":limit(), "card_id":id})
}

fn records(subject: &KitSubject) -> Vec<ApprovalIssuer> {
    subject
        .harness()
        .store()
        .account_read(|tx| {
            Ok(tx
                .load_spending_records()?
                .approvals()
                .values()
                .cloned()
                .collect())
        })
        .unwrap()
}

fn reject_saves(subject: &KitSubject, reject: bool) {
    let sql = if reject {
        "CREATE TRIGGER reject_approval BEFORE INSERT ON spending_approval_issuer
         BEGIN SELECT RAISE(FAIL, 'fixture approval failure'); END;"
    } else {
        "DROP TRIGGER reject_approval"
    };
    subject
        .harness()
        .store()
        .with_writer_for_test(|conn| conn.execute_batch(sql))
        .unwrap();
}

#[tokio::test]
async fn an_unexpected_ask_binds_until_its_issuer_confirms_withdrawal() {
    let _held_replies = HeldReplyTimeout::extend();
    for withdrawn in [false, true] {
        let (subject, _) = setup(true, true).await;
        let runner = opted_in(&subject, true).await;
        let id = "unexpected-model-card";
        let params = request(id);
        let (respond, reply) = tokio::sync::oneshot::channel();
        let ask = json!({"decision":"ask", "card_id":"unexpected-card", "rule":{
            "scope":"overall", "covers":"media", "mode":"ask"
        }});
        let owner = Provider::script_tracking_bindings(
            &subject.harness(),
            capable(),
            vec![Reply::Now(ask), Reply::Wait(reply)],
        )
        .await;
        let (answer, ()) = tokio::join!(runner.call("route.account_for", &params), async {
            loop {
                let notified = owner.received.notified();
                if owner.calls.lock().unwrap().len() == 2 {
                    break;
                }
                tokio::time::timeout(Duration::from_secs(30), notified)
                    .await
                    .unwrap();
            }
            assert_eq!(
                owner.calls.lock().unwrap()[1],
                json!({"method":"budget.withdraw","params":{"request_id":id}})
            );
            let rows = records(&subject);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].key.card_id, "unexpected-card");
            respond.send(json!({"withdrawn":withdrawn})).unwrap();
        });
        assert_wait(answer);
        assert_eq!(records(&subject).is_empty(), withdrawn);
        no_admission(&subject, id);

        let harness = subject.harness();
        let mut replacement = capable();
        replacement[0]["module_id"] = json!("replacement-approval-owner");
        let other =
            Provider::script_tracking_bindings(&harness, replacement, vec![Reply::Now(allow())])
                .await;
        if withdrawn {
            let (ty, answer) = runner.call("route.account_for", &params).await;
            assert_eq!(ty, FrameType::Response, "{answer}");
            assert_eq!(other.calls.lock().unwrap().len(), 1);
        } else {
            assert_wait(runner.call("route.account_for", &params).await);
            // Removing the connection must not let the direct allocator spend
            // on work whose question already opened a card.
            harness.credentials().lock().unwrap().connection_file_path = None;
            assert_wait(runner.call("route.account_for", &params).await);
            assert!(other.calls.lock().unwrap().is_empty());
            no_admission(&subject, id);
        }
    }
}

#[tokio::test]
async fn a_renewal_inherits_the_unresolved_card_of_its_run() {
    let _held_replies = HeldReplyTimeout::extend();
    let (subject, runner) = setup(true, false).await;
    let (release, outstanding) = tokio::sync::oneshot::channel();
    let owner = Provider::script(
        &subject.harness(),
        searching_owner(),
        vec![Reply::Now(allow()), Reply::Wait(outstanding)],
    )
    .await;
    let first = started(&runner).await;
    let pending = under_pin("card-opening-renewal", "renew", &first);
    let allowed = under_pin("card-inheriting-renewal", "renew", &first);
    let ((ty, answer), ()) = tokio::join!(runner.call("route.account_for", &allowed), async {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let notified = owner.received.notified();
                if owner.calls.lock().unwrap().len() == 2 {
                    break;
                }
                notified.await;
            }
        })
        .await
        .unwrap();
        // The script handles one request at a time per connection. Restart
        // the connection to the same module while its old reply is in flight.
        let opened = Provider::script(
            &subject.harness(),
            searching_owner(),
            vec![Reply::Now(card("renewal-card"))],
        )
        .await;
        let (ty, answer) = runner.call("route.account_for", &pending).await;
        assert_eq!(ty, FrameType::Error, "{answer}");
        assert_eq!(answer["detail"]["card_id"], "renewal-card", "{answer}");
        assert_eq!(opened.calls.lock().unwrap().len(), 1);
        tracked(&subject).replace_catalog(&searching_owner(), &owner.consumer);
        release.send(allow()).unwrap();
    });
    assert_eq!(ty, FrameType::Response, "{answer}");
    let rows = records(&subject);
    let calls = owner.calls.lock().unwrap();
    let request_id = calls[1]["params"]["request_id"].as_str().unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row.key.card_id == "renewal-card"
        && row.key.issuer == BUDGET_MODULE
        && row.spending_request_id.as_deref() == Some(request_id)));
    assert!(rows
        .iter()
        .any(|row| row.key.admission_id == "card-opening-renewal"
            && row.run_admission_id.as_deref() == Some(request_id)));
    assert!(rows
        .iter()
        .any(|row| row.key.admission_id == "card-inheriting-renewal"));
}

#[tokio::test]
async fn a_continuation_card_and_its_replay_roll_back_together() {
    let (subject, _) = setup(true, false).await;
    let runner = opted_in(&subject, true).await;
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        capable(),
        vec![
            Reply::Now(allow()),
            Reply::Now(card("continue-card")),
            Reply::Now(card("continue-card")),
        ],
    )
    .await;
    let (_, params) = start_continuation(&runner, "run-with-card").await;
    let harness = subject.harness();
    harness
        .store()
        .with_writer_for_test(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER reject_approval_replay BEFORE INSERT ON account_continue
         BEGIN SELECT RAISE(FAIL, 'fixture replay failure'); END;",
            )
        })
        .unwrap();
    assert_wait(runner.call("route.account_for", &params).await);
    assert!(records(&subject).is_empty());
    assert!(harness
        .store()
        .pending_continuation_cards()
        .unwrap()
        .is_empty());
    harness
        .store()
        .with_writer_for_test(|conn| conn.execute_batch("DROP TRIGGER reject_approval_replay"))
        .unwrap();
    let answer = runner.call("route.account_for", &params).await;
    assert_eq!(answer.0, FrameType::Response, "{}", answer.1);
    assert_eq!(answer.1["result"]["detail"]["card_id"], "continue-card");
    assert_eq!(records(&subject).len(), 1);
    assert_eq!(
        harness.store().pending_continuation_cards().unwrap().len(),
        1
    );
    assert_eq!(runner.call("route.account_for", &params).await, answer);
    assert_eq!(owner.calls.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn a_displaced_continuation_saves_its_card_without_replay() {
    let _held_replies = HeldReplyTimeout::extend();
    let (subject, _) = setup(true, false).await;
    let runner = opted_in(&subject, true).await;
    let mut replacement = capable();
    replacement[0]["module_id"] = json!("replacement-approval-owner");
    let other =
        Provider::script_tracking_bindings(&subject.harness(), replacement.clone(), vec![]).await;
    let (respond, reply) = tokio::sync::oneshot::channel();
    let issuer = Provider::script_tracking_bindings(
        &subject.harness(),
        capable(),
        vec![Reply::Now(allow()), Reply::Wait(reply)],
    )
    .await;
    let (_, params) = start_continuation(&runner, "run-with-displaced-card").await;
    let (answer, ()) = tokio::join!(runner.call("route.account_for", &params), async {
        loop {
            let notified = issuer.received.notified();
            if issuer.calls.lock().unwrap().len() == 2 {
                break;
            }
            tokio::time::timeout(Duration::from_secs(30), notified)
                .await
                .unwrap();
        }
        tracked(&subject).observe_catalog(&replacement, Some(true), &other.consumer);
        respond.send(card("late-continuation-card")).unwrap();
    });
    assert_wait(answer);
    assert_wait(runner.call("route.account_for", &params).await);
    assert!(other.calls.lock().unwrap().is_empty());
    let rows = records(&subject);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].key.issuer, BUDGET_MODULE);
    assert_eq!(rows[0].key.card_id, "late-continuation-card");
    assert!(subject
        .harness()
        .store()
        .pending_continuation_cards()
        .unwrap()
        .is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn card_waits_for_a_writer_held_past_the_verdict_deadline() {
    let (subject, runner) = setup(true, true).await;
    let (respond, reply) = tokio::sync::oneshot::channel();
    let owner = Provider::script(
        &subject.harness(),
        running_owner(),
        vec![Reply::Wait(reply)],
    )
    .await;
    let id = "approval-before-reply";
    let params = request(id);
    let call = runner.call("route.account_for", &params);
    tokio::pin!(call);
    tokio::select! {
        _ = owner.received.notified() => {},
        answer = &mut call => panic!("no verdict requested: {answer:?}"),
    }
    // The question reached its owner before any issuer was recorded.
    assert!(records(&subject).is_empty());
    let (paused, waiting) = tokio::sync::oneshot::channel();
    let (resume, wait_for_resume) = std::sync::mpsc::channel();
    let mut paused = Some(paused);
    let harness = subject.harness();
    let write = harness
        .store()
        .enqueue_account_state_command(AccountCommandKind::Repair, move |_, _| {
            if let Some(paused) = paused.take() {
                paused.send(()).unwrap();
                wait_for_resume.recv().unwrap();
            }
            Ok(())
        })
        .unwrap();
    waiting.await.unwrap();
    respond.send(card("first-card")).unwrap();
    let early = tokio::time::timeout(Duration::from_millis(450), &mut call).await;
    let visible_while_paused = records(&subject);
    resume.send(()).unwrap();
    assert!(
        early.is_err(),
        "pending reply escaped its writer: {early:?}"
    );
    assert!(visible_while_paused.is_empty());
    let (ty, answer) = call.await;
    write.wait().unwrap();
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["detail"]["card_id"], "first-card", "{answer}");
    let rows = records(&subject);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].key.issuer, BUDGET_MODULE);
    assert_eq!(rows[0].key.admission_id, id);
    assert_eq!(rows[0].spending_request_id.as_deref(), Some(id));
    no_admission(&subject, id);
}

#[tokio::test]
async fn a_failed_save_hides_the_card_and_the_next_attempt_saves_before_sending() {
    let _held_replies = HeldReplyTimeout::extend();
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject, true).await;
    let id = "failed-card-save";
    let params = request(id);
    let (respond, reply) = tokio::sync::oneshot::channel();
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        capable(),
        vec![Reply::Now(card("unseen-card")), Reply::Wait(reply)],
    )
    .await;
    reject_saves(&subject, true);
    for _ in 0..2 {
        assert_wait(runner.call("route.account_for", &params).await);
        assert_eq!(owner.calls.lock().unwrap().len(), 1);
        assert!(records(&subject).is_empty());
        no_admission(&subject, id);
    }
    let copy = spend_kit_tests::copy_checkpoint(&subject.harness(), "before-card-save");
    reject_saves(&subject, false);
    let (answer, ()) = tokio::join!(runner.call("route.account_for", &params), async {
        // The first notification may still be available from the failed save.
        loop {
            let notified = owner.received.notified();
            if owner.calls.lock().unwrap().len() == 2 {
                break;
            }
            tokio::time::timeout(Duration::from_secs(30), notified)
                .await
                .unwrap();
        }
        let rows = records(&subject);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].key.card_id, "unseen-card");
        respond.send(card("unseen-card")).unwrap();
    });
    assert_eq!(answer.1["detail"]["card_id"], "unseen-card");

    // A restart before the save cannot tell the unseen card from an unanswered
    // question. The replacement can open another card; the first card was never withdrawn.
    let conn = rusqlite::Connection::open(copy.join("store.db")).unwrap();
    conn.execute_batch("DROP TRIGGER reject_approval").unwrap();
    drop(conn);
    let reopened = Harness::from_template("before-card-save", &copy.join("store.db"));
    let (fresh, _) = setup_with_harness(reopened, true, true).await;
    let harness = fresh.harness();
    harness.credentials().lock().unwrap().spending_tracker =
        crate::routing_v1::budget::Budget::restore(harness.store()).unwrap();
    assert!(records(&fresh).is_empty());
    let runner = opted_in(&fresh, true).await;
    let mut stopped = capable();
    stopped[0]["state"] = json!("stopped");
    let absent = Provider::script_tracking_bindings(&harness, stopped.clone(), vec![]).await;
    tracked(&fresh).observe_catalog(&stopped, Some(true), &absent.consumer);
    assert_wait(runner.call("route.account_for", &params).await);
    assert!(absent.calls.lock().unwrap().is_empty());
    no_admission(&fresh, id);
    let mut replacement = capable();
    replacement[0]["module_id"] = json!("replacement-approval-owner");
    let other = Provider::script_tracking_bindings(
        &harness,
        replacement,
        vec![Reply::Now(card("replacement-card"))],
    )
    .await;
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["detail"]["card_id"], "replacement-card", "{answer}");
    let calls = other.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["params"]["request_id"], id);
    assert!(!calls[0].to_string().contains("unseen-card"));
    assert_eq!(records(&fresh)[0].key.issuer, "replacement-approval-owner");
}
