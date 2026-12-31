use super::super::wait_answer_tests::{assert_wait, capable, opted_in, tracked};
use super::*;

const REPLACEMENT: &str = "fixture-replacement-owner";

async fn tracker_as(subject: &KitSubject, module: &str, answers: Vec<Reply>) -> (Provider, Value) {
    let mut list = capable();
    list[0]["module_id"] = json!(module);
    let owner = Provider::script_with_binding_trace(
        &subject.harness(),
        list.clone(),
        answers,
        Some(BindingTrace::default()),
    )
    .await;
    (owner, list)
}

fn assert_owner_change(answer: (FrameType, Value), opted_in: bool) {
    if opted_in {
        assert_wait(answer);
    } else {
        let (ty, answer) = answer;
        assert_eq!(ty, FrameType::Error, "{answer}");
        assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
        assert!(answer["detail"]["retry_after_s"].is_null(), "{answer}");
        assert!(answer["detail"]["retry_after_ms"].is_null(), "{answer}");
        assert!(answer["detail"]["reset_at_ms"].is_null(), "{answer}");
    }
}

#[tokio::test]
async fn changed_owner_cannot_check_a_known_hold_even_after_tracker_reload() {
    for form in FORMS {
        for wait in [false, true] {
            let (subject, legacy) = setup(true, false).await;
            let runner = if wait {
                opted_in(&subject, true).await
            } else {
                legacy
            };
            let (a, _) = tracker_as(&subject, BUDGET_MODULE, vec![Reply::Now(allow())]).await;
            let (first, move_params) = start(&runner, form).await;
            assert_eq!(first["budget_hold"]["owner"], BUDGET_MODULE);
            assert_eq!(calls(&a).len(), 1);

            let (b, modules) = tracker_as(&subject, REPLACEMENT, vec![Reply::Now(allow())]).await;
            restart_with(&subject, &b, &modules);
            assert_owner_change(runner.call("route.account_for", &move_params).await, wait);
            assert!(calls(&b).is_empty(), "replacement saw {:?}", calls(&b));
            if form != Continue {
                no_admission(&subject, "fixture-moved");
            }

            let (same, _) = tracker_as(
                &subject,
                BUDGET_MODULE,
                vec![Reply::Now(allow()), Reply::Now(allow())],
            )
            .await;
            granted(&runner, form, &move_params).await;
            let asked = calls(&same);
            assert_eq!(asked.len(), 2, "{form:?}: {asked:?}");
            looks_for_hold(&asked[0]);
            assert_eq!(asked[1]["params"]["hold_id"], HOLD);
        }
    }
}

#[tokio::test]
async fn changed_owner_cannot_renew_or_release_a_saved_grant_but_replay_is_exact() {
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject, true).await;
    let (a, _) = tracker_as(&subject, BUDGET_MODULE, vec![Reply::Now(allow())]).await;
    let params = request(RUN);
    let first = granted(&runner, Reassign, &params).await;
    let (b, modules) = tracker_as(&subject, REPLACEMENT, vec![]).await;
    restart_with(&subject, &b, &modules);

    assert_eq!(granted(&runner, Reassign, &params).await, first);
    for bearing in [false, true] {
        let mut renew = under_pin("fixture-renew", "renew", &first);
        if bearing {
            renew["caller"] = json!({"runner":fixture::RUNNER_ONE});
        }
        assert_wait(runner.call("route.account_for", &renew).await);
        no_admission(&subject, "fixture-renew");
    }
    release(&runner, RUN).await;
    assert!(calls(&b).is_empty(), "replacement saw {:?}", calls(&b));
    assert_eq!(
        calls(&a).len(),
        1,
        "old endpoint is no longer available after reload"
    );
}

async fn release(runner: &Route, id: &str) {
    let (ty, body) = runner
        .call("route.account_release", &json!({"admission_id":id}))
        .await;
    assert_eq!(ty, FrameType::Response, "{body}");
    assert_eq!(body["result"]["release"]["released"], true, "{body}");
}

#[tokio::test]
async fn issuer_scopes_same_hold_text_for_two_admissions_in_one_conversation() {
    for reload in [false, true] {
        release_same_hold_text(reload).await;
    }
}

async fn release_same_hold_text(reload: bool) {
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject, true).await;
    let (a, _) = tracker_as(&subject, BUDGET_MODULE, vec![Reply::Now(allow())]).await;
    let first = granted(&runner, Reassign, &request(RUN)).await;
    let (b, _) = tracker_as(&subject, REPLACEMENT, vec![Reply::Now(allow())]).await;
    let next = "fixture-next-run";
    let mut params = request(next);
    params["conversation_key"] = json!(RUN);
    let second = granted(&runner, Reassign, &params).await;
    assert_eq!(
        first["budget_hold"]["hold_id"],
        second["budget_hold"]["hold_id"]
    );
    assert_eq!(first["budget_hold"]["owner"], BUDGET_MODULE);
    assert_eq!(second["budget_hold"]["owner"], REPLACEMENT);

    let (same, _) = tracker_as(&subject, BUDGET_MODULE, vec![Reply::Now(has_released())]).await;
    if reload {
        tracked(&subject).forget_holds_for_test();
    }
    release(&runner, RUN).await;
    assert_eq!(releases(&same), 1, "{:?}", calls(&same));
    let (same, _) = tracker_as(&subject, REPLACEMENT, vec![Reply::Now(has_released())]).await;
    release(&runner, next).await;
    assert_eq!(releases(&same), 1, "{:?}", calls(&same));
    assert_eq!(calls(&a).len(), 1);
    assert_eq!(calls(&b).len(), 1);
}

#[tokio::test]
async fn pending_card_stays_with_its_owner_but_an_unanswered_question_does_not_bind() {
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject, true).await;
    let (a, _) = tracker_as(&subject, BUDGET_MODULE, vec![Reply::Now(card()), SILENT]).await;
    let pending = request("fixture-pending");
    let unanswered = request("fixture-unanswered");
    assert_eq!(
        refused(&runner, Reassign, &pending).await["card_id"],
        "fixture-card"
    );
    assert_wait(runner.call("route.account_for", &unanswered).await);
    no_admission(&subject, "fixture-unanswered");

    let (b, _) = tracker_as(&subject, REPLACEMENT, vec![Reply::Now(allow())]).await;
    assert_wait(runner.call("route.account_for", &pending).await);
    no_admission(&subject, "fixture-pending");
    assert!(calls(&b).is_empty());
    let second = granted(&runner, Reassign, &unanswered).await;
    assert_eq!(second["budget_hold"]["owner"], REPLACEMENT);
    assert_eq!(calls(&b)[0]["params"]["request_id"], "fixture-unanswered");

    let (same, _) = tracker_as(&subject, BUDGET_MODULE, vec![Reply::Now(allow())]).await;
    assert_eq!(
        granted(&runner, Reassign, &pending).await["budget_hold"]["owner"],
        BUDGET_MODULE
    );
    assert_eq!(calls(&same), [calls(&a)[0].clone()]);
}

#[tokio::test]
async fn replacement_confirmed_during_settings_change_neither_reasks_nor_withdraws_card() {
    let _held_replies = HeldReplyTimeout::extend();
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject, true).await;
    let (respond, in_flight) = tokio::sync::oneshot::channel();
    let (a, modules) = tracker_as(&subject, BUDGET_MODULE, vec![Reply::Wait(in_flight)]).await;
    let (b, replacement) = tracker_as(&subject, REPLACEMENT, vec![]).await;
    let budget = tracked(&subject);
    budget.observe_catalog(&modules, Some(true), &a.consumer);
    let id = "fixture-pending-settings";
    let params = request(id);
    let (answer, ()) = tokio::join!(runner.call("route.account_for", &params), async {
        a.received.notified().await;
        subject.harness().replace_settings(|settings| {
            settings["model_limits"][fixture::HOLD_FIRST] = json!({"output_tokens": 4000});
        });
        budget.observe_catalog(&replacement, Some(true), &b.consumer);
        respond.send(card()).unwrap();
    });
    assert_wait(answer);
    assert_wait(runner.call("route.account_for", &params).await);
    no_admission(&subject, id);
    assert_eq!(calls(&a).len(), 1, "{:?}", calls(&a));
    assert!(calls(&b).is_empty(), "{:?}", calls(&b));
}

#[tokio::test]
async fn only_a_confirmed_withdrawal_lets_new_settings_ask_another_owner() {
    for withdrawal in [Some(false), None, Some(true)] {
        let mut held_replies = Some(HeldReplyTimeout::extend());
        let (subject, _) = setup(true, true).await;
        let runner = opted_in(&subject, true).await;
        let (respond, in_flight) = tokio::sync::oneshot::channel();
        let (retire, retiring) = tokio::sync::oneshot::channel();
        let (a, modules) = tracker_as(
            &subject,
            BUDGET_MODULE,
            vec![Reply::Wait(in_flight), Reply::Wait(retiring)],
        )
        .await;
        let (b, replacement) = tracker_as(&subject, REPLACEMENT, vec![Reply::Now(allow())]).await;
        let budget = tracked(&subject);
        budget.observe_catalog(&modules, Some(true), &a.consumer);
        let id = "fixture-withdrawing-settings";
        let params = request(id);
        let (answer, ()) = tokio::join!(runner.call("route.account_for", &params), async {
            a.received.notified().await;
            subject.harness().replace_settings(|settings| {
                settings["model_limits"][fixture::HOLD_FIRST] = json!({"output_tokens": 4000});
            });
            if withdrawal.is_none() {
                // The verdict has its deadline already. Let the unanswered withdrawal time out normally.
                drop(held_replies.take());
            }
            respond.send(card()).unwrap();
            a.received.notified().await;
            assert_eq!(calls(&a)[1]["method"], "budget.withdraw");
            budget.observe_catalog(&replacement, Some(true), &b.consumer);
            if let Some(withdrawn) = withdrawal {
                retire.send(json!({"withdrawn":withdrawn})).unwrap();
            } else {
                drop(retire);
            }
        });
        if withdrawal == Some(true) {
            assert_eq!(answer.0, FrameType::Response, "{answer:?}");
            assert_eq!(answer.1["result"]["budget_hold"]["owner"], REPLACEMENT);
            assert_eq!(calls(&b).len(), 1);
        } else {
            assert!(calls(&b).is_empty(), "{withdrawal:?}: {:?}", calls(&b));
            assert_wait(answer);
            assert_wait(runner.call("route.account_for", &params).await);
            assert!(calls(&b).is_empty());
            no_admission(&subject, id);
        }
    }
}

#[tokio::test]
async fn cached_card_replay_after_restart_does_not_ask_for_spending_or_cleanup() {
    check_saved_card("astrocyte", true).await;
    check_saved_card(BUDGET_MODULE, false).await;
}

async fn check_saved_card(issuer: &str, legacy: bool) {
    let (subject, _) = setup(true, false).await;
    let runner = opted_in(&subject, true).await;
    let (a, _) = tracker_as(
        &subject,
        issuer,
        vec![Reply::Now(no_hold()), Reply::Now(card()), SILENT],
    )
    .await;
    let (_, params) = start_continuation(&runner, RUN).await;
    let held = runner.call("route.account_for", &params).await;
    assert_eq!(held.0, FrameType::Response, "{}", held.1);
    assert_eq!(held.1["result"]["detail"]["card_id"], "fixture-card");
    assert_eq!(calls(&a).len(), 2);
    let unanswered_id = "fixture-unanswered-before-restart";
    let unanswered = request(unanswered_id);
    assert_wait(runner.call("route.account_for", &unanswered).await);
    no_admission(&subject, unanswered_id);

    let (b, _) = tracker_as(&subject, REPLACEMENT, vec![]).await;
    assert_eq!(runner.call("route.account_for", &params).await, held);
    assert_wait(
        runner
            .call("route.account_for", &again(Continue, &params, 1))
            .await,
    );
    assert!(calls(&b).is_empty());

    let copy = copied_store(&subject, "ownerless-pending-card");
    let rows = subject
        .harness()
        .store()
        .pending_continuation_cards()
        .unwrap();
    assert_eq!(rows.len(), 1);
    let saved: Value = serde_json::from_str(&rows[0].1.body_json).unwrap();
    assert_eq!(saved["routing_card_owner"], issuer);
    assert!(!rows[0].1.answer_json.contains("routing_card_owner"));
    if legacy {
        let db = rusqlite::Connection::open(copy.join("store.db")).unwrap();
        assert_eq!(db.execute("UPDATE account_continue SET request_json=json_remove(request_json, '$.routing_card_owner') WHERE json_extract(request_json, '$.routing_card_owner') = ?1", [issuer]).unwrap(), 1);
        assert_eq!(
            db.execute(
                "DELETE FROM spending_approval_issuer WHERE issuer = ?1",
                [issuer]
            )
            .unwrap(),
            1
        );
    }
    let reopened = Harness::from_template("ownerless-pending-card", &copy.join("store.db"));
    let (subject, _) = setup_with_harness(reopened, true, false).await;
    let harness = subject.harness();
    harness.credentials().lock().unwrap().spending_tracker =
        crate::routing_v1::budget::Budget::restore(harness.store()).unwrap();
    let runner = opted_in(&subject, true).await;
    let other = if legacy { REPLACEMENT } else { "astrocyte" };
    let (b, _) = tracker_as(&subject, other, vec![Reply::Now(allow())]).await;
    assert_eq!(runner.call("route.account_for", &params).await, held);
    let mut changed = params.clone();
    changed["exhausted"]["credential_id"] = json!("different-login");
    let (ty, answer) = runner.call("route.account_for", &changed).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "invalid_request", "{answer}");
    assert!(calls(&b).is_empty());
    let fresh = again(Continue, &params, 2);
    let retry = runner.call("route.account_for", &fresh).await;
    assert!(calls(&b).is_empty(), "replacement saw {:?}", calls(&b));
    assert_wait(retry);
    let grant = granted(&runner, Reassign, &unanswered).await;
    assert_eq!(grant["budget_hold"]["owner"], other);
    assert_eq!(calls(&b).len(), 1);
    assert_eq!(calls(&b)[0]["params"]["request_id"], unanswered_id);
    let (same, _) = tracker_as(
        &subject,
        issuer,
        vec![Reply::Now(no_hold()), Reply::Now(allow())],
    )
    .await;
    granted(&runner, Continue, &fresh).await;
    assert!(!calls(&same).is_empty());
}

fn copied_store(subject: &KitSubject, label: &str) -> cortexkit_test_support::ScratchDir {
    super::super::spend_kit_tests::copy_checkpoint(&subject.harness(), label)
}

#[tokio::test]
async fn malformed_saved_issuer_cannot_move_a_hold_to_the_legacy_owner() {
    check_invalid_issuers(&[json!(false), json!(42)]).await;
}

#[tokio::test]
async fn only_an_absent_issuer_can_default_to_the_legacy_owner() {
    check_invalid_issuers(&[json!(null), json!(""), json!("bad/id"), json!("..")]).await;
}

async fn check_invalid_issuers(owners: &[Value]) {
    for form in FORMS {
        let (subject, runner) = setup(true, false).await;
        let (original, _) = tracker_as(&subject, REPLACEMENT, vec![Reply::Now(allow())]).await;
        let (_, params) = start(&runner, form).await;
        assert_eq!(calls(&original).len(), 1);
        let copy = copied_store(&subject, "invalid-budget-issuer");
        let store = copy.join("store.db");
        for owner in owners {
            let db = rusqlite::Connection::open(&store).unwrap();
            assert_eq!(db.execute(
                "UPDATE account_admission SET reply_json=json_set(reply_json, '$.budget_hold.owner', json(?3)) WHERE principal=?1 AND admission_id=?2",
                [&principal(), RUN, &owner.to_string()],
            ).unwrap(), 1);
            drop(db);
            let reopened = Harness::from_template("invalid-budget-issuer", &store);
            let (fresh, _) = setup_with_harness(reopened, true, false).await;
            let reader = opted_in(&fresh, true).await;
            let (other, _) = tracker_as(
                &fresh,
                "astrocyte",
                vec![Reply::Now(allow()), Reply::Now(allow())],
            )
            .await;
            let answer = reader.call("route.account_for", &params).await;
            assert!(
                calls(&other).is_empty(),
                "{form:?}, issuer {owner}: {answer:?}"
            );
            assert_wait(answer);
        }
    }
}

#[tokio::test]
async fn invalid_saved_hold_cannot_be_replayed_or_released() {
    let (subject, runner) = setup(true, true).await;
    let (issuer, _) = tracker_as(&subject, REPLACEMENT, vec![Reply::Now(allow())]).await;
    let params = request(RUN);
    let first = granted(&runner, Reassign, &params).await;
    assert_eq!(first["budget_hold"]["owner"], REPLACEMENT);
    assert_eq!(calls(&issuer).len(), 1);
    let copy = copied_store(&subject, "broken-saved-issuer");
    let store = copy.join("store.db");
    let db = rusqlite::Connection::open(&store).unwrap();
    for (table, column) in [
        ("account_admission", "reply_json"),
        ("routing_v1_admission", "answer_json"),
    ] {
        let update = format!("UPDATE {table} SET {column}=json_set({column}, '$.budget_hold.owner', null) WHERE json_extract({column}, '$.budget_hold.owner')=?1");
        assert_eq!(db.execute(&update, [REPLACEMENT]).unwrap(), 1);
    }
    drop(db);
    let reopened = Harness::from_template("broken-saved-issuer", &store);
    let (fresh, _) = setup_with_harness(reopened, true, true).await;
    let reader = opted_in(&fresh, true).await;
    let (other, _) = tracker_as(&fresh, "astrocyte", vec![Reply::Now(has_released())]).await;
    let (ty, reply) = reader.call("route.account_for", &params).await;
    release(&reader, RUN).await;
    assert!(
        calls(&other).is_empty(),
        "wrong release: {:?}",
        calls(&other)
    );
    assert_eq!(ty, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "account_selection_unavailable", "{reply}");
}

#[tokio::test]
async fn expired_legacy_hold_still_identifies_astrocyte_after_store_reload() {
    let (subject, runner) = setup(true, false).await;
    let (old, _) = tracker_as(&subject, "astrocyte", vec![Reply::Now(allow())]).await;
    let (_, params) = start(&runner, Reassign).await;
    assert_eq!(calls(&old).len(), 1);

    let copy = copied_store(&subject, "legacy-budget-issuer");
    let store = copy.join("store.db");
    let conn = rusqlite::Connection::open(&store).unwrap();
    let changed = conn.execute(
        "UPDATE account_admission SET reply_json=json_remove(json_set(reply_json, '$.budget_hold.expires_at_ms', 1), '$.budget_hold.owner') WHERE principal=?1 AND admission_id=?2 AND json_extract(reply_json, '$.budget_hold.owner')='astrocyte'",
        [&principal(), RUN],
    ).unwrap();
    assert_eq!(changed, 1);
    drop(conn);

    let reopened = Harness::from_template("legacy-budget-issuer", &store);
    let (subject, _) = setup_with_harness(reopened, true, false).await;
    let runner = opted_in(&subject, true).await;
    let (b, _) = tracker_as(&subject, REPLACEMENT, vec![]).await;
    assert_wait(runner.call("route.account_for", &params).await);
    no_admission(&subject, "fixture-moved");
    assert!(calls(&b).is_empty());

    let (a, _) = tracker_as(
        &subject,
        "astrocyte",
        vec![Reply::Now(allow()), Reply::Now(allow())],
    )
    .await;
    granted(&runner, Reassign, &params).await;
    assert_eq!(calls(&a).len(), 2);
    looks_for_hold(&calls(&a)[0]);
    assert_eq!(calls(&a)[1]["params"]["hold_id"], HOLD);
}
