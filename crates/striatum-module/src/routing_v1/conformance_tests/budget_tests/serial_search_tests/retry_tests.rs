use super::super::budget_request_vectors_tests::linked_run_request;
use super::super::tracker_damage_tests::{recorded_detail, tracker_modules, DAMAGED_WITH_CAUSE};
use super::*;

const C: &str = "credential-3";
const NEW_HOLD: &str = "fixture-retry-new-hold";

#[tokio::test]
async fn restarted_unanswered_search_cannot_grant_without_tracker() {
    for caller_bearing in [false, true] {
        restart_without_tracker(caller_bearing).await;
    }
}

async fn restart_without_tracker(caller_bearing: bool) {
    let _deadline = RealVerdictDeadline::keep();
    let (subject, runner) = final_question_tests::computer_pair().await;
    let harness = subject.harness();
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![Reply::Now(own_limit(A)), Reply::Never],
    )
    .await;
    let params = on_account_surface(request(ID), caller_bearing);
    let (ty, waiting) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{waiting}");
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
    let saved = record(&harness, ID).unwrap();
    assert_eq!(saved.record.outcome, KeySearchOutcome::Outstanding);
    let connection = harness
        .credentials()
        .lock()
        .unwrap()
        .connection_file_path
        .clone();

    let (fresh, runner) = final_question_tests::reopen(&harness).await;
    let harness = fresh.harness();
    for offline in [false, true] {
        harness.credentials().lock().unwrap().connection_file_path =
            (!offline).then(|| connection.clone().unwrap());
        assert_eq!(record(&harness, ID), Some(saved.clone()));
        let (ty, answer) = runner.call("route.account_for", &params).await;
        no_admission(&fresh, ID);
        assert_eq!(ty, FrameType::Error, "offline={offline}: {answer}");
    }
    assert_eq!(record(&harness, ID), Some(saved));
}

#[tokio::test]
async fn damaged_tracker_leaves_the_saved_key_question_open() {
    for caller_bearing in [false, true] {
        keep_damaged_question_open(caller_bearing).await;
    }
}

async fn keep_damaged_question_open(caller_bearing: bool) {
    let (subject, _) = final_question_tests::computer_pair().await;
    final_question_tests::set_key_roster(&subject, true).await;
    let harness = subject.harness();
    let runner = bind_reader(
        &harness,
        fixture::RUNNER_ONE,
        &[WAIT, FINAL_ON_RESUME, "causes/v1"],
    )
    .await;
    let owner = Provider::script_tracking_bindings(
        &harness,
        tracker_modules(true),
        vec![
            Reply::Now(own_limit(A)),
            Reply::RefuseWire(DAMAGED_WITH_CAUSE),
            Reply::RefuseWire(DAMAGED_WITH_CAUSE),
        ],
    )
    .await;
    let params = on_account_surface(request(ID), caller_bearing);
    for (count, removed) in [(2, false), (3, true)] {
        if removed {
            // Routing still has to resolve the old question before it can ask
            // for a third key, even though the second key has been removed.
            withdraw_credential(&subject, B);
        }
        let (ty, answer) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{answer}");
        assert_eq!(answer["code"], "spend_check_unavailable", "{answer}");
        assert_eq!(answer["detail"], recorded_detail());
        no_admission(&subject, ID);
        let saved = record(&harness, ID).unwrap();
        assert_eq!(saved.record.outcome, KeySearchOutcome::Outstanding);
        assert_eq!(saved.record.outstanding.body.credential_id, B);
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), count, "{calls:?}");
        verify_question(&calls[1]["params"], ID, B);
        assert_eq!(calls[count - 1], calls[1]);
    }
}

fn new_allow() -> Value {
    let mut reply = allow();
    reply["hold_id"] = json!(NEW_HOLD);
    reply
}

fn rates(subject: &KitSubject, rate: f64) {
    pricing_tests::set_rates(
        subject,
        [Some(rate); 2],
        &[("rate.input", rate), ("rate.output", rate)],
    );
}

async fn vetoed_retry(key: &str, caller_bearing: bool) {
    let (subject, runner) = final_question_tests::computer_pair().await;
    let harness = subject.harness();
    rates(&subject, 1.0);
    let (answer, waiting) = tokio::sync::oneshot::channel();
    let mut replies = Vec::new();
    if key == B {
        replies.push(Reply::Now(own_limit(A)));
    }
    replies.extend([
        Reply::Wait(waiting),
        Reply::Now(json!({"released":true})),
        Reply::Now(new_allow()),
    ]);
    let owner = Provider::script(&harness, strict_owner(), replies).await;
    let params = on_account_surface(request(ID), caller_bearing);
    let count = if key == A { 1 } else { 2 };
    let ((ty, refused), ()) = tokio::join!(runner.call("route.account_for", &params), async {
        wait_for_calls(&owner, count).await;
        rates(&subject, 7.0);
        answer.send(allow()).unwrap();
    });
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(
        refused["code"], "account_selection_unavailable",
        "{refused}"
    );
    no_admission(&subject, ID);
    wait_for_release_dispatch(&owner.received, &owner.calls).await;

    let (ty, granted) = runner.call("route.account_for", &params).await;
    let calls = owner.calls.lock().unwrap();
    assert_eq!(ty, FrameType::Response, "{granted}; {calls:?}");
    assert_eq!(granted["result"]["budget_hold"]["hold_id"], NEW_HOLD);
    assert_eq!(granted["result"]["account"]["credential_id"], key);
    assert_eq!(calls.len(), count + 2, "{calls:?}");
    verify_question(&calls[count - 1]["params"], ID, key);
    assert_eq!(
        calls[count],
        json!({"method":"budget.release","params":{"hold_id":HOLD}})
    );
    verify_question(&calls[count + 1]["params"], ID, key);
    assert!(
        calls[count + 1]["params"]["est_cost_nanos"]
            .as_u64()
            .unwrap()
            > calls[count - 1]["params"]["est_cost_nanos"]
                .as_u64()
                .unwrap(),
        "{calls:?}"
    );
}

#[tokio::test]
async fn a_first_key_veto_can_retry_at_the_live_price() {
    for caller_bearing in [false, true] {
        vetoed_retry(A, caller_bearing).await;
    }
}

#[tokio::test]
async fn an_alternate_key_veto_can_retry_without_asking_the_limited_first_key() {
    for caller_bearing in [false, true] {
        vetoed_retry(B, caller_bearing).await;
    }
}

async fn withdraw_unanswered_key(allowed: bool, caller_bearing: bool) {
    let _deadline = RealVerdictDeadline::keep();
    let (subject, _) = final_question_tests::computer_pair().await;
    final_question_tests::set_key_roster(&subject, true).await;
    let harness = subject.harness();
    let runner = bind_reader(&harness, fixture::RUNNER_ONE, &[WAIT, FINAL_ON_RESUME]).await;
    let mut replies = vec![Reply::Now(own_limit(A)), Reply::Never];
    if allowed {
        replies.extend([Reply::Now(allow()), Reply::Now(json!({"released":true}))]);
    } else {
        replies.push(Reply::Now(own_limit(B)));
    }
    replies.push(Reply::Now(new_allow()));
    let owner = Provider::script(&harness, strict_owner(), replies).await;
    let params = on_account_surface(request(ID), caller_bearing);
    let (ty, waiting) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{waiting}");
    assert_eq!(waiting["code"], "spend_check_unavailable", "{waiting}");
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
    withdraw_credential(&subject, B);

    let (ty, granted) = runner.call("route.account_for", &params).await;
    let calls = owner.calls.lock().unwrap();
    assert_eq!(ty, FrameType::Response, "{granted}; {calls:?}");
    assert_eq!(granted["result"]["budget_hold"]["hold_id"], NEW_HOLD);
    assert_eq!(granted["result"]["account"]["credential_id"], C);
    verify_question(&calls[1]["params"], ID, B);
    assert_eq!(calls[2], calls[1]);
    if allowed {
        assert_eq!(
            calls[3],
            json!({"method":"budget.release","params":{"hold_id":HOLD}})
        );
    }
    assert_eq!(calls.len(), 4 + usize::from(allowed));
    verify_question(&calls.last().unwrap()["params"], ID, C);
}

#[tokio::test]
async fn a_removed_unanswered_key_must_refuse_before_search_resumes() {
    for caller_bearing in [false, true] {
        withdraw_unanswered_key(false, caller_bearing).await;
    }
}

#[tokio::test]
async fn a_removed_unanswered_keys_hold_is_returned_before_search_resumes() {
    for caller_bearing in [false, true] {
        withdraw_unanswered_key(true, caller_bearing).await;
    }
}

fn wider_limit(reset: u64) -> Value {
    let mut reply = own_limit(B);
    reply["limit"]["scope"] = json!("project");
    reply["limit"]["id"] = json!("fixture-project");
    reply["limit"]["resets_at_ms"] = json!(reset);
    reply
}

#[tokio::test]
async fn a_removed_finished_key_is_not_asked_in_the_retry_sweep() {
    for caller_bearing in [false, true] {
        removed_finished_key(caller_bearing).await;
    }
}

async fn removed_finished_key(caller_bearing: bool) {
    let (subject, runner) = final_question_tests::computer_pair().await;
    let harness = subject.harness();
    let first = own_limit(A);
    let owner = Provider::register(
        &harness,
        strict_owner(),
        vec![Some(first.clone()), Some(own_limit(B)), Some(new_allow())],
    )
    .await;
    let mut params = on_account_surface(request(ID), caller_bearing);
    params["card"] = json!("never");
    let (_, refused) = runner.call("route.account_for", &params).await;
    assert_eq!(refused["detail"]["limit"], first["limit"]);
    assert_eq!(
        record(&harness, ID).unwrap().record.outcome,
        KeySearchOutcome::Refused
    );
    withdraw_credential(&subject, B);

    let (ty, granted) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{granted}");
    assert_eq!(granted["result"]["account"]["credential_id"], A);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    verify_question(&calls[2]["params"], ID, A);
}

#[tokio::test]
async fn the_same_key_can_be_asked_after_its_memory_limit_resets() {
    for caller_bearing in [false, true] {
        same_key_after_reset(caller_bearing).await;
    }
}

async fn same_key_after_reset(caller_bearing: bool) {
    let now = crate::now_ms();
    let _clock = crate::InjectedClock::set(now);
    let (subject, runner) = final_question_tests::computer_pair().await;
    let harness = subject.harness();
    let (refuse, waiting) = tokio::sync::oneshot::channel();
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![Reply::Wait(waiting), Reply::Now(new_allow())],
    )
    .await;
    let mut params = on_account_surface(request(ID), caller_bearing);
    params["card"] = json!("never");
    let ((ty, refused), ()) = tokio::join!(runner.call("route.account_for", &params), async {
        wait_for_calls(&owner, 1).await;
        withdraw_credential(&subject, B);
        refuse.send(own_limit(A)).unwrap();
    });
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(refused["code"], "spend_limit_reached");
    assert!(record(&harness, ID).is_none());

    let _later = crate::InjectedClock::set(now + 60_001);
    let (ty, granted) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{granted}");
    assert_eq!(granted["result"]["account"]["credential_id"], A);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    verify_question(&calls[1]["params"], ID, A);
}

#[tokio::test]
async fn a_finished_wider_limit_outlives_the_first_keys_reset() {
    for caller_bearing in [false, true] {
        wider_limit_after_reset(caller_bearing).await;
    }
}

async fn wider_limit_after_reset(caller_bearing: bool) {
    let now = crate::now_ms();
    let _clock = crate::InjectedClock::set(now);
    let (subject, runner) = final_question_tests::computer_pair().await;
    let harness = subject.harness();
    let wider = wider_limit(now + 120_000);
    let owner = Provider::register(
        &harness,
        strict_owner(),
        vec![
            Some(own_limit(A)),
            Some(wider.clone()),
            Some(wider.clone()),
            Some(new_allow()),
        ],
    )
    .await;
    let mut params = on_account_surface(request(ID), caller_bearing);
    params["card"] = json!("never");
    let (_, refused) = runner.call("route.account_for", &params).await;
    assert_eq!(refused["detail"]["limit"], wider["limit"]);
    {
        let _later = crate::InjectedClock::set(now + 60_001);
        let (_, refused) = runner.call("route.account_for", &params).await;
        assert_eq!(refused["detail"]["limit"], wider["limit"]);
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[2], calls[1]);
    }
    let _later = crate::InjectedClock::set(now + 120_001);
    let (ty, granted) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{granted}");
    assert_eq!(granted["result"]["account"]["credential_id"], A);
}

#[tokio::test]
async fn a_wider_refusal_when_settling_a_removed_key_does_not_try_another() {
    for caller_bearing in [false, true] {
        settle_wider_refusal(caller_bearing).await;
    }
}

async fn settle_wider_refusal(caller_bearing: bool) {
    let _deadline = RealVerdictDeadline::keep();
    let (subject, runner) = final_question_tests::computer_pair().await;
    final_question_tests::set_key_roster(&subject, true).await;
    let harness = subject.harness();
    let wider = wider_limit(crate::now_ms() + 120_000);
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![
            Reply::Now(own_limit(A)),
            Reply::Never,
            Reply::Now(wider.clone()),
            Reply::Now(new_allow()),
        ],
    )
    .await;
    let mut params = on_account_surface(request(ID), caller_bearing);
    params["card"] = json!("never");
    let (ty, _) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error);
    withdraw_credential(&subject, B);

    let (ty, refused) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(refused["detail"]["limit"], wider["limit"]);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[2], calls[1]);
    no_admission(&subject, ID);
}

#[tokio::test]
async fn first_key_veto_blocks_new_asks_until_the_hold_is_returned() {
    for caller_bearing in [false, true] {
        first_veto_blocks_new_asks(caller_bearing).await;
    }
}

async fn first_veto_blocks_new_asks(caller_bearing: bool) {
    let (subject, runner) = final_question_tests::computer_pair().await;
    let harness = subject.harness();
    rates(&subject, 1.0);
    let (allow_answer, waiting) = tokio::sync::oneshot::channel();
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![Reply::Wait(waiting), Reply::Now(json!({"released":false}))],
    )
    .await;
    let params = on_account_surface(request(ID), caller_bearing);
    let ((ty, refused), ()) = tokio::join!(runner.call("route.account_for", &params), async {
        wait_for_calls(&owner, 1).await;
        rates(&subject, 7.0);
        allow_answer.send(allow()).unwrap();
    });
    assert_eq!(ty, FrameType::Error, "{refused}");
    wait_for_release_dispatch(&owner.received, &owner.calls).await;
    withdraw_credential(&subject, A);
    let owner = Provider::register(
        &harness,
        strict_owner(),
        vec![Some(json!({"released":true})), Some(new_allow())],
    )
    .await;

    let (ty, refused) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(
        *owner.calls.lock().unwrap(),
        [json!({"method":"budget.release","params":{"hold_id":HOLD}})]
    );
    no_admission(&subject, ID);
    let (ty, granted) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{granted}");
    assert_eq!(granted["result"]["account"]["credential_id"], B);
}

#[tokio::test]
async fn unused_release_marks_the_first_key_and_negotiates_each_retry() {
    for caller_bearing in [false, true] {
        for (first_capable, retry_capable) in [(true, true), (true, false), (false, false)] {
            let (subject, runner) = final_question_tests::computer_pair().await;
            let harness = subject.harness();
            rates(&subject, 1.0);
            let catalog = |capable| {
                if capable {
                    unused_release_owner(strict_owner())
                } else {
                    strict_owner()
                }
            };
            let (allow_answer, waiting) = tokio::sync::oneshot::channel();
            let owner = Provider::script(
                &harness,
                catalog(first_capable),
                vec![
                    Reply::Wait(waiting),
                    Reply::Now(json!({"released":false})),
                    Reply::Now(json!({"released":true})),
                    Reply::Now(new_allow()),
                ],
            )
            .await;
            let params = on_account_surface(request(ID), caller_bearing);
            let ((ty, refused), ()) =
                tokio::join!(runner.call("route.account_for", &params), async {
                    wait_for_calls(&owner, 1).await;
                    rates(&subject, 7.0);
                    allow_answer.send(allow()).unwrap();
                });
            assert_eq!(ty, FrameType::Error, "{refused}");
            wait_for_release_dispatch(&owner.received, &owner.calls).await;
            withdraw_credential(&subject, A);
            harness
                .credentials()
                .lock()
                .unwrap()
                .spending_tracker
                .replace_catalog(&catalog(retry_capable), &owner.consumer);

            let (ty, refused) = runner.call("route.account_for", &params).await;
            assert_eq!(ty, FrameType::Error, "{refused}");
            no_admission(&subject, ID);
            let (ty, granted) = runner.call("route.account_for", &params).await;
            assert_eq!(ty, FrameType::Response, "{granted}");
            assert_eq!(granted["result"]["account"]["credential_id"], B);

            let calls = owner.calls.lock().unwrap();
            assert_eq!(calls.len(), 4, "{calls:?}");
            verify_question(&calls[0]["params"], ID, A);
            // After A disappears there is no other key to search after B.
            assert_eq!(calls[3]["method"], "budget.verdict");
            assert_eq!(calls[3]["params"]["request_id"], ID);
            assert_eq!(calls[3]["params"]["credential_id"], B);
            for (call, capable) in [(1, first_capable), (2, retry_capable)] {
                assert_eq!(
                    calls[call],
                    unused_release_body(capable),
                    "call {call}: {calls:?}"
                );
            }
        }
    }
}

#[tokio::test]
async fn missing_return_receipt_unblocks_at_the_known_hold_expiry() {
    for caller_bearing in [false, true] {
        known_hold_expiry(caller_bearing).await;
    }
}

async fn known_hold_expiry(caller_bearing: bool) {
    let now = crate::now_ms();
    let _clock = crate::InjectedClock::set(now);
    let (subject, runner) = final_question_tests::computer_pair().await;
    let harness = subject.harness();
    rates(&subject, 1.0);
    let mut allowed = allow();
    allowed["hold_expires_at_ms"] = json!(now + 10_000);
    let (answer, waiting) = tokio::sync::oneshot::channel();
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![
            Reply::Now(own_limit(A)),
            Reply::Wait(waiting),
            Reply::Now(json!({"released":false})),
        ],
    )
    .await;
    let params = on_account_surface(request(ID), caller_bearing);
    let ((ty, refused), ()) = tokio::join!(runner.call("route.account_for", &params), async {
        wait_for_calls(&owner, 2).await;
        rates(&subject, 7.0);
        answer.send(allowed).unwrap();
    });
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(owner.calls.lock().unwrap().len(), 3);

    let (fresh, runner) = final_question_tests::reopen(&harness).await;
    let harness = fresh.harness();
    let owner = Provider::register(
        &harness,
        strict_owner(),
        vec![Some(json!({"released":false})), Some(new_allow())],
    )
    .await;
    {
        let _before = crate::InjectedClock::set(now + 69_999);
        let (ty, refused) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{refused}");
        assert_eq!(
            *owner.calls.lock().unwrap(),
            [json!({"method":"budget.release","params":{"hold_id":HOLD}})]
        );
    }
    let _after = crate::InjectedClock::set(now + 70_000);
    let (ty, granted) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{granted}");
    assert_eq!(granted["result"]["budget_hold"]["hold_id"], NEW_HOLD);
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn an_unanswered_question_expires_from_its_last_send_across_restart() {
    for caller_bearing in [false, true] {
        expire_unanswered_question(caller_bearing).await;
    }
}

async fn expire_unanswered_question(caller_bearing: bool) {
    let _deadline = RealVerdictDeadline::keep();
    let now = crate::now_ms();
    let _clock = crate::InjectedClock::set(now);
    let (subject, runner) = final_question_tests::computer_pair().await;
    let harness = subject.harness();
    let params = on_account_surface(request(ID), caller_bearing);
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![Reply::Now(own_limit(A)), Reply::Never, Reply::Never],
    )
    .await;
    assert_eq!(
        runner.call("route.account_for", &params).await.0,
        FrameType::Error
    );
    {
        let _retry = crate::InjectedClock::set(now + 20 * 60_000);
        assert_eq!(
            runner.call("route.account_for", &params).await.0,
            FrameType::Error
        );
    }
    let sent = owner.calls.lock().unwrap()[2].clone();
    assert_eq!(owner.calls.lock().unwrap()[1], sent);

    let (fresh, runner) = final_question_tests::reopen(&harness).await;
    let harness = fresh.harness();
    {
        let _before = crate::InjectedClock::set(now + 55 * 60_000 - 1);
        assert_eq!(
            runner.call("route.account_for", &params).await.0,
            FrameType::Error
        );
        no_admission(&fresh, ID);
    }
    let owner = Provider::register(&harness, strict_owner(), vec![Some(new_allow())]).await;
    let _after = crate::InjectedClock::set(now + 55 * 60_000);
    let (ty, granted) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{granted}");
    assert_eq!(granted["result"]["account"]["credential_id"], A);
    verify_question(&owner.calls.lock().unwrap()[0]["params"], ID, A);
}

async fn settle_now_free_key(allowed: bool, caller_bearing: bool) {
    let _deadline = RealVerdictDeadline::keep();
    let (subject, runner) = final_question_tests::computer_pair().await;
    let harness = subject.harness();
    rates(&subject, 1.0);
    let mut replies = vec![Reply::Now(own_limit(A)), Reply::Never];
    if allowed {
        replies.extend([Reply::Now(allow()), Reply::Now(json!({"released":true}))]);
    } else {
        replies.push(Reply::Now(own_limit(B)));
    }
    let owner = Provider::script(&harness, strict_owner(), replies).await;
    let mut params = on_account_surface(request(ID), caller_bearing);
    params["card"] = json!("never");
    assert_eq!(
        runner.call("route.account_for", &params).await.0,
        FrameType::Error
    );
    rates(&subject, 0.0);

    let (ty, granted) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{granted}");
    assert_eq!(granted["result"]["account"]["credential_id"], B);
    assert!(granted["result"]["budget_hold"].is_null());
    assert_eq!(
        runner.call("route.account_for", &params).await,
        (ty, granted)
    );
    assert!(record(&harness, ID).is_none());
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3 + usize::from(allowed));
    assert_eq!(calls[2], calls[1]);
    if allowed {
        assert_eq!(
            calls[3],
            json!({"method":"budget.release","params":{"hold_id":HOLD}})
        );
    }
}

#[tokio::test]
async fn a_question_for_a_now_free_key_is_settled_before_the_free_grant() {
    for caller_bearing in [false, true] {
        settle_now_free_key(true, caller_bearing).await;
    }
}

#[tokio::test]
async fn a_paid_refusal_does_not_block_the_now_free_key() {
    for caller_bearing in [false, true] {
        settle_now_free_key(false, caller_bearing).await;
    }
}

#[tokio::test]
async fn a_finished_card_search_repeats_the_final_question_even_after_the_limit_resets() {
    for caller_bearing in [false, true] {
        ask_reset_key(caller_bearing).await;
    }
}

async fn ask_reset_key(caller_bearing: bool) {
    let now = crate::now_ms();
    let _clock = crate::InjectedClock::set(now);
    let (subject, runner) = final_question_tests::computer_pair().await;
    let harness = subject.harness();
    let mut longer = own_limit(B);
    longer["limit"]["resets_at_ms"] = json!(now + 120_000);
    let owner = Provider::register(
        &harness,
        strict_owner(),
        vec![Some(own_limit(A)), Some(longer), Some(own_limit(A))],
    )
    .await;
    let params = on_account_surface(request(ID), caller_bearing);
    let (ty, refused) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(refused["code"], "spend_limit_reached", "{refused}");
    let final_ask = {
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        verify_question(&calls[0]["params"], ID, A);
        verify_question(&calls[1]["params"], ID, B);
        assert!(calls[2]["params"].get("card").is_none());
        calls[2].clone()
    };

    let (fresh, runner) = final_question_tests::reopen(&harness).await;
    let owner = Provider::register(&fresh.harness(), strict_owner(), vec![Some(new_allow())]).await;
    let _later = crate::InjectedClock::set(now + 60_001);
    let (ty, granted) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{granted}");
    assert_eq!(granted["result"]["account"]["credential_id"], A);
    assert_eq!(granted["result"]["budget_hold"]["hold_id"], NEW_HOLD);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0], final_ask);
}

#[tokio::test]
async fn a_card_setting_change_does_not_conflict_with_an_unchanged_request() {
    for caller_bearing in [false, true] {
        card_setting_change(caller_bearing).await;
    }
}

async fn card_setting_change(caller_bearing: bool) {
    let _deadline = RealVerdictDeadline::keep();
    let (subject, _) = final_question_tests::computer_pair().await;
    let harness = subject.harness();
    rates(&subject, 1.0);
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![
            Reply::Now(own_limit(A)),
            Reply::Never,
            Reply::Now(new_allow()),
        ],
    )
    .await;
    let params = on_account_surface(linked_run_request(&harness, ID).await, caller_bearing);
    let runner = bind_reader(&harness, fixture::RUNNER_ONE, &[WAIT, FINAL_ON_RESUME]).await;
    let (ty, waiting) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{waiting}");
    assert_eq!(waiting["code"], "spend_check_unavailable", "{waiting}");
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
    assert!(record(&harness, ID).unwrap().record.card_permitted);

    harness.replace_settings(|config| {
        config["purchased_credit_for"][fixture::SUBSCRIPTION_PROVIDER] = json!([fixture::SUMMARY]);
    });
    let (ty, granted) = runner.call("route.account_for", &params).await;
    let calls = owner.calls.lock().unwrap();
    assert_eq!(ty, FrameType::Response, "{granted}; {calls:?}");
    assert_eq!(granted["result"]["account"]["credential_id"], B);
    assert_eq!(granted["result"]["budget_hold"]["hold_id"], NEW_HOLD);
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[1], calls[2]);
}
