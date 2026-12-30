use super::super::budget_request_vectors_tests::linked_run_request;
use super::*;

const C: &str = "credential-3";
const NEW_HOLD: &str = "fixture-retry-new-hold";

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

async fn vetoed_retry(key: &str) {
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
    let params = request(ID);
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
    vetoed_retry(A).await;
}

#[tokio::test]
async fn an_alternate_key_veto_can_retry_without_asking_the_limited_first_key() {
    vetoed_retry(B).await;
}

async fn withdraw_unanswered_key(allowed: bool) {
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
    let params = request(ID);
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
    withdraw_unanswered_key(false).await;
}

#[tokio::test]
async fn a_removed_unanswered_keys_hold_is_returned_before_search_resumes() {
    withdraw_unanswered_key(true).await;
}

#[tokio::test]
async fn a_finished_card_search_asks_the_reset_key_before_repeating_the_final_question() {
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
    let params = request(ID);
    let (ty, refused) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(refused["code"], "spend_limit_reached", "{refused}");
    let calls = owner.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 3);
    verify_question(&calls[0]["params"], ID, A);
    verify_question(&calls[1]["params"], ID, B);
    assert!(calls[2]["params"].get("card").is_none());

    let (fresh, runner) = final_question_tests::reopen(&harness).await;
    let owner = Provider::register(&fresh.harness(), strict_owner(), vec![Some(new_allow())]).await;
    let _later = crate::InjectedClock::set(now + 60_001);
    let (ty, granted) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{granted}");
    assert_eq!(granted["result"]["account"]["credential_id"], A);
    assert_eq!(granted["result"]["budget_hold"]["hold_id"], NEW_HOLD);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    verify_question(&calls[0]["params"], ID, A);
}

#[tokio::test]
async fn a_card_setting_change_does_not_conflict_with_an_unchanged_request() {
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
    let params = linked_run_request(&harness, ID).await;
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
