use super::*;

async fn wait_for_warm_ups(owner: &Provider, count: usize) {
    let result = tokio::time::timeout(Duration::from_secs(2), async {
        while owner.warm_ups.lock().unwrap().len() < count {
            owner.warm_received.notified().await;
        }
    })
    .await;
    assert!(result.is_ok(), "owner did not receive warm-up {count}");
}

fn assert_owner_warning(reason: &str) {
    let lines = crate::logging::take_operator_warnings();
    let warnings: Vec<_> = lines
        .iter()
        .filter(|line| line.contains("WARN: budget/v1 owner unavailable"))
        .collect();
    assert_eq!(warnings.len(), 1, "{lines:?}");
    assert!(
        warnings[0].contains(&format!("reason={reason:?}")),
        "{lines:?}"
    );
}

#[tokio::test]
async fn new_owner_gets_one_status_call_before_any_verdict() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(&subject.harness(), running_owner(), vec![Some(allow())]).await;
    subject
        .harness()
        .credentials()
        .lock()
        .unwrap()
        .spending_tracker
        .replace_catalog(&running_owner(), &owner.consumer);
    wait_for_warm_ups(&owner, 1).await;
    assert!(owner.calls.lock().unwrap().is_empty());

    let (ty, answer) = runner
        .call("route.account_for", &request("fixture-warm-owner"))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["budget_hold"]["hold_id"], HOLD);
    assert_eq!(
        *owner.warm_ups.lock().unwrap(),
        [json!({"method":"spend.limits.status","params":{}})]
    );
    assert_eq!(owner.calls.lock().unwrap()[0]["method"], "budget.verdict");
}

#[tokio::test]
async fn same_owner_gaining_limits_known_warms_and_uses_a_new_binding() {
    let (subject, runner) = setup(true, true).await;
    let trace = BindingTrace::default();
    let allow = || Reply::Now(json!({"decision":"allow"}));
    let owner = Provider::script_with_binding_trace(
        &subject.harness(),
        running_owner(),
        vec![allow(), allow()],
        Some(trace.clone()),
    )
    .await;
    wait_for_warm_ups(&owner, 1).await;
    let (ty, answer) = runner
        .call("route.account_for", &request("fixture-before-limits-known"))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");

    let upgraded = unpriced_tests::owner_with(&["budget-limits-known/v1"]);
    subject
        .harness()
        .credentials()
        .lock()
        .unwrap()
        .spending_tracker
        .replace_catalog(&upgraded, &owner.consumer);
    wait_for_warm_ups(&owner, 2).await;
    let (ty, answer) = runner
        .call("route.account_for", &request("fixture-after-limits-known"))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");

    let trace = trace.lock().unwrap();
    let [warm_old, check_old, warm_new, check_new] = trace.as_slice() else {
        panic!("expected one warm-up and verdict on each binding: {trace:?}");
    };
    assert_eq!(warm_old.0, "spend.limits.status");
    assert_eq!(warm_new.0, "spend.limits.status");
    assert_eq!(check_old.0, "budget.verdict");
    assert_eq!(check_new.0, "budget.verdict");
    assert_eq!(warm_old.1, check_old.1);
    assert_eq!(warm_new.1, check_new.1);
    let legacy = json!(["open-spend-limit/v1"]);
    let capable = json!(["limits-known/v1", "open-spend-limit/v1"]);
    assert_eq!(warm_old.2, legacy);
    assert_eq!(check_old.2, legacy);
    assert_eq!(warm_new.2, capable);
    assert_eq!(check_new.2, capable);
    assert_ne!(warm_old.1, warm_new.1);
}

#[tokio::test]
async fn timed_out_verdict_warns_with_reason_and_warms_again() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![None, Some(allow())],
    )
    .await;
    wait_for_warm_ups(&owner, 1).await;
    let params = request("fixture-warm-after-timeout");
    let ((ty, answer), ()) = tokio::join!(
        runner.call("route.account_for", &params),
        owner.expire_verdict(),
    );
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert!(answer["result"].get("budget_hold").is_none());
    assert_owner_warning("timed_out");
    wait_for_warm_ups(&owner, 2).await;

    let (ty, answer) = runner
        .call("route.account_for", &request("fixture-warm-recovered"))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["budget_hold"]["hold_id"], HOLD);
    assert_eq!(owner.warm_ups.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn refused_verdict_warns_once_with_the_owners_code() {
    let (subject, runner) = setup(true, true).await;
    let _owner = Provider::script(
        &subject.harness(),
        running_owner(),
        vec![
            Reply::Refuse("owner_refused_test"),
            Reply::Refuse("not_permitted"),
        ],
    )
    .await;
    for id in ["fixture-warm-refused-first", "fixture-warm-refused-second"] {
        let (ty, answer) = runner.call("route.account_for", &request(id)).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        assert!(answer["result"].get("budget_hold").is_none());
    }
    assert_owner_warning("owner_refused_test");
}

async fn assert_paid_admission_without_budget_reply(id: &str, body: &'static [u8], reason: &str) {
    let (subject, runner) = setup(true, true).await;
    let owner =
        Provider::script(&subject.harness(), running_owner(), vec![Reply::Wire(body)]).await;
    let (ty, answer) = runner.call("route.account_for", &request(id)).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["account"]["method"], "apikey");
    assert!(answer["result"].get("budget_hold").is_none(), "{answer}");
    assert_owner_warning(reason);
    assert_eq!(owner.calls.lock().unwrap()[0]["method"], "budget.verdict");
}

#[tokio::test]
async fn body_refusal_warns_with_owner_code_and_admits_without_hold() {
    assert_paid_admission_without_budget_reply(
        "fixture-body-refusal",
        br#"{"code":"not_permitted","message":"Owner refused the request"}"#,
        "not_permitted",
    )
    .await;
}

#[tokio::test]
async fn bare_verdict_is_unreadable_and_admits_without_hold() {
    assert_paid_admission_without_budget_reply(
        "fixture-bare-verdict",
        br#"{"decision":"allow","hold_id":"not-an-envelope","hold_expires_at_ms":1900000000000}"#,
        "unreadable_answer",
    )
    .await;
}

#[tokio::test]
async fn verdict_with_extra_envelope_member_is_unreadable_and_admits_without_hold() {
    assert_paid_admission_without_budget_reply(
        "fixture-extra-envelope-member",
        br#"{"result":{"decision":"allow","hold_id":"not-a-sole-result","hold_expires_at_ms":1900000000000},"extra":true}"#,
        "unreadable_answer",
    )
    .await;
}

#[tokio::test]
async fn non_string_limit_reason_is_unreadable_and_admits_without_hold() {
    assert_paid_admission_without_budget_reply(
        "fixture-malformed-reason",
        br#"{"result":{"decision":"refuse","limit":{"scope":"overall","period":"day","limit_nanos":10000,"spent_nanos":10000,"resets_at_ms":1900000000000,"reason":17}}}"#,
        "unreadable_answer",
    )
    .await;
}

#[tokio::test]
async fn valid_limit_reason_is_forwarded_in_spending_refusal_detail() {
    let (subject, runner) = setup(true, true).await;
    let limit = json!({
        "scope":"overall", "period":"day", "limit_nanos":10000, "spent_nanos":10000,
        "resets_at_ms":EXPIRES, "reason":"totals_unsynced"
    });
    let _owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(json!({"decision":"refuse", "limit":limit}))],
    )
    .await;
    let id = "fixture-valid-limit-reason";
    let (ty, answer) = runner.call("route.account_for", &request(id)).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "spend_limit_reached", "{answer}");
    assert_eq!(answer["detail"], json!({"limit":limit}));
    no_admission(&subject, id);
}
