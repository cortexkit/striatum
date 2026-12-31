use super::*;
use cortexkit_role_routing::{
    errors::{Refusal, RefusalCode, SPEND_CHECK_UNAVAILABLE},
    SPEND_CHECK_WAIT_CONSUMER,
};

pub(super) fn assert_wait((ty, body): (FrameType, Value)) {
    assert_eq!(ty, FrameType::Error, "{body}");
    assert_eq!(body["code"], SPEND_CHECK_UNAVAILABLE, "{body}");
    assert!(
        body["message"]
            .as_str()
            .is_some_and(|text| !text.is_empty()),
        "{body}"
    );
    let fields = body.as_object().unwrap();
    assert_eq!(
        fields.len(),
        2,
        "the original error frame must omit detail: {body}"
    );
    let code = body["code"].as_str().unwrap();
    assert_eq!(
        Refusal::new(RefusalCode::parse(code), body["message"].as_str().unwrap()).wait_until_ms(),
        None
    );
}

pub(super) fn capable() -> Value {
    unpriced_tests::owner_with(&[
        "budget-limits-known/v1",
        cortexkit_role_budget::BUDGET_RUN_ESTIMATE_CAPABILITY,
        cortexkit_role_budget::BUDGET_STRICT_PLACEMENT_CAPABILITY,
    ])
}

pub(super) fn tracked(subject: &KitSubject) -> super::super::super::budget::Budget {
    subject
        .harness()
        .credentials()
        .lock()
        .unwrap()
        .spending_tracker
        .clone()
}

pub(super) async fn opted_in(subject: &KitSubject, strict: bool) -> Route {
    let mut capabilities = vec![SPEND_CHECK_WAIT_CONSUMER, "causes/v1"];
    if strict {
        capabilities.push(FINAL_ON_RESUME);
    }
    bind_reader(&subject.harness(), fixture::RUNNER_ONE, &capabilities).await
}

#[tokio::test]
async fn a_limits_owner_without_strict_placement_cannot_take_a_paid_question() {
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject, true).await;
    let modules = unpriced_tests::owner_with(&[cortexkit_role_budget::LIMITS_KNOWN_CAPABILITY]);
    let owner =
        Provider::script_tracking_bindings(&subject.harness(), modules, vec![Reply::Now(allow())])
            .await;
    let id = "fixture-inconsistent-owner";
    let params = request(id);
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert!(
        owner.calls.lock().unwrap().is_empty(),
        "unprotected placement: {answer}"
    );
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["detail"]["cause"], "spending_tracker_update_needed");
    no_admission(&subject, id);
    tracked(&subject).observe_catalog(&capable(), Some(true), &owner.consumer);
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(
        owner.calls.lock().unwrap()[0]["params"]["strict_placement"],
        true
    );
}

#[tokio::test]
async fn outage_error_leaves_admissions_unanswered_on_both_surfaces() {
    let (subject, legacy) = setup(true, true).await;
    let runner = opted_in(&subject, true).await;
    let modules = capable();
    let owner = Provider::script_with_binding_trace(
        &subject.harness(),
        modules.clone(),
        vec![Reply::Now(allow()), Reply::Now(allow())],
        Some(BindingTrace::default()),
    )
    .await;
    let budget = tracked(&subject);
    let mut stopped = modules.clone();
    stopped[0]["state"] = json!("stopped");
    budget.observe_catalog(&stopped, Some(true), &owner.consumer);

    let mut caller_bearing = request("fixture-wait-caller");
    caller_bearing["caller"] = json!({"runner":fixture::RUNNER_ONE});
    let requests = [request("fixture-wait-admit"), caller_bearing];
    for params in &requests {
        assert_wait(runner.call("route.account_for", params).await);
        no_admission(&subject, params["admission_id"].as_str().unwrap());
    }
    assert!(crate::logging::take_operator_warnings()
        .iter()
        .all(|line| !line.contains("proceeded without a spending verdict")));
    assert!(owner.calls.lock().unwrap().is_empty());

    let (ty, answer) = legacy
        .call("route.account_for", &request("fixture-wait-legacy"))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert!(answer["result"].get("budget_hold").is_none());
    let direct = subject.harness().bind(json!({"kind":"direct"}), None).await;
    let (ty, answer) = direct.call("route.account_for", &requests[0]).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "account_not_authorized", "{answer}");

    budget.observe_catalog(&modules, Some(true), &owner.consumer);
    for params in requests {
        let (ty, answer) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        assert_eq!(answer["result"]["budget_hold"]["hold_id"], HOLD, "{answer}");
        let (replay_ty, replay) = runner.call("route.account_for", &params).await;
        assert_eq!(replay_ty, FrameType::Response, "{replay}");
        let decision = answer["result"]["reason"]["decision_id"].as_str().unwrap();
        assert!(!decision.is_empty(), "{answer}");
        assert_eq!(replay["result"]["reason"]["decision_id"], decision);
        assert_eq!(
            replay["result"]["budget_hold"],
            answer["result"]["budget_hold"]
        );
    }
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn outage_error_leaves_the_same_continuation_selection_retryable() {
    let (subject, _) = setup(true, false).await;
    let runner = opted_in(&subject, true).await;
    let owner = Provider::script_with_binding_trace(
        &subject.harness(),
        capable(),
        vec![
            Reply::Now(allow()),
            Reply::Refuse("unavailable"),
            Reply::Now(allow()),
        ],
        Some(BindingTrace::default()),
    )
    .await;
    let (_, params) = start_continuation(&runner, "fixture-wait-continue").await;
    assert_wait(runner.call("route.account_for", &params).await);
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["kind"], "offer", "{answer}");
    let (replay_ty, replay) = runner.call("route.account_for", &params).await;
    assert_eq!(replay_ty, FrameType::Response, "{replay}");
    assert_eq!(replay, answer);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3, "{calls:?}");
    assert_eq!(calls[1]["params"]["hold_id"], HOLD, "{calls:?}");
    assert_eq!(calls[2]["params"]["hold_id"], HOLD, "{calls:?}");
}

#[tokio::test]
async fn superseded_placement_allow_cannot_become_an_unchecked_grant() {
    let _held_replies = HeldReplyTimeout::extend();
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject, true).await;
    let (answer_verdict, pending_verdict) = tokio::sync::oneshot::channel();
    let (answer_release, pending_release) = tokio::sync::oneshot::channel();
    let owner = Provider::script_with_binding_trace(
        &subject.harness(),
        capable(),
        vec![Reply::Wait(pending_verdict), Reply::Wait(pending_release)],
        Some(BindingTrace::default()),
    )
    .await;
    let budget = tracked(&subject);
    let id = "fixture-stale-placement";
    let params = request(id);
    let (answer, ()) = tokio::join!(runner.call("route.account_for", &params), async {
        owner.received.notified().await;
        budget.observe_catalog(&json!([]), Some(true), &owner.consumer);
        assert!(budget.may_go_on_without_verdict());
        let mut stale = allow();
        stale["limits"] = json!("none");
        answer_verdict.send(stale).unwrap();
    });
    assert_wait(answer);
    no_admission(&subject, id);
    owner.received.notified().await;
    assert_eq!(
        owner.calls.lock().unwrap()[1],
        json!({"method":"budget.release","params":{"hold_id":HOLD}})
    );
    answer_release.send(json!({"released":true})).unwrap();

    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert!(answer["result"].get("budget_hold").is_none(), "{answer}");
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
}
