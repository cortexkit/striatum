use super::*;
use crate::routing_v1::describe::with_candidate_capabilities;
use cortexkit_role_routing::capabilities::COST_NOTHING_EXTRA;

#[tokio::test]
async fn caller_bearing_admit_replays_after_replacing_its_expected_pin() {
    let (subject, runner) = setup(true, false).await;
    let harness = subject.harness();
    let tracker = Provider::register(
        &harness,
        running_owner(),
        vec![Some(json!({"decision":"allow"})); 2],
    )
    .await;
    let first = runner
        .call("route.account_for", &caller_bearing("fixture-old-pin"))
        .await;
    assert_eq!(first.0, FrameType::Response, "{first:?}");
    let first = &first.1["result"];
    withdraw_credential(
        &subject,
        first["account"]["credential_id"].as_str().unwrap(),
    );

    let mut moved = caller_bearing("fixture-replaced-pin");
    moved["conversation_key"] = json!("fixture-old-pin");
    moved["mode"] = json!("admit");
    moved["expected_pin"] =
        json!({"id":first["pin"]["id"], "generation":first["pin"]["generation"]});
    let grant = runner.call("route.account_for", &moved).await;
    assert_eq!(grant.0, FrameType::Response, "{grant:?}");
    let replacement = &grant.1["result"];
    assert_ne!(
        replacement["account"]["credential_id"],
        first["account"]["credential_id"]
    );
    assert_ne!(replacement["pin"]["id"], first["pin"]["id"]);
    assert_eq!(tracker.calls.lock().unwrap().len(), 2);

    assert_eq!(runner.call("route.account_for", &moved).await, grant);
    assert_eq!(tracker.calls.lock().unwrap().len(), 2);

    let reopened = spend_kit_tests::reopen_checkpoint(&harness, "replaced-input-pin");
    let (fresh, runner) = setup_with_harness(reopened, true, false).await;
    let tracker = Provider::register(&fresh.harness(), running_owner(), vec![]).await;
    assert_eq!(runner.call("route.account_for", &moved).await, grant);

    let mut changed_pin = moved.clone();
    changed_pin["expected_pin"] = json!({"id":replacement["pin"]["id"],
        "generation":replacement["pin"]["generation"]});
    let mut changed_cost = moved.clone();
    changed_cost["cost"] = json!("nothing_extra");
    for changed in [changed_pin, changed_cost] {
        let reply = with_candidate_capabilities(
            &[COST_NOTHING_EXTRA],
            runner.call("route.account_for", &changed),
        )
        .await;
        assert_eq!(reply.0, FrameType::Error, "{reply:?}");
        assert_eq!(reply.1["code"], "admission_conflict", "{reply:?}");
    }
    assert!(tracker.calls.lock().unwrap().is_empty());
}
