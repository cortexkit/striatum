use super::wait_answer_tests::{assert_wait, capable, opted_in, tracked};
use super::*;
use cortexkit_role_routing::SPEND_CHECK_WAIT_CONSUMER;

const DAMAGED: &[u8] = include_bytes!("../../../../fixtures/store-damaged-v1/request-refused.json");
pub(super) const DAMAGED_WITH_CAUSE: &[u8] =
    include_bytes!("../../../../fixtures/store-damaged-v1.1/request-refused.json");

pub(super) fn tracker_modules(known_limit: bool) -> Value {
    let mut modules = if known_limit {
        capable()
    } else {
        strict_owner()
    };
    modules[0]["module_id"] = json!("astrocyte");
    modules
}

pub(super) fn recorded_detail() -> Value {
    serde_json::from_slice::<Value>(DAMAGED_WITH_CAUSE).unwrap()["detail"].clone()
}

#[tokio::test]
async fn damaged_tracker_without_causes_is_no_verdict() {
    for known_limit in [true, false] {
        let (subject, legacy) = setup(true, true).await;
        let runner = opted_in(&subject, true).await;
        let owner = Provider::script_tracking_bindings(
            &subject.harness(),
            tracker_modules(known_limit),
            vec![Reply::RefuseWire(DAMAGED), Reply::RefuseWire(DAMAGED)],
        )
        .await;
        assert_eq!(tracked(&subject).may_go_on_without_verdict(), !known_limit);
        let id = "fixture-damaged-tracker";
        let answer = runner.call("route.account_for", &request(id)).await;
        if known_limit {
            assert_wait(answer);
            no_admission(&subject, id);
        } else {
            assert_eq!(answer.0, FrameType::Response, "{}", answer.1);
            assert!(answer.1["result"].get("budget_hold").is_none());
        }
        assert_eq!(owner.calls.lock().unwrap().len(), 1);

        let (ty, answer) = legacy
            .call(
                "route.account_for",
                &request("fixture-damaged-tracker-legacy"),
            )
            .await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        assert!(answer["result"].get("budget_hold").is_none());
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 2, "{calls:?}");
        assert!(calls.iter().all(|call| call["method"] == "budget.verdict"));
    }
}

#[tokio::test]
async fn damaged_tracker_causes_follow_only_cause_readers_on_both_surfaces() {
    let (subject, _) = setup(true, true).await;
    let harness = subject.harness();
    let reader = opted_in(&subject, true).await;
    let without_causes = bind_reader(
        &harness,
        fixture::RUNNER_ONE,
        &[SPEND_CHECK_WAIT_CONSUMER, FINAL_ON_RESUME],
    )
    .await;
    let owner = Provider::script_tracking_bindings(
        &harness,
        tracker_modules(true),
        (0..4)
            .map(|_| Reply::RefuseWire(DAMAGED_WITH_CAUSE))
            .collect(),
    )
    .await;
    for caller_bearing in [false, true] {
        for (binding, reads_causes) in [(&reader, true), (&without_causes, false)] {
            let id = format!("fixture-damage-{caller_bearing}-{reads_causes}");
            let mut params = request(&id);
            if caller_bearing {
                params["caller"] = json!({"runner":fixture::RUNNER_ONE});
            }
            let (ty, mut body) = binding.call("route.account_for", &params).await;
            let detail = body.as_object_mut().unwrap().remove("detail");
            assert_eq!(detail, reads_causes.then(recorded_detail));
            assert_wait((ty, body));
            no_admission(&subject, &id);
        }
    }
    assert_eq!(owner.calls.lock().unwrap().len(), 4);
}

#[tokio::test]
async fn damaged_tracker_does_not_settle_a_pending_card() {
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject, true).await;
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        tracker_modules(true),
        vec![
            Reply::Now(
                json!({"decision":"pending", "limit":limit(), "card_id":"fixture-damage-card"}),
            ),
            Reply::RefuseWire(DAMAGED_WITH_CAUSE),
            Reply::StrictRepeat {
                previous: Some(0),
                covered: allow(),
            },
        ],
    )
    .await;
    let id = "fixture-damage-open-card";
    let params = request(id);
    let pending = runner.call("route.account_for", &params).await;
    assert_eq!(pending.0, FrameType::Error, "{}", pending.1);
    assert_eq!(pending.1["detail"]["card_id"], "fixture-damage-card");
    assert_eq!(runner.call("route.account_for", &params).await, pending);
    no_admission(&subject, id);
    let (ty, approved) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{approved}");
    assert_eq!(approved["result"]["budget_hold"]["hold_id"], HOLD);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3, "{calls:?}");
    assert_eq!(calls[1], calls[0]);
    assert_eq!(calls[2], calls[0]);
}
