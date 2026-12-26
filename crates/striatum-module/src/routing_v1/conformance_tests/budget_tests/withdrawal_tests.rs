use super::*;

macro_rules! withdrawal_sample {
    ($name:literal) => {
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/fixtures/budget-card-wait-v1/withdraw-",
            $name,
            ".json"
        ))
    };
}

const PENDING: &str = withdrawal_sample!("pending");
const APPROVED: &str = withdrawal_sample!("approved");
const UNKNOWN: &str = withdrawal_sample!("unknown");
const OTHER_SPENDER: &str = withdrawal_sample!("other-spender");

fn sample_reply(sample: &str) -> Value {
    serde_json::from_str::<Value>(sample).unwrap()["reply"]["result"].clone()
}

fn pending() -> Value {
    json!({"decision":"pending","limit":limit(),"card_id":"fixture-card"})
}

/// Whether the release took anything back.
async fn cancel(runner: &Route, id: &str) -> bool {
    let (ty, response) = runner
        .call("route.account_release", &json!({"admission_id":id}))
        .await;
    assert_eq!(ty, FrameType::Response, "{response}");
    let release = &response["result"]["release"];
    assert_eq!(release["admission_id"], id, "{response}");
    if release["state"].is_null() {
        assert_eq!(release["lease_ended"], false, "{response}");
    }
    release["released"].as_bool().unwrap()
}

#[tokio::test]
async fn cancelled_run_withdraws_its_pending_card_once() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(pending()), Some(sample_reply(PENDING))],
    )
    .await;
    let id = "example-search";
    let (ty, answer) = runner.call("route.account_for", &request(id)).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["detail"]["card_id"], "fixture-card");
    no_admission(&subject, id);
    // Another runner may ask, but the card isn't its own.
    subject.harness().edit_config(|config| {
        config["runners"]
            .as_array_mut()
            .unwrap()
            .push(json!({"module":"other-runner"}));
    });
    let other = subject.harness().bind(reserved("other-runner"), None).await;
    assert!(!cancel(&other, id).await);
    assert_eq!(owner.calls.lock().unwrap().len(), 1);
    // There is no admission, but the card is gone. The second one finds nothing.
    assert!(cancel(&runner, id).await);
    assert!(!cancel(&runner, id).await);

    let calls = owner.calls.lock().unwrap();
    assert_eq!(
        calls.len(),
        2,
        "expected one verdict and one withdraw: {calls:?}"
    );
    assert_eq!(calls[0]["params"]["request_id"], id);
    assert_eq!(
        calls[1],
        serde_json::from_str::<Value>(PENDING).unwrap()["request"]
    );
    assert_eq!(
        crate::logging::take_operator_infos()
            .iter()
            .filter(|line| { line.contains("withdrew spending card") && line.contains(id) })
            .count(),
        1
    );
}

#[tokio::test]
async fn withdrawal_false_is_final_for_all_published_replies() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        [APPROVED, UNKNOWN, OTHER_SPENDER]
            .into_iter()
            .flat_map(|sample| [Some(pending()), Some(sample_reply(sample))])
            .collect(),
    )
    .await;
    let ids = [
        "fixture-approved",
        "fixture-unknown",
        "fixture-other-spender",
    ];
    for id in ids {
        assert_eq!(
            runner.call("route.account_for", &request(id)).await.0,
            FrameType::Error
        );
        assert!(!cancel(&runner, id).await);
        assert!(!cancel(&runner, id).await);
    }
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), ids.len() * 2, "{calls:?}");
    for (pair, id) in calls.chunks_exact(2).zip(ids) {
        assert_eq!(pair[0]["method"], "budget.verdict");
        assert_eq!(
            pair[1],
            json!({"method":"budget.withdraw","params":{"request_id":id}})
        );
    }
}

#[tokio::test]
async fn withdrawal_retries_a_missing_reply_once() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(pending()), None, None],
    )
    .await;
    let id = "fixture-withdraw-retry";
    assert_eq!(
        runner.call("route.account_for", &request(id)).await.0,
        FrameType::Error
    );
    cancel(&runner, id).await;
    cancel(&runner, id).await;
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3, "{calls:?}");
    assert_eq!(
        calls[1],
        json!({"method":"budget.withdraw","params":{"request_id":id}})
    );
    assert_eq!(calls[1], calls[2]);
}

#[tokio::test]
async fn run_finish_releases_its_hold_before_withdrawing_a_continuation_card() {
    let (subject, runner) = setup(true, false).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![
            Some(allow()),
            Some(pending()),
            Some(json!({"released":true})),
            Some(sample_reply(PENDING)),
        ],
    )
    .await;
    let id = "fixture-pending-continuation";
    let (_, continuation) = start_continuation(&runner, id).await;
    let (ty, answer) = runner.call("route.account_for", &continuation).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["detail"]["card_id"], "fixture-card");

    // A late cancellation of the initial grant must not cancel a later move
    // of the running job. Only run_finished can take back its card and hold.
    assert!(!cancel(&runner, id).await);
    assert_eq!(owner.calls.lock().unwrap().len(), 2);

    let finish =
        json!({"kind":"run_finished","event_id":"fixture-finished","admission_id":id,"run_id":id});
    let (ty, answer) = runner.call("route.account_observe", &finish).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["observation"]["bound"], true);
    runner.call("route.account_observe", &finish).await;
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 4, "{calls:?}");
    let continuation_id = format!("{id}:continue-1");
    assert_eq!(calls[1]["params"]["request_id"], continuation_id);
    assert_eq!(
        calls[2],
        json!({"method":"budget.release","params":{"hold_id":HOLD}})
    );
    assert_eq!(
        calls[3],
        json!({"method":"budget.withdraw","params":{"request_id":continuation_id}})
    );
}

#[tokio::test]
async fn releasing_an_unused_grant_gives_its_hold_back_once() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(allow()), Some(json!({"released":true}))],
    )
    .await;
    let id = "fixture-no-pending-card";
    assert_eq!(
        runner.call("route.account_for", &request(id)).await.0,
        FrameType::Response
    );
    let (_, answer) = runner
        .call("route.account_release", &json!({"admission_id":id}))
        .await;
    assert_eq!(
        answer["result"],
        json!({"release":{"admission_id":id,"state":"released","released":true,"lease_ended":true}})
    );
    cancel(&runner, id).await;
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(calls[0]["method"], "budget.verdict");
    assert_eq!(
        calls[1],
        json!({"method":"budget.release","params":{"hold_id":HOLD}})
    );
}

#[tokio::test]
async fn unexpected_media_ask_is_still_fail_open_but_its_card_is_withdrawn() {
    use cortexkit_role_budget::{Covers, MediaRule, MediaScope, Verdict};

    let (subject, runner) = setup(true, true).await;
    let ask = Verdict::Ask {
        rule: MediaRule::new_ask(MediaScope::Overall, Covers::Media).with_default(),
        card_id: "fixture-media-card".into(),
    };
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(json!(ask)), Some(sample_reply(PENDING))],
    )
    .await;
    let id = "fixture-unexpected-media-ask";
    let (ty, answer) = runner.call("route.account_for", &request(id)).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert!(answer["result"].get("budget_hold").is_none());
    cancel(&runner, id).await;
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(
        calls[1],
        json!({"method":"budget.withdraw","params":{"request_id":id}})
    );
}
