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
    let ((ty, answer), ()) = tokio::join!(runner.call("route.account_for", &params), async {
        owner.received.notified().await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_millis(300)).await;
        tokio::time::resume();
    });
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
