use super::{paid_extra_tests::is_marked, *};
use cortexkit_role_routing::capabilities::COST_NOTHING_EXTRA;

#[tokio::test]
async fn nothing_extra_uses_the_login_only_while_the_plan_pays() {
    for caller_bearing in [false, true] {
        check_nothing_extra(caller_bearing).await;
    }
}

async fn check_nothing_extra(caller_bearing: bool) {
    let (subject, runner) = setup(false, false).await;
    let tracker =
        Provider::register(&subject.harness(), running_owner(), vec![Some(allow())]).await;
    let mut restricted = on_account_surface(request("fixture-covered"), caller_bearing);
    restricted["cost"] = json!("nothing_extra");
    let admit = || async {
        crate::routing_v1::describe::with_candidate_capabilities(
            &[COST_NOTHING_EXTRA],
            runner.call("route.account_for", &restricted),
        )
        .await
    };

    readings(100.0);
    let control = on_account_surface(request("fixture-extra-control"), caller_bearing);
    let (kind, reply) = runner.call("route.account_for", &control).await;
    assert_eq!(kind, FrameType::Response, "{reply}");
    let paid = &reply["result"];
    assert_eq!(paid["account"]["account_id"], CREDIT_ACCOUNT, "{paid}");
    assert!(is_marked(paid));
    let refused = admit().await;
    assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
    assert_eq!(refused.1["code"], "account_pool_exhausted", "{}", refused.1);
    no_admission(&subject, "fixture-covered");

    readings_of(10.0, 100.0, 0, false);
    let (kind, reply) = admit().await;
    assert_eq!(kind, FrameType::Response, "{reply}");
    let covered = &reply["result"];
    assert_eq!(covered["account"], paid["account"]);
    assert!(!is_marked(covered));
    assert!(covered.get("budget_hold").is_none());
    assert_eq!(tracker.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_paid_extra_choice_cannot_grant_the_same_login_after_its_plan_resets() {
    for caller_bearing in [false, true] {
        check_paid_extra_choice_after_plan_reset(caller_bearing).await;
    }
}

async fn check_paid_extra_choice_after_plan_reset(caller_bearing: bool) {
    use first_wait_tests::{choice, opted_in, wait};

    let (subject, _) = setup(false, false).await;
    let runner = opted_in(&subject).await;
    let tracker = Provider::script_tracking_bindings(
        &subject.harness(),
        wait_answer_tests::capable(),
        vec![
            Reply::Now(wait(json!(613))),
            Reply::Now(wait(json!(614))),
            Reply::Now(allow()),
        ],
    )
    .await;
    readings(100.0);
    let id = "fixture-extra-choice";
    let mut params = on_account_surface(request(id), caller_bearing);
    let issued = choice(runner.call("route.account_for", &params).await, Some(613));
    assert_eq!(
        tracker.calls.lock().unwrap()[0]["params"]["credential_id"],
        "credential-1"
    );

    params["choice"] = issued.clone();
    assert_eq!(
        choice(runner.call("route.account_for", &params).await, Some(614)),
        issued
    );
    readings_of(10.0, 100.0, 0, false);
    assert_eq!(
        choice(runner.call("route.account_for", &params).await, Some(1000)),
        issued
    );
    no_admission(&subject, id);
    assert_eq!(tracker.calls.lock().unwrap().len(), 2);

    params.as_object_mut().unwrap().remove("choice");
    let (kind, reply) = runner.call("route.account_for", &params).await;
    assert_eq!(kind, FrameType::Response, "{reply}");
    assert_eq!(reply["result"]["account"]["credential_id"], "credential-1");
    assert!(!is_marked(&reply["result"]));
    assert!(reply["result"].get("budget_hold").is_none());
    assert_eq!(tracker.calls.lock().unwrap().len(), 2);
}
