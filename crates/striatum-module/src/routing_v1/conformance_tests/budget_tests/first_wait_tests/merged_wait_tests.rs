use super::{self as unsettled, super::*};
use cortexkit_role_routing::capabilities::COST_NOTHING_EXTRA;

#[tokio::test]
async fn a_granted_spending_choice_replays_after_reopen_but_changed_cost_conflicts() {
    let (subject, _) = setup(true, true).await;
    let runner = unsettled::opted_in(&subject).await;
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        wait_answer_tests::capable(),
        vec![Reply::Now(unsettled::wait(json!(450))), Reply::Now(allow())],
    )
    .await;
    let mut params = request("fixture-granted-choice");
    params["choice"] =
        unsettled::choice(runner.call("route.account_for", &params).await, Some(450));
    let granted = runner.call("route.account_for", &params).await;
    assert_eq!(granted.0, FrameType::Response, "{granted:?}");
    assert_eq!(owner.calls.lock().unwrap().len(), 2);

    let reopened = spend_kit_tests::reopen_checkpoint(&subject.harness(), "reopen-choice-grant");
    let (active, _) = setup_with_harness(reopened, true, true).await;
    let runner = unsettled::opted_in(&active).await;
    let owner = Provider::register(&active.harness(), wait_answer_tests::capable(), vec![]).await;
    assert_eq!(runner.call("route.account_for", &params).await, granted);
    let mut changed = params.clone();
    changed["cost"] = json!("nothing_extra");
    let (ty, reply) = crate::routing_v1::describe::with_candidate_capabilities(
        &[COST_NOTHING_EXTRA],
        runner.call("route.account_for", &changed),
    )
    .await;
    assert_eq!(ty, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "admission_conflict", "{reply}");
    assert_eq!(runner.call("route.account_for", &params).await, granted);
    assert!(owner.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn only_the_ordinary_quota_refusal_has_a_pool_reset_on_the_spending_wait_route() {
    let _deadline = RealVerdictDeadline::keep();
    const NOW: u64 = 1_800_000_000_000;
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, _) = setup(true, true).await;
    let runner = unsettled::opted_in(&subject).await;
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        wait_answer_tests::capable(),
        vec![Reply::Now(unsettled::wait(json!(450))), Reply::Never],
    )
    .await;
    let issued = runner
        .call("route.account_for", &request("fixture-reset-unsettled"))
        .await;
    assert!(issued.1["detail"].get("pool_reset").is_none(), "{issued:?}");
    unsettled::choice(issued, Some(450));

    let silent = request("fixture-reset-silent");
    let unavailable = {
        let mut pending = std::pin::pin!(runner.call("route.account_for", &silent));
        tokio::select! {
            reply = pending.as_mut() => reply,
            () = owner.expire_call(2) => pending.await,
        }
    };
    assert!(
        unavailable.1["detail"].get("pool_reset").is_none(),
        "{unavailable:?}"
    );
    wait_answer_tests::assert_wait(unavailable);

    crate::task_profile_refresh::reset_snapshot_for_test();
    let prices = runner
        .call("route.account_for", &request("fixture-reset-prices"))
        .await;
    crate::task_profile_refresh::publish_snapshot_for_test(Default::default());
    assert_eq!(prices.0, FrameType::Error, "{prices:?}");
    assert_eq!(prices.1["detail"]["cause"], "prices_pending", "{prices:?}");
    assert!(prices.1["detail"].get("pool_reset").is_none(), "{prices:?}");
    assert_eq!(owner.calls.lock().unwrap().len(), 2);

    let mut catalog = fixture::continue_catalog();
    catalog
        .accounts
        .retain(|account| account.account_id == "account-1");
    subject.configure_catalog(&catalog).await.unwrap();
    subject
        .configure_usage_reading("account-1", "five_hour", 100, NOW)
        .await
        .unwrap();
    let quota = runner
        .call("route.account_for", &request("fixture-reset-ordinary"))
        .await;
    assert_eq!(quota.0, FrameType::Error, "{quota:?}");
    assert_eq!(quota.1["code"], "account_pool_reserve_limited", "{quota:?}");
    assert_eq!(quota.1["detail"]["retry_after_s"], 900, "{quota:?}");
    assert_eq!(
        quota.1["detail"]["pool_reset"],
        json!({
            "accounts":1, "resets_at_ms":NOW + 150 * 60_000, "limit_window":"five_hour",
        }),
        "{quota:?}"
    );
}
