use super::*;

use cortexkit_role_routing::capabilities::COST_NOTHING_EXTRA;

use crate::routing_v1::conformance_tests::{
    declare_fixture_decision_accounts, publish_fixture_providers,
};
use crate::routing_v1::describe::with_candidate_capabilities;

fn covered(mut request: Value) -> Value {
    request["cost"] = json!("nothing_extra");
    request
}

fn grant(reply: &(FrameType, Value), tier: &str, credential: &str, paid: bool) {
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    let result = &reply.1["result"];
    assert_eq!(result["service_tier_chosen"], tier, "{result}");
    assert_eq!(result["account"]["credential_id"], credential, "{result}");
    assert_eq!(result["reason"]["code"] == "paid_credits", paid, "{result}");
}

#[tokio::test]
async fn restricted_tiers_fallback_admission_uses_standard_before_paid_overage() {
    let _clock = crate::InjectedClock::set(NOW);
    // The first sign-in has room but no Fast offer. The second has a Fast
    // offer, but must buy credits to serve it while its week is full.
    let harness = fixture_on("unknown", [(10.0, false), (100.0, true)]).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let ordinary = runner
            .call(
                "route.account_for",
                &account_request("ordinary-fast", Some("fast")),
            )
            .await;
        grant(&ordinary, "fast", "oauth:1", true);

        let standard = runner
            .call(
                "route.account_for",
                &covered(account_request("covered-standard", Some("standard"))),
            )
            .await;
        grant(&standard, "standard", "oauth:0", false);

        let fallback = runner
            .call(
                "route.account_for",
                &covered(account_request("covered-fast", Some("fast"))),
            )
            .await;
        grant(&fallback, "standard", "oauth:0", false);
        assert_eq!(
            fallback.1["result"]["cost"], "nothing_extra",
            "{fallback:?}"
        );
    })
    .await;
}

#[tokio::test]
async fn restricted_tiers_rank_fast_after_filtering_unknown_allowance() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut credentials) = setup(&["pro_100", "pro_200"], true, true);
    let mut prices = served()["plan.prices — every curated row"]["response"].clone();
    let cheaper = prices["prices"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|price| price["provider_id"] == "openai" && price["tier"] == "pro_100")
        .unwrap();
    let fast = cheaper["service_tiers"]["tiers"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|tier| tier["tier"] == "fast")
        .unwrap();
    fast["included_usage_rate"] = json!({"units":15,"exponent":1});
    credentials.publish_plan_prices(&prices);
    install_quota_roster(&harness, credentials);
    // The cheaper login has no reading and no evidence that extras are off.
    // The other login can serve Fast from its included quota.
    publish_readings([None, Some((10.0, true))], false);

    let runner = harness.bind(reserved(RUNNER), None).await;
    with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let ordinary = runner
            .call(
                "route.account_for",
                &account_request("cheaper-fast", Some("fast")),
            )
            .await;
        grant(&ordinary, "fast", "oauth:0", false);

        let restricted = runner
            .call(
                "route.account_for",
                &covered(account_request("included-fast", Some("fast"))),
            )
            .await;
        grant(&restricted, "fast", "oauth:1", false);
        assert_eq!(
            restricted.1["result"]["cost"], "nothing_extra",
            "{restricted:?}"
        );
    })
    .await;
}

#[tokio::test]
async fn restricted_tiers_fallback_selection_binds_standard_and_grants_covered_login() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture_on("unknown", [(10.0, false), (100.0, true)]).await;
    declare_fixture_decision_accounts(&mut harness.credentials().lock().unwrap(), RUNNER);
    let owner = harness.bind(reserved("tier-owner"), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let ordinary = owner.call("route.select", &select_sol("fast")).await;
        assert_eq!(ordinary.0, FrameType::Response, "{ordinary:?}");
        assert_eq!(
            ordinary.1["result"]["service_tier_chosen"], "fast",
            "{ordinary:?}"
        );
        let mut request = account_request("ordinary-selection", None);
        request["decision_id"] = ordinary.1["result"]["decision_id"].clone();
        grant(
            &runner.call("route.account_for", &request).await,
            "fast",
            "oauth:1",
            true,
        );

        let selected = owner
            .call("route.select", &covered(select_sol("fast")))
            .await;
        assert_eq!(selected.0, FrameType::Response, "{selected:?}");
        assert_eq!(
            selected.1["result"]["service_tier_chosen"], "standard",
            "{selected:?}"
        );
        assert_eq!(
            selected.1["result"]["cost"], "nothing_extra",
            "{selected:?}"
        );

        let mut request = account_request("covered-selection", None);
        request["decision_id"] = selected.1["result"]["decision_id"].clone();
        let admitted = runner.call("route.account_for", &request).await;
        assert_eq!(admitted.0, FrameType::Response, "{admitted:?}");
        // A Standard binding may omit the tier member on a decision-only admit.
        let result = &admitted.1["result"];
        assert_eq!(result["account"]["credential_id"], "oauth:0", "{result}");
        assert_ne!(result["reason"]["code"], "paid_credits", "{result}");
        assert!(result.get("cost").is_none(), "{result}");
    })
    .await;
}

#[tokio::test]
async fn restricted_tiers_cannot_borrow_fast_support_from_an_incompatible_runner() {
    const DECISION_RUNNER: &str = "decision-tier-runner";
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture_on("pro_200", [(10.0, false), (15.0, false)]).await;
    harness.edit_config(|config| {
        config["runners"] = json!([
            {"module":RUNNER,"via_vault":true}, {"module":DECISION_RUNNER,"via_vault":true},
        ]);
    });
    {
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        declare_fixture_decision_accounts(&mut credentials, DECISION_RUNNER);
        publish_fixture_providers(&mut credentials, DECISION_RUNNER, &["openai"], true);
    }
    let owner = harness.bind(reserved("tier-owner"), None).await;
    with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (kind, ordinary) = owner.call("route.select", &select_sol("fast")).await;
        assert_eq!(kind, FrameType::Response, "{ordinary}");
        assert_eq!(ordinary["result"]["runner"]["module"], RUNNER, "{ordinary}");
        assert_eq!(
            ordinary["result"]["service_tier_chosen"], "fast",
            "{ordinary}"
        );

        let (kind, restricted) = owner
            .call("route.select", &covered(select_sol("fast")))
            .await;
        assert_eq!(kind, FrameType::Response, "{restricted}");
        assert_eq!(
            restricted["result"]["runner"]["module"], DECISION_RUNNER,
            "{restricted}"
        );
        assert_eq!(
            restricted["result"]["service_tier_chosen"], "standard",
            "{restricted}"
        );
    })
    .await;
}

#[tokio::test]
async fn restricted_tiers_recheck_allowance_at_admission_even_when_overage_is_available() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture_on("unknown", [(100.0, false), (10.0, true)]).await;
    declare_fixture_decision_accounts(&mut harness.credentials().lock().unwrap(), RUNNER);
    let owner = harness.bind(reserved("tier-owner"), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (kind, ordinary) = owner.call("route.select", &select_sol("fast")).await;
        assert_eq!(kind, FrameType::Response, "{ordinary}");
        let (kind, restricted) = owner
            .call("route.select", &covered(select_sol("fast")))
            .await;
        assert_eq!(kind, FrameType::Response, "{restricted}");
        assert_eq!(
            restricted["result"]["service_tier_chosen"], "fast",
            "{restricted}"
        );

        publish_readings([Some((100.0, false)), Some((100.0, true))], false);
        let mut request = account_request("raced-allowance", None);
        request["decision_id"] = restricted["result"]["decision_id"].clone();
        let (kind, refused) = runner.call("route.account_for", &request).await;
        assert_eq!(kind, FrameType::Error, "{refused}");
        assert_eq!(refused["code"], "account_pool_exhausted", "{refused}");

        let mut control = account_request("ordinary-overage", None);
        control["decision_id"] = ordinary["result"]["decision_id"].clone();
        grant(
            &runner.call("route.account_for", &control).await,
            "fast",
            "oauth:1",
            true,
        );
    })
    .await;
}

#[tokio::test]
async fn restricted_tiers_bound_fast_survives_last_percent_retry() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture_on("unknown", [(10.0, false), (10.0, true)]).await;
    declare_fixture_decision_accounts(&mut harness.credentials().lock().unwrap(), RUNNER);
    let owner = harness.bind(reserved("tier-owner"), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let resets = crate::ACCOUNT_QUOTA
        .get()
        .unwrap()
        .lock()
        .unwrap()
        .saved_resets
        .clone();
    let mut questions = resets.asker().unwrap();
    with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        // Buy neither a higher level nor an overage: Fast is included while
        // the second sign-in still has quota, even with extras enabled.
        let included = runner
            .call(
                "route.account_for",
                &covered(account_request("included-fast", Some("fast"))),
            )
            .await;
        grant(&included, "fast", "oauth:1", false);

        let mut decisions = Vec::new();
        for request in [select_sol("fast"), covered(select_sol("fast"))] {
            let selected = owner.call("route.select", &request).await;
            assert_eq!(selected.0, FrameType::Response, "{selected:?}");
            assert_eq!(
                selected.1["result"]["service_tier_chosen"], "fast",
                "{selected:?}"
            );
            decisions.push(selected.1["result"]["decision_id"].clone());
        }

        publish_with_saved_reset([(10.0, false), (99.4, false)], true);
        for (index, decision) in decisions.into_iter().enumerate() {
            let mut request = account_request(&format!("bound-last-percent-{index}"), None);
            request["decision_id"] = decision;
            resets.observe_usage(&json!({"savedResetUse":{"codex":"by_hand"}}));
            let before = runner.call("route.account_for", &request).await;
            assert_eq!(before.0, FrameType::Error, "{before:?}");

            resets.observe_usage(&json!({"savedResetUse":{"codex":"when_work_stops"}}));
            let after = runner.call("route.account_for", &request).await;
            grant(&after, "fast", "oauth:1", false);
            let result = &after.1["result"];
            assert!(result.get("cost").is_none(), "{result}");
            let pin = result["pin"]["id"].as_str().unwrap();
            assert_eq!(
                pin.starts_with("cost_nothing_extra:pin_"),
                index == 1,
                "{result}"
            );
            assert!(questions.try_recv().is_err());
        }
    })
    .await;
}
