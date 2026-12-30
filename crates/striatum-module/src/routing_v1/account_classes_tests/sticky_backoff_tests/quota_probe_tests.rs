use super::*;

const ACCOUNT_C: &str = "subscription-c";
const LOGIN_C: &str = "oauth:anthropic:c";
const THREE_LOGINS: &[(&str, &str)] = &[
    (LOGIN_A, ACCOUNT_A),
    (LOGIN_B, ACCOUNT_B),
    (LOGIN_C, ACCOUNT_C),
];
const RESET_AT: u64 = NOW + 21 * 3_600_000;
const AFTER_RECHECK: u64 = NOW + 15 * 60_000 + 1;

#[tokio::test]
async fn pin_trial_of_a_due_quota_probe_keeps_the_provider_reset() {
    use crate::routing_v1::select::pin_trials::tests::trial_for;
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, thalamus, broca) = fixture_with_logins(&[(LOGIN_A, ACCOUNT_A)]).await;
    head_and_broca_run(&thalamus, &broca).await;
    report_limit_window(&broca, "seven_day", RESET_AT).await;
    let _after_recheck = crate::InjectedClock::set(AFTER_RECHECK);
    // The runner's list of served models expires before the quota recheck.
    // Refresh the list so the pin fails only because of the quota block.
    set_logins_at(
        &harness,
        "subscription-logins",
        &[(LOGIN_A, ACCOUNT_A)],
        AFTER_RECHECK,
    );
    let caller = harness.bind(reserved("example-consumer"), None).await;
    let pin = striatum_core::RouteId::from_parts("anthropic", MODEL, None);
    let blocked = trial_for(&harness, &caller, "mason", pin)
        .await
        .unwrap_err();
    assert_eq!(blocked.refusal.code.as_str(), "pin_unavailable");
    assert_eq!(blocked.refusal.detail["reason"], "quota_exhausted");
    assert_eq!(blocked.refusal.detail["reset_at_ms"], RESET_AT);

    let credentials = harness.credentials();
    let mut owner = crate::account_selection::ClassContext::load(
        harness.store(),
        &credentials,
        harness.operator_config(),
        crate::ACCOUNT_QUOTA.get(),
        AFTER_RECHECK as i64,
    )
    .unwrap();
    owner
        .reserve_selection_probes(harness.store(), &credentials)
        .unwrap();
    let live = caller
        .call(
            "route.select",
            &json!({"consumer":"mason","pin":pin.legacy_pin(),"requirements":{"iq":0}}),
        )
        .await;
    assert_eq!(live.0, FrameType::Error, "{}", live.1);
    assert_eq!(live.1["code"], "pin_unavailable");
    assert_eq!(live.1["detail"]["reason"], blocked.refusal.detail["reason"]);
    assert_eq!(
        live.1["detail"].get("causes"),
        blocked.refusal.detail.get("causes")
    );
}

#[tokio::test]
async fn sticky_head_moves_off_due_quota_probe() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, thalamus, broca) = fixture_with_logins(THREE_LOGINS).await;
    let pin = head_and_broca_run(&thalamus, &broca).await;
    report_limit_window(&broca, "seven_day", RESET_AT).await;

    let _after_recheck = crate::InjectedClock::set(AFTER_RECHECK);
    let mut next = admission(CONVERSATION, "head-after-quota-recheck");
    next["head_turn"] = json!(true);
    let moved = response(thalamus.call("route.account_for", &next).await);
    let picked = decision(&harness, &moved);
    assert_eq!(picked["outcome"]["reason"], "cold_scored", "{picked}");
    assert!(matches!(
        moved["account"]["account_id"].as_str(),
        Some(ACCOUNT_B | ACCOUNT_C)
    ));
    assert_ne!(moved["pin"]["id"], pin["id"]);
    let affinity = &picked["explanation"]["affinity"];
    assert_eq!(affinity["kind"], "invalidated", "{affinity}");
    assert_eq!(affinity["account_id"], ACCOUNT_A, "{affinity}");
    assert_eq!(affinity["reason"]["reason"], "confirmed_exhaustion");
}

#[tokio::test]
async fn sticky_head_can_take_due_quota_probe_on_its_only_login() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, thalamus, broca) = fixture_with_logins(&[(LOGIN_A, ACCOUNT_A)]).await;
    let pin = head_and_broca_run(&thalamus, &broca).await;
    report_limit_window(&broca, "seven_day", RESET_AT).await;

    let _after_recheck = crate::InjectedClock::set(AFTER_RECHECK);
    let mut next = admission(CONVERSATION, "head-only-quota-probe");
    next["head_turn"] = json!(true);
    let admitted = response(thalamus.call("route.account_for", &next).await);
    assert_eq!(admitted["account"]["account_id"], ACCOUNT_A);
    assert_eq!(admitted["pin"]["id"], pin["id"]);
    let picked = decision(&harness, &admitted);
    assert_eq!(picked["outcome"]["reason"], "credential_fence_probe");
    assert_eq!(picked["explanation"]["affinity"]["kind"], "retained");
}

#[tokio::test]
async fn cold_request_can_take_due_quota_probe_when_scored_pick() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, thalamus, broca) = fixture_with_logins(THREE_LOGINS).await;
    head_and_broca_run(&thalamus, &broca).await;
    report_limit_window(&broca, "seven_day", RESET_AT).await;

    let _after_recheck = crate::InjectedClock::set(AFTER_RECHECK);
    let mut next = admission("new-chat", "cold-quota-probe");
    next["candidates"] = json!({"view_digest":"subscription-logins", "accounts":[
        {"account_id":ACCOUNT_A, "credential_id":LOGIN_A}
    ]});
    let admitted = response(broca.call("route.account_for", &next).await);
    assert_eq!(admitted["account"]["account_id"], ACCOUNT_A);
    let picked = decision(&harness, &admitted);
    assert_eq!(picked["outcome"]["reason"], "credential_fence_probe");
}
