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
