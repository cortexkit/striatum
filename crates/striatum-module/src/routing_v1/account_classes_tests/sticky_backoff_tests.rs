use super::*;
use crate::routing_v1::conformance_tests::Route;

mod quota_probe_tests;
mod quota_source_absent_tests;
mod raw_header_reset_tests;
mod repeated_header_tests;

const MODEL: &str = "claude-opus-5-5";
const ACCOUNT_A: &str = "subscription-a";
const ACCOUNT_B: &str = "subscription-b";
const LOGIN_A: &str = "oauth:anthropic:a";
const LOGIN_B: &str = "oauth:anthropic:b";
const CONVERSATION: &str = "sticky-chat";
const RETRY_AT: u64 = NOW + 5_000;

fn subscription_fact() -> striatum_core::ModelFact {
    let mut fact = account_fact("anthropic");
    fact.model_id = MODEL.into();
    fact.auth_methods = Some(vec!["oauth".into()]);
    let plane = fact.billing_plane.as_mut().unwrap();
    plane.auth_method = "oauth".into();
    plane.kind = "subscription".into();
    fact
}

fn set_logins(harness: &Harness, view: &str, logins: &[(&str, &str)]) {
    set_logins_at(harness, view, logins, NOW);
}

fn set_logins_at(harness: &Harness, view: &str, logins: &[(&str, &str)], now: u64) {
    let fact = subscription_fact();
    let mut credentials = BrocaCredentials::default();
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: view.into(),
            credentials: logins
                .iter()
                .map(|&(login, account)| ListedCredential {
                    id: login.into(),
                    account_id: Some(account.into()),
                    state: "active".into(),
                    categories: vec!["llm-provider".into()],
                    provider_ids: vec!["anthropic".into()],
                    serves: vec!["anthropic".into()],
                    credential_type: "oauth".into(),
                    auth_method: Some("oauth".into()),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        },
        now,
    );
    credentials.refresh_serving_methods(&Default::default(), &[fact.clone()], now as i64, &[]);
    credentials.publish_billing_catalog(
        crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&[fact]),
    );
    credentials.publish_plan_prices(&json!({"prices":[]}));
    publish_fixture_providers(&mut credentials, "broca", &["anthropic"], true);
    harness.set_credentials(credentials);
}

async fn fixture() -> (Arc<Harness>, Route, Route) {
    fixture_with_logins(&[(LOGIN_A, ACCOUNT_A), (LOGIN_B, ACCOUNT_B)]).await
}

async fn fixture_with_logins(logins: &[(&str, &str)]) -> (Arc<Harness>, Route, Route) {
    fixture_with_harness(Harness::new("sticky-backoff"), logins).await
}

async fn fixture_with_harness(
    harness: Arc<Harness>,
    logins: &[(&str, &str)],
) -> (Arc<Harness>, Route, Route) {
    let fact = subscription_fact();
    harness.install_facts(&[fact.clone()]);
    catalog_fact(&harness, &fact);
    set_logins(&harness, "subscription-logins", logins);
    harness.edit_config(|config| {
        config["runners"] = json!([
            {"module":"thalamus-harness","via_vault":true},
            {"module":"broca","via_vault":true}
        ]);
    });
    let thalamus = harness.bind(reserved("thalamus-harness"), None).await;
    let broca = harness.bind(reserved("broca"), None).await;
    (harness, thalamus, broca)
}

fn admission(conversation: &str, id: &str) -> Value {
    json!({"provider":"anthropic", "model":MODEL, "conversation_key":conversation, "admission_id":id})
}

fn response(reply: (FrameType, Value)) -> Value {
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    reply.1["result"].clone()
}

fn decision(harness: &Harness, answer: &Value) -> Value {
    stored_decision(harness, &answer["reason"]["decision_id"])
}

fn stored_decision(harness: &Harness, id: &Value) -> Value {
    let row = harness
        .store()
        .account_decision(id.as_str().unwrap())
        .unwrap()
        .unwrap();
    serde_json::from_str(&row.decision_json).unwrap()
}

async fn head_and_broca_run(thalamus: &Route, broca: &Route) -> Value {
    let mut head = admission(CONVERSATION, "head");
    head["head_turn"] = json!(true);
    let head = response(thalamus.call("route.account_for", &head).await);
    assert_eq!(head["account"]["account_id"], ACCOUNT_A);
    response(
        thalamus
            .call(
                "route.account_observe",
                &json!({"event_id":"head-start", "kind":"admission_started",
                    "admission_id":"head", "run_id":"head-turn"}),
            )
            .await,
    );

    start_broca_run(broca).await;
    head["pin"].clone()
}

async fn start_broca_run(broca: &Route) -> Value {
    let mut run = admission(CONVERSATION, "broca-admission");
    run["warm_credential"] = json!(LOGIN_A);
    let run = response(broca.call("route.account_for", &run).await);
    assert_eq!(run["account"]["account_id"], ACCOUNT_A);
    response(
        broca
            .call(
                "route.account_observe",
                &json!({"event_id":"broca-start", "kind":"admission_started",
                    "admission_id":"broca-admission", "run_id":"broca-run"}),
            )
            .await,
    );
    run
}

async fn report_backoff(broca: &Route, retry_at: u64) {
    response(
        broca
            .call(
                "route.account_observe",
                &json!({"event_id":"backoff", "kind":"transient_backoff",
                    "admission_id":"broca-admission", "served_account_id":ACCOUNT_A,
                    "retry_at_ms":retry_at}),
            )
            .await,
    );
}

#[tokio::test]
async fn finished_admission_replays_during_observation_backoff() {
    for caller_bearing in [false, true] {
        let _clock = crate::InjectedClock::set(NOW);
        let (_, _, broca) = fixture_with_logins(&[(LOGIN_A, ACCOUNT_A)]).await;
        let mut original = admission("fixture-finished-chat", "fixture-finished");
        if caller_bearing {
            original["caller"] = json!({"runner":"broca"});
        }
        let granted = response(broca.call("route.account_for", &original).await);
        for kind in ["admission_started", "run_finished"] {
            let observed = response(
                broca
                    .call(
                        "route.account_observe",
                        &json!({
                            "kind":kind,"event_id":kind,"admission_id":"fixture-finished",
                            "run_id":"fixture-finished-run",
                        }),
                    )
                    .await,
            );
            assert_eq!(observed["observation"]["bound"], true, "{observed}");
        }
        let closed = response(broca.call("route.account_for", &original).await);
        // The v1 ledger replays the original wire answer; the caller-bearing
        // form reports the allocator's current admission state.
        if caller_bearing {
            assert_eq!(closed["admission"]["state"], "finished", "{closed}");
        } else {
            assert_eq!(closed, granted);
        }
        assert_eq!(closed["account"], granted["account"]);

        start_broca_run(&broca).await;
        report_backoff(&broca, RETRY_AT).await;
        let fresh = broca
            .call(
                "route.account_for",
                &admission("fixture-fresh-chat", "fixture-fresh"),
            )
            .await;
        assert_eq!(fresh.0, FrameType::Error, "{}", fresh.1);
        assert_eq!(fresh.1["code"], "account_pool_exhausted", "{}", fresh.1);
        let (ty, replayed) = broca.call("route.account_for", &original).await;
        assert_eq!(
            ty,
            FrameType::Response,
            "caller-bearing={caller_bearing}: {replayed}"
        );
        assert_eq!(replayed["result"], closed);
    }
}

#[tokio::test]
async fn sticky_head_backoff_holds_then_reuses_the_same_pin() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, thalamus, broca) = fixture().await;
    let pin = head_and_broca_run(&thalamus, &broca).await;
    report_backoff(&broca, RETRY_AT).await;

    let _before_retry = crate::InjectedClock::set(RETRY_AT - 987);
    let mut next = admission(CONVERSATION, "held-head");
    next["head_turn"] = json!(true);
    next["hold_wait_max_s"] = json!(0);
    let held = thalamus.call("route.account_for", &next).await;
    assert_eq!(
        held.0,
        FrameType::Error,
        "{}",
        if held.0 == FrameType::Response {
            decision(&harness, &held.1["result"])
        } else {
            held.1.clone()
        }
    );
    assert_eq!(held.1["code"], "account_hold", "{}", held.1);
    assert_eq!(held.1["detail"]["until_ms"], RETRY_AT, "{}", held.1);

    let _at_retry = crate::InjectedClock::set(RETRY_AT);
    let resumed = response(thalamus.call("route.account_for", &next).await);
    assert_eq!(resumed["account"]["account_id"], ACCOUNT_A);
    assert_eq!(resumed["pin"]["id"], pin["id"]);
    let resumed = decision(&harness, &resumed);
    assert_eq!(resumed["explanation"]["affinity"]["kind"], "retained");
    assert_eq!(resumed["outcome"]["reason"], "sticky_hit");
}

async fn report_limit(broca: &Route, reset_at: u64) {
    report_limit_window(broca, "five_hour", reset_at).await;
}

async fn report_limit_window(broca: &Route, window: &str, reset_at: u64) {
    response(
        broca
            .call(
                "route.account_observe",
                &json!({"event_id":"limit", "kind":"account_limit_exhausted",
                    "admission_id":"broca-admission", "served_account_id":ACCOUNT_A,
                    "limit_window":window, "observed_at_ms":NOW,
                    "resets_at_ms":reset_at, "resets_at_source":"header"}),
            )
            .await,
    );
}

async fn continue_broca_run(broca: &Route, admitted: &Value, reset_at: u64) -> Value {
    let request = json!({
        "mode":"continue", "run_id":"broca-run", "admission_id":"broca-admission",
        "conversation_key":CONVERSATION, "previous_decision_id":admitted["reason"]["decision_id"],
        "selection_id":"broca-seven-day-wall",
        "exhausted":{
            "account":admitted["account"]["account_id"],
            "credential_id":admitted["account"]["credential_id"],
            "limit_window":"seven_day", "observed_at_ms":NOW, "resets_at_ms":reset_at
        }
    });
    let offer = response(broca.call("route.account_for", &request).await);
    assert_eq!(offer["kind"], "offer", "{offer}");
    assert_eq!(offer["account"], ACCOUNT_B, "{offer}");
    assert_eq!(offer["credential_id"], LOGIN_B, "{offer}");
    offer
}

#[tokio::test]
async fn broca_continuation_records_confirmed_account_exhaustion() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _, broca) = fixture().await;
    let admitted = start_broca_run(&broca).await;
    let reset_at = NOW + 24 * 3_600_000;
    report_limit_window(&broca, "seven_day", reset_at).await;

    let offer = continue_broca_run(&broca, &admitted, reset_at).await;
    let decision = stored_decision(&harness, &offer["decision_id"]);
    assert_eq!(
        decision["explanation"]["roster"]["account_ids"],
        json!([ACCOUNT_B])
    );
    let affinity = &decision["explanation"]["affinity"];
    assert_eq!(affinity["kind"], "invalidated", "{affinity}");
    assert_eq!(
        affinity["reason"]["reason"], "confirmed_exhaustion",
        "{affinity}"
    );
}

#[tokio::test]
async fn broca_continuation_records_identity_withdrawn_after_vault_removes_login() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _, broca) = fixture().await;
    let admitted = start_broca_run(&broca).await;
    let reset_at = NOW + 24 * 3_600_000;
    report_limit_window(&broca, "seven_day", reset_at).await;
    set_logins(&harness, "login-a-withdrawn", &[(LOGIN_B, ACCOUNT_B)]);

    let offer = continue_broca_run(&broca, &admitted, reset_at).await;
    let decision = stored_decision(&harness, &offer["decision_id"]);
    let affinity = &decision["explanation"]["affinity"];
    assert_eq!(affinity["kind"], "invalidated", "{affinity}");
    assert_eq!(
        affinity["reason"]["reason"], "identity_withdrawn",
        "{affinity}"
    );
}

#[tokio::test]
async fn sticky_head_moves_on_confirmed_account_limit() {
    let _clock = crate::InjectedClock::set(NOW);
    let (_harness, thalamus, broca) = fixture().await;
    let pin = head_and_broca_run(&thalamus, &broca).await;
    report_limit(&broca, NOW + 3_600_000).await;
    let mut next = admission(CONVERSATION, "head-after-limit");
    next["head_turn"] = json!(true);
    let moved = response(thalamus.call("route.account_for", &next).await);
    assert_eq!(moved["account"]["account_id"], ACCOUNT_B);
    assert_ne!(moved["pin"]["id"], pin["id"]);
}

#[tokio::test]
async fn confirmed_account_limit_takes_precedence_over_short_backoff() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, thalamus, broca) = fixture().await;
    let pin = head_and_broca_run(&thalamus, &broca).await;
    report_backoff(&broca, RETRY_AT).await;
    report_limit(&broca, NOW + 60_000).await;

    let mut next = admission(CONVERSATION, "head-limit-during-backoff");
    next["head_turn"] = json!(true);
    let moved = response(thalamus.call("route.account_for", &next).await);
    assert_eq!(moved["account"]["account_id"], ACCOUNT_B);
    assert_ne!(moved["pin"]["id"], pin["id"]);
    assert_eq!(
        decision(&harness, &moved)["explanation"]["affinity"]["reason"]["reason"],
        "confirmed_exhaustion"
    );
}

#[tokio::test]
async fn only_offered_backoff_login_holds_for_sticky_but_refuses_cold() {
    let _clock = crate::InjectedClock::set(NOW);
    let (_harness, thalamus, broca) = fixture().await;
    head_and_broca_run(&thalamus, &broca).await;
    report_backoff(&broca, RETRY_AT).await;

    let candidates = json!({"view_digest":"subscription-logins", "accounts":[
        {"account_id":ACCOUNT_A, "credential_id":LOGIN_A}
    ]});
    let mut next = admission(CONVERSATION, "head-only-closed-login");
    next["head_turn"] = json!(true);
    next["candidates"] = candidates.clone();
    let held = thalamus.call("route.account_for", &next).await;
    assert_eq!(held.0, FrameType::Error, "{}", held.1);
    assert_eq!(held.1["code"], "account_hold", "{}", held.1);
    assert_eq!(held.1["detail"]["until_ms"], RETRY_AT);

    let mut cold = admission("new-chat", "cold-only-closed-login");
    cold["candidates"] = candidates;
    let refused = broca.call("route.account_for", &cold).await;
    assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
    assert_eq!(refused.1["code"], "account_pool_exhausted", "{}", refused.1);
    assert_eq!(refused.1["detail"]["reset_at_ms"], RETRY_AT);
}

#[tokio::test]
async fn cold_request_avoids_login_under_short_backoff() {
    let _clock = crate::InjectedClock::set(NOW);
    let (_harness, thalamus, broca) = fixture().await;
    head_and_broca_run(&thalamus, &broca).await;
    report_backoff(&broca, RETRY_AT).await;

    let mut cold = admission("new-chat", "cold-run");
    cold["warm_credential"] = json!(LOGIN_A);
    let admitted = response(broca.call("route.account_for", &cold).await);
    assert_eq!(admitted["account"]["account_id"], ACCOUNT_B);
}

#[tokio::test]
async fn sticky_head_moves_when_backoff_is_over_fifteen_minutes() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, thalamus, broca) = fixture().await;
    let pin = head_and_broca_run(&thalamus, &broca).await;
    report_backoff(&broca, NOW + 15 * 60_000 + 1).await;

    let mut next = admission(CONVERSATION, "head-long-backoff");
    next["head_turn"] = json!(true);
    let moved = response(thalamus.call("route.account_for", &next).await);
    assert_eq!(moved["account"]["account_id"], ACCOUNT_B);
    assert_ne!(moved["pin"]["id"], pin["id"]);
    assert_eq!(
        decision(&harness, &moved)["explanation"]["affinity"]["reason"]["reason"],
        "route_fenced"
    );
}
