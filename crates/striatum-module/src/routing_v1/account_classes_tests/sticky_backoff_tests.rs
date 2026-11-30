use super::*;
use crate::routing_v1::conformance_tests::Route;

const MODEL: &str = "claude-opus-5-5";
const ACCOUNT_A: &str = "subscription-a";
const ACCOUNT_B: &str = "subscription-b";
const LOGIN_A: &str = "oauth:anthropic:a";
const LOGIN_B: &str = "oauth:anthropic:b";
const CONVERSATION: &str = "sticky-chat";
const RETRY_AT: u64 = NOW + 5_000;

async fn fixture() -> (Arc<Harness>, Route, Route) {
    let harness = Harness::new("sticky-backoff");
    let mut fact = account_fact("anthropic");
    fact.model_id = MODEL.into();
    fact.auth_methods = Some(vec!["oauth".into()]);
    let plane = fact.billing_plane.as_mut().unwrap();
    plane.auth_method = "oauth".into();
    plane.kind = "subscription".into();
    harness.install_facts(&[fact.clone()]);
    catalog_fact(&harness, &fact);
    let mut credentials = BrocaCredentials::default();
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "subscription-logins".into(),
            credentials: [(LOGIN_A, ACCOUNT_A), (LOGIN_B, ACCOUNT_B)]
                .into_iter()
                .map(|(login, account)| ListedCredential {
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
        NOW,
    );
    credentials.refresh_serving_methods(&Default::default(), &[fact.clone()], NOW as i64, &[]);
    credentials.publish_billing_catalog(
        crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&[fact]),
    );
    credentials.publish_plan_prices(&json!({"prices":[]}));
    publish_fixture_providers(&mut credentials, "broca", &["anthropic"], true);
    harness.set_credentials(credentials);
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
    let row = harness
        .store()
        .account_decision(answer["reason"]["decision_id"].as_str().unwrap())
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
    head["pin"].clone()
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
    response(
        broca
            .call(
                "route.account_observe",
                &json!({"event_id":"limit", "kind":"account_limit_exhausted",
                    "admission_id":"broca-admission", "served_account_id":ACCOUNT_A,
                    "limit_window":"five_hour", "observed_at_ms":NOW,
                    "resets_at_ms":reset_at, "resets_at_source":"header"}),
            )
            .await,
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
