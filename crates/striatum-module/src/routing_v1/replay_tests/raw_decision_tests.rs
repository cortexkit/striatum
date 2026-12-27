use cortexkit_role_routing_conformance::fixture;
use serde_json::{json, Value};
use striatum_core::{
    select_model_route, ModelRequirements, RequiredCapabilities, RouteStateStore,
    SelectModelRouteInput,
};
use subc_protocol::FrameType;

use super::{configured, reserved, Route, NOW};

async fn reply(route: &Route, method: &str, params: &Value) -> String {
    let (frame, body) = route.call_raw(method, params).await;
    let text = String::from_utf8(body).unwrap();
    assert_eq!(frame, FrameType::Response, "{method}: {text}");
    text
}

#[tokio::test]
async fn raw_text_matches_pre_identity_baseline() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let _inputs = striatum_store::replay::Inputs::new(NOW).install();
    let (harness, route) = configured().await;

    let mut fact = harness
        .store()
        .get_fact_by_route_key("example-subscription/model-c")
        .unwrap()
        .unwrap();
    fact.variant = Some("large".into());
    let selected = select_model_route(SelectModelRouteInput {
        target_agent: "worker".into(),
        target_is_head: false,
        requirements: ModelRequirements { iq: 0.0, eq: 0.0 },
        available_models: [fact.route_id()].into_iter().collect(),
        facts: vec![fact],
        runtime_snapshot: None,
        exclude_route_keys: vec![],
        operator_exclude_keys: vec![],
        computed_operator_exclusions: vec![],
        required_capabilities: Some(RequiredCapabilities {
            min_context: Some(0.0),
            ..Default::default()
        }),
        is_subscription_route: None,
        min_best_effort_adequacy: None,
        prefer_prompt_cache: false,
        providers_without_prompt_cache: Default::default(),
        providers_without_cache_write_reports: Default::default(),
    })
    .unwrap();

    let selection = reply(
        &route,
        "route.select",
        &json!({"consumer": fixture::SUMMARY, "requirements": {"iq": 50},
            "pin": "example-subscription/model-c", "affinity": "replay-affinity"}),
    )
    .await;
    // Decode the ID for follow-up requests, but keep the reply itself verbatim.
    let result: Value = serde_json::from_str(&selection).unwrap();
    let id = result["result"]["decision_id"].as_str().unwrap();
    let ledger = harness
        .store()
        .get_decision_with_detail(id)
        .unwrap()
        .unwrap();
    assert!(!ledger.detail_unreadable);
    let explained = reply(&route, "route.explain", &json!({"decision_id": id})).await;

    let runner = harness.bind(reserved(fixture::RUNNER_ONE), None).await;
    let admission = json!({"provider": "example-subscription", "model": "model-c",
        "conversation_key": "raw-replay", "admission_id": "raw-replay", "decision_id": id});
    let admitted = reply(&runner, "route.account_for", &admission).await;
    let replayed = reply(&runner, "route.account_for", &admission).await;
    let connection = rusqlite::Connection::open_with_flags(
        harness.store_path(),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let (fingerprint, stored_reply): (String, String) = connection
        .query_row(
            "SELECT request_fingerprint, reply_json FROM account_admission WHERE admission_id = ?1",
            ["raw-replay"],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();

    let records = [
        ("selected model", serde_json::to_string(&selected).unwrap()),
        (
            "settings",
            std::fs::read_to_string(harness.config_path_for_test()).unwrap(),
        ),
        ("selection reply", selection),
        ("ledger requirements", ledger.requirements_json),
        ("ledger score", ledger.score_json),
        (
            "ledger quota signal",
            ledger.quota_signal_json.unwrap_or_default(),
        ),
        ("historical explanation", explained),
        ("admission fingerprint", fingerprint),
        ("stored admission decision", stored_reply),
        ("first admission reply", admitted),
        ("replayed admission reply", replayed),
    ];
    let actual = records
        .into_iter()
        .map(|(label, text)| format!("--- {label} ---\n{text}\n"))
        .collect::<String>();
    // Comparing parsed JSON would hide changes to field order and whitespace.
    assert_eq!(actual, include_str!("raw_decision_baseline.txt"));
}
