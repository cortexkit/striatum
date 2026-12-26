use super::account_classes_tests::{context_plane_select_tests::with_planes, NOW, OWNER, RUNNER};
use super::conformance_tests::{continuation_tests, reserved, Harness, Route};
use crate::fusiform_catalog::PlaneCatalog;
use crate::managed_settings::test_daemon::ID as PROJECT;
use crate::routing_v1::concurrency_samples_tests::verify_samples;
use cortexkit_role_routing::limits::ResolvedLimits;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::Arc;
use subc_protocol::FrameType;

const SOL: &str = "gpt-6.2-sol";
const KEY: &str = "openai/gpt-6.2-sol";
const ALFONSO: &str = "sample-alfonso";

fn plane(method: &str, kind: &str, context: u64, output: u64) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "plane":{"provider_id":"openai","auth_method":method,"kind":kind},
        "models":{KEY:{"existence":"present","wire.family":"openai.responses",
            "rate.output":{"state":"priced","currency":"USD","exponent":9,"units":1000000000},
            "limit.context":context,"limit.output":output}}
    }))
    .unwrap()
}

fn setup_sol() -> Arc<Harness> {
    with_planes(
        SOL,
        PlaneCatalog::ordinary_test_catalog(&[])
            .with_test_plane(&plane("apikey", "upstream", 1_050_000, 128_000))
            .with_test_plane(&plane("chatgpt", "quota_proxy", 500_000, 500_000)),
    )
}

fn account_request(id: &str) -> Value {
    json!({"provider":"openai", "model":SOL, "conversation_key":id, "admission_id":id})
}

fn select_request(consumer: &str) -> Value {
    json!({"consumer":consumer, "requirements":{"iq":0}, "pin":KEY})
}

async fn capture(
    harness: &Harness,
    route: &Route,
    method: &str,
    params: &Value,
    samples: &mut BTreeMap<String, Vec<u8>>,
    stem: &str,
) -> Value {
    let request = route.request_frame(method, params);
    let request_body = request.body.clone();
    let reply = harness.handle(request).await;
    let body: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(reply.header.ty, FrameType::Response, "{stem}: {body}");
    let result = body["result"].clone();
    let limits: ResolvedLimits = serde_json::from_value(result["limits"].clone())
        .unwrap_or_else(|error| panic!("{stem} has no resolved limits: {error}: {body}"));
    assert!(limits.well_formed(), "{stem}: {body}");
    assert!(samples
        .insert(format!("{stem}.request.json"), request_body)
        .is_none());
    assert!(samples
        .insert(format!("{stem}.reply.json"), reply.body)
        .is_none());
    result
}

async fn call(route: &Route, method: &str, params: &Value) -> Value {
    let (kind, body) = route.call(method, params).await;
    assert_eq!(kind, FrameType::Response, "{method}: {body}");
    body["result"].clone()
}

async fn alfonso_route(harness: &Arc<Harness>) -> Route {
    let channel = harness.reserve_channel();
    harness.bind_frame(json!({
        "op":"route.bind", "route_channel":channel, "epoch":1,
        "target":{"kind":"management_surface","module_id":"striatum"},
        "identity":{"project_root":cortexkit_test_support::scratch_root(),
            "harness":"routing-limits-sample", "session":"sample-alfonso-session"},
        "principal":reserved(RUNNER),
        "scope":{"owner":reserved("prefrontal-core"),"ref":"sample-alfonso-scope","scope_epoch":1,
            "kind":"head","owner_authorized":true,"attributes":{"agent_id":ALFONSO}}
    }), channel, 1).await
}

#[tokio::test]
async fn resolved_limits_handler_samples_regenerate_byte_for_byte() {
    let _clock = crate::InjectedClock::set(NOW);
    let _ids = striatum_store::replay::Inputs::new(NOW as i64).install();
    let harness = setup_sol();
    let owner = harness.bind(reserved(OWNER), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let mut samples = BTreeMap::new();
    let describe = call(&owner, "role.describe", &json!({})).await;
    assert!(describe["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("resolved_limits")));

    let selected = call(&owner, "route.select", &select_request("codemode")).await;
    let mut request = account_request("api-key-catalog");
    request["decision_id"] = selected["decision_id"].clone();
    let api = capture(
        &harness,
        &runner,
        "route.account_for",
        &request,
        &mut samples,
        "api-key-catalog",
    )
    .await;
    assert_eq!(api["account"]["method"], "apikey");
    assert_eq!(
        api["limits"],
        json!({"context_tokens":1_050_000,"output_tokens":128_000,
        "source":{"context_tokens":{"from":"catalog"},"output_tokens":{"from":"catalog"}}})
    );

    let selected = call(&owner, "route.select", &select_request("mason")).await;
    let mut request = account_request("chatgpt-placeholder");
    request["decision_id"] = selected["decision_id"].clone();
    let chatgpt = capture(
        &harness,
        &runner,
        "route.account_for",
        &request,
        &mut samples,
        "chatgpt-placeholder",
    )
    .await;
    assert_eq!(chatgpt["account"]["method"], "chatgpt");
    assert_eq!(
        chatgpt["limits"],
        json!({"context_tokens":500_000,"output_tokens":32_000,
        "source":{"context_tokens":{"from":"catalog"},"output_tokens":{"from":"fallback"}}})
    );

    let daemon = harness.project_daemon().await;
    daemon.set(
        PROJECT,
        json!({"model_limits":{KEY:{"workloads":{"mason":{"context_tokens":250_000}}}}}),
    );
    let scoped_owner = harness.bind(reserved(OWNER), Some(PROJECT)).await;
    let selected = call(&scoped_owner, "route.select", &select_request("mason")).await;
    let mut request = account_request("project-rule");
    request["decision_id"] = selected["decision_id"].clone();
    let project = capture(
        &harness,
        &runner,
        "route.account_for",
        &request,
        &mut samples,
        "project-rule",
    )
    .await;
    assert_eq!(project["limits"]["context_tokens"], 250_000);
    assert_eq!(
        daemon.gets(PROJECT),
        1,
        "the runner must reuse the selection's cached project view"
    );
    assert_eq!(
        project["limits"]["source"]["context_tokens"],
        json!({
            "from":"rule", "level":"project", "key":KEY, "workload":"mason"
        })
    );

    harness.edit_config(|config| {
        config["model_limits"][KEY] = json!({"context_tokens":420_000,"output_tokens":16_000});
        config["model_limits"]["alfonsos"][ALFONSO][KEY] = json!({"context_tokens":300_000});
    });
    let alfonso = alfonso_route(&harness).await;
    let attributed = capture(
        &harness,
        &alfonso,
        "route.account_for",
        &account_request("alfonso-rule"),
        &mut samples,
        "alfonso-rule",
    )
    .await;
    assert_eq!(attributed["limits"]["context_tokens"], 300_000);
    assert_eq!(
        attributed["limits"]["source"]["context_tokens"],
        json!({
            "from":"rule", "level":"alfonso", "key":KEY
        })
    );

    let selected = capture(
        &harness,
        &owner,
        "route.select",
        &select_request("mason"),
        &mut samples,
        "select",
    )
    .await;
    assert_eq!(selected["context_window"], 420_000);
    assert_eq!(selected["max_output_tokens"], 16_000);
    assert_eq!(
        selected["context_window"],
        selected["limits"]["context_tokens"]
    );
    assert_eq!(
        selected["max_output_tokens"],
        selected["limits"]["output_tokens"]
    );

    let (harness, runner, request, first) = continuation_tests::limits_sample().await;
    let continued = capture(
        &harness,
        &runner,
        "route.account_for",
        &request,
        &mut samples,
        "continue-oauth",
    )
    .await;
    assert_eq!(continued["kind"], "offer", "{continued}");
    assert_ne!(
        continued["credential_id"],
        first["account"]["credential_id"]
    );
    assert_eq!(continued["limits"], first["limits"]);
    verify_samples(samples, "route-limits-v1", "UPDATE_ROUTE_LIMITS_VECTORS");
}

/// A runner without a scope gets the limits of its decision's project. When
/// that decision can't be read, an answer would lack them without a word, so
/// the request is refused as one to repeat.
#[tokio::test]
async fn a_decision_that_cannot_be_read_refuses_instead_of_dropping_project_limits() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = setup_sol();
    let daemon = harness.project_daemon().await;
    daemon.set(
        PROJECT,
        json!({"model_limits":{KEY:{"workloads":{"mason":{"context_tokens":250_000}}}}}),
    );
    let owner = harness.bind(reserved(OWNER), Some(PROJECT)).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let selected = call(&owner, "route.select", &select_request("mason")).await;
    let mut request = account_request("project-rule");
    request["decision_id"] = selected["decision_id"].clone();

    let unread = crate::account_selection::RequestDecision::failed_for_test("disk I/O error");
    let refusal = runner
        .account_for_with_decision(&request, &unread)
        .await
        .unwrap_err();
    assert_eq!(refusal.code.as_str(), "account_selection_unavailable");
    assert!(refusal.message.contains("disk I/O error"), "{refusal:?}");

    let admitted = call(&runner, "route.account_for", &request).await;
    assert_eq!(admitted["limits"]["context_tokens"], 250_000);
}

#[tokio::test]
async fn caller_bearing_admission_omits_uncached_inherited_project_limits() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = setup_sol();
    let daemon = harness.project_daemon().await;
    daemon.set(
        PROJECT,
        json!({"model_limits":{KEY:{"workloads":{"codemode":{"context_tokens":250_000}}}}}),
    );
    let owner = harness.bind(reserved(OWNER), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let scoped_runner = harness.bind(reserved(RUNNER), Some(PROJECT)).await;
    let selected = call(&owner, "route.select", &select_request("codemode")).await;
    let mut decision = harness
        .store()
        .v1_decision(selected["decision_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    // Restore a decision with a project stamped on it before its settings
    // are cached, as can happen after a router restarts.
    decision.decision_id = "selection-from-before-restart".into();
    decision.project_id = Some(PROJECT.into());
    harness
        .store()
        .v1_record_older_selection_for_test(&decision, None)
        .unwrap();
    let request = |id| {
        let mut params = account_request(id);
        params["caller"] = json!({"runner":RUNNER});
        params["decision_id"] = json!(decision.decision_id);
        params
    };

    let first = request("inherited-without-cache");
    let admitted = call(&runner, "route.account_for", &first).await;
    assert!(admitted.get("limits").is_none(), "{admitted}");
    assert_eq!(daemon.gets(PROJECT), 0);

    let stamped = call(
        &scoped_runner,
        "route.account_for",
        &request("stamped-project"),
    )
    .await;
    assert_eq!(stamped["limits"]["context_tokens"], 250_000);
    assert_eq!(
        stamped["limits"]["source"]["context_tokens"]["level"],
        "project"
    );
    assert_eq!(daemon.gets(PROJECT), 1);

    let inherited = call(
        &runner,
        "route.account_for",
        &request("inherited-from-cache"),
    )
    .await;
    assert_eq!(inherited["limits"], stamped["limits"]);
    assert_eq!(daemon.gets(PROJECT), 1);
    assert_eq!(call(&runner, "route.account_for", &first).await, admitted);
}

#[tokio::test]
async fn budget_quote_uses_resolved_output_but_keeps_legacy_placeholder_refusal() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = setup_sol();
    let owner = harness.bind(reserved(OWNER), None).await;
    let selected = call(&owner, "route.select", &select_request("mason")).await;
    assert_eq!(selected["max_output_tokens"], 32_000);

    let mut decision = harness
        .store()
        .v1_decision(selected["decision_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    decision.decision_id = "legacy-placeholder".into();
    let mut legacy = selected.clone();
    legacy["decision_id"] = json!(decision.decision_id);
    legacy["max_output_tokens"] = legacy["context_window"].clone();
    legacy.as_object_mut().unwrap().remove("limits").unwrap();
    harness
        .store()
        .v1_record_older_selection_for_test(&decision, Some(&legacy.to_string()))
        .unwrap();

    let quote = call(
        &owner,
        "route.budget_quote",
        &json!({"prompt_tokens":10_000,
        "decisions":[selected["decision_id"], legacy["decision_id"]]}),
    )
    .await;
    assert_eq!(
        quote["seats"][0]["output_limit"],
        json!({
            "status":"send", "tokens":32_000, "catalog":32_000, "suspect":false
        })
    );
    assert_eq!(
        quote["seats"][1]["output_limit"],
        json!({"status":"unknown", "reason":"placeholder"})
    );
}
