use std::sync::Arc;

use serde_json::{json, Value};
use subc_protocol::{ErrorBody, FrameType};

use super::conformance_tests::{reserved, Harness, Route};
use super::what_if_tests::rows;

const OP: &str = "route.personal_model";
const HARNESS: &str = "thalamus-harness";
const SUMMARY: &str = "magic-context.summary";
const DREAM: &str = "magic-context.dream";
const NIGHTLY: &str = "magic-context.dream.check-notes.weekly";

fn inventory(task: &str, harness: &str, profile: &str) -> Value {
    let models: Vec<Value> = ["chat", "profile", "project", "pi", "second"]
        .map(|model| {
            json!({
                "provider": "example", "model": model, "sign_in": "app:example",
                "context": 20000, "output": 2000, "efforts": []
            })
        })
        .into();
    let mut params = json!({
        "task": task,
        "app_models": {
            "format": 1,
            "app": { "harness": harness, "profile": profile, "version": "1.0" },
            "read_at_ms": 124,
            "complete": true,
            "default_model": { "provider": "example", "model": "chat" },
            "sign_ins": [{ "id": "app:example", "provider": "example", "names": "provider",
                           "kind": "oauth", "address": "internet" }],
            "models": models,
        },
        "tried": [],
    });
    if task == SUMMARY {
        params["chat_model"] =
            json!({ "provider": "example", "model": "chat", "sign_in": "app:example" });
    }
    params
}

fn order(consumer: &str, model: &str) -> Value {
    json!({ "consumer": consumer, "order": [{ "model": format!("example/{model}") }] })
}

fn harness() -> Arc<Harness> {
    let harness = Harness::new("personal-model");
    harness.edit_config(|config| {
        config["personal_models"] = json!([
            { "harness": "opencode2", "profile_id": "daily",
              "choices": [order(SUMMARY, "profile"), order(DREAM, "profile")],
              "projects": [
                  { "project_id": "project-a", "choices": [order(SUMMARY, "project"), order(NIGHTLY, "project")] },
                  { "project_id": "project-empty", "choices": [{ "consumer": NIGHTLY, "order": [] }] }
              ] },
            { "harness": "opencode2", "profile_id": "second", "choices": [order(SUMMARY, "second")] },
            { "harness": "pi", "profile_id": "daily", "choices": [order(SUMMARY, "pi")] }
        ]);
    });
    harness
}

fn stamp(owner: &str, project: Option<&str>, personal: bool) -> Value {
    let mut scope = json!({
        "owner": reserved(owner), "ref": format!("synthetic-{}", project.unwrap_or("unassigned")), "scope_epoch": 1,
        "kind": "head", "owner_authorized": false,
    });
    if let Some(project) = project {
        scope["project_id"] = json!(project);
    }
    if personal {
        scope["attributes"] = json!({"personal": true});
    }
    scope
}

async fn bind(
    harness: &Arc<Harness>,
    principal: Value,
    claim: Option<&str>,
    scope: Option<Value>,
) -> Route {
    let channel = harness.reserve_channel();
    let mut bind = json!({
        "op": "route.bind", "route_channel": channel, "epoch": 1,
        "target": {"kind": "management_surface", "module_id": crate::DEFAULT_MODULE_ID},
        "identity": {"project_root": cortexkit_test_support::scratch_root(),
                     "harness": "synthetic", "session": "synthetic-session"},
        "principal": principal,
    });
    if let Some(claim) = claim {
        bind["caller"] = json!({
            "incarnation": "fixture", "spawn": 1, "authority_epoch": 0, "claim": claim,
            "origin": "other", "first_party": false,
            "approved_declarations_digest": "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
        });
    }
    if let Some(scope) = scope {
        bind["scope"] = scope;
    }
    harness.bind_frame(bind, channel, 1).await
}

async fn own(harness: &Arc<Harness>, project: Option<&str>) -> Route {
    bind(
        harness,
        reserved(HARNESS),
        Some("own"),
        Some(stamp(HARNESS, project, true)),
    )
    .await
}

async fn reply(route: &Route, params: &Value) -> Value {
    let (ty, body) = route.call(OP, params).await;
    assert_eq!(ty, FrameType::Response, "{body}");
    body["result"].clone()
}

fn error((ty, body): (FrameType, Value), code: &str) -> ErrorBody {
    assert_eq!(ty, FrameType::Error, "{body}");
    let error: ErrorBody = serde_json::from_value(body).unwrap();
    assert_eq!(error.code, code, "{}", error.message);
    assert!(error.detail.is_none());
    error
}

#[tokio::test]
async fn personal_choices_use_only_exact_inventory_keys_and_the_stamped_project() {
    let harness = harness();
    let a = own(&harness, Some("project-a")).await;
    let b = own(&harness, Some("project-b")).await;
    let empty = own(&harness, Some("project-empty")).await;
    let no_project = own(&harness, None).await;
    let before = rows(&harness);
    let calls = harness.store().routing_call_counts().unwrap();
    let writes = harness.store().account_write_transaction_count_for_test();

    assert_eq!(
        reply(&a, &inventory(SUMMARY, "opencode2", "daily")).await,
        json!({ "choice": { "provider": "example", "model": "project", "sign_in": "app:example",
                            "context": 20000, "output": 2000, "source": "configured" } })
    );
    for (route, app, profile, expected) in [
        (&b, "opencode2", "daily", "profile"),
        (&no_project, "opencode2", "daily", "profile"),
        (&a, "opencode2", "second", "second"),
        (&a, "pi", "daily", "pi"),
        (&a, "opencode2", "Daily", "chat"),
        (&a, "Pi", "daily", "chat"),
    ] {
        let result = reply(route, &inventory(SUMMARY, app, profile)).await;
        assert_eq!(
            result["choice"]["model"], expected,
            "{app}/{profile}: {result}"
        );
    }
    let nightly = inventory(NIGHTLY, "opencode2", "daily");
    assert_eq!(reply(&a, &nightly).await["choice"]["model"], "project");
    assert_eq!(reply(&b, &nightly).await["choice"]["model"], "profile");
    assert_eq!(
        reply(&empty, &nightly).await,
        json!({ "none": { "code": "cost_unknown", "retryable": false } })
    );
    assert_eq!(
        reply(&empty, &inventory(DREAM, "opencode2", "daily")).await["choice"]["model"],
        "profile"
    );
    assert_eq!(
        rows(&harness),
        before,
        "personal routing changes no store rows"
    );
    assert_eq!(
        harness.store().account_write_transaction_count_for_test(),
        writes
    );
    assert_eq!(harness.store().routing_call_counts().unwrap(), calls);
}

#[tokio::test]
async fn personal_model_requires_the_verified_harness_on_its_own_personal_stamp() {
    let harness = harness();
    let personal = stamp(HARNESS, Some("project-a"), true);
    let params = inventory(SUMMARY, "opencode2", "daily");
    for (principal, claim, scope) in [
        (reserved(HARNESS), Some("own"), None),
        (
            reserved(HARNESS),
            Some("own"),
            Some(stamp(HARNESS, Some("project-a"), false)),
        ),
        (reserved(HARNESS), None, Some(personal.clone())),
        (reserved(HARNESS), Some("relay"), Some(personal.clone())),
        (reserved(HARNESS), Some("brokered"), Some(personal.clone())),
        (
            json!({"kind": "unverified"}),
            Some("own"),
            Some(personal.clone()),
        ),
        (reserved("foreign"), Some("own"), Some(personal)),
        (
            reserved(HARNESS),
            Some("own"),
            Some(stamp("foreign", None, true)),
        ),
        (
            reserved("foreign"),
            Some("own"),
            Some(stamp("foreign", None, true)),
        ),
    ] {
        let caller = bind(&harness, principal, claim, scope).await;
        let before = rows(&harness);
        let calls = harness.store().routing_call_counts().unwrap();
        error(caller.call(OP, &params).await, "not_permitted");
        assert_eq!(rows(&harness), before);
        assert_eq!(harness.store().routing_call_counts().unwrap(), calls);
    }
}

#[tokio::test]
async fn personal_scope_cannot_be_supplied_in_a_request() {
    let harness = harness();
    let managed = bind(
        &harness,
        reserved(HARNESS),
        Some("own"),
        Some(stamp(HARNESS, Some("project-a"), false)),
    )
    .await;
    let mut params = inventory(SUMMARY, "opencode2", "daily");
    params["scope"] = stamp(HARNESS, Some("project-a"), true);
    let calls = harness.store().routing_call_counts().unwrap();
    error(managed.call(OP, &params).await, "not_permitted");
    assert_eq!(harness.store().routing_call_counts().unwrap(), calls);
}

#[tokio::test]
async fn managed_operations_never_leave_the_personal_lane() {
    let harness = harness();
    let personal = own(&harness, None).await;
    let managed = bind(
        &harness,
        reserved(HARNESS),
        Some("own"),
        Some(stamp(HARNESS, None, false)),
    )
    .await;
    let before = rows(&harness);
    let calls = harness.store().routing_call_counts().unwrap();
    let writes = harness.store().account_write_transaction_count_for_test();
    error(
        personal.call("role.describe", &json!({})).await,
        "not_permitted",
    );
    for operation in crate::served_operations()
        .into_iter()
        .filter(|op| op.name != OP)
    {
        error(
            personal.call(&operation.name, &json!({})).await,
            "not_permitted",
        );
    }
    assert_eq!(
        rows(&harness),
        before,
        "even refused calls must not be recorded"
    );
    assert_eq!(
        harness.store().account_write_transaction_count_for_test(),
        writes
    );
    assert_eq!(harness.store().routing_call_counts().unwrap(), calls);

    let (ty, response) = managed.call("role.describe", &json!({})).await;
    assert_eq!(ty, FrameType::Response, "{response}");
    assert!(!response["result"]["ops"]
        .as_array()
        .unwrap()
        .contains(&json!(OP)));
    let counts = harness.store().routing_call_counts().unwrap().counts;
    assert_eq!(counts.len(), 1, "only the managed control records a call");
    assert_eq!(counts[0].method, "role.describe");
    assert_eq!(counts[0].calls, 1);
}

#[tokio::test]
async fn personal_route_errors_never_echo_body_values_or_unknown_fields() {
    let harness = harness();
    let route = own(&harness, Some("project-a")).await;
    let before = rows(&harness);
    let calls = harness.store().routing_call_counts().unwrap();
    const MARKER: &str = "fixture-not-for-output";

    let unknown = error(route.call(MARKER, &json!({})).await, "unknown_method");
    assert!(!unknown.message.contains(MARKER));
    let mut params = inventory(SUMMARY, "opencode2", "daily");
    params["project_id"] = json!(MARKER);
    let refusal = error(route.call(OP, &params).await, "invalid_request");
    assert!(!refusal.message.contains(MARKER));
    params.as_object_mut().unwrap().remove("project_id");
    params[MARKER] = json!(true);
    let refusal = error(route.call(OP, &params).await, "invalid_request");
    assert!(!refusal.message.contains(MARKER));

    params.as_object_mut().unwrap().remove(MARKER);
    params["task"] = json!(NIGHTLY);
    error(route.call(OP, &params).await, "invalid_request");
    let (ty, body) = route.call_raw_params(OP, b"[malformed").await;
    error(
        (ty, serde_json::from_slice(&body).unwrap()),
        "invalid_request",
    );
    assert_eq!(rows(&harness), before);
    assert_eq!(harness.store().routing_call_counts().unwrap(), calls);
}

#[test]
fn personal_capability_and_query_are_registered_together() {
    let manifest = serde_json::to_value(crate::manifest(crate::DEFAULT_MODULE_ID)).unwrap();
    assert!(manifest["capabilities"]["provides"]
        .as_array()
        .unwrap()
        .contains(&json!("scope-personal/v1")));
    let operations = crate::served_operations();
    let registered: Vec<_> = operations
        .iter()
        .filter(|operation| operation.name == OP)
        .collect();
    assert_eq!(registered.len(), 1);
    assert_eq!(
        registered[0].kind,
        subc_protocol::manifest::ManagementOperationKind::Query
    );
}
