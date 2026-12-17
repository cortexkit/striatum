//! Which surface answers a request on a name the older ops and `routing/v1`
//! share. The marker selects the request parser, but both account admission
//! paths return the same success shape. The v1 parser names older-only
//! members it refuses.

use cortexkit_role_routing::account::AccountForAnswer;
use cortexkit_role_routing_conformance::fixture;
use serde_json::{json, Value};
use subc_protocol::FrameType;

use super::claims;
use super::conformance_tests::{install_catalog, reserved, Harness, Route};

fn body(method: &str, params: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({ "method": method, "params": params })).unwrap()
}

#[test]
fn the_older_shapes_are_recognised_by_their_marker_alone() {
    let v1_select = json!({"consumer": "flow", "requirements": {"iq": 50}});
    assert!(claims(&body("route.select", v1_select)));
    assert!(claims(&body(
        "route.select",
        json!({"targetAgent": "mason", "requirements": {"iq": 50, "eq": 50}})
    )));
    for method in ["route.account_for", "route.account_observe"] {
        assert!(claims(&body(method, json!({"event_id": "e"}))), "{method}");
        assert!(
            !claims(&body(method, json!({"caller": {"runner": "broca"}}))),
            "{method}"
        );
    }
    for method in [
        "role.describe",
        "route.report",
        "route.select_panel",
        "route.account_status",
        "route.explain",
        "route.budget_quote",
        "route.head_choices",
    ] {
        assert!(claims(&body(method, json!({}))), "{method}");
    }
    for method in ["route.model_facts", "route.catalog_targets"] {
        assert!(!claims(&body(method, json!({}))), "{method}");
    }
}

#[test]
fn the_manifest_registers_one_selection_pass() {
    let operations = crate::served_operations();
    let selects: Vec<_> = operations
        .iter()
        .filter(|operation| operation.name == "route.select")
        .collect();
    assert_eq!(
        selects.len(),
        1,
        "route.select is one pass, not two selectors"
    );
    let description = selects[0].description.as_deref().unwrap_or_default();
    assert!(description.contains("One selection pass"), "{description}");
    assert!(crate::handles("route.select"));
    assert!(!crate::handles("route.select_again"));
}

#[tokio::test]
async fn a_wire_v1_request_decodes_one_body_and_captures_one_caller() {
    use crate::test_thread_state::{LifecycleProbe, LIFECYCLE_PROBE};
    use std::sync::{atomic::Ordering::Relaxed, Arc};
    let (_harness, route) = configured().await;
    let baseline = route.call_raw("role.describe", &json!({})).await;
    let probe = Arc::new(LifecycleProbe::default());
    LIFECYCLE_PROBE.with(|slot| slot.replace(Some(probe.clone())));
    assert_eq!(route.call_raw("role.describe", &json!({})).await, baseline);
    assert_eq!(
        (probe.parses.load(Relaxed), probe.callers.load(Relaxed)),
        (1, 1)
    );
}

#[tokio::test]
async fn slow_v1_select_emits_a_timed_and_rate_limited_wire_line() {
    use crate::test_thread_state::{LifecycleProbe, LIFECYCLE_PROBE};
    use std::sync::Arc;
    let (_harness, route) = configured().await;
    let probe = Arc::new(LifecycleProbe {
        delay_select: true,
        ..Default::default()
    });
    LIFECYCLE_PROBE.with(|slot| slot.replace(Some(probe.clone())));
    for _ in 0..2 {
        let (ty, body) = route
            .call(
                "route.select",
                &json!({"consumer":fixture::SUMMARY,"requirements":{"iq":50}}),
            )
            .await;
        assert_eq!(ty, FrameType::Response, "{body}");
    }
    let lines = probe.slow_select_lines.lock().unwrap();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines[0].starts_with("[routing] slow route.select total_ms="),
        "{lines:?}"
    );
    assert!(
        lines[0].contains("writer_queue_wait_ms=") && lines[0].contains("serialization_ms="),
        "{lines:?}"
    );
}

#[tokio::test]
async fn the_manifest_registers_every_advertised_and_v1_only_operation() {
    let (_harness, route) = configured().await;
    let describe = route.call("role.describe", &json!({})).await;
    assert_eq!(describe.0, FrameType::Response, "{}", describe.1);
    let operations = crate::served_operations();
    let names: std::collections::BTreeSet<_> =
        operations.iter().map(|op| op.name.as_str()).collect();
    assert_eq!(
        names.len(),
        operations.len(),
        "manifest contains duplicate operations"
    );
    assert!(names.iter().all(|name| crate::handles(name)));
    let advertised = describe.1["result"]["ops"].as_array().unwrap();
    let missing: std::collections::BTreeSet<_> = advertised
        .iter()
        .map(|op| op.as_str().unwrap())
        .chain(super::V1_ONLY_OPS.iter().copied())
        .filter(|op| !names.contains(op))
        .collect();
    assert!(missing.is_empty(), "served but undeclared: {missing:?}");
}

/// A harness with the kit's consumers and catalog, and a consumer route.
pub(super) async fn configured() -> (std::sync::Arc<Harness>, Route) {
    configured_with(|_| {}).await
}

pub(super) async fn configured_with(
    before_install: impl FnOnce(&Harness),
) -> (std::sync::Arc<Harness>, Route) {
    let harness = Harness::new("dispatch");
    before_install(&harness);
    let consumers: Vec<String> = fixture::consumers()
        .into_iter()
        .map(|consumer| consumer.id)
        .collect();
    harness.edit_config(|config| {
        config["consumers"] = consumers
            .iter()
            .map(|id| {
                (
                    (*id).to_owned(),
                    json!({"owner": fixture::CONSUMER.trim_start_matches("reserved:")}),
                )
            })
            .collect::<serde_json::Map<String, serde_json::Value>>()
            .into();
    });
    install_catalog(&harness, &fixture::catalog());
    let route = harness.bind(reserved(fixture::CONSUMER), None).await;
    (harness, route)
}

fn refused_field(reply: &(FrameType, Value)) -> (&str, &str) {
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    (
        reply.1["code"].as_str().unwrap(),
        reply.1["detail"]["field"].as_str().unwrap_or_default(),
    )
}

#[tokio::test]
async fn route_select_keeps_the_current_answer_and_refuses_old_members() {
    let (_harness, route) = configured().await;
    let v1 = route
        .call(
            "route.select",
            &json!({"consumer": fixture::SUMMARY, "requirements": {"iq": 50}}),
        )
        .await;
    assert_eq!(v1.0, FrameType::Response, "{}", v1.1);
    assert!(v1.1["result"]["decision_id"].is_string(), "{}", v1.1);
    assert!(v1.1["result"]["runner"]["module"].is_string(), "{}", v1.1);

    let mixed = route
        .call(
            "route.select",
            &json!({
                "consumer": fixture::SUMMARY,
                "requirements": {"iq": 50},
                "availableModels": ["example-provider/model-a"],
            }),
        )
        .await;
    assert_eq!(
        refused_field(&mixed),
        ("invalid_request", "availableModels")
    );
}

fn admission(admission_id: &str) -> Value {
    json!({
        "provider": fixture::SUBSCRIPTION_PROVIDER,
        "model": "model-c",
        "conversation_key": format!("conversation-{admission_id}"),
        "admission_id": admission_id,
    })
}

#[tokio::test]
async fn converted_disabled_account_selection_serves_after_one_conversion() {
    let (harness, _) = configured().await;
    let converted = crate::config_convert::convert_value(json!({
        "account_selection": {"enabled": false}
    }))
    .unwrap();
    // The converter writes the shipped account families into `accounts`, but
    // never the retired flag.
    assert!(converted["accounts"].get("enabled").is_none());
    assert!(harness.operator_config().account_flags().enabled);
    let runner = harness.bind(reserved(fixture::RUNNER_ONE), None).await;
    let response = runner
        .call("route.account_for", &admission("disabled"))
        .await;
    assert_eq!(response.0, FrameType::Response, "{}", response.1);
}

#[tokio::test]
async fn named_model_cannot_bypass_operator_not_for() {
    let (harness, route) = configured().await;
    harness.edit_config(|config| {
        config["models"]["example-provider/model-a"] = json!({"not_for": [fixture::SUMMARY]});
    });
    let response = route
        .call(
            "route.select",
            &json!({
                "consumer": fixture::SUMMARY, "requirements": {"iq": 50},
                "pin": "example-provider/model-a"
            }),
        )
        .await;
    assert_eq!(response.0, FrameType::Error, "{}", response.1);
    assert_eq!(response.1["code"], "pin_unavailable", "{}", response.1);
    assert_eq!(response.1["detail"]["reason"], "excluded", "{}", response.1);
}

#[tokio::test]
async fn describe_omits_all_pin_slots_and_select_refuses_them_as_consumers() {
    let (harness, route) = configured().await;
    harness.edit_config(|config| {
        for slot in ["synthesizer", "lab_planner", "spec_designer"] {
            config["consumers"][slot] = json!({"pin": {"model": "example-provider/model-a"}});
        }
    });
    let describe = route.call("role.describe", &json!({})).await;
    assert_eq!(describe.0, FrameType::Response, "{}", describe.1);
    let ids: Vec<_> = describe.1["result"]["consumers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["id"].as_str().unwrap())
        .collect();
    for slot in ["synthesizer", "lab_planner", "spec_designer"] {
        assert!(!ids.contains(&slot), "{ids:?}");
        let selected = route
            .call(
                "route.select",
                &json!({"consumer": slot, "requirements": {"iq": 50}}),
            )
            .await;
        assert_eq!(selected.1["code"], "unknown_consumer", "{}", selected.1);
    }
}

#[tokio::test]
async fn route_account_for_with_and_without_caller_returns_contract_success() {
    let (harness, _) = configured().await;
    harness.edit_config(|config| {
        let model = format!("{}/model-c", fixture::SUBSCRIPTION_PROVIDER);
        config["model_limits"][model] = json!({"context_tokens":123_456});
    });
    let runner = harness.bind(reserved(fixture::RUNNER_ONE), None).await;

    let mut older = admission("older");
    older["caller"] = json!({"runner": fixture::RUNNER_ONE});
    let older = runner.call("route.account_for", &older).await;
    assert_eq!(older.0, FrameType::Response, "{}", older.1);
    let caller_answer: AccountForAnswer = serde_json::from_value(older.1["result"].clone())
        .unwrap_or_else(|error| panic!("caller-bearing success: {error}: {}", older.1));
    assert!(
        older.1["result"]["pin"]["lease_valid_until_ms"].is_u64(),
        "{}",
        older.1
    );

    let v1 = runner.call("route.account_for", &admission("v1")).await;
    assert_eq!(v1.0, FrameType::Response, "{}", v1.1);
    assert!(
        v1.1["result"]["pin"]["lease_valid_until_ms"].is_u64(),
        "{}",
        v1.1
    );
    let plain_answer: AccountForAnswer = serde_json::from_value(v1.1["result"].clone()).unwrap();
    let plain_limits = plain_answer.limits.expect("plain admission has limits");
    assert_eq!(v1.1["result"]["limits"]["context_tokens"], 123_456);
    assert_eq!(caller_answer.limits, Some(plain_limits));
    assert!(
        v1.1["result"]["pin"].get("lease_valid_until").is_none(),
        "{}",
        v1.1
    );

    let mut mixed = admission("mixed");
    mixed["model_decision_id"] = json!("dec_1");
    let mixed = runner.call("route.account_for", &mixed).await;
    assert_eq!(
        refused_field(&mixed),
        ("invalid_request", "model_decision_id")
    );
}

#[tokio::test]
async fn route_account_observe_is_older_with_caller_and_v1_without() {
    let (harness, _) = configured().await;
    let runner = harness.bind(reserved(fixture::RUNNER_ONE), None).await;
    let observation = |event: &str| json!({"event_id": event, "kind": "attempt"});

    let mut older = observation("older");
    older["caller"] = json!({"runner": fixture::RUNNER_ONE});
    let older = runner.call("route.account_observe", &older).await;
    assert_eq!(older.0, FrameType::Response, "{}", older.1);
    // The older answer lists every effect as an object, the note that the
    // observation bound no admission included.
    assert!(
        older.1["result"]["observation"]["effects"][0].is_object(),
        "{}",
        older.1
    );

    let v1 = runner
        .call("route.account_observe", &observation("v1"))
        .await;
    assert_eq!(v1.0, FrameType::Response, "{}", v1.1);
    assert_eq!(
        v1.1["result"]["observation"]["effects"],
        json!([]),
        "{}",
        v1.1
    );

    let mut mixed = observation("mixed");
    mixed["harness"] = json!("pi");
    let mixed = runner.call("route.account_observe", &mixed).await;
    assert_eq!(refused_field(&mixed), ("invalid_request", "harness"));
}

#[tokio::test]
async fn runner_ops_refuse_a_caller_that_is_not_a_known_runner() {
    let (harness, consumer) = configured().await;
    let direct = harness.bind(json!({"kind": "direct"}), None).await;
    for route in [&consumer, &direct] {
        for (method, params) in [
            ("route.account_for", admission("not-a-runner")),
            (
                "route.account_observe",
                json!({"event_id": "e", "kind": "attempt"}),
            ),
        ] {
            let reply = route.call(method, &params).await;
            assert_eq!(reply.0, FrameType::Error, "{method}: {}", reply.1);
            assert_eq!(reply.1["code"], "account_not_authorized", "{method}");
            assert_eq!(reply.1["detail"], json!({}), "{method}");
        }
    }
}
