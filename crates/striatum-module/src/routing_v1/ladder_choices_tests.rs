use super::{conformance_tests::install_head_snapshot, dispatch_tests::configured};
use cortexkit_role_routing_conformance::fixture;
use serde_json::json;
use striatum_core::RouteStateStore;
use subc_protocol::FrameType;

const OP: &str = "route.ladder_choices";

#[test]
fn registered_as_a_local_query() {
    let op = crate::served_operations()
        .into_iter()
        .find(|op| op.name == OP)
        .unwrap();
    assert_eq!(
        op.kind,
        subc_protocol::manifest::ManagementOperationKind::Query
    );
    assert!(crate::handles(OP));
    assert!(super::claims_request(
        &json!({"method":OP,"params":{"consumer":fixture::SUMMARY}})
    ));
}

#[tokio::test]
async fn only_local_settings_clients_can_read_registered_task_choices() {
    let (harness, owner) = configured().await;
    let request = json!({"consumer":fixture::SUMMARY});
    let scoped = harness
        .bind(json!({"kind":"direct"}), Some("example-project"))
        .await;
    let unverified = harness.bind(json!({"kind":"unverified"}), None).await;
    for route in [owner, scoped, unverified] {
        let (ty, reply) = route.call(OP, &request).await;
        assert_eq!(ty, FrameType::Error, "{reply}");
        assert_eq!(reply["code"], "not_permitted");
    }
    let local = harness.bind(json!({"kind":"direct"}), None).await;
    for params in [
        json!({}),
        json!({"consumer":"unknown-task"}),
        json!({"consumer":fixture::SUMMARY,"extra":true}),
    ] {
        let (ty, reply) = local.call(OP, &params).await;
        assert_eq!(ty, FrameType::Error, "{reply}");
        assert_eq!(reply["code"], "invalid_request", "{params}: {reply}");
    }
}

#[tokio::test]
async fn desktop_receives_exact_ladder_values() {
    let (harness, _owner) = configured().await;
    install_head_snapshot(&harness);
    let models: serde_json::Map<_, _> = harness
        .store()
        .get_facts()
        .unwrap()
        .into_iter()
        .map(|fact| {
            (
                format!("{}/{}", fact.provider_id, fact.model_id),
                json!({
                    "existence":"present", "capability.tool_call":true,
                    "limit.context":100000,"limit.output":8192,
                    "capability.reasoning_options":[{"type":"effort","values":["none","high"]}]
                }),
            )
        })
        .collect();
    let snapshot = crate::fusiform_catalog::decode_catalog_get(
        serde_json::to_vec(&json!({"catalog_version":42,"resolved_at_ms":123,"models":models}))
            .unwrap(),
    )
    .unwrap();
    crate::fusiform_catalog::apply_mapped_catalog(
        harness.store(),
        &snapshot,
        Some(&harness.credentials()),
        None,
    )
    .unwrap();
    let local = harness.bind(json!({"kind":"direct"}), None).await;
    let request = json!({"consumer":fixture::SUMMARY});
    let (ty, reply) = local.call(OP, &request).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    let rows = reply["result"]["models"].as_array().unwrap();
    for (model, billing) in [
        ("example-subscription/model-c", "subscription"),
        ("example-provider/model-b", "per_token"),
    ] {
        let row = rows
            .iter()
            .find(|r| r["choices"][0]["value"] == model)
            .unwrap_or_else(|| panic!("missing {model}: {reply}"));
        assert_eq!(row["billing"], billing);
        let choices = row["choices"].as_array().unwrap();
        assert_eq!(choices[0], json!({"value":model}));
        for variant in ["high", "none"] {
            assert!(
                choices.contains(&json!({"value":format!("{model}:{variant}"),"variant":variant})),
                "{reply}"
            );
        }
    }
    let sample = json!({"request":{"method":OP,"params":request},"reply":reply});
    let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/route-ladder-choices-v1/choices.json");
    let bytes = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
    if std::env::var_os("UPDATE_ROUTE_LADDER_CHOICES").is_some() {
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, &bytes).unwrap();
    } else {
        assert_eq!(std::fs::read_to_string(file).unwrap(), bytes);
    }
}
