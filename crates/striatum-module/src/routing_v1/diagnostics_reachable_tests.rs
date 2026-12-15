use super::*;
use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use striatum_core::RouteStateStore;

const CHECK: &str = "unscored_reachable_model";
const CANONICAL: &str = "fixture-lab/new-chat";
const ROUTE: &str = "fixture-provider/new-chat";
const KEYLESS: &str = "fixture-provider/keyless-chat";

fn listing(provider: &str, state: &str) -> ListedCredential {
    ListedCredential {
        id: format!("fixture-login-{provider}"),
        account_id: Some(format!("fixture-account-{provider}")),
        state: state.into(),
        categories: vec!["llm-provider".into()],
        credential_type: "oauth".into(),
        auth_method: Some("oauth".into()),
        provider_ids: vec![provider.into()],
        ..Default::default()
    }
}

#[tokio::test]
async fn unscored_reachable_models_are_reported_without_a_selection() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("diagnostics-reachable-models");
    hosts(&[("prefrontal", true)]);
    harness.edit_config(|config| {
        config["runners"] = json!([
            {"module":"fixture-runner", "via_vault":true},
            {"module":"fixture-keyless-runner"}
        ]);
        config["models"][ROUTE] = json!({"pin_only":true, "not_for":["mason"]});
        config["models"]["fixture-provider/excluded"] = json!({"only_for":[]});
    });
    let credentials = harness.credentials();
    {
        let mut credentials = credentials.lock().unwrap();
        credentials.apply_listing(
            &ScopedCredentialListing {
                view: "reachable-fixture".into(),
                credentials: vec![
                    listing("fixture-provider", "active"),
                    listing("signed-out-provider", "needs_reauth"),
                ],
                ..Default::default()
            },
            NOW,
        );
        for (module, vault) in [("fixture-runner", true), ("fixture-keyless-runner", false)] {
            credentials.runner_declarations.insert(
                module.into(),
                super::super::runners::parse_declaration(
                    &json!({"runner":{"follows_account_choice":vault}}),
                )
                .unwrap()
                .unwrap(),
            );
        }
    }
    harness.publish_runner_serves("fixture-runner", &json!({"generation":"reachable-fixture", "entries":[
        {"provider":"fixture-provider", "models":["new-chat","wrong-login","non-chat","graded","excluded"]},
        {"provider":"signed-out-provider", "models":"all"},
        {"provider":"missing-login-provider", "models":"all"}
    ]}));
    harness.publish_runner_serves(
        "fixture-keyless-runner",
        &json!({"generation":"keyless-fixture", "entries":[
            {"provider":"fixture-provider", "models":["keyless-chat"], "login":"none"}
        ]}),
    );
    let snapshot = crate::fusiform_catalog::decode_catalog_get(
        &serde_json::to_vec(&json!({
            "catalog_version": 42, "resolved_at_ms": NOW,
            "quality_scores":{"graded_by":"operator", "graded_at_ms":NOW},
            "login_methods":[
                {"model":ROUTE, "auth_methods":["oauth"]},
                {"model":"fixture-provider/no-runner", "auth_methods":["oauth"]},
                {"model":"fixture-provider/non-chat", "auth_methods":["oauth"]},
                {"model":"fixture-provider/graded", "auth_methods":["oauth"]},
                {"model":"fixture-provider/excluded", "auth_methods":["oauth"]},
                {"model":"fixture-provider/wrong-login", "auth_methods":["apikey"]},
                {"model":KEYLESS, "auth_methods":["apikey"]}
            ],
            "models":{
                (ROUTE):{"existence":"present", "model.type":"chat", "model.canonical_id":CANONICAL},
                (KEYLESS):{"existence":"present", "model.type":"chat", "model.canonical_id":CANONICAL},
                "fixture-provider/wrong-login":{"existence":"present", "model.type":"chat"},
                "signed-out-provider/new-chat":{"existence":"present", "model.type":"chat"},
                "missing-login-provider/new-chat":{"existence":"present", "model.type":"chat"},
                "fixture-provider/no-runner":{"existence":"present", "model.type":"chat"},
                "fixture-provider/non-chat":{"existence":"present", "model.type":"embedding"},
                "fixture-provider/graded":{"existence":"present", "model.type":"chat", "quality.elo":1500, "quality.eq":1500},
                "fixture-provider/excluded":{"existence":"present", "model.type":"chat"}
            }
        }))
        .unwrap(),
    )
    .unwrap();
    // Keep rows the catalog had already imported, even though neither provider
    // has an active login when the diagnostic first checks them.
    for provider in ["signed-out-provider", "missing-login-provider"] {
        crate::fusiform_catalog::apply_mapped_catalog(
            harness.store(),
            &snapshot,
            None,
            Some(provider),
        )
        .unwrap();
    }
    crate::fusiform_catalog::apply_catalog_snapshot(
        harness.store(),
        &snapshot,
        Some(&harness.config_path_for_test()),
        None,
        Some(&credentials),
        "fixture catalog",
    )
    .unwrap();
    for route in [
        ROUTE,
        KEYLESS,
        "signed-out-provider/new-chat",
        "missing-login-provider/new-chat",
        "fixture-provider/wrong-login",
        "fixture-provider/no-runner",
        "fixture-provider/non-chat",
        "fixture-provider/graded",
        "fixture-provider/excluded",
    ] {
        assert!(
            harness
                .store()
                .get_fact_by_route_key(route)
                .unwrap()
                .is_some(),
            "missing catalog row for {route}"
        );
    }

    let head = scoped(&harness, "bridge-relay", head_scope("prefrontal")).await;
    let (ty, reply) = head.call(OP, &json!({})).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    let expected = [json!({"model":CANONICAL, "routes":[KEYLESS, ROUTE], "first_seen_ms":NOW})];
    assert_eq!(samples(&reply), expected);

    let mut bytes = serde_json::to_vec_pretty(&reply).unwrap();
    bytes.push(b'\n');
    assert_eq!(
        bytes,
        include_bytes!(
            "../../../../test-vectors/diagnostics-findings-v1/reply-unscored-reachable-model.json"
        )
    );

    let _later = crate::InjectedClock::set(NOW + 1_000);
    let (ty, reply) = head.call(OP, &json!({"window_ms":100})).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    assert_eq!(samples(&reply), expected);

    // A runner can report sign-in loss before the vault has downgraded its login.
    // The alternate keyless route is still reachable and retains the same sighting.
    harness
        .store()
        .record_credential_entitlement_fence(
            &CredentialRefusal {
                provider_id: "fixture-provider".into(),
                credential_id: "fixture-login-fixture-provider".into(),
                code: striatum_core::route_state_store::SIGNED_OUT_FENCE_CODE.into(),
            },
            None,
            NOW as i64 + 1_000,
        )
        .unwrap();
    let (ty, reply) = head.call(OP, &json!({})).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    let fenced = [json!({"model":CANONICAL, "routes":[KEYLESS], "first_seen_ms":NOW})];
    assert_eq!(samples(&reply), fenced);

    drop(head);
    let reopened = super::super::conformance_tests::upgrade_harness(harness);
    let head = scoped(&reopened, "bridge-relay", head_scope("prefrontal")).await;
    let (ty, reply) = head.call(OP, &json!({})).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    assert_eq!(samples(&reply), fenced);
}

fn samples(reply: &Value) -> Vec<Value> {
    reply["result"]["findings"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|finding| finding["check"] == CHECK)
        .map(|finding| json!({
            "model": finding["model"], "routes": finding["routes"], "first_seen_ms": finding["first_seen_ms"],
        }))
        .collect()
}
