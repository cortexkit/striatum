//! `diagnostics.findings` on the wire: who may read it, what a flow-scoped
//! route may reach, and a seeded store read end to end.

use std::sync::Arc;

use serde_json::{json, Value};
use striatum_core::route_state_store::CredentialRefusal;
use subc_protocol::FrameType;

use super::conformance_tests::{reserved, Harness, Route};

#[path = "diagnostics_reachable_tests.rs"]
mod reachable;

const NOW: u64 = 1_800_000_000_000;
const OP: &str = crate::diagnostics_findings::OP;

#[tokio::test]
async fn live_diagnostics_group_active_unmapped_logins_as_info() {
    use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};

    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("diagnostics-unmapped-logins");
    let row = |id: &str, category: &str, state: &str| ListedCredential {
        id: id.into(),
        state: state.into(),
        categories: vec![category.into()],
        serves: vec!["example".into()],
        auth_method: Some("apikey".into()),
        ..Default::default()
    };
    let mut listing = ScopedCredentialListing {
        view: "unmapped-diagnostics".into(),
        grant_tuples: crate::broca_credentials::every_permission(),
        credentials: (1..=7)
            .rev()
            .map(|n| {
                row(
                    &format!("login-{n}"),
                    if n == 7 {
                        "llm-gateway"
                    } else {
                        "llm-provider"
                    },
                    "active",
                )
            })
            .chain([
                row("disabled", "llm-provider", "disabled"),
                row("media", "media-provider", "active"),
                row("search", "web-search", "active"),
            ])
            .collect(),
        ..Default::default()
    };
    let mut mapped = row("mapped", "llm-provider", "active");
    mapped.provider_ids = vec!["example".into()];
    listing.credentials.push(mapped);
    {
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        credentials.apply_listing(&listing, NOW);
        assert_eq!(
            credentials.health_report(NOW).status,
            subc_protocol::session::HealthStatus::Ok
        );
    }
    hosts(&[("prefrontal", true)]);
    let head = scoped(&harness, "bridge-relay", head_scope("prefrontal")).await;
    let (ty, reply) = head.call(OP, &json!({})).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    let findings: Vec<_> = reply["result"]["findings"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|finding| finding["check"] == "login_without_provider")
        .collect();
    assert_eq!(findings.len(), 1, "{reply}");
    let finding = findings[0];
    assert_eq!(finding["severity"], "info");
    assert_eq!(finding["count"], 7);
    assert_eq!(finding["samples"].as_array().unwrap().len(), 5);
    assert_eq!(finding["summary"], "These keys or sign-ins name no provider, so routing offers no model from them: login-1, login-2, login-3, login-4, login-5 and 2 more. `ck auth status` shows more about them.");
    assert_eq!(finding["hint"], "");
    assert_eq!(
        finding["causes"],
        json!([{"code":"login_without_provider","group":"sign_in"}])
    );
}

fn assert_vector(name: &str, value: &Value) {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures/contracts/diagnostics-findings-v1")
        .join(name);
    let mut bytes = serde_json::to_vec_pretty(value).unwrap();
    bytes.push(b'\n');
    if std::env::var_os("UPDATE_DIAGNOSTICS_FINDINGS_VECTORS").is_some() {
        std::fs::write(&path, &bytes).unwrap();
    }
    assert_eq!(bytes, std::fs::read(path).unwrap(), "vector {name}");
}

#[tokio::test]
async fn diagnostics_findings_v1_vectors_match_serving_replies() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("diagnostics-v1-vectors");
    hosts(&[("prefrontal", true)]);
    let head = scoped(&harness, "bridge-relay", head_scope("prefrontal")).await;
    for (name, params, window) in [
        ("request-empty.json", json!({}), 21_600_000),
        ("request-window.json", json!({"window_ms": 60_000}), 60_000),
        (
            "request-max-window.json",
            json!({"window_ms": 604_800_000}),
            604_800_000,
        ),
    ] {
        assert_vector(name, &json!({"method": OP, "params": params}));
        let (ty, reply) = head.call(OP, &params).await;
        assert_eq!(ty, FrameType::Response, "{reply}");
        assert_eq!(reply["result"]["window_ms"], window);
        assert_eq!(reply["result"]["findings"], json!([]));
    }
    harness
        .store()
        .record_credential_entitlement_fence(
            &CredentialRefusal {
                provider_id: "inception".into(),
                credential_id: "apikey:inception:test-credential".into(),
                code: "billing_exhausted".into(),
            },
            None,
            NOW as i64 - 10 * 60_000,
        )
        .unwrap();
    let (ty, mut reply) = head.call(OP, &json!({})).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    assert_eq!(reply["result"]["findings"].as_array().unwrap().len(), 1);
    // Agent Coordination publishes this sample, and other modules pin its
    // bytes, so routing can't change it alone. Its hint still names the
    // operation that a person can't call. The hint is text for a reader and no
    // part of the contract, so it's compared apart, with what routing says now.
    let mut published: Value = serde_json::from_slice(include_bytes!(
        "../../fixtures/contracts/diagnostics-findings-v1/reply-routing-findings.json"
    ))
    .unwrap();
    published["result"]["findings"][0]["hint"].take();
    assert_eq!(
        reply["result"]["findings"][0]["hint"].take(),
        "Top up the credential's paid balance. To have routing try the login again at once, run \
         `ck striatum fences clear apikey:inception:test-credential`. Non-quota refusals permit \
         one probe after at most 1h; quota holds recheck every 15m without a fresh reading."
    );
    assert_eq!(reply, published);
}

/// A model can be blocked on every login while no other list of the report
/// names anything.
#[tokio::test]
async fn a_model_blocked_on_a_login_is_listed_until_the_login_is_cleared() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("diagnostics-login-blocks");
    hosts(&[("prefrontal", true)]);
    let now = NOW as i64;
    let block = |model: &str, until_ms: i64| striatum_store::AccountRouteFence {
        provider: "example-provider".into(),
        credential_id: "oauth:example".into(),
        model: model.into(),
        until_ms,
        decision_id: String::new(),
        recorded_at: now - 60_000,
    };
    let later = now + 30 * 60_000;
    let store = harness.store();
    store
        .record_account_route_fence(&block("limited", later))
        .unwrap();
    store
        .record_billing_account_route_fence(&block("spent", later))
        .unwrap();
    store
        .record_transient_account_route_fence(&block("failing", later))
        .unwrap();
    store
        .record_transient_account_route_fence(&block("back-again", now - 1))
        .unwrap();

    let head = scoped(&harness, "bridge-relay", head_scope("prefrontal")).await;
    let (ty, reply) = head.call(OP, &json!({})).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    let findings = reply["result"]["findings"].as_array().unwrap();
    let listed: Vec<_> = findings
        .iter()
        .map(|finding| {
            assert_eq!(finding["check"], "route_blocks", "{finding}");
            assert_eq!(finding["first_seen_ms"], now - 60_000, "{finding}");
            assert!(
                finding["hint"]
                    .as_str()
                    .unwrap()
                    .contains("`ck striatum fences clear oauth:example`"),
                "{finding}"
            );
            (
                finding["key"].as_str().unwrap(),
                finding["samples"][0]["next_test_at_ms"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        listed,
        [
            (
                "login_block:example-provider/oauth:example/failing/transient_route",
                later
            ),
            (
                "login_block:example-provider/oauth:example/limited/account_route",
                now + 14 * 60_000
            ),
            (
                "login_block:example-provider/oauth:example/spent/non_quota_route",
                later
            ),
        ]
    );

    let person = harness.bind(json!({"kind": "direct"}), None).await;
    let (ty, cleared) = person
        .call(
            "route.clear_credential_fences",
            &json!({"credentialId": "oauth:example"}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{cleared}");
    // The person hears of the blocks that the report listed, and no other.
    let models: Vec<_> = cleared["result"]["cleared"]
        .as_array()
        .unwrap()
        .iter()
        .map(|block| block["model"].as_str().unwrap())
        .collect();
    assert_eq!(models, ["limited", "spent", "failing"]);
    let (_, reply) = head.call(OP, &json!({})).await;
    assert_eq!(reply["result"]["findings"], json!([]));
}

fn hosts(entries: &[(&str, bool)]) {
    super::consumers::replace_catalog(&Value::Array(
        entries
            .iter()
            .map(|(module, host)| {
                json!({"module_id":module,"nonce_verified":true,
                       "provides":if *host {vec!["agent-host/v1"]} else {vec![]}})
            })
            .collect(),
    ));
}

/// A route bound under a scope stamp the daemon would send.
async fn scoped(harness: &Arc<Harness>, principal: &str, scope: Value) -> Route {
    let channel = harness.reserve_channel();
    harness
        .bind_frame(
            json!({
                "op":"route.bind", "route_channel":channel, "epoch":1,
                "target":{"kind":"management_surface","module_id":crate::DEFAULT_MODULE_ID},
                "identity":{"project_root":cortexkit_test_support::scratch_root(),
                            "harness":"diagnostics","session":format!("session-{channel}")},
                "principal":reserved(principal),
                "scope":scope,
            }),
            channel,
            1,
        )
        .await
}

fn head_scope(owner: &str) -> Value {
    json!({"owner":reserved(owner),"ref":"head-session","scope_epoch":3,"kind":"head",
           "owner_authorized":true})
}

fn flow_scope(owner_authorized: bool) -> Value {
    json!({"owner":reserved("prefrontal"),"ref":"flow-scope","scope_epoch":4,"kind":"head",
           "owner_authorized":owner_authorized,"attributes":{"flow_id":"routing-watch"}})
}

#[tokio::test]
async fn head_routes_and_flow_scopes_read_findings_and_everyone_else_is_refused() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("diagnostics-admission");
    hosts(&[("prefrontal", true), ("plain-module", false)]);

    let head = scoped(&harness, "bridge-relay", head_scope("prefrontal")).await;
    let reply = head.call(OP, &json!({})).await;
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    assert_eq!(
        reply.1["result"],
        json!({"generated_at_ms": NOW, "window_ms": 21_600_000, "findings": []}),
        "a clean store reports no finding"
    );

    let flow = scoped(&harness, "basal", flow_scope(true)).await;
    let reply = flow.call(OP, &json!({"window_ms": 60_000})).await;
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    assert_eq!(reply.1["result"]["window_ms"], 60_000);

    let refused: Vec<(&str, Route)> = vec![
        (
            "unscoped module",
            harness.bind(reserved("plain-module"), None).await,
        ),
        (
            "operator shell",
            harness.bind(json!({"kind": "direct"}), None).await,
        ),
        (
            "head scope of a module that hosts no agents",
            scoped(&harness, "bridge-relay", head_scope("plain-module")).await,
        ),
        (
            "ephemeral scope of an agent host",
            scoped(
                &harness,
                "bridge-relay",
                json!({"owner":reserved("prefrontal"),"ref":"e","scope_epoch":1,
                       "kind":"ephemeral","owner_authorized":true}),
            )
            .await,
        ),
        (
            "flow id from an unauthorized owner",
            scoped(&harness, "basal", flow_scope(false)).await,
        ),
    ];
    for (who, route) in refused {
        let reply = route.call(OP, &json!({})).await;
        assert_eq!(reply.0, FrameType::Error, "{who}: {}", reply.1);
        assert_eq!(reply.1["code"], "not_permitted", "{who}: {}", reply.1);
    }

    let reply = head.call(OP, &json!({"window_ms": 0})).await;
    assert_eq!(reply.1["code"], "invalid_request", "{}", reply.1);
    let reply = head.call(OP, &json!({"since_ms": 1})).await;
    assert_eq!(reply.1["code"], "invalid_request", "{}", reply.1);
}

#[tokio::test]
async fn a_flow_scoped_route_reaches_only_the_allowlisted_ops() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("diagnostics-flow-fence");
    hosts(&[("prefrontal", true)]);
    let flow = scoped(&harness, "broca", flow_scope(true)).await;
    // The exact refusal Basal maps as final and never retries.
    let (ty, body) = flow.call_raw("route.explain", &json!({})).await;
    assert_eq!(ty, FrameType::Error);
    assert_eq!(
        String::from_utf8(body).unwrap(),
        r#"{"code":"flow_scope_not_supported","message":"route.explain does not run under a flow scope; flows may call: diagnostics.findings","detail":{"allowed_ops":["diagnostics.findings"],"op":"route.explain"}}"#
    );
    for (method, params) in [
        ("route.select", json!({"consumer": "flow"})),
        (
            "route.set_decision_outcome",
            json!({"decisionID":"d","outcome":"success"}),
        ),
        (
            "route.account_for",
            json!({"provider":"p","model":"m","admission_id":"a"}),
        ),
        ("role.describe", json!({})),
    ] {
        let reply = flow.call(method, &params).await;
        assert_eq!(reply.0, FrameType::Error, "{method}: {}", reply.1);
        assert_eq!(
            reply.1["code"], "flow_scope_not_supported",
            "{method}: {}",
            reply.1
        );
        assert_eq!(reply.1["detail"]["op"], method, "{}", reply.1);
    }
    let reply = flow.call(OP, &json!({})).await;
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    // A head route is not fenced.
    let head = scoped(&harness, "bridge-relay", head_scope("prefrontal")).await;
    let reply = head.call("role.describe", &json!({})).await;
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
}

/// Basal's own model selection and outcome calls go out on its unscoped
/// `reserved:basal` route, which the flow gate never touches.
#[tokio::test]
async fn basal_unscoped_routing_calls_are_not_fenced() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("diagnostics-basal-unscoped");
    let basal = harness.bind(reserved("basal"), None).await;
    // The body Basal's routing selector sends for a flow's model call.
    let select = basal
        .call(
            "route.select",
            &json!({"excludeRouteKeys":[],"requirements":{"eq":20,"iq":70},
                    "sendID":"send-1","substrate":"broca","targetAgent":"flow",
                    "taskId":"flow:flow-a:run-a"}),
        )
        .await;
    assert_ne!(select.1["code"], "flow_scope_not_supported", "{}", select.1);
    let outcome = basal
        .call(
            "route.set_decision_outcome",
            &json!({"decisionID":"decision-1","outcome":"success"}),
        )
        .await;
    assert_ne!(
        outcome.1["code"], "flow_scope_not_supported",
        "{}",
        outcome.1
    );
    // An unscoped route is no flow scope, so the diagnosis stays closed to it.
    let diagnosis = basal.call(OP, &json!({})).await;
    assert_eq!(diagnosis.1["code"], "not_permitted", "{}", diagnosis.1);
}

#[test]
fn the_manifest_declares_flow_scope_support() {
    let manifest = crate::manifest(crate::DEFAULT_MODULE_ID);
    let provides = &manifest.capabilities.as_ref().unwrap().provides;
    assert!(
        provides
            .iter()
            .any(|capability| capability == subc_protocol::scope::FLOW_SCOPES_CAPABILITY),
        "{provides:?}"
    );
    assert_eq!(crate::diagnostics_findings::FLOW_SCOPE_OPS, [OP]);
    let flow_operations = manifest
        .flow_operations
        .as_ref()
        .expect("routing must declare its flow operations");
    assert_eq!(
        flow_operations.as_slice(),
        crate::diagnostics_findings::FLOW_SCOPE_OPS
    );
    for name in flow_operations {
        assert!(
            manifest.provides.iter().any(|role| matches!(
                role,
                subc_protocol::manifest::ProviderRole::ManagementSurface { operations, .. }
                    if operations.iter().any(|operation| &operation.name == name)
            )),
            "flow operation {name} must be a manifest management operation"
        );
    }
    assert!(crate::served_operations().iter().any(|operation| {
        operation.name == OP
            && operation.kind == subc_protocol::manifest::ManagementOperationKind::Query
    }));
}

#[tokio::test]
async fn the_diagnosis_reads_the_live_store() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("diagnostics-store");
    hosts(&[("prefrontal", true)]);
    harness
        .store()
        .record_credential_entitlement_fence(
            &CredentialRefusal {
                provider_id: "inception".into(),
                credential_id: "apikey:inception:main".into(),
                code: "billing_exhausted".into(),
            },
            None,
            NOW as i64 - 3 * 60 * 60 * 1000,
        )
        .unwrap();
    let head = scoped(&harness, "bridge-relay", head_scope("prefrontal")).await;
    let reply = head.call(OP, &json!({})).await;
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    let findings = reply.1["result"]["findings"].as_array().unwrap();
    assert_eq!(findings.len(), 1, "{findings:#?}");
    assert_eq!(findings[0]["check"], "credential_fences");
    assert_eq!(findings[0]["key"], "inception/apikey:inception:main");
    assert_eq!(findings[0]["severity"], "error");
    assert_eq!(
        harness
            .store()
            .credential_entitlement_fences()
            .unwrap()
            .len(),
        1,
        "the diagnosis lifts nothing"
    );
}
