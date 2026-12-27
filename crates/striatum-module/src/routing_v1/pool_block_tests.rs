use super::account_classes_tests::{setup, NOW, RUNNER};
use super::conformance_tests::{reserved, Harness, Route};
use super::what_if_tests::rows;
use cortexkit_claustrum_client::ScopedCredentialListing;
use serde_json::{json, Value};
use std::sync::Arc;
use subc_protocol::FrameType;

const OP: &str = "route.pool_block";

fn params() -> Value {
    json!({"provider":"synthetic","model":"model"})
}

pub(super) async fn bound(harness: &Arc<Harness>, claim: &str, scoped: bool) -> Route {
    bound_as(harness, "prefrontal", claim, scoped).await
}

pub(super) async fn bound_as(
    harness: &Arc<Harness>,
    module: &str,
    claim: &str,
    scoped: bool,
) -> Route {
    bound_as_with_capabilities(harness, module, claim, scoped, None).await
}

pub(super) async fn bound_as_with_capabilities(
    harness: &Arc<Harness>,
    module: &str,
    claim: &str,
    scoped: bool,
    capabilities: Option<&[&str]>,
) -> Route {
    let channel = harness.reserve_channel();
    let mut bind = json!({
        "op":"route.bind", "route_channel":channel, "epoch":1,
        "target":{"kind":"management_surface","module_id":crate::DEFAULT_MODULE_ID},
        "identity":{"project_root":cortexkit_test_support::scratch_root(),"harness":"prefrontal","session":"inbox-pool-check"},
        "principal":reserved(module),
        "caller":{"incarnation":"fixture","spawn":1,"authority_epoch":0,"claim":claim,"first_party":false,"origin":"other",
            "approved_declarations_digest":"44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"}
    });
    if let Some(capabilities) = capabilities {
        bind["consumer_capabilities"] = json!(capabilities);
    }
    if scoped {
        bind["scope"] = json!({"owner":reserved("prefrontal"),"ref":"example-head","scope_epoch":1,"kind":"head","owner_authorized":true});
    }
    harness.bind_frame(bind, channel, 1).await
}

#[tokio::test]
async fn pool_check_requires_an_own_unscoped_binding() {
    let (harness, _) = setup("synthetic", false);
    let owner = bound(&harness, "own", false).await;
    let (ty, reply) = owner.call("role.describe", &json!({})).await;
    assert_eq!(ty, FrameType::Response);
    let result = &reply["result"];
    assert!(result["ops"].as_array().unwrap().contains(&json!(OP)));
    assert!(result["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("pool_block")));
    assert!(crate::handles(OP));
    assert_eq!(
        crate::served_operations()
            .into_iter()
            .find(|op| op.name == OP)
            .unwrap()
            .kind,
        subc_protocol::manifest::ManagementOperationKind::Query
    );
    for (claim, scoped) in [
        ("brokered", false),
        ("relay", false),
        ("legacy", false),
        ("unknown-claim", false),
        ("own", true),
    ] {
        let client = bound(&harness, claim, scoped).await;
        let (ty, reply) = client.call(OP, &params()).await;
        assert_eq!(ty, FrameType::Error, "{claim}: {reply}");
        assert_eq!(reply["code"], "account_not_authorized");
    }
    for (principal, scope) in [
        (reserved("prefrontal"), None),
        (reserved(RUNNER), None),
        (reserved("callosum"), None),
        (reserved("prefrontal-helper"), None),
        (json!({"kind":"unverified"}), None),
        (json!({"kind":"direct"}), None),
        (reserved("prefrontal"), Some("example-project")),
    ] {
        let client = harness.bind(principal, scope).await;
        let (ty, reply) = client.call(OP, &params()).await;
        assert_eq!(ty, FrameType::Error, "{reply}");
        assert_eq!(reply["code"], "account_not_authorized");
    }
    for raw in [
        r#"{"provider":"synthetic","model":"other","model":"model"}"#,
        r#"{"provider":"synthetic","provider":"other","model":"model"}"#,
        r#"{"provider":"synthetic","model":"model","caller":"prefrontal"}"#,
        r#"{"provider":"synthetic","model":" "}"#,
        r#"{"provider":"synthetic"}"#,
    ] {
        let (ty, bytes) = owner.call_raw_params(OP, raw.as_bytes()).await;
        let reply: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(ty, FrameType::Error, "{raw}: {reply}");
        assert_eq!(reply["code"], "invalid_request");
    }
}

fn enroll(credentials: &mut crate::broca_credentials::BrocaCredentials, verified: bool) {
    super::runners::DescribeCache::default().catalog(
        &json!([{"module_id":RUNNER,"nonce_verified":verified,"role_declarations":{
            "routing/v1":{"runner":{"follows_account_choice":true}}
        }}]),
        &[],
        credentials,
        NOW as i64,
    );
}

#[tokio::test]
async fn pool_block_runner_requires_current_enrollment_and_an_own_unscoped_binding() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut credentials) = setup("synthetic", false);
    let runner = bound_as(&harness, RUNNER, "own", false).await;
    for verified in [false, true, false] {
        enroll(&mut credentials, verified);
        harness.set_credentials(credentials.clone());
        let (ty, reply) = runner.call(OP, &params()).await;
        if !verified {
            assert_eq!(ty, FrameType::Error, "{reply}");
            assert_eq!(reply["code"], "account_not_authorized");
            continue;
        }
        assert_eq!(ty, FrameType::Response, "{reply}");
        assert_eq!(reply["result"], json!({"blocked":false}));
        for (claim, scoped) in [("own", true), ("relay", false), ("brokered", false)] {
            let other = bound_as(&harness, RUNNER, claim, scoped).await;
            let (ty, reply) = other.call(OP, &params()).await;
            assert_eq!(ty, FrameType::Error, "{reply}");
            assert_eq!(reply["code"], "account_not_authorized");
        }
    }
}

async fn check(owner: &Route, expected: Value) {
    let (ty, body) = owner.call_raw(OP, &params()).await;
    assert_eq!(
        ty,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&body)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"result":expected})
    );
    let decoded = cortexkit_role_routing::pool_block::read_pool_block_reply(&body).unwrap();
    assert_eq!(decoded.is_blocked(), expected["blocked"].as_bool().unwrap());
    if let Some(dir) = std::env::var_os("RECORD_POOL_BLOCK_REPLIES") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        let name = if decoded.is_blocked() {
            "blocked.json"
        } else {
            "no-proof.json"
        };
        std::fs::write(dir.join(name), body).unwrap();
    }
}

#[tokio::test]
async fn a_full_weekly_reading_is_not_a_confirmed_wall_on_the_last_login() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut credentials) = setup("synthetic", false);
    let template = credentials
        .listed_credentials()
        .iter()
        .find(|row| row.id == "oauth:test")
        .unwrap()
        .clone();
    let listing = ScopedCredentialListing {
        view: "weekly".into(),
        credentials: (0..7)
            .map(|i| {
                let mut row = template.clone();
                row.id = format!("oauth:test:{i}");
                row.refresh_adapter = Some("test-source".into());
                row.account_id = Some(format!("account-{i}"));
                row
            })
            .collect(),
        ..Default::default()
    };
    credentials.apply_listing(&listing, NOW);
    enroll(&mut credentials, true);
    harness.set_credentials(credentials);
    let resets = NOW + 7_200_000;
    let readings = |used: f64| {
        let mut state = crate::account_quota::AccountQuotaState::default();
        crate::account_quota::apply_roster_listing(&mut state, &listing, NOW as i64);
        let entries: Vec<_> = listing.credentials.iter().map(|row| json!({
            "provider":"test-source","apiProvider":"synthetic","account":row.account_id,
            "source":"vault","credentialRef":row.id,"fetchedAt":crate::account_selection::rfc3339(NOW as i64),
            "usage":{"secondary":{"usedPercent":used,"windowMinutes":10080,"windowKind":"weekly",
                "resetsAt":crate::account_selection::rfc3339(resets as i64)}}
        })).collect();
        crate::account_quota::apply_provider_reply(
            &mut state,
            "test-source",
            &serde_json::to_vec(&json!({"result":entries,"completeProviders":["test-source"]}))
                .unwrap(),
            NOW as i64,
        )
        .unwrap();
        *crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap() = state;
    };
    readings(10.0);
    let runner = harness.bind(reserved(RUNNER), None).await;
    let owner = bound(&harness, "own", false).await;
    for (i, row) in listing.credentials.iter().enumerate() {
        let (ty, reply) = runner.call("route.account_for",&json!({
            "provider":"synthetic","model":"model","conversation_key":format!("chat-{i}"),
            "admission_id":format!("start-{i}"),"head_turn":true,
            "candidates":{"view_digest":"weekly","accounts":[{"account_id":row.account_id,"credential_id":row.id}]}
        })).await;
        assert_eq!(ty, FrameType::Response, "{reply}");
        assert_eq!(reply["result"]["account"]["credential_id"], row.id);
    }
    readings(100.0);
    for i in 0..7 {
        let before = rows(&harness);
        check(&owner, json!({"blocked":false})).await;
        assert_eq!(rows(&harness), before);
        let (ty, reply) = runner.call("route.account_observe",&json!({
            "event_id":format!("limit-{i}"),"kind":"account_limit_exhausted","admission_id":format!("start-{i}"),
            "limit_window":"seven_day","observed_at_ms":NOW,"resets_at_ms":resets,"resets_at_source":"header"
        })).await;
        assert_eq!(ty, FrameType::Response, "{reply}");
        assert_eq!(reply["result"]["observation"]["bound"], true);
    }
    let before = rows(&harness);
    let reader = bound_as(&harness, RUNNER, "own", false).await;
    for _ in 0..2 {
        check(&owner, json!({"blocked":true,"retry_after_secs":900})).await;
        let (ty, reply) = reader.call(OP, &params()).await;
        assert_eq!(ty, FrameType::Response, "{reply}");
        assert_eq!(
            reply["result"],
            json!({"blocked":true,"retry_after_secs":900,
                "resets_at_ms":resets,"limit_window":"seven_day"})
        );
        assert_eq!(rows(&harness), before);
    }
}
