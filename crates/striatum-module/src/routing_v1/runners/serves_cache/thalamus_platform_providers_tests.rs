use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use striatum_core::{FactSource, RouteStateStore};
use subc_protocol::FrameType;

use super::super::DescribeCache;
use crate::broca_credentials::BrocaCredentials;
use crate::fusiform_catalog::{decode_catalog_get, PlaneCatalog};
use crate::routing_v1::conformance_tests::{reserved, Harness, Route};

const MODULE: &str = "thalamus-harness";
const NOW: u64 = 1_800_000_000_000;
const VIEW: &str = "thalamus-platform-providers";
const CHATGPT: &str = "chatgpt:openai";
const CLAUDE: &str = "oauth:anthropic:fixture";
const OPENAI_KEY: &str = "apikey:openai";
const ANTHROPIC_KEY: &str = "apikey:anthropic";
const OPENCODE2: &[u8] =
    include_bytes!("../../../../fixtures/thalamus-platform-providers-v1/opencode2.reply.json");
const PI: &[u8] =
    include_bytes!("../../../../fixtures/thalamus-platform-providers-v1/pi.reply.json");

fn listing() -> ScopedCredentialListing {
    ScopedCredentialListing {
        view: VIEW.into(),
        credentials: [
            (CHATGPT, "openai", "openai", "chatgpt", "oauth"),
            (CLAUDE, "anthropic", "anthropic", "oauth", "oauth"),
            (OPENAI_KEY, "openai-platform", "openai", "apikey", "apikey"),
            (
                ANTHROPIC_KEY,
                "anthropic-platform",
                "anthropic",
                "apikey",
                "apikey",
            ),
            ("apikey:google", "google", "google", "apikey", "apikey"),
        ]
        .into_iter()
        .map(
            |(id, provider, target, auth_method, kind)| ListedCredential {
                id: id.into(),
                account_id: Some(format!("fixture-{id}")),
                state: "active".into(),
                categories: vec!["llm-provider".into()],
                provider_ids: vec![provider.into()],
                serves: vec![target.into()],
                auth_method: Some(auth_method.into()),
                credential_type: kind.into(),
                plan_tier: (kind == "oauth").then(|| "pro".into()),
                ..Default::default()
            },
        )
        .collect(),
        ..Default::default()
    }
}

fn read_describe(credentials: &mut BrocaCredentials, reply: &Value) {
    let runner: Value = serde_json::from_slice(include_bytes!(
        "../../../../fixtures/thalamus-antigravity-surfaces-v2/routing-hello-runner.json"
    ))
    .unwrap();
    let catalog = json!([{
        "module_id":MODULE, "state":"running", "nonce_verified":true,
        "incarnation":"fixture-thalamus", "spawn":1,
        "role_declarations":{"routing/v1":{"runner":runner}}
    }]);
    let mut cache = DescribeCache::default();
    let connected = cache.catalog(&catalog, &[], credentials, NOW as i64);
    assert!(connected.contains(MODULE), "{connected:?}");
    assert!(cache.reply(MODULE, Some(reply), credentials, NOW as i64));
}

fn assert_serves_match_describe(reply: &[u8]) {
    let reply: Value = serde_json::from_slice(reply).unwrap();
    let mut credentials = BrocaCredentials::default();
    read_describe(&mut credentials, &reply);
    let lists: serde_json::Map<_, _> = credentials.runner_serves[MODULE]
        .lists(NOW as i64)
        .map(|(harness, entries)| {
            let entries: Vec<_> = entries
                .iter()
                .map(|entry| {
                    assert!(!entry.keyless, "{harness:?}: {entry:?}");
                    let mut ids: Vec<_> = entry.ids.iter().collect();
                    ids.sort_unstable();
                    let models = if entry.all {
                        assert!(ids.is_empty(), "{harness:?}: {entry:?}");
                        json!("all")
                    } else {
                        json!(ids)
                    };
                    json!({"provider":entry.provider,"models":models})
                })
                .collect();
            (harness.unwrap().into(), json!(entries))
        })
        .collect();
    assert_eq!(json!(lists), reply["serves"]["harnesses"]);
}

#[test]
fn opencode2_paid_platform_serves_match_describe() {
    assert_serves_match_describe(OPENCODE2);
}

#[test]
fn pi_paid_platform_serves_match_describe() {
    assert_serves_match_describe(PI);
}

fn rig(reply: &[u8]) -> Arc<Harness> {
    let harness = Harness::new(VIEW);
    harness.edit_config(|config| {
        config["runners"] = json!([{"module":MODULE,"via_vault":true}]);
    });
    let mut facts = Vec::new();
    let mut wire_apis = BTreeMap::new();
    let mut models = serde_json::Map::new();
    for (provider, wire, ids) in [
        (
            "openai",
            "openai.responses",
            &["openai-fixture", "paid-only", "shared", "shared-fixture"][..],
        ),
        (
            "anthropic",
            "anthropic.messages",
            &["anthropic-fixture", "shared", "shared-fixture"][..],
        ),
        ("google", "google.generate_content", &["gemini"][..]),
    ] {
        for id in ids {
            let fact = crate::tests::fact(provider, id);
            harness
                .store()
                .upsert_fact(&fact, FactSource::Override)
                .unwrap();
            facts.push(fact);
            let key = format!("{provider}/{id}");
            wire_apis.insert(key.clone(), wire.into());
            models.insert(
                key,
                json!({
                    "existence":"present", "capability.tool_call":true,
                    "rate.input":{"state":"priced","currency":"USD","units":1,"exponent":0},
                    "rate.output":{"state":"priced","currency":"USD","units":4,"exponent":0}
                }),
            );
        }
    }
    let catalog = json!({"catalog_version":1, "resolved_at_ms":NOW, "models":models});
    let catalog_bytes = serde_json::to_vec(&catalog).unwrap();
    let snapshot = decode_catalog_get(&catalog_bytes).unwrap();
    let (updates, cursor) = snapshot.parts();
    harness
        .store()
        .apply_fusiform_catalog(updates, cursor)
        .unwrap();

    let mut credentials = BrocaCredentials::default();
    credentials.apply_listing(&listing(), NOW);
    credentials.catalog_snapshot = Some(snapshot);
    credentials.wire_api_models = wire_apis.keys().cloned().collect();
    credentials.wire_apis = wire_apis.into();
    let mut billing = PlaneCatalog::ordinary_test_catalog(&facts).with_test_catalog(&catalog_bytes);
    for provider in ["openai", "anthropic", "google"] {
        let models: serde_json::Map<_, _> = catalog["models"]
            .as_object()
            .unwrap()
            .iter()
            .filter(|(key, _)| key.split_once('/').unwrap().0 == provider)
            .map(|(key, row)| (key.clone(), row.clone()))
            .collect();
        let plane = json!({
            "plane":{"provider_id":provider,"auth_method":"apikey","kind":"upstream"},
            "models":models
        });
        billing = billing.with_test_plane(&serde_json::to_vec(&plane).unwrap());
    }
    credentials.publish_billing_catalog(billing.with_wire_apis(&credentials.wire_apis));
    read_describe(&mut credentials, &serde_json::from_slice(reply).unwrap());
    credentials.refresh_serving_methods(&Default::default(), &facts, NOW as i64, &[]);
    assert_eq!(
        credentials.catalog_targets(&facts),
        BTreeMap::from([
            ("anthropic-platform".into(), "anthropic".into()),
            ("openai-platform".into(), "openai".into()),
        ])
    );
    harness.set_credentials(credentials);
    harness
}

async fn admit(
    runner: &Route,
    provider: &str,
    model: &str,
    scenario: &str,
    offered: &[&str],
) -> (FrameType, Value) {
    let id = format!("{provider}-{scenario}");
    let accounts: Vec<_> = offered
        .iter()
        .map(|credential| {
            json!({
                "credential_id":credential, "account_id":format!("fixture-{credential}")
            })
        })
        .collect();
    runner
        .call(
            "route.account_for",
            &json!({
                "provider":provider, "model":model, "conversation_key":id, "admission_id":id,
                "candidates":{"view_digest":VIEW, "accounts":accounts}
            }),
        )
        .await
}

async fn assert_separate_admissions(
    reply: &[u8],
    model: &str,
    canonical: &str,
    platform: &str,
    sign_in: &str,
    api_key: &str,
) {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = rig(reply);
    let runner = harness.bind(reserved(MODULE), None).await;
    for (provider, right, wrong) in [(platform, api_key, sign_in), (canonical, sign_in, api_key)] {
        let (ty, reply) = admit(&runner, provider, model, "both", &[wrong, right]).await;
        assert_eq!(ty, FrameType::Response, "{provider}/{model}: {reply}");
        assert_eq!(
            reply["result"]["account"]["credential_id"], right,
            "{provider}/{model}: {reply}"
        );

        let (ty, reply) = admit(&runner, provider, model, "wrong-only", &[wrong]).await;
        assert_eq!(
            ty,
            FrameType::Error,
            "{provider}/{model} with {wrong}: {reply}"
        );
        assert!(reply.get("result").is_none(), "{provider}/{model}: {reply}");
        // On the subscription route, spending on a paid key requires a routing decision.
        if provider == canonical {
            assert_eq!(
                reply["code"], "invalid_request",
                "{provider}/{model}: {reply}"
            );
            assert_eq!(
                reply["detail"]["field"], "decision_id",
                "{provider}/{model}: {reply}"
            );
            assert_eq!(
                reply["detail"]["exclusions"],
                json!([{"account_id":format!("fixture-{wrong}"), "credential_id":wrong,
                        "reason":"routing_decision_required"}]),
                "{provider}/{model}: {reply}"
            );
        } else {
            assert_eq!(
                reply["code"], "account_unservable",
                "{provider}/{model}: {reply}"
            );
            assert_eq!(
                reply["detail"]["reason"], "candidates_disjoint",
                "{provider}/{model}: {reply}"
            );
        }
    }
}

#[tokio::test]
async fn opencode2_paid_platform_placement_keeps_openai_credentials_separate() {
    assert_separate_admissions(
        OPENCODE2,
        "shared-fixture",
        "openai",
        "openai-platform",
        CHATGPT,
        OPENAI_KEY,
    )
    .await;
}

#[tokio::test]
async fn pi_paid_platform_placement_keeps_anthropic_credentials_separate() {
    assert_separate_admissions(
        PI,
        "shared",
        "anthropic",
        "anthropic-platform",
        CLAUDE,
        ANTHROPIC_KEY,
    )
    .await;
}

const OPENCODE2_CHOICES: &[(&str, &str, bool)] = &[
    ("anthropic-platform/anthropic-fixture", "per_token", true),
    ("anthropic-platform/shared-fixture", "per_token", true),
    ("openai/shared-fixture", "subscription", false),
    ("openai-platform/openai-fixture", "per_token", true),
    ("openai-platform/shared-fixture", "per_token", true),
];

const PI_CHOICES: &[(&str, &str, bool)] = &[
    ("anthropic/anthropic-fixture", "subscription", false),
    ("anthropic/shared", "subscription", false),
    ("anthropic/shared-fixture", "subscription", false),
    ("anthropic-platform/shared", "per_token", true),
    ("google/gemini", "per_token", true),
    ("openai/shared", "subscription", false),
    ("openai-platform/paid-only", "per_token", true),
    ("openai-platform/shared", "per_token", true),
];

#[tokio::test]
async fn paid_platform_head_choices_match_published_vectors() {
    let _clock = crate::InjectedClock::set(NOW);
    let directory = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/route-head-choices-platform-v1");
    let output = std::env::var_os("UPDATE_ROUTE_HEAD_CHOICES_PLATFORM_VECTORS").map(|path| {
        if path == "1" {
            directory.clone()
        } else {
            PathBuf::from(path)
        }
    });
    if let Some(output) = &output {
        std::fs::create_dir_all(output).unwrap();
    }
    let mut sums = String::new();
    for (selected, describe, expected) in [
        ("opencode2", OPENCODE2, OPENCODE2_CHOICES),
        ("pi", PI, PI_CHOICES),
    ] {
        let harness = rig(describe);
        let caller = harness.bind(reserved("occipital"), None).await;
        let request = json!({
            "method":"route.head_choices", "params":{"runner_module":MODULE,"harness":selected}
        });
        let (ty, bytes) = caller
            .call_raw("route.head_choices", &request["params"])
            .await;
        let reply: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(ty, FrameType::Response, "{selected}: {reply}");
        assert_eq!(
            reply["result"]["catalog_version"], "1",
            "{selected}: {reply}"
        );
        assert_eq!(
            reply["result"]["runner_module"], MODULE,
            "{selected}: {reply}"
        );
        let models: Vec<_> = reply["result"]["models"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                (
                    format!(
                        "{}/{}",
                        row["provider"].as_str().unwrap(),
                        row["model"].as_str().unwrap()
                    ),
                    row["billing"].as_str().unwrap(),
                    row["pin_only"].as_bool().unwrap(),
                )
            })
            .collect();
        let actual: Vec<_> = models
            .iter()
            .map(|(key, billing, pin_only)| (key.as_str(), *billing, *pin_only))
            .collect();
        assert_eq!(actual, expected, "{selected}: {reply}");

        let name = format!("{selected}.json");
        let pair = serde_json::to_string(&json!({"request":request, "reply":reply})).unwrap();
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(pair.as_bytes())));
        check_vector(&directory, output.as_deref(), &name, &pair);
    }
    check_vector(&directory, output.as_deref(), "SHA256SUMS", &sums);
}

fn check_vector(directory: &Path, output: Option<&Path>, name: &str, generated: &str) {
    if let Some(output) = output {
        std::fs::write(output.join(name), generated).unwrap();
    } else {
        assert_eq!(
            std::fs::read_to_string(directory.join(name)).unwrap(),
            generated,
            "{name}"
        );
    }
}
