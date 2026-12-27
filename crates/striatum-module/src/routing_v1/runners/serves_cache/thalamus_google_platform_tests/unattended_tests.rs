//! Reader checks for the real unattended OpenCode 2 Google login roster.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_protocol::FrameType;

use super::{admit, listing, thalamus_row, ALIAS, ANTIGRAVITY, API_KEY, GEMINI, MODULE, NOW};
use crate::broca_credentials::BrocaCredentials;
use crate::fusiform_catalog::{decode_catalog_get, PlaneCatalog};
use crate::routing_v1::conformance_tests::{reserved, Harness};
use crate::routing_v1::runners::{DescribeCache, Registry};

const HOST: &str = "opencode2";
// The enabled native `google-platform` models in the capture; these are all
// published under fleet `google` even when native `google` also lists them.
const GEMINI_IDS: &[&str] = &[
    "gemini-2.5-flash-lite",
    "gemini-3-flash-preview",
    "gemini-3.1-pro-preview",
    "gemini-3.1-pro-preview-customtools",
    "gemini-3.5-flash-lite",
    "gemini-3.6-flash",
    "gemini-3.8-flash",
    "gemini-4-carbon",
    "gemini-4-hydrogen",
    "gemini-4-neon",
    "gemini-flash-latest",
    "gemini-flash-lite-latest",
    "gemini-pro-latest",
    "gemini-robotics-er-2-preview",
];
const GEMMA_IDS: &[&str] = &["gemma-4-26b-a4b-it", "gemma-4-31b-it"];
const ANTIGRAVITY_IDS: &[&str] = &[
    "antigravity-claude-opus-5-5",
    "antigravity-claude-sonnet-5-5",
    "antigravity-gemini-4-carbon",
    "antigravity-gemini-4-hydrogen",
    "antigravity-gemini-4-neon",
];

struct Capture {
    name: &'static str,
    bound: &'static [u8],
    harness_less: &'static [u8],
    sha256: &'static str,
    aliases: &'static [&'static str],
}

const STANDALONE: Capture = Capture {
    name: "standalone",
    bound: include_bytes!("../../../../../fixtures/thalamus-google-platform-v1.1-unattended-login/standalone/opencode2.reply.json"),
    harness_less: include_bytes!("../../../../../fixtures/thalamus-google-platform-v1.1-unattended-login/standalone/harness-less.opencode2.reply.json"),
    sha256: "b32010dfb6224e51176d4d4aaf20abef6827908ff10960e22113597972b81ba7",
    aliases: &[],
};
const MIXED: Capture = Capture {
    name: "mixed",
    bound: include_bytes!("../../../../../fixtures/thalamus-google-platform-v1.1-unattended-login/mixed/opencode2.reply.json"),
    harness_less: include_bytes!("../../../../../fixtures/thalamus-google-platform-v1.1-unattended-login/mixed/harness-less.opencode2.reply.json"),
    sha256: "a0e4a8995527dfbdc2b8bc12ca375bf0d3cb146140a50422e27eb4040a9dbaeb",
    aliases: ANTIGRAVITY_IDS,
};

impl Capture {
    fn ids(&self) -> impl Iterator<Item = &'static str> {
        GEMINI_IDS
            .iter()
            .chain(GEMMA_IDS)
            .chain(self.aliases)
            .copied()
    }

    fn credentials(&self) -> BrocaCredentials {
        let mut listing = listing();
        listing
            .credentials
            .retain(|row| row.id == API_KEY || (row.id == ANTIGRAVITY && !self.aliases.is_empty()));
        let mut credentials = BrocaCredentials::default();
        credentials.apply_listing(&listing, NOW);
        credentials
    }
}

fn assert_serves(capture: &Capture) {
    assert_eq!(capture.bound, capture.harness_less, "{}", capture.name);
    assert_eq!(
        format!("{:x}", Sha256::digest(capture.bound)),
        capture.sha256
    );

    let expected: BTreeSet<_> = capture.ids().collect();
    for (binding, bytes) in [
        ("bound", capture.bound),
        ("harness-less", capture.harness_less),
    ] {
        let case = format!("{} {binding}", capture.name);
        let reply = serde_json::from_slice(bytes).unwrap();
        let mut credentials = capture.credentials();
        let mut cache = DescribeCache::default();
        cache.catalog(&json!([thalamus_row()]), &[], &mut credentials, NOW as i64);
        assert!(
            cache.reply(MODULE, Some(&reply), &mut credentials, NOW as i64),
            "{case}: reply was refused"
        );
        let lists: BTreeMap<_, _> = credentials.runner_serves[MODULE]
            .lists(NOW as i64)
            .collect();
        assert_eq!(
            lists.keys().copied().collect::<Vec<_>>(),
            [Some("claude-code"), Some(HOST), Some("pi")],
            "{case}"
        );
        assert!(lists[&Some("claude-code")].is_empty(), "{case}: {lists:?}");
        assert!(lists[&Some("pi")].is_empty(), "{case}: {lists:?}");
        let [entry] = lists[&Some(HOST)] else {
            panic!("{case}: expected one provider: {lists:?}");
        };
        assert_eq!(entry.provider, "google", "{case}");
        assert!(!entry.all && !entry.keyless, "{case}: {entry:?}");
        let actual: BTreeSet<_> = entry.ids.iter().map(String::as_str).collect();
        assert_eq!(actual, expected, "{case}");
        println!("{case} google: {actual:?}");
    }
}

#[test]
fn unattended_standalone_serves() {
    assert_serves(&STANDALONE);
}

#[test]
fn unattended_mixed_serves() {
    assert_serves(&MIXED);
}

fn rig(capture: &Capture) -> Arc<Harness> {
    let harness = Harness::new(capture.name);
    let facts: Vec<_> = capture
        .ids()
        .map(|model| {
            let mut fact = crate::tests::fact("google", model);
            // The alias documents an exclusive sign-in; the ordinary Gemini and
            // Gemma rows use the catalog's fallback for undocumented login methods.
            let alias = capture.aliases.contains(&model);
            fact.auth_methods = alias.then(|| vec!["antigravity".into()]);
            fact.login_methods_documented = alias;
            fact
        })
        .collect();
    harness.install_facts(&facts);
    let catalog = json!({
        "catalog_version":1, "resolved_at_ms":NOW,
        "login_methods":capture.aliases.iter().map(|model| {
            json!({"model":format!("google/{model}"), "auth_methods":["antigravity"]})
        }).collect::<Vec<_>>(),
        "models":capture.ids().map(|model| (
            format!("google/{model}"),
            json!({"existence":"present", "capability.tool_call":true}),
        )).collect::<serde_json::Map<_, _>>(),
    });
    let snapshot = decode_catalog_get(&serde_json::to_vec(&catalog).unwrap()).unwrap();
    let (updates, cursor) = snapshot.parts();
    harness
        .store()
        .apply_fusiform_catalog(updates, cursor)
        .unwrap();
    harness.edit_config(|config| {
        config["runners"] = json!([{"module":MODULE,"via_vault":true}]);
        config["providers"]["google"]["pin_only"] = json!(true);
    });

    let mut credentials = capture.credentials();
    credentials.wire_apis = capture
        .ids()
        .map(|model| {
            let wire = if capture.aliases.contains(&model) {
                "google.code_assist"
            } else {
                "google.generate_content"
            };
            (format!("google/{model}"), wire.to_owned())
        })
        .collect();
    credentials.wire_api_models = credentials.wire_apis.keys().cloned().collect();
    let payloads: Value =
        serde_json::from_str(include_str!("../../../../../fixtures/served-payloads.json")).unwrap();
    credentials.publish_billing_catalog(
        PlaneCatalog::ordinary_test_catalog(&facts)
            .with_wire_apis(&credentials.wire_apis)
            .with_test_refusal(
                "google",
                "antigravity",
                &serde_json::to_vec(&payloads["refused — undeclared google antigravity"]).unwrap(),
            ),
    );
    credentials.catalog_snapshot = Some(snapshot);
    let mut cache = DescribeCache::default();
    let config = harness.operator_config();
    let connected = cache.catalog(
        &json!([thalamus_row()]),
        &config.v1_runners(),
        &mut credentials,
        NOW as i64,
    );
    assert!(
        connected.contains(MODULE),
        "{}: {connected:?}",
        capture.name
    );
    let reply = serde_json::from_slice(capture.bound).unwrap();
    assert!(
        cache.reply(MODULE, Some(&reply), &mut credentials, NOW as i64),
        "{}: reply was refused",
        capture.name
    );
    credentials.refresh_serving_methods(&Default::default(), &facts, NOW as i64, &[]);
    harness.set_credentials(credentials);
    harness
}

async fn assert_placement(capture: &Capture) {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = rig(capture);
    // Account admission is a runner call. Check the per-harness placement
    // separately so admitting an account alone cannot prove OpenCode serves it.
    {
        let credentials = harness.credentials();
        let credentials = credentials.lock().unwrap();
        let catalog = harness.store().get_selection_catalog().unwrap();
        let registry = Registry::build_for_harness(
            harness.operator_config().as_ref(),
            &credentials,
            &catalog.facts,
            NOW,
            Some(HOST),
        );
        assert_eq!(
            registry.get(MODULE).unwrap().default_harness.as_deref(),
            Some(HOST)
        );
        for model in [GEMINI].into_iter().chain(capture.aliases.iter().copied()) {
            let route = format!("google/{model}");
            assert!(
                registry.runs(
                    MODULE,
                    striatum_core::RouteId::with_capacity(
                        striatum_core::CapacityId::from_legacy_key(&route).unwrap(),
                        None
                    )
                ),
                "{}: {HOST} cannot run {route}",
                capture.name
            );
        }
    }
    let runner = harness.bind(reserved(MODULE), None).await;
    let mut requests = vec![(GEMINI, None, Some(API_KEY))];
    if !capture.aliases.is_empty() {
        requests.extend([
            (GEMINI, Some(&[ANTIGRAVITY, API_KEY][..]), Some(API_KEY)),
            (GEMINI, Some(&[ANTIGRAVITY][..]), None),
            (ALIAS, Some(&[ANTIGRAVITY, API_KEY][..]), Some(ANTIGRAVITY)),
            (ALIAS, Some(&[API_KEY][..]), None),
        ]);
    }
    for (index, (model, candidates, expected)) in requests.into_iter().enumerate() {
        let id = format!("unattended-{index}");
        let (ty, reply) = admit(&runner, &id, model, candidates).await;
        let case = format!(
            "{} {model} candidates={candidates:?}: {reply}",
            capture.name
        );
        if let Some(credential) = expected {
            assert_eq!(ty, FrameType::Response, "{case}");
            assert_eq!(reply["result"]["account"]["provider"], "google", "{case}");
            assert_eq!(
                reply["result"]["account"]["credential_id"], credential,
                "{case}"
            );
        } else {
            assert_eq!(ty, FrameType::Error, "{case}");
            assert_eq!(reply["code"], "account_unservable", "{case}");
            assert_eq!(reply["detail"]["reason"], "candidates_disjoint", "{case}");
        }
    }
}

#[tokio::test]
async fn unattended_standalone_placement() {
    assert_placement(&STANDALONE).await;
}

#[tokio::test]
async fn unattended_mixed_placement() {
    assert_placement(&MIXED).await;
}

async fn assert_picker(capture: &Capture) {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = rig(capture);
    let caller = harness.bind(reserved("occipital"), None).await;
    let (ty, reply) = caller
        .call(
            "route.head_choices",
            &json!({"runner_module":MODULE, "harness":HOST}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{}: {reply}", capture.name);

    let mut choices = Vec::new();
    for row in reply["result"]["models"].as_array().expect("picker models") {
        assert_eq!(row["provider"], "google", "{}: {row}", capture.name);
        let id = row["model"].as_str().expect("picker model id");
        if !GEMMA_IDS.contains(&id) {
            choices.push((id, row["billing"].as_str()));
        }
    }
    choices.sort_unstable();
    let mut expected: Vec<_> = GEMINI_IDS
        .iter()
        .map(|&id| (id, Some("per_token")))
        .chain(capture.aliases.iter().map(|&id| (id, Some("subscription"))))
        .collect();
    expected.sort_unstable();
    assert_eq!(choices, expected, "{}: {reply}", capture.name);
}

#[tokio::test]
async fn unattended_standalone_picker() {
    assert_picker(&STANDALONE).await;
}

#[tokio::test]
async fn unattended_mixed_picker() {
    assert_picker(&MIXED).await;
}
