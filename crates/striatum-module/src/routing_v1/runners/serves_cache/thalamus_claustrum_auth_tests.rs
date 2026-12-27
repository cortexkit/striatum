use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use serde_json::{json, Value};
use striatum_core::{FactSource, RouteStateStore};
use subc_protocol::FrameType;

use super::super::{DescribeCache, Registry};
use crate::broca_credentials::BrocaCredentials;
use crate::fusiform_catalog::{decode_catalog_get, PlaneCatalog};
use crate::routing_v1::conformance_tests::{reserved, Harness, Route};

const MODULE: &str = "thalamus-harness";
const NOW: u64 = 1_800_000_000_000;
const VIEW: &str = "thalamus-claustrum-auth";
const MASON: &str = "prefrontal.mason";
const CHATGPT: &str = "chatgpt:openai";
const CLAUDE: &str = "oauth:anthropic:fixture";
const ANTIGRAVITY: &str = "antigravity:google";
const OPENAI_KEY: &str = "apikey:openai";
const ANTHROPIC_KEY: &str = "apikey:anthropic";
const GOOGLE_KEY: &str = "apikey:google";
const GPT: &str = "gpt-5.2";
const OPUS: &str = "claude-opus-5-5";
const GEMINI: &str = "gemini-2.5-flash-lite";
const ALIAS: &str = "antigravity-gemini-4-neon";
const DEEPSEEK_IDS: &[&str] = &["deepseek-flash", "deepseek-v4-pro"];
const OPENROUTER_IDS: &[&str] = &["aion-labs/aion-3.0", "deepseek/deepseek-v4-pro"];
const ANTIGRAVITY_IDS: &[&str] = &[
    "antigravity-claude-opus-5-5",
    "antigravity-claude-sonnet-5-5",
    "antigravity-gemini-4-carbon",
    "antigravity-gemini-4-hydrogen",
    "antigravity-gemini-4-neon",
];

struct Capture {
    name: &'static str,
    host: &'static str,
    bound: &'static [u8],
    harness_less: &'static [u8],
    google_count: usize,
    has_antigravity: bool,
}

macro_rules! capture {
    ($name:literal, $host:literal, $google_count:literal, $has_antigravity:literal) => {
        Capture {
            name: $name,
            host: $host,
            bound: include_bytes!(concat!(
                "../../../../fixtures/thalamus-platform-062-v1/",
                $name,
                "/",
                $host,
                ".reply.json"
            )),
            harness_less: include_bytes!(concat!(
                "../../../../fixtures/thalamus-platform-062-v1/",
                $name,
                "/harness-less.",
                $host,
                ".reply.json"
            )),
            google_count: $google_count,
            has_antigravity: $has_antigravity,
        }
    };
}

const ALONE: Capture = capture!("alone", "pi", 22, false);
const PAID_FIRST: Capture = capture!("paid-first", "pi", 27, true);
const SUBSCRIPTION_FIRST: Capture = capture!("subscription-first", "pi", 27, true);
const PAID: Capture = capture!("paid", "opencode2", 16, false);
const MIXED: Capture = capture!("mixed", "opencode2", 21, true);

fn read_describe(
    capture: &Capture,
    binding: &str,
    credentials: &mut BrocaCredentials,
    reply: &Value,
) {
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
    assert!(
        connected.contains(MODULE),
        "{}: {connected:?}",
        capture.name
    );
    assert!(
        cache.reply(MODULE, Some(reply), credentials, NOW as i64),
        "{} {binding}: describe reply refused",
        capture.name
    );
}

fn assert_serves(capture: &Capture) {
    let mut derived = Vec::new();
    for (binding, bytes) in [
        ("bound", capture.bound),
        ("harness-less", capture.harness_less),
    ] {
        let label = format!("{} {binding}", capture.name);
        let reply: Value = serde_json::from_slice(bytes).unwrap();
        let mut credentials = BrocaCredentials::default();
        read_describe(capture, binding, &mut credentials, &reply);
        let lists: serde_json::Map<_, _> = credentials.runner_serves[MODULE]
            .lists(NOW as i64)
            .map(|(harness, entries)| {
                let entries: Vec<_> = entries
                    .iter()
                    .map(|entry| {
                        assert!(!entry.keyless, "{label} {harness:?}: {entry:?}");
                        let mut ids: Vec<_> = entry.ids.iter().collect();
                        ids.sort_unstable();
                        let models = if entry.all {
                            assert!(ids.is_empty(), "{label} {harness:?}: {entry:?}");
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
        let lists = json!(lists);
        assert_eq!(lists, reply["result"]["serves"]["harnesses"], "{label}");
        let counts: BTreeMap<_, _> = lists[capture.host]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                let models = &row["models"];
                let count = if models == "all" {
                    None
                } else {
                    Some(models.as_array().unwrap().len())
                };
                (row["provider"].as_str().unwrap(), count)
            })
            .collect();
        let expected = if capture.host == "pi" {
            BTreeMap::from([
                ("anthropic", None),
                ("anthropic-platform", Some(16)),
                ("deepseek", Some(2)),
                ("google", Some(capture.google_count)),
                ("openai-platform", Some(42)),
                ("openrouter", Some(389)),
            ])
        } else {
            BTreeMap::from([
                ("anthropic-platform", Some(17)),
                ("google", Some(capture.google_count)),
                ("openai-platform", Some(71)),
            ])
        };
        assert_eq!(counts, expected, "{label}");
        derived.push(lists);
    }
    assert_eq!(derived[0], derived[1], "{} bindings", capture.name);
}

fn google_ids<'a>(reply: &'a Value, host: &str) -> BTreeSet<&'a str> {
    reply["result"]["serves"]["harnesses"][host]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["provider"] == "google")
        .unwrap()["models"]
        .as_array()
        .unwrap()
        .iter()
        .map(|id| id.as_str().unwrap())
        .collect()
}

#[test]
fn plugin_order_preserves_bytes_and_mixed_google_adds_only_antigravity() {
    assert!(
        PAID_FIRST.bound == SUBSCRIPTION_FIRST.bound,
        "Pi bound bytes"
    );
    assert!(
        PAID_FIRST.harness_less == SUBSCRIPTION_FIRST.harness_less,
        "Pi harness-less bytes"
    );
    for (paid, mixed) in [(&ALONE, &PAID_FIRST), (&PAID, &MIXED)] {
        let paid_reply = serde_json::from_slice(paid.bound).unwrap();
        let mixed_reply = serde_json::from_slice(mixed.bound).unwrap();
        let old = google_ids(&paid_reply, paid.host);
        let new = google_ids(&mixed_reply, mixed.host);
        let removed: Vec<_> = old.difference(&new).collect();
        assert!(
            removed.is_empty(),
            "{} removed Google IDs: {removed:?}",
            mixed.name
        );
        assert_eq!(
            new.difference(&old).copied().collect::<Vec<_>>(),
            ANTIGRAVITY_IDS,
            "{} added Google IDs",
            mixed.name
        );
    }
}

fn listing() -> ScopedCredentialListing {
    ScopedCredentialListing {
        view: VIEW.into(),
        credentials: [
            (CHATGPT, "openai", "openai", "chatgpt", "oauth"),
            (CLAUDE, "anthropic", "anthropic", "oauth", "oauth"),
            (ANTIGRAVITY, "google", "google", "antigravity", "oauth"),
            (OPENAI_KEY, "openai-platform", "openai", "apikey", "apikey"),
            (
                ANTHROPIC_KEY,
                "anthropic-platform",
                "anthropic",
                "apikey",
                "apikey",
            ),
            (GOOGLE_KEY, "google", "google", "apikey", "apikey"),
            (
                "apikey:deepseek",
                "deepseek",
                "deepseek",
                "apikey",
                "apikey",
            ),
            (
                "apikey:openrouter",
                "openrouter",
                "openrouter",
                "apikey",
                "apikey",
            ),
        ]
        .into_iter()
        .map(|(id, provider, target, method, kind)| ListedCredential {
            id: id.into(),
            account_id: Some(format!("fixture-{id}")),
            state: "active".into(),
            categories: vec!["llm-provider".into()],
            provider_ids: vec![provider.into()],
            serves: vec![target.into()],
            auth_method: Some(method.into()),
            credential_type: kind.into(),
            plan_tier: (kind == "oauth").then(|| "pro".into()),
            ..Default::default()
        })
        .collect(),
        ..Default::default()
    }
}

fn rig(capture: &Capture, paid_keys_only: bool) -> Arc<Harness> {
    let harness = Harness::new(capture.name);
    // Keep spending policy at its defaults; only identify the caller and runner.
    harness.edit_config(|config| {
        *config = json!({
            "runners":[{"module":MODULE,"harness":capture.host,"via_vault":true}],
            "consumers":{MASON:{"owner":"prefrontal"}},
        });
    });

    let mut facts = Vec::new();
    let mut wire_apis = BTreeMap::new();
    let mut models = serde_json::Map::new();
    let mut paid_planes: BTreeMap<&str, serde_json::Map<_, _>> = BTreeMap::new();
    let mut login_methods = Vec::new();
    let mut model_ids = vec![
        ("anthropic", OPUS, "anthropic.messages"),
        ("openai", GPT, "openai.responses"),
        ("google", GEMINI, "google.generate_content"),
    ];
    if capture.host == "pi" {
        model_ids.extend(
            DEEPSEEK_IDS
                .iter()
                .map(|&id| ("deepseek", id, "openai.chat_completions")),
        );
        model_ids.extend(
            OPENROUTER_IDS
                .iter()
                .map(|&id| ("openrouter", id, "openai.chat_completions")),
        );
    }
    // Login coverage is catalog-wide. The runner's serves list, not the
    // catalog, determines whether its harness can run an Antigravity alias.
    model_ids.extend(
        ANTIGRAVITY_IDS
            .iter()
            .map(|&id| ("google", id, "google.code_assist")),
    );
    for (provider, id, wire) in model_ids {
        let key = format!("{provider}/{id}");
        let mut fact = crate::tests::fact(provider, id);
        let mut row = json!({"existence":"present", "capability.tool_call":true});
        if ANTIGRAVITY_IDS.contains(&id) {
            fact.auth_methods = Some(vec!["antigravity".into()]);
            fact.login_methods_documented = true;
            login_methods.push(json!({"model":key, "auth_methods":["antigravity"]}));
        } else {
            row["rate.input"] = json!({"state":"priced","currency":"USD","units":1,"exponent":0});
            row["rate.output"] = json!({"state":"priced","currency":"USD","units":4,"exponent":0});
            paid_planes
                .entry(provider)
                .or_default()
                .insert(key.clone(), row.clone());
        }
        harness
            .store()
            .upsert_fact(&fact, FactSource::Override)
            .unwrap();
        facts.push(fact);
        models.insert(key.clone(), row);
        wire_apis.insert(key, wire.into());
    }
    let catalog_bytes = serde_json::to_vec(&json!({
        "catalog_version":1, "resolved_at_ms":NOW, "login_methods":login_methods, "models":models
    }))
    .unwrap();
    let snapshot = decode_catalog_get(&catalog_bytes).unwrap();
    let (updates, cursor) = snapshot.parts();
    harness
        .store()
        .apply_fusiform_catalog(updates, cursor)
        .unwrap();

    let mut credentials = BrocaCredentials::default();
    let mut listing = listing();
    if paid_keys_only {
        listing
            .credentials
            .retain(|row| row.credential_type == "apikey");
    }
    credentials.apply_listing(&listing, NOW);
    credentials.catalog_snapshot = Some(snapshot);
    credentials.wire_api_models = wire_apis.keys().cloned().collect();
    credentials.wire_apis = wire_apis.into();
    let mut billing = PlaneCatalog::ordinary_test_catalog(&facts).with_test_catalog(&catalog_bytes);
    for (provider, rows) in paid_planes {
        let plane = json!({
            "plane":{"provider_id":provider,"auth_method":"apikey","kind":"upstream"},
            "models":rows,
        });
        billing = billing.with_test_plane(&serde_json::to_vec(&plane).unwrap());
    }
    let payloads: Value =
        serde_json::from_str(include_str!("../../../../fixtures/served-payloads.json")).unwrap();
    billing = billing.with_test_refusal(
        "google",
        "antigravity",
        &serde_json::to_vec(&payloads["refused — undeclared google antigravity"]).unwrap(),
    );
    credentials.publish_billing_catalog(billing.with_wire_apis(&credentials.wire_apis));
    read_describe(
        capture,
        "bound",
        &mut credentials,
        &serde_json::from_slice(capture.bound).unwrap(),
    );
    credentials.refresh_serving_methods(&Default::default(), &facts, NOW as i64, &[]);
    harness.set_credentials(credentials);
    harness
}

async fn admit(
    runner: &Route,
    provider: &str,
    model: &str,
    id: &str,
    offered: &[&str],
) -> (FrameType, Value) {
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

async fn assert_placement(capture: &Capture) {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = rig(capture, false);
    let mut placements = vec![
        ("openai-platform", GPT, OPENAI_KEY, CHATGPT),
        ("anthropic-platform", OPUS, ANTHROPIC_KEY, CLAUDE),
        ("google", GEMINI, GOOGLE_KEY, ANTIGRAVITY),
    ];
    if capture.has_antigravity {
        placements.push(("google", ALIAS, ANTIGRAVITY, GOOGLE_KEY));
    }
    if capture.host == "pi" {
        placements.push(("anthropic", OPUS, CLAUDE, ANTHROPIC_KEY));
    }
    {
        // The account handler authenticates the runner, not one of its harnesses.
        // Check the per-harness registry before testing credential placement.
        let shared = harness.credentials();
        let credentials = shared.lock().unwrap();
        let catalog = harness.store().get_selection_catalog().unwrap();
        let mut facts = catalog.facts.clone();
        let targets = credentials.catalog_targets(&facts);
        striatum_core::score_alias::append_alias_rows(&mut facts, &targets);
        let registry = Registry::build_for_harness(
            harness.operator_config().as_ref(),
            &credentials,
            &facts,
            NOW,
            Some(capture.host),
        );
        for &(provider, model, _, _) in &placements {
            let route = format!("{provider}/{model}");
            assert!(
                registry.runs(
                    MODULE,
                    striatum_core::RouteId::with_capacity(
                        striatum_core::CapacityId::from_legacy_key(&route).unwrap(),
                        None
                    )
                ),
                "{} {} cannot run {route}",
                capture.name,
                capture.host
            );
        }
    }

    let principal = format!("reserved:{MODULE}");
    let runner = harness.bind(reserved(MODULE), None).await;
    for (provider, model, right, wrong) in placements {
        let label = format!("{} {provider}/{model}", capture.name);
        let id = format!("{provider}-{model}-both");
        let (ty, reply) = admit(&runner, provider, model, &id, &[wrong, right]).await;
        assert_eq!(ty, FrameType::Response, "{label}: {reply}");
        assert_eq!(
            reply["result"]["account"]["credential_id"], right,
            "{label}: {reply}"
        );

        let id = format!("{provider}-{model}-wrong-only");
        let (ty, reply) = admit(&runner, provider, model, &id, &[wrong]).await;
        assert_eq!(ty, FrameType::Error, "{label} with {wrong}: {reply}");
        assert!(reply.get("result").is_none(), "{label}: {reply}");
        if provider == "anthropic" {
            assert_eq!(reply["code"], "invalid_request", "{label}: {reply}");
            assert_eq!(reply["detail"]["field"], "decision_id", "{label}: {reply}");
            assert_eq!(
                reply["detail"]["exclusions"],
                json!([{
                    "account_id":format!("fixture-{wrong}"), "credential_id":wrong,
                    "reason":"routing_decision_required"
                }]),
                "{label}: {reply}"
            );
        } else {
            assert_eq!(reply["code"], "account_unservable", "{label}: {reply}");
            assert_eq!(
                reply["detail"]["reason"], "candidates_disjoint",
                "{label}: {reply}"
            );
        }
        let store = harness.store();
        assert!(
            store.v1_admission(&principal, &id).unwrap().is_none(),
            "{label}: recorded a refused v1 admission"
        );
        assert!(
            store
                .account_read(|tx| tx.admission(&principal, &id))
                .unwrap()
                .is_none(),
            "{label}: recorded a refused account admission"
        );
    }
}

fn subscription_choices(capture: &Capture) -> Vec<(&'static str, &'static str)> {
    let mut choices = Vec::new();
    if capture.host == "pi" {
        choices.push(("anthropic", OPUS));
    }
    if capture.has_antigravity {
        choices.extend(ANTIGRAVITY_IDS.iter().map(|&id| ("google", id)));
    }
    choices
}

async fn assert_head_choices(capture: &Capture) {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = rig(capture, false);
    let caller = harness.bind(reserved("occipital"), None).await;
    let (ty, reply) = caller
        .call(
            "route.head_choices",
            &json!({"runner_module":MODULE,"harness":capture.host}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{}: {reply}", capture.name);
    assert_eq!(
        reply["result"]["runner_module"], MODULE,
        "{}: {reply}",
        capture.name
    );
    let mut actual: Vec<_> = reply["result"]["models"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["provider"].as_str().unwrap(),
                row["model"].as_str().unwrap(),
                row["billing"].as_str().unwrap(),
                row["pin_only"].as_bool().unwrap(),
            )
        })
        .collect();
    let mut expected = vec![
        ("anthropic-platform", OPUS, "per_token", true),
        ("openai-platform", GPT, "per_token", true),
        ("google", GEMINI, "per_token", true),
    ];
    if capture.host == "pi" {
        expected.extend(
            DEEPSEEK_IDS
                .iter()
                .map(|&id| ("deepseek", id, "per_token", true)),
        );
        expected.extend(
            OPENROUTER_IDS
                .iter()
                .map(|&id| ("openrouter", id, "per_token", true)),
        );
    }
    expected.extend(
        subscription_choices(capture)
            .into_iter()
            .map(|(provider, id)| (provider, id, "subscription", false)),
    );
    actual.sort_unstable();
    expected.sort_unstable();
    assert_eq!(actual, expected, "{}: {reply}", capture.name);
}

async fn assert_automatic_selection(capture: &Capture) {
    let _clock = crate::InjectedClock::set(NOW);
    let subscriptions = subscription_choices(capture);
    for paid_keys_only in [false, true] {
        if paid_keys_only && subscriptions.is_empty() {
            continue;
        }
        let harness = rig(capture, paid_keys_only);
        let caller = harness.bind(reserved("prefrontal"), None).await;
        for iq in [0, 20, 40] {
            let (ty, reply) = caller
                .call(
                    "route.select",
                    &json!({
                        "consumer":MASON, "requirements":{"iq":iq}, "detail":true,
                    }),
                )
                .await;
            let label = format!("{} iq={iq}, paid_keys_only={paid_keys_only}", capture.name);
            if paid_keys_only || subscriptions.is_empty() {
                assert_eq!(ty, FrameType::Error, "{label}: {reply}");
                assert_eq!(reply["code"], "no_route", "{label}: {reply}");
            } else {
                assert_eq!(ty, FrameType::Response, "{label}: {reply}");
                let result = &reply["result"];
                assert_eq!(result["runner"]["module"], MODULE, "{label}: {reply}");
                assert_eq!(
                    result["runner"]["harness"], capture.host,
                    "{label}: {reply}"
                );
                let route = &result["route"];
                assert!(
                    subscriptions.iter().any(|&(provider, id)| {
                        route["provider"] == provider && route["model"] == id
                    }),
                    "{label}: selected a route outside the advertised subscriptions: {reply}"
                );
            }
        }
    }
}

macro_rules! capture_tests {
    ($case:ident, $capture:expr) => {
        mod $case {
            use super::*;

            #[test]
            fn serves() {
                assert_serves(&$capture);
            }

            #[tokio::test]
            async fn placement() {
                assert_placement(&$capture).await;
            }

            #[tokio::test]
            async fn head_choices() {
                assert_head_choices(&$capture).await;
            }

            #[tokio::test]
            async fn automatic_selection() {
                assert_automatic_selection(&$capture).await;
            }
        }
    };
}

capture_tests!(pi_alone, ALONE);
capture_tests!(pi_paid_first, PAID_FIRST);
capture_tests!(pi_subscription_first, SUBSCRIPTION_FIRST);
capture_tests!(opencode2_paid, PAID);
capture_tests!(opencode2_mixed, MIXED);
