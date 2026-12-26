//! Capture the account settings and route previews consumed by desktop Settings.

use std::{collections::BTreeMap, fs, path::Path};

use cortexkit_role_routing_conformance::CatalogModel;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use striatum_core::{task_profile::iq_bucket, ModelFact};
use striatum_store::{ClosedTaskUsage, TaskTokenTotals};
use subc_protocol::FrameType;

use super::conformance_tests::{
    catalog_fact, with_recorded_defaults, without_recorded_defaults, Harness, Route,
};

const NOW: u64 = 1_800_000_000_000;
const SUBSCRIPTION: &str = "fixture-subscription";
const METERED: &str = "fixture-metered";
const SIDEKICK: &str = "prefrontal.sidekick";
const MASON: &str = "prefrontal.mason";

#[tokio::test]
async fn what_if_reports_operator_setting_pointers() {
    let harness = Harness::new("what-if-setting-pointers");
    prepare_preview(&harness);
    let operator = harness.bind(json!({"kind":"direct"}), None).await;
    let params = json!({"consumer":MASON, "iqs":[50]});

    for (provider_rules, expected) in [
        (
            json!({"pin_only":true}),
            "/providers/fixture-metered/pin_only",
        ),
        (json!({}), "built_in"),
        (
            json!({"pin_only":false,"models":["other"]}),
            "/providers/fixture-metered/models",
        ),
    ] {
        harness.edit_config(|config| config["providers"][METERED] = provider_rules);
        let reply = call(&operator, "route.what_if", &params).await;
        assert_setting(&reply, "fixture-metered/strong", expected);
    }

    let reply = call(
        &operator,
        "route.what_if",
        &json!({
            "consumer":MASON, "iqs":[50],
            "policy_patch":{"models":{"fixture-subscription/standard":{"not_for":[MASON]}}},
        }),
    )
    .await;
    assert_setting(
        &reply,
        "fixture-subscription/standard",
        "/models/fixture-subscription~1standard/not_for",
    );
}

fn assert_setting(reply: &Value, route: &str, expected: &str) {
    let entry = reply["result"]["results"][0]["excluded"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["route"] == route)
        .unwrap_or_else(|| panic!("missing exclusion for {route}: {reply}"));
    assert_eq!(entry["setting"], expected, "{entry}");
}

#[tokio::test]
async fn what_if_attaches_setting_when_rule_prose_replaces_scorer_reason() {
    // A decommissioned route is rejected by the scorer for that reason, but a
    // provider `pin_only` rule also refuses it. The wire reason is the rule's
    // prose, so the entry must carry that rule's setting pointer.
    let harness = Harness::new("what-if-setting-overrides-scorer-reason");
    prepare_preview(&harness);
    let snapshot = crate::fusiform_catalog::decode_catalog_get(
        &serde_json::to_vec(&json!({
            "catalog_version": 95,
            "resolved_at_ms": 123,
            "models": {
                "fixture-metered/strong": {
                    "existence": "present",
                    "quality.decommissioned": true,
                    "capability.tool_call": true
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();
    crate::fusiform_catalog::apply_mapped_catalog(
        harness.store(),
        &snapshot,
        None,
        Some("fixture-metered"),
    )
    .unwrap();
    let operator = harness.bind(json!({"kind":"direct"}), None).await;
    let before = call(
        &operator,
        "route.what_if",
        &json!({"consumer": MASON, "iqs": [50]}),
    )
    .await;
    let before_entry = before["result"]["results"][0]["excluded"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["route"] == "fixture-metered/strong")
        .unwrap_or_else(|| panic!("missing exclusion: {before}"))
        .clone();
    assert_eq!(before_entry["reason"], "decommissioned", "{before_entry}");
    harness.edit_config(|config| {
        config["providers"][METERED]["pin_only"] = json!(true);
    });
    let reply = call(
        &operator,
        "route.what_if",
        &json!({"consumer": MASON, "iqs": [50]}),
    )
    .await;
    let entry = reply["result"]["results"][0]["excluded"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["route"] == "fixture-metered/strong")
        .unwrap_or_else(|| panic!("missing exclusion: {reply}"))
        .clone();
    assert_eq!(
        entry["reason"], "providers.fixture-metered.pin_only admits the route only when pinned",
        "{entry}"
    );
    assert_setting(
        &reply,
        "fixture-metered/strong",
        "/providers/fixture-metered/pin_only",
    );
}

#[tokio::test]
async fn what_if_reports_setting_inherited_from_an_excluded_ancestor() {
    let harness = Harness::new("what-if-inherited-exclusion");
    let [subscription, metered] = prepare_preview(&harness);
    let mut variant = metered.clone();
    variant.variant = Some("high".into());
    harness.install_facts(&[subscription, metered, variant]);
    harness.edit_config(|config| {
        config["providers"][METERED]["pin_only"] = json!(true);
        config["models"]["fixture-metered/strong/high"]["pin_only"] = json!(false);
    });
    assert!(harness
        .operator_config()
        .route_allowed(MASON, "fixture-metered/strong/high", false));
    let operator = harness.bind(json!({"kind":"direct"}), None).await;
    let reply = call(
        &operator,
        "route.what_if",
        &json!({"consumer":MASON,"iqs":[50]}),
    )
    .await;
    assert_setting(
        &reply,
        "fixture-metered/strong/high",
        "/providers/fixture-metered/pin_only",
    );
}

#[tokio::test]
async fn what_if_reports_billing_on_candidates_and_picks() {
    let harness = Harness::new("what-if-billing");
    let [subscription, metered] = prepare_preview(&harness);
    let operator = harness.bind(json!({"kind":"direct"}), None).await;
    let params = json!({"consumer":SIDEKICK,"iqs":[30,70]});
    let reply = call(&operator, "route.what_if", &params).await;
    let rows = &reply["result"]["results"];
    assert_billing(&rows[0], "fixture-subscription/standard", "subscription");
    assert_billing(&rows[1], "fixture-metered/strong", "pay_per_token");
    assert!(rows[1]["excluded"][0].get("setting").is_none(), "{reply}");

    let mut free = metered.clone();
    free.model_id = "zero-cost".into();
    free.input_rate = Some(0.0);
    free.cost_per_m_tok_out = Some(0.0);
    harness.install_facts(&[subscription, metered, free]);
    let reply = call(
        &operator,
        "route.what_if",
        &json!({"consumer":SIDEKICK,"iqs":[70]}),
    )
    .await;
    assert_billing(
        &reply["result"]["results"][0],
        "fixture-metered/zero-cost",
        "free",
    );
}

fn assert_billing(row: &Value, expected_route: &str, expected_billing: &str) {
    assert_eq!(row["pick"]["route"], expected_route, "{row}");
    assert_eq!(row["pick"]["billing"], expected_billing, "{row}");
    let adequate = row["adequate"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["route"] == expected_route)
        .unwrap_or_else(|| panic!("missing adequate route {expected_route}: {row}"));
    assert_eq!(adequate["billing"], expected_billing, "{adequate}");
}

#[tokio::test]
async fn live_handlers_match_route_settings_samples() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("route-settings-samples");
    let operator = harness.bind(json!({"kind":"direct"}), None).await;
    let mut samples = BTreeMap::new();
    for (name, accounts, provider_accounts, expected) in [
        ("defaults", None, None, ["sticky", "sticky"]),
        (
            "global-hybrid",
            Some(json!({"strategy":"hybrid"})),
            None,
            ["hybrid", "hybrid"],
        ),
        (
            "provider-ordered",
            Some(json!({"strategy":"hybrid"})),
            Some(json!({"strategy":"ordered", "order":["test-main", "test-fallback"]})),
            ["ordered", "hybrid"],
        ),
    ] {
        let mut settings = json!({"providers": {"anthropic":{}, (METERED):{}}});
        if let Some(accounts) = accounts {
            settings["accounts"] = accounts;
        }
        if let Some(accounts) = provider_accounts {
            settings["providers"]["anthropic"]["accounts"] = accounts;
        }
        harness.edit_config(|config| *config = settings.clone());
        let params = json!({});
        let reply = call(&operator, "role.describe", &params).await;
        let policies = &reply["result"]["account_policies"];
        assert_eq!(policies["anthropic"]["strategy"], expected[0]);
        assert_eq!(policies[METERED]["strategy"], expected[1]);
        let name = format!("effective-accounts-{name}.json");
        let recorded = recorded_accounts(&name);
        assert_eq!(
            json!({
                "settings": settings,
                "request": {"method":"role.describe", "params":params},
                "reply": {"result":{"account_policies":policies}},
            }),
            without_removed_members(recorded.clone()),
            "{name}"
        );
        samples.insert(name, recorded);
    }

    let facts = prepare_preview(&harness);
    let _profiles = seed_metered_profiles(&facts);
    for (name, consumer, iq, expected_route, expected_cost) in [
        (
            "sidekick-30",
            SIDEKICK,
            30,
            "fixture-subscription/standard",
            Value::Null,
        ),
        (
            "mason-50",
            MASON,
            50,
            "fixture-metered/strong",
            json!(0.002),
        ),
        (
            "mason-70",
            MASON,
            70,
            "fixture-metered/strong",
            json!(0.002),
        ),
    ] {
        let params = json!({"consumer":consumer, "iqs":[iq]});
        let reply = preview(&operator, &params).await;
        let row = &reply["result"]["results"][0];
        assert_eq!(row["pick"]["route"], expected_route, "{reply}");
        assert_eq!(row["pick"].get("cost_usd"), Some(&expected_cost), "{reply}");
        if consumer == MASON {
            assert_eq!(row["excluded"][0]["route"], "fixture-subscription/standard");
            assert_eq!(row["excluded"][0]["reason"], "below_floor");
        }
        samples.insert(
            format!("what-if-{name}.json"),
            json!({"request":{"method":"route.what_if", "params":params}, "reply":reply}),
        );
    }

    let mut frozen = samples.clone();
    for (name, sample) in &mut frozen {
        if name.starts_with("what-if-") {
            super::what_if_tests::project_route_settings_v1(&mut sample["reply"]["result"]);
        }
    }
    verify("route-settings-v1", &frozen, false);

    let params = json!({"consumer":MASON,"iqs":[100],"policy_patch":{"models":{
        "fixture-subscription/standard":{"not_for":[MASON]},
        "fixture-metered/strong":{"not_for":[MASON]},
    }}});
    let reply = preview(&operator, &params).await;
    let row = &reply["result"]["results"][0];
    assert_eq!(row.get("pick"), Some(&Value::Null), "{row}");
    assert_eq!(row["adequate"], json!([]), "{row}");
    assert_eq!(row["refusal"]["code"], "no_route", "{row}");
    samples.insert(
        "what-if-no-pick.json".into(),
        json!({
            "request":{"method":"route.what_if", "params":params}, "reply":reply,
        }),
    );

    let mut settings = Value::Null;
    harness.edit_config(|config| {
        config["providers"][METERED]["pin_only"] = json!(true);
        settings = config.clone();
        without_recorded_defaults(&mut settings);
    });
    let params = json!({"consumer":SIDEKICK,"iqs":[30],"eq":40});
    let reply = preview(&operator, &params).await;
    assert_setting(
        &reply,
        "fixture-metered/strong",
        "/providers/fixture-metered/pin_only",
    );
    let row = &reply["result"]["results"][0];
    assert_billing(row, "fixture-subscription/standard", "subscription");
    assert_eq!(
        row["adequate"][0]["fit"]["eq"]["requirement"], 40.0,
        "{row}"
    );
    samples.insert(
        "what-if-operator-exclusion.json".into(),
        json!({
            "settings":settings,
            "request":{"method":"route.what_if", "params":params}, "reply":reply,
        }),
    );

    let update = std::env::var_os("UPDATE_ROUTE_SETTINGS_V11_VECTORS").is_some();
    verify("route-settings-v1.1", &samples, update);
}

const V12_FILES: &[&str] = &[
    "effective-accounts-defaults.json",
    "effective-accounts-global-hybrid.json",
    "effective-accounts-provider-ordered.json",
    "role-describe-consumers.json",
    "what-if-mason-50.json",
    "what-if-mason-70.json",
    "what-if-no-pick.json",
    "what-if-operator-exclusion.json",
    "what-if-sidekick-30.json",
];

#[tokio::test]
async fn live_handlers_match_route_settings_v13_samples() {
    // `route-settings-v1.3` keeps every `route-settings-v1.2` file byte for
    // byte and adds one preview where a settings rule's prose replaces a
    // scorer reason. The new file proves the entry carries that rule's
    // setting pointer.
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("route-settings-v13-samples");
    let operator = harness.bind(json!({"kind":"direct"}), None).await;
    let v12 = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/route-settings-v1.2");
    let mut samples = BTreeMap::new();
    for name in V12_FILES {
        let bytes = fs::read(v12.join(name)).unwrap_or_else(|error| panic!("{name}: {error}"));
        let sample: Value =
            serde_json::from_slice(&bytes).unwrap_or_else(|error| panic!("{name}: {error}"));
        assert!(samples.insert((*name).into(), sample).is_none());
    }

    prepare_preview(&harness);
    let snapshot = crate::fusiform_catalog::decode_catalog_get(
        &serde_json::to_vec(&json!({
            "catalog_version": 95,
            "resolved_at_ms": 123,
            "models": {
                "fixture-metered/strong": {
                    "existence": "present",
                    "quality.decommissioned": true,
                    "capability.tool_call": true
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();
    crate::fusiform_catalog::apply_mapped_catalog(
        harness.store(),
        &snapshot,
        None,
        Some("fixture-metered"),
    )
    .unwrap();
    let mut settings = Value::Null;
    harness.edit_config(|config| {
        config["providers"][METERED]["pin_only"] = json!(true);
        settings = config.clone();
        without_recorded_defaults(&mut settings);
    });
    let params = json!({"consumer": MASON, "iqs": [50]});
    let reply = preview(&operator, &params).await;
    let entry = reply["result"]["results"][0]["excluded"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["route"] == "fixture-metered/strong")
        .unwrap_or_else(|| panic!("missing exclusion: {reply}"))
        .clone();
    assert_eq!(
        entry["reason"], "providers.fixture-metered.pin_only admits the route only when pinned",
        "{entry}"
    );
    assert_setting(
        &reply,
        "fixture-metered/strong",
        "/providers/fixture-metered/pin_only",
    );
    samples.insert(
        "what-if-setting-overrides-decommissioned.json".into(),
        json!({
            "settings": settings,
            "request": {"method": "route.what_if", "params": params},
            "reply": reply,
        }),
    );

    let update = std::env::var_os("UPDATE_ROUTE_SETTINGS_V13_VECTORS").is_some();
    verify("route-settings-v1.3", &samples, update);
}

/// An account sample as it was published. Readers pin its bytes, so it is never
/// written again.
fn recorded_accounts(name: &str) -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/route-settings-v1.1")
        .join(name);
    let bytes = fs::read(&path).unwrap_or_else(|error| panic!("{name}: {error}"));
    serde_json::from_slice(&bytes).unwrap_or_else(|error| panic!("{name}: {error}"))
}

/// The published account samples hold the retry delay for an unknown reset,
/// which had no effect, and two members that can name a person's accounts and
/// callers. The reply must omit these and keep every other member.
fn without_removed_members(mut sample: Value) -> Value {
    let policies = sample["reply"]["result"]["account_policies"]
        .as_object_mut()
        .unwrap();
    for policy in policies.values_mut() {
        let policy = policy.as_object_mut().unwrap();
        assert_eq!(
            policy.remove("unknown_reset_retry_ms"),
            Some(json!(900_000))
        );
        assert!(policy.remove("account_order").is_some());
        assert_eq!(policy.remove("account_request_principals"), Some(json!([])));
    }
    sample
}

async fn call(operator: &Route, method: &str, params: &Value) -> Value {
    let (frame, reply) = operator.call(method, params).await;
    assert_eq!(frame, FrameType::Response, "{method}: {reply}");
    reply
}

async fn preview(operator: &Route, params: &Value) -> Value {
    let mut reply = call(operator, "route.what_if", params).await;
    let result = reply["result"].as_object_mut().unwrap();
    // These are elapsed evaluation times, not facts about the pick.
    result.remove("elapsed_ms");
    result.remove("snapshot_ms");
    reply
}

fn prepare_preview(harness: &Harness) -> [ModelFact; 2] {
    harness.edit_config(|config| {
        *config = with_recorded_defaults(json!({
            "providers": {
                (SUBSCRIPTION): {"subscription":true},
                (METERED): {"subscription":false},
            },
            "consumers": {
                (SIDEKICK): {"mode":"demand", "workload":"lookup"},
                (MASON): {"mode":"demand", "workload":"code"},
            },
            "runners":[{"module":"fixture-runner"}],
        }));
    });
    let make_fact = |provider: &str, model: &str, iq, priced_per_token| {
        catalog_fact(
            &CatalogModel {
                provider: provider.into(),
                model: model.into(),
                family: None,
                iq,
                context_window: 200_000,
                max_output_tokens: 32_000,
                tool_calls: true,
                modalities: vec![],
                structured_output: false,
                priced_per_token,
            },
            usize::from(priced_per_token),
        )
    };
    let facts = [
        make_fact(SUBSCRIPTION, "standard", 45, false),
        make_fact(METERED, "strong", 100, true),
    ];
    harness.install_facts(&facts);
    facts
}

struct ClearProfileSnapshot;

impl Drop for ClearProfileSnapshot {
    fn drop(&mut self) {
        crate::task_profile_refresh::publish_snapshot_for_test(Default::default());
    }
}

fn seed_metered_profiles(facts: &[ModelFact]) -> ClearProfileSnapshot {
    // A cold catalog can rank prices per token but cannot give a dollar cost
    // for a whole task. Supply synthetic history to the live profile cache.
    let mut tasks = Vec::new();
    for iq in [50.0, 70.0] {
        let bucket = iq_bucket(iq).unwrap();
        for sample in 0..striatum_core::task_profile::MIN_TASKS {
            tasks.push(ClosedTaskUsage {
                workload: MASON.into(),
                task_ref: format!("fixture-mason-{bucket}-{sample}"),
                provider_id: Some(METERED.into()),
                selected_model_id: Some("strong".into()),
                selected_variant: None,
                iq_bucket: Some(bucket.into()),
                multi_model: false,
                multi_provider: false,
                totals: TaskTokenTotals {
                    fresh_input: Some(0.0),
                    cached_read: Some(0.0),
                    cache_write: Some(0.0),
                    output_excluding_reasoning: Some(1000.0),
                    reasoning: Some(0.0),
                },
                closed_at_ms: NOW as i64 - 86_400_000,
            });
        }
    }
    crate::task_profile_refresh::publish_snapshot_for_test(
        crate::task_profile_refresh::build_snapshot(&tasks, facts),
    );
    ClearProfileSnapshot
}

fn verify(version: &str, samples: &BTreeMap<String, Value>, update: bool) {
    let directory = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(version);
    let mut sums = String::new();
    for (name, sample) in samples {
        let expected = serde_json::to_string_pretty(sample).unwrap() + "\n";
        record_or_check(&directory.join(name), &expected, update);
        sums.push_str(&format!(
            "{:x}  {name}\n",
            Sha256::digest(expected.as_bytes())
        ));
    }
    record_or_check(&directory.join("SHA256SUMS"), &sums, update);
    for entry in fs::read_dir(&directory).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        assert!(
            samples.contains_key(&name) || matches!(name.as_str(), "README.md" | "SHA256SUMS"),
            "unlisted sample file: {name}"
        );
    }
}

fn record_or_check(path: &Path, expected: &str, update: bool) {
    if update {
        fs::write(path, expected).unwrap();
    }
    let actual =
        fs::read_to_string(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    assert_eq!(actual, expected, "{}", path.display());
}
