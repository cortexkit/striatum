//! Capture the account settings and route previews consumed by desktop Settings.

use std::{collections::BTreeMap, fs, path::Path};

use cortexkit_role_routing_conformance::CatalogModel;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use striatum_core::{task_profile::iq_bucket, ModelFact};
use striatum_store::{ClosedTaskUsage, TaskTokenTotals};
use subc_protocol::FrameType;

use super::conformance_tests::{catalog_fact, Harness, Route};

const NOW: u64 = 1_800_000_000_000;
const SUBSCRIPTION: &str = "fixture-subscription";
const METERED: &str = "fixture-metered";
const SIDEKICK: &str = "prefrontal.sidekick";
const MASON: &str = "prefrontal.mason";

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
        samples.insert(
            format!("effective-accounts-{name}.json"),
            json!({
                "settings": settings,
                "request": {"method":"role.describe", "params":params},
                "reply": {"result":{"account_policies":policies}},
            }),
        );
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
        let mut reply = call(&operator, "route.what_if", &params).await;
        let result = reply["result"].as_object_mut().unwrap();
        // These are elapsed evaluation times, not facts about the pick.
        result.remove("elapsed_ms");
        result.remove("snapshot_ms");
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
    verify(samples);
}

async fn call(operator: &Route, method: &str, params: &Value) -> Value {
    let (frame, reply) = operator.call(method, params).await;
    assert_eq!(frame, FrameType::Response, "{method}: {reply}");
    reply
}

fn prepare_preview(harness: &Harness) -> [ModelFact; 2] {
    harness.edit_config(|config| {
        *config = json!({
            "providers": {
                (SUBSCRIPTION): {"subscription":true},
                (METERED): {"subscription":false},
            },
            "consumers": {
                (SIDEKICK): {"mode":"demand", "workload":"lookup"},
                (MASON): {"mode":"demand", "workload":"code"},
            },
            "runners":[{"module":"fixture-runner"}],
        });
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

fn verify(samples: BTreeMap<String, Value>) {
    let directory =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/route-settings-v1");
    let update = std::env::var_os("UPDATE_ROUTE_SETTINGS_VECTORS").is_some();
    let mut sums = String::new();
    for (name, sample) in &samples {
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
