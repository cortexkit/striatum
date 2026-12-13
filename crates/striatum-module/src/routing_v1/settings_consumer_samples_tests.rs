//! Recorded `role.describe` consumer lists for the desktop task picker.
//!
//! The desktop's approved task picker needs the set of task (consumer) names
//! that `route.what_if` accepts. That set is `role.describe`'s
//! `consumers: [{id, priced_only}]`, which merges module declarations from the
//! daemon catalog with names that only user settings declare, after routing's
//! own filters. This test records that merge from the real `role.describe`
//! handler on a synthetic daemon catalog and settings, under a fixed clock.
//! No provider or daemon is contacted. Module and consumer ids are synthetic.

use std::{collections::BTreeMap, fs, path::Path};

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_protocol::FrameType;

use super::conformance_tests::Harness;

const NOW: u64 = 1_800_000_000_000;

const V11_FILES: &[&str] = &[
    "effective-accounts-defaults.json",
    "effective-accounts-global-hybrid.json",
    "effective-accounts-provider-ordered.json",
    "what-if-mason-50.json",
    "what-if-mason-70.json",
    "what-if-no-pick.json",
    "what-if-operator-exclusion.json",
    "what-if-sidekick-30.json",
];

fn catalog() -> Value {
    json!([
        {"module_id": "fixture-alpha", "nonce_verified": true,
         "role_declarations": {"routing/v1": {"consumers": [
            {"name": "fixture-alpha.task"},
            {"name": "fixture-alpha.task.subtask"},
            {"name": "other-namespace.task"},
        ]}}},
        {"module_id": "fixture-beta", "nonce_verified": true,
         "role_declarations": {"routing/v1": {"consumers": [
            {"name": "fixture-beta.job"},
        ]}}},
        {"module_id": "fixture-gamma", "nonce_verified": false,
         "role_declarations": {"routing/v1": {"consumers": [
            {"name": "fixture-gamma.task"},
        ]}}},
    ])
}

fn settings() -> Value {
    json!({
        "providers": {},
        "consumers": {
            "fixture-beta.job": {"pay_per_token": true},
            "fixture-standalone": {},
        },
        "runners": [{"module": "fixture-runner"}],
    })
}

#[tokio::test]
async fn live_handlers_match_route_settings_consumer_samples() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("route-settings-consumer-samples");
    let catalog = catalog();
    let settings = settings();
    super::consumers::replace_catalog(&catalog);
    harness.edit_config(|config| *config = settings.clone());
    let operator = harness.bind(json!({"kind": "direct"}), None).await;
    let params = json!({});
    let (frame, reply) = operator.call("role.describe", &params).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    let consumers = reply["result"]["consumers"].clone();
    let ids: Vec<&str> = consumers
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids,
        [
            "fixture-alpha.task",
            "fixture-alpha.task.subtask",
            "fixture-beta.job",
            "fixture-standalone",
        ],
        "{consumers}"
    );
    let priced: BTreeMap<&str, bool> = consumers
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            (
                entry["id"].as_str().unwrap(),
                entry["priced_only"].as_bool().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        priced,
        BTreeMap::from([
            ("fixture-alpha.task", false),
            ("fixture-alpha.task.subtask", false),
            ("fixture-beta.job", true),
            ("fixture-standalone", false),
        ]),
        "{consumers}"
    );
    for absent in ["other-namespace.task", "fixture-gamma.task"] {
        assert!(
            !ids.contains(&absent),
            "{absent} must not be listed: {consumers}"
        );
    }
    super::consumers::replace_catalog(&json!([]));

    let mut samples = BTreeMap::new();
    let v11 = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/route-settings-v1.1");
    for name in V11_FILES {
        let bytes = fs::read(v11.join(name)).unwrap_or_else(|error| panic!("{name}: {error}"));
        let sample: Value =
            serde_json::from_slice(&bytes).unwrap_or_else(|error| panic!("{name}: {error}"));
        assert!(samples.insert((*name).into(), sample).is_none());
    }
    samples.insert(
        "role-describe-consumers.json".into(),
        json!({
            "catalog": catalog,
            "settings": settings,
            "request": {"method": "role.describe", "params": params},
            "reply": {"result": {"consumers": consumers}},
        }),
    );

    let update = std::env::var_os("UPDATE_ROUTE_SETTINGS_V12_VECTORS").is_some();
    verify("route-settings-v1.2", &samples, update);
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
