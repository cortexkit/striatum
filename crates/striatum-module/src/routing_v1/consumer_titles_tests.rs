//! Consumer titles: routing keeps the `title` a module declares for one of
//! its consumers and shows it to settings screens through `role.describe`
//! and `route.what_if`. A title belongs to the exact name that declared it,
//! so a dotted child without its own title, and a name only settings list,
//! carry none. The last test records those replies for the desktop in
//! `test-vectors/route-consumer-titles-v1`. Module and consumer ids are
//! synthetic; no provider or daemon is contacted.

use std::collections::BTreeMap;

use cortexkit_role_routing_conformance::CatalogModel;
use serde_json::{json, Value};
use subc_protocol::FrameType;

use super::conformance_tests::{catalog_fact, Harness, Route};

const NOW: u64 = 1_800_000_000_000;
const SAMPLES_ENV: &str = "UPDATE_ROUTE_CONSUMER_TITLES_VECTORS";

const MODULE: &str = "fixture-alpha";
const PARENT: &str = "fixture-alpha.review";
const PARENT_TITLE: &str = "Code review";
const UNTITLED_CHILD: &str = "fixture-alpha.review.deep";
const TITLED_CHILD: &str = "fixture-alpha.review.quick";
const CHILD_TITLE: &str = "Quick review";
const UNDECLARED_CHILD: &str = "fixture-alpha.review.other";
const SETTINGS_ONLY: &str = "fixture-standalone";
const REFUSED_MODULE: &str = "fixture-beta";
const REFUSED: &str = "fixture-beta.job";

fn catalog() -> Value {
    json!([
        {"module_id": MODULE, "nonce_verified": true,
         "role_declarations": {"routing/v1": {"consumers": [
            {"name": PARENT, "title": PARENT_TITLE},
            {"name": UNTITLED_CHILD},
            {"name": TITLED_CHILD, "title": CHILD_TITLE},
         ]}}},
        refused_entry(),
    ])
}

/// A title must be one line, so this module's whole declaration is refused.
fn refused_entry() -> Value {
    json!({"module_id": REFUSED_MODULE, "nonce_verified": true,
    "role_declarations": {"routing/v1": {"consumers": [
        {"name": REFUSED, "title": "Nightly\njob"},
    ]}}})
}

fn settings() -> Value {
    json!({
        "providers": {
            "fixture-subscription": {"subscription": true},
            "fixture-metered": {"subscription": false},
        },
        "consumers": {(SETTINGS_ONLY): {}},
        "runners": [{"module": "fixture-runner"}],
    })
}

fn prepare(harness: &Harness) {
    harness.edit_config(|config| {
        *config = super::conformance_tests::with_recorded_defaults(settings())
    });
    let fact = |provider: &str, model: &str, iq, priced_per_token| {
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
    harness.install_facts(&[
        fact("fixture-subscription", "standard", 45, false),
        fact("fixture-metered", "strong", 100, true),
    ]);
    super::consumers::replace_catalog(&catalog());
}

async fn call(route: &Route, method: &str, params: &Value) -> (FrameType, Value) {
    let (frame, bytes) = route.call_raw(method, params).await;
    let mut body: Value = serde_json::from_slice(&bytes).unwrap();
    if let Some(result) = body.get_mut("result").and_then(Value::as_object_mut) {
        // Elapsed evaluation times differ on every call.
        result.remove("elapsed_ms");
        result.remove("snapshot_ms");
    }
    (frame, body)
}

fn what_if_params(consumer: &str) -> Value {
    json!({"consumer": consumer, "iqs": [50]})
}

fn describe_titles(reply: &Value) -> BTreeMap<String, Option<String>> {
    reply["result"]["consumers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            (
                entry["id"].as_str().unwrap().to_owned(),
                entry
                    .get("title")
                    .map(|title| title.as_str().unwrap().to_owned()),
            )
        })
        .collect()
}

#[tokio::test]
async fn describe_advertises_consumer_titles_and_passes_each_own_title() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("consumer-titles-describe");
    prepare(&harness);
    let operator = harness.bind(json!({"kind": "direct"}), None).await;
    let (frame, reply) = call(&operator, "role.describe", &json!({})).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    let groups = reply["result"]["capabilities"].as_array().unwrap();
    assert_eq!(
        groups
            .iter()
            .filter(|group| **group == "consumer_titles")
            .count(),
        1,
        "{groups:?}"
    );
    assert_eq!(
        describe_titles(&reply),
        BTreeMap::from([
            (PARENT.to_owned(), Some(PARENT_TITLE.to_owned())),
            (UNTITLED_CHILD.to_owned(), None),
            (TITLED_CHILD.to_owned(), Some(CHILD_TITLE.to_owned())),
            (SETTINGS_ONLY.to_owned(), None),
        ]),
        "{reply}"
    );
}

#[tokio::test]
async fn what_if_names_the_previewed_consumer_by_its_own_title() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("consumer-titles-what-if");
    prepare(&harness);
    let operator = harness.bind(json!({"kind": "direct"}), None).await;
    for (consumer, title) in [
        (PARENT, Some(PARENT_TITLE)),
        (UNTITLED_CHILD, None),
        (TITLED_CHILD, Some(CHILD_TITLE)),
        (UNDECLARED_CHILD, None),
        (SETTINGS_ONLY, None),
    ] {
        let (frame, reply) = call(&operator, "route.what_if", &what_if_params(consumer)).await;
        assert_eq!(frame, FrameType::Response, "{consumer}: {reply}");
        assert_eq!(reply["result"]["consumer"], consumer, "{reply}");
        assert_eq!(
            reply["result"].get("title").and_then(Value::as_str),
            title,
            "{consumer}: {reply}"
        );
    }
}

#[tokio::test]
async fn a_declaration_with_an_invalid_title_is_refused_whole() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("consumer-titles-refused");
    prepare(&harness);
    let issue = format!(
        "ignored invalid consumer declaration from {REFUSED_MODULE}: invalid declaration field consumers[0].title"
    );
    let issues = super::consumers::health()["issues"].clone();
    assert!(
        issues
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| *entry == issue),
        "{issues}"
    );
    let operator = harness.bind(json!({"kind": "direct"}), None).await;
    let (_, describe) = call(&operator, "role.describe", &json!({})).await;
    assert!(
        !describe_titles(&describe).contains_key(REFUSED),
        "{describe}"
    );
    let (frame, refusal) = call(&operator, "route.what_if", &what_if_params(REFUSED)).await;
    assert_eq!(frame, FrameType::Error, "{refusal}");
    assert_eq!(refusal["code"], "invalid_request", "{refusal}");
    assert_eq!(refusal["detail"]["field"], "consumer", "{refusal}");
}

/// Each recorded sample is the handlers' reply byte for byte. Set
/// `UPDATE_ROUTE_CONSUMER_TITLES_VECTORS=1` to rewrite them in place, or to a
/// directory to write them there.
#[tokio::test]
async fn recorded_samples_match_the_handler() {
    use sha2::{Digest, Sha256};
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("consumer-titles-samples");
    prepare(&harness);
    let operator = harness.bind(json!({"kind": "direct"}), None).await;

    let mut samples: Vec<(&str, Value)> = Vec::new();
    let params = json!({});
    let (frame, reply) = call(&operator, "role.describe", &params).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    // The rest of the describe reply (ops, runners, account policies) is
    // recorded by other sample sets; these two members carry the titles.
    // These samples were published before `consumer_descriptions` existed.
    let mut capabilities = super::consumer_descriptions_tests::consumer_sample_capabilities(&reply);
    let index = capabilities
        .iter()
        .position(|group| group == "consumer_descriptions")
        .unwrap();
    capabilities.remove(index);
    samples.push((
        "role-describe.json",
        json!({
            "catalog": catalog(),
            "settings": settings(),
            "request": {"method": "role.describe", "params": params},
            "reply": {"result": {
                "capabilities": capabilities,
                "consumers": reply["result"]["consumers"],
            }},
        }),
    ));
    for (name, consumer) in [
        ("what-if-titled-parent.json", PARENT),
        ("what-if-untitled-child.json", UNTITLED_CHILD),
        ("what-if-titled-child.json", TITLED_CHILD),
        ("what-if-undeclared-child.json", UNDECLARED_CHILD),
        ("what-if-settings-only.json", SETTINGS_ONLY),
    ] {
        let params = what_if_params(consumer);
        let (frame, reply) = call(&operator, "route.what_if", &params).await;
        assert_eq!(frame, FrameType::Response, "{name}: {reply}");
        samples.push((
            name,
            json!({"request": {"method": "route.what_if", "params": params}, "reply": reply}),
        ));
    }
    let params = what_if_params(REFUSED);
    let (frame, refusal) = call(&operator, "route.what_if", &params).await;
    assert_eq!(frame, FrameType::Error, "{refusal}");
    let issues: Vec<Value> = super::consumers::health()["issues"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|issue| {
            issue
                .as_str()
                .is_some_and(|issue| issue.contains(REFUSED_MODULE))
        })
        .cloned()
        .collect();
    assert_eq!(issues.len(), 1, "{issues:?}");
    samples.push((
        "refused-invalid-title.json",
        json!({
            "catalog_entry": refused_entry(),
            "consumer_declaration_issues": issues,
            "request": {"method": "route.what_if", "params": params},
            "refusal": refusal,
        }),
    ));

    let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/route-consumer-titles-v1");
    let output = std::env::var_os(SAMPLES_ENV).map(|path| {
        if path == "1" {
            directory.clone()
        } else {
            std::path::PathBuf::from(path)
        }
    });
    if let Some(output) = &output {
        std::fs::create_dir_all(output).unwrap();
    }
    let mut sums = String::new();
    for (name, sample) in &samples {
        let mut bytes = serde_json::to_vec(sample).unwrap();
        bytes.push(b'\n');
        if let Some(output) = &output {
            std::fs::write(output.join(name), &bytes).unwrap();
        } else {
            assert_eq!(
                String::from_utf8(std::fs::read(directory.join(name)).unwrap()).unwrap(),
                String::from_utf8(bytes.clone()).unwrap(),
                "{name} no longer matches the handler; see the README to re-record"
            );
        }
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
    }
    if let Some(output) = &output {
        std::fs::write(output.join("SHA256SUMS"), &sums).unwrap();
    } else {
        assert_eq!(
            std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap(),
            sums
        );
        for entry in std::fs::read_dir(&directory).unwrap() {
            let name = entry.unwrap().file_name().into_string().unwrap();
            assert!(
                samples.iter().any(|(sample, _)| *sample == name)
                    || matches!(name.as_str(), "README.md" | "SHA256SUMS"),
                "unlisted sample file: {name}"
            );
        }
    }
}
