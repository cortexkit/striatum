//! Consumer descriptions belong to the exact task name that declares them.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use cortexkit_role_routing::capabilities::{
    ACCOUNT_CONTINUE_BILLING, COST_NOTHING_EXTRA, MEDIA_OTHER_KEY,
};
use serde_json::{json, Value};
use subc_protocol::FrameType;

use super::conformance_tests::{Harness, Route};
use super::consumers;

const NOW: u64 = 1_800_000_000_000;
const MODULE: &str = "fixture-description";
const PARENT: &str = "fixture-description.review";
const PARENT_DESCRIPTION: &str = " Review résumé changes. ";
const CHILD: &str = "fixture-description.review.deep";
const QUICK_CHILD: &str = "fixture-description.review.quick";
const QUICK_DESCRIPTION: &str = "Review only the changed lines.";
const UNDECLARED_CHILD: &str = "fixture-description.review.other";
const SETTINGS_ONLY: &str = "fixture-standalone";
const SAMPLES_ENV: &str = "UPDATE_ROUTE_CONSUMER_DESCRIPTIONS_VECTORS";

/// Both published consumer sample sets predate the capabilities listed here.
/// Require each capability exactly once and keep the remaining order for the
/// byte comparison with the published samples.
pub(super) fn consumer_sample_capabilities(reply: &Value) -> Vec<Value> {
    let mut groups = reply["result"]["capabilities"].as_array().unwrap().clone();
    super::describe::project_account_for_other_key_for_history(&mut groups);
    for name in [
        cortexkit_role_routing::capabilities::PINNABLE_MODELS,
        MEDIA_OTHER_KEY,
        "select_media_preferred",
        COST_NOTHING_EXTRA,
        "pool_block_runner",
        "account_for_card",
        "account_release",
        ACCOUNT_CONTINUE_BILLING,
    ] {
        let before = groups.len();
        groups.retain(|group| group != name);
        assert_eq!(before - groups.len(), 1, "capability {name}: {reply}");
    }
    groups
}

fn entry(module: &str, consumers: Value) -> Value {
    json!({"module_id": module, "nonce_verified": true,
        "role_declarations": {"routing/v1": {"consumers": consumers}}})
}

fn catalog() -> Value {
    json!([entry(
        MODULE,
        json!([
            {"name": PARENT, "title": "Code review", "description": PARENT_DESCRIPTION},
            {"name": CHILD},
            {"name": QUICK_CHILD, "description": QUICK_DESCRIPTION},
        ])
    )])
}

fn settings() -> Value {
    json!({"consumers": {(SETTINGS_ONLY): {}}})
}

fn prepare(harness: &Harness) {
    harness.edit_config(|config| {
        *config = super::conformance_tests::with_recorded_defaults(settings())
    });
    consumers::replace_catalog(&catalog());
}

async fn call(route: &Route, method: &str, params: &Value) -> (FrameType, Value) {
    let (frame, bytes) = route.call_raw(method, params).await;
    let mut body: Value = serde_json::from_slice(&bytes).unwrap();
    if let Some(result) = body.get_mut("result").and_then(Value::as_object_mut) {
        result.remove("elapsed_ms");
        result.remove("snapshot_ms");
    }
    (frame, body)
}

#[tokio::test]
async fn describe_advertises_consumer_descriptions_and_passes_through_each_own_description() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("consumer-descriptions-describe");
    prepare(&harness);
    let operator = harness.bind(json!({"kind": "direct"}), None).await;
    let (frame, reply) = call(&operator, "role.describe", &json!({})).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    let result = &reply["result"];
    assert_eq!(
        result["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|group| **group == "consumer_descriptions")
            .count(),
        1,
        "{result}"
    );
    assert_eq!(
        result["consumers"],
        json!([
            {"id": PARENT, "priced_only": false, "title": "Code review", "description": PARENT_DESCRIPTION},
            {"id": CHILD, "priced_only": false},
            {"id": QUICK_CHILD, "priced_only": false, "description": QUICK_DESCRIPTION},
            {"id": SETTINGS_ONLY, "priced_only": false},
        ])
    );
}

fn what_if_params(consumer: &str, kind: Option<&str>) -> Value {
    let mut params = json!({"consumer": consumer, "iqs": [50]});
    if let Some(kind) = kind {
        params["kind"] = json!(kind);
        params["privacy"] = json!("remote_allowed");
        params["requirements"] = json!({});
    }
    params
}

#[tokio::test]
async fn what_if_model_and_media_previews_use_the_exact_description() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("consumer-descriptions-what-if");
    prepare(&harness);
    let operator = harness.bind(json!({"kind": "direct"}), None).await;
    for kind in [None, Some("transcribe")] {
        for (consumer, description) in [
            (PARENT, Some(PARENT_DESCRIPTION)),
            (CHILD, None),
            (QUICK_CHILD, Some(QUICK_DESCRIPTION)),
            (UNDECLARED_CHILD, None),
            (SETTINGS_ONLY, None),
        ] {
            let params = what_if_params(consumer, kind);
            let (frame, reply) = call(&operator, "route.what_if", &params).await;
            assert_eq!(frame, FrameType::Response, "{params}: {reply}");
            assert_eq!(reply["result"]["consumer"], consumer, "{params}: {reply}");
            assert_eq!(
                reply["result"].get("description"),
                description.map(Value::from).as_ref(),
                "{params}: {reply}"
            );
        }
    }
}

fn invalid_entries() -> [(&'static str, &'static str, Value); 2] {
    [
        (
            "too-long",
            "fixture-long-text",
            format!("{}é", "x".repeat(120)),
        ),
        ("two-lines", "fixture-multiline", "Review\nchanges".into()),
    ]
    .map(|(case, module, description)| {
        (
            case,
            module,
            entry(
                module,
                json!([
                    {"name": module, "description": description},
                    {"name": format!("{module}.sibling"), "description": "A valid description."},
                ]),
            ),
        )
    })
}

fn invalid_issue(module: &str) -> String {
    format!("ignored invalid consumer declaration from {module}: invalid declaration field consumers[0].description")
}

#[tokio::test]
async fn invalid_descriptions_refuse_the_whole_declaration_and_name_the_field() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("consumer-descriptions-invalid");
    let entries = invalid_entries();
    consumers::replace_catalog(&json!(entries.each_ref().map(|(_, _, entry)| entry)));
    let issues = consumers::health()["issues"].clone();
    let operator = harness.bind(json!({"kind": "direct"}), None).await;
    let (frame, reply) = call(&operator, "role.describe", &json!({})).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    let described = reply["result"]["consumers"].as_array().unwrap();
    for (_, module, _) in entries {
        assert!(
            issues
                .as_array()
                .unwrap()
                .contains(&json!(invalid_issue(module))),
            "{issues}"
        );
        assert!(
            described.iter().all(|consumer| consumer["id"] != module
                && consumer["id"] != format!("{module}.sibling")),
            "{reply}"
        );
    }
}

type Fields = BTreeMap<String, String>;

#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<Fields>>>);

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        struct Visitor(Fields);
        impl tracing::field::Visit for Visitor {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.record_str(field, &format!("{value:?}"));
            }
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                self.0.insert(field.name().into(), value.into());
            }
        }
        let mut fields = Visitor(Fields::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
}

#[tokio::test]
async fn unknown_declaration_members_warn_once_per_set_without_discarding_the_task() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("consumer-descriptions-ignored");
    let module = "fixture-ignored-members";
    let warnings = Warnings::default();
    tracing::subscriber::with_default(warnings.clone(), || {
        for value in ["first ignored value", "changed ignored value"] {
            consumers::replace_catalog(&json!([entry(
                module,
                json!([
                    {"name": module, "future_a": value, "future_z": {"nested": value},
                     "description": PARENT_DESCRIPTION, "eq": 40}
                ])
            )]));
        }
    });
    assert_eq!(
        *warnings.0.lock().unwrap(),
        [Fields::from([
            (
                "message".into(),
                "ignored consumer declaration members".into()
            ),
            ("module".into(), module.into()),
            (
                "paths".into(),
                r#"{"consumers[0].future_a", "consumers[0].future_z"}"#.into()
            ),
        ])]
    );
    let settings = crate::config_overrides::LiveConfig::default();
    let registry = consumers::effective(&settings);
    assert_eq!(registry.defaults_for(module).eq, Some(40));
    let operator = harness.bind(json!({"kind": "direct"}), None).await;
    let (frame, reply) = call(&operator, "role.describe", &json!({})).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    assert!(
        reply["result"]["consumers"]
            .as_array()
            .unwrap()
            .contains(&json!({
                "id": module, "priced_only": false, "description": PARENT_DESCRIPTION,
            })),
        "{reply}"
    );
}

#[tokio::test]
async fn candidate_other_key_projects_to_the_published_consumer_describe() {
    use cortexkit_role_routing::capabilities::ACCOUNT_FOR_OTHER_KEY;

    let recording: Value = serde_json::from_slice(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/route-consumer-descriptions-v1/role-describe.json"
    )))
    .unwrap();
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("consumer-descriptions-candidate");
    prepare(&harness);
    let operator = harness.bind(json!({"kind": "direct"}), None).await;
    super::describe::with_candidate_capabilities(&[ACCOUNT_FOR_OTHER_KEY], async {
        let (frame, reply) = call(&operator, "role.describe", &json!({})).await;
        assert_eq!(frame, FrameType::Response, "{reply}");
        assert_eq!(
            json!({"result": {
                "capabilities": consumer_sample_capabilities(&reply),
                "consumers": reply["result"]["consumers"],
            }}),
            recording["reply"],
        );
    })
    .await;
}

#[tokio::test]
async fn recorded_samples_match_the_handler() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = Harness::new("consumer-descriptions-samples");
    prepare(&harness);
    let operator = harness.bind(json!({"kind": "direct"}), None).await;

    let params = json!({});
    let (frame, reply) = call(&operator, "role.describe", &params).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    let mut samples = BTreeMap::from([(
        "role-describe.json".to_owned(),
        json!({
            "catalog": catalog(),
            "settings": settings(),
            "request": {"method": "role.describe", "params": params},
            "reply": {"result": {
                "capabilities": consumer_sample_capabilities(&reply),
                "consumers": reply["result"]["consumers"],
            }},
        }),
    )]);

    for (name, consumer, kind) in [
        ("what-if-parent.json", PARENT, None),
        ("what-if-child.json", CHILD, None),
        ("media-preview-parent.json", PARENT, Some("transcribe")),
        ("media-preview-child.json", CHILD, Some("transcribe")),
    ] {
        let params = what_if_params(consumer, kind);
        let (frame, reply) = call(&operator, "route.what_if", &params).await;
        assert_eq!(frame, FrameType::Response, "{name}: {reply}");
        samples.insert(
            name.into(),
            json!({
                "request": {"method": "route.what_if", "params": params}, "reply": reply,
            }),
        );
    }

    for (case, module, entry) in invalid_entries() {
        consumers::replace_catalog(&json!([entry]));
        let params = what_if_params(module, None);
        let (frame, refusal) = call(&operator, "route.what_if", &params).await;
        assert_eq!(frame, FrameType::Error, "{refusal}");
        samples.insert(
            format!("refused-{case}.json"),
            json!({
                "catalog_entry": entry,
                "consumer_declaration_issues": consumers::health()["issues"],
                "request": {"method": "route.what_if", "params": params},
                "refusal": refusal,
            }),
        );
    }

    check_samples(samples);
}

fn check_samples(samples: BTreeMap<String, Value>) {
    use sha2::{Digest, Sha256};
    use std::{fs, path::PathBuf};

    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/route-consumer-descriptions-v1");
    let output = std::env::var_os(SAMPLES_ENV).map(|path| {
        if path == "1" {
            directory.clone()
        } else {
            PathBuf::from(path)
        }
    });
    if let Some(output) = &output {
        fs::create_dir_all(output).unwrap();
    }
    let record_or_check = |name: &str, text: &str| {
        if let Some(output) = &output {
            fs::write(output.join(name), text).unwrap();
        } else {
            assert_eq!(
                fs::read_to_string(directory.join(name)).unwrap(),
                text,
                "{name} no longer matches the handler; see the README to re-record"
            );
        }
    };
    let mut sums = String::new();
    for (name, sample) in &samples {
        let text = format!("{sample}\n");
        record_or_check(name, &text);
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(text.as_bytes())));
    }
    record_or_check("SHA256SUMS", &sums);
    if output.is_none() {
        for entry in fs::read_dir(&directory).unwrap() {
            let name = entry.unwrap().file_name().into_string().unwrap();
            assert!(
                samples.contains_key(&name) || matches!(name.as_str(), "README.md" | "SHA256SUMS"),
                "unlisted sample file: {name}"
            );
        }
    }
}
