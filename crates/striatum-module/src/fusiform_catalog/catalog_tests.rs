mod plane_retry_tests {
    include!("plane_retry_tests.rs");
}
mod runtime_provider_import_tests {
    include!("runtime_provider_import_tests.rs");
}
include!("../fusiform_local_grade_tests.rs");
include!("../fusiform_catalog_login_methods_tests.rs");
include!("../operator_quality_tests.rs");
include!("../fusiform_catalog_paging_tests.rs");
include!("../fusiform_catalog_rebind_tests.rs");
include!("../billing_readiness_tests.rs");
include!("../lineage_tests.rs");
use super::consumer::{CatalogGetArguments, CatalogGetRequest, CATALOG_GET, CATALOG_STATUS};
use super::rates::{rate_cost, OutputPrice};
use super::*;
use sha2::{Digest, Sha256};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{read_frame, write_frame};
use tokio::net::TcpStream;

struct Rig {
    dir: PathBuf,
}

impl Rig {
    fn new(label: &str) -> Self {
        let dir = cortexkit_test_support::scratch_root().join(format!(
            "prefrontal-fusiform-{label}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self { dir }
    }

    fn store(&self) -> SqliteRouteStateStore {
        SqliteRouteStateStore::open(&striatum_store::dev_descriptor(
            "fusiform-catalog-test",
            self.dir.join("route.db").to_string_lossy().into_owned(),
        ))
        .unwrap()
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn fixture() -> Value {
    serde_json::from_str(include_str!("../../fixtures/served-payloads.json")).unwrap()
}

fn get_reply(name: &str) -> Vec<u8> {
    serde_json::to_vec(&fixture()[name]["response"]).unwrap()
}

#[test]
fn captured_neon_alias_context_reaches_the_model_store() {
    let cases: BTreeMap<String, BTreeMap<String, &serde_json::value::RawValue>> =
        serde_json::from_slice(CONTEXT_OVERRIDE_GOLDEN).unwrap();
    let response = cases["catalog.get — Gemini Neon alias login methods"]["response"].get();
    let snapshot = decode_catalog_get(response.as_bytes()).unwrap();
    let rig = Rig::new("catalog-neon-context");
    let store = rig.store();
    store
        .apply_fusiform_catalog_for_providers(
            &snapshot.facts,
            snapshot.cursor.clone(),
            &["google".into()].into(),
        )
        .unwrap();
    let facts = store.get_facts().unwrap();
    let alias = facts
        .iter()
        .find(|fact| fact.provider_id == "google" && fact.model_id == "antigravity-gemini-4-neon")
        .unwrap();
    assert_eq!(alias.context_window, Some(524_288.0));
}

fn media_snapshot(models: Value, graded_by: Option<&str>) -> Arc<CatalogSnapshot> {
    let mut reply = json!({"catalog_version": 1, "resolved_at_ms": 1, "models": models});
    if let Some(graded_by) = graded_by {
        reply["quality_scores"] = json!({"graded_by": graded_by, "graded_at_ms": 1});
    }
    decode_catalog_get(&serde_json::to_vec(&reply).unwrap()).unwrap()
}

fn speech_reply() -> Value {
    fixture()["catalog.get — Eleven Flash TTS"]["response"].clone()
}

#[test]
fn media_grades_require_operator_positive_numbers_and_matching_kinds() {
    let kinds = [
        ("transcription", "transcribe"),
        ("transcription", "stream_transcribe"),
        ("speech", "synthesize"),
        ("image", "image"),
        ("video", "video"),
    ];
    for (model_type, kind) in kinds {
        let grade_key = format!("quality.grade.{model_type}");
        let row = json!({"existence": "present", "model.type": model_type, grade_key.clone(): 80});
        let snapshot = media_snapshot(json!({"p/m": row}), Some("operator"));
        assert_eq!(snapshot.media_grade(kind, "p/m"), Some(80.0), "{kind}");
        assert_eq!(snapshot.media_grade(kind, "p/missing"), None);
        for (_, other_kind) in kinds {
            if !matches!(
                (kind, other_kind),
                ("transcribe", "stream_transcribe") | ("stream_transcribe", "transcribe")
            ) && kind != other_kind
            {
                assert_eq!(snapshot.media_grade(other_kind, "p/m"), None);
            }
        }
        for marker in [None, Some("creator"), Some("Operator")] {
            let snapshot = media_snapshot(json!({"p/m": row}), marker);
            assert_eq!(snapshot.media_grade(kind, "p/m"), None);
        }
        for grade in [
            Value::Null,
            json!(0),
            json!(-1),
            json!("NaN"),
            json!("Infinity"),
        ] {
            let mut invalid = row.clone();
            invalid[&grade_key] = grade;
            let snapshot = media_snapshot(json!({"p/m": invalid}), Some("operator"));
            assert_eq!(snapshot.media_grade(kind, "p/m"), None);
        }
        for model_type in [Value::Null, json!("chat"), json!("stream_transcribe")] {
            let mut wrong_type = row.clone();
            wrong_type["model.type"] = model_type;
            let snapshot = media_snapshot(json!({"p/m": wrong_type}), Some("operator"));
            assert_eq!(snapshot.media_grade(kind, "p/m"), Some(80.0));
        }
        let mut missing = row.clone();
        missing.as_object_mut().unwrap().remove(&grade_key);
        assert_eq!(
            media_snapshot(json!({"p/m": missing}), Some("operator")).media_grade(kind, "p/m"),
            None
        );
        let mut missing_type = row;
        missing_type.as_object_mut().unwrap().remove("model.type");
        assert_eq!(
            media_snapshot(json!({"p/m": missing_type}), Some("operator")).media_grade(kind, "p/m"),
            Some(80.0)
        );
    }
}

#[test]
fn media_facts_decode_absent_and_deprecated_rows_without_filtering() {
    for existence in ["present", "absent"] {
        for status in ["deprecated", "beta", "alpha"] {
            let mut reply = speech_reply();
            let row = &mut reply["models"]["elevenlabs/eleven_flash_v2_5"];
            row["existence"] = json!(existence);
            row["model.status"] = json!(status);
            row["quality.grade.speech"] = json!(75);
            reply["quality_scores"] = json!({"graded_by": "operator", "graded_at_ms": 1});
            let snapshot = decode_catalog_get(&serde_json::to_vec(&reply).unwrap()).unwrap();
            let route = "elevenlabs/eleven_flash_v2_5";
            assert_eq!(snapshot.media_grade("synthesize", route), Some(75.0));
            assert_eq!(
                snapshot.media_rates(route).unwrap()["rate.input.per_character"].unit_price,
                Some(0.00004)
            );
            let fact = snapshot.model(route).unwrap();
            assert_eq!(fact.present, existence == "present");
            assert_eq!(fact.upstream_status.as_deref(), Some(status));
        }
    }
}

#[test]
fn media_rates_normalize_pinned_units_and_retain_every_rate_key_and_state() {
    let payloads = fixture();
    let mut media_rows = 0;
    for payload in payloads.as_object().unwrap().values() {
        let reply = &payload["response"];
        let Some(models) = reply["models"].as_object() else {
            continue;
        };
        let snapshot = decode_catalog_get(&serde_json::to_vec(reply).unwrap()).unwrap();
        for (route, row) in models {
            if !matches!(
                row["model.type"].as_str(),
                Some("transcription" | "speech" | "image" | "video" | "realtime")
            ) {
                continue;
            }
            media_rows += 1;
            let expected: BTreeMap<_, _> = row
                .as_object()
                .unwrap()
                .iter()
                .filter(|(key, _)| key.starts_with("rate."))
                .map(|(key, value)| (key.clone(), value["state"].as_str().map(str::to_owned)))
                .collect();
            if row.get("existence").is_none() {
                // The grade-only reply has no complete fact row or rates;
                // it must not invent a readable row in the rate table.
                assert!(expected.is_empty());
                assert!(snapshot.media_rates(route).is_none());
                continue;
            }
            let rates = snapshot.media_rates(route).expect("readable media row");
            assert_eq!(
                rates
                    .iter()
                    .map(|(key, rate)| (key.clone(), rate.state.clone()))
                    .collect::<BTreeMap<_, _>>(),
                expected
            );
            for (key, rate) in rates {
                let expected_price = match (route.as_str(), key.as_str()) {
                    ("elevenlabs/eleven_flash_v2_5", "rate.input.per_character") => Some(0.00004),
                    ("openai/gpt-transcribe", "rate.input_audio.per_second") => Some(0.000075),
                    ("openai/gpt-live-transcribe", "rate.input_audio.per_second") => {
                        Some(0.017 / 60.0)
                    }
                    _ => None,
                };
                match (rate.unit_price, expected_price) {
                    (Some(actual), Some(expected)) => {
                        assert!((actual - expected).abs() < 1e-12, "{route} {key}: {actual}")
                    }
                    (actual, expected) => assert_eq!(actual, expected, "{route} {key}"),
                }
                assert_eq!(rate.per, row[key]["per"].as_u64());
                assert_eq!(rate.increment, RateQuantityKind::Unspecified);
                assert_eq!(rate.minimum_quantity, RateQuantityKind::Unspecified);
            }
        }
    }
    assert_eq!(media_rows, 9);
}

#[test]
fn media_rates_keep_known_zero_incurred_and_refused_states_distinct() {
    for state in [
        "priced",
        "stated_zero",
        "not_billed",
        "unpriced",
        "billed_as",
        "future_state",
    ] {
        let mut reply = speech_reply();
        let rate = &mut reply["models"]["elevenlabs/eleven_flash_v2_5"]["rate.input.per_character"];
        rate["state"] = json!(state);
        rate["key"] = json!("rate.output");
        let snapshot = decode_catalog_get(&serde_json::to_vec(&reply).unwrap()).unwrap();
        let decoded = &snapshot
            .media_rates("elevenlabs/eleven_flash_v2_5")
            .unwrap()["rate.input.per_character"];
        assert_eq!(decoded.state.as_deref(), Some(state));
        assert_eq!(
            decoded.unit_price,
            match state {
                "priced" => Some(0.00004),
                "stated_zero" | "not_billed" => Some(0.0),
                _ => None,
            }
        );
    }
    for (field, invalid) in [
        ("per", json!(0)),
        ("per", Value::Null),
        ("per", json!(-1)),
        ("currency", json!("EUR")),
        ("units", json!(-1)),
        ("exponent", json!(19)),
    ] {
        let mut reply = speech_reply();
        reply["models"]["elevenlabs/eleven_flash_v2_5"]["rate.input.per_character"][field] =
            invalid;
        let snapshot = decode_catalog_get(&serde_json::to_vec(&reply).unwrap()).unwrap();
        let decoded = &snapshot
            .media_rates("elevenlabs/eleven_flash_v2_5")
            .unwrap()["rate.input.per_character"];
        assert_eq!(decoded.state.as_deref(), Some("priced"));
        assert_eq!(decoded.unit_price, None, "{field}");
    }
}

#[test]
fn media_rate_quantity_kinds_keep_unknown_absent_and_unrecognised_distinct() {
    for field in ["increment", "minimum_quantity"] {
        for shape in [
            None,
            Some(json!({"kind": "unknown"})),
            Some(json!({"kind": "stated", "quantity": 10})),
            Some(json!({"kind": "none"})),
            Some(json!({"kind": 7})),
        ] {
            let mut reply = speech_reply();
            let rate =
                &mut reply["models"]["elevenlabs/eleven_flash_v2_5"]["rate.input.per_character"];
            match &shape {
                Some(shape) => {
                    rate[field] = shape.clone();
                }
                None => {
                    rate.as_object_mut().unwrap().remove(field);
                }
            }
            let snapshot = decode_catalog_get(&serde_json::to_vec(&reply).unwrap()).unwrap();
            let rate = &snapshot
                .media_rates("elevenlabs/eleven_flash_v2_5")
                .unwrap()["rate.input.per_character"];
            let decoded = if field == "increment" {
                &rate.increment
            } else {
                &rate.minimum_quantity
            };
            let expected = match shape {
                None => RateQuantityKind::Unspecified,
                Some(shape) if shape["kind"] == "unknown" => RateQuantityKind::Unspecified,
                Some(shape) => RateQuantityKind::Unrecognised(shape["kind"].clone()),
            };
            assert_eq!(*decoded, expected);
        }
    }
}

#[test]
fn media_decoding_preserves_legacy_engine_cost() {
    use cortexkit_role_routing::select_engine::SelectEngineRequest;
    let mut reply = speech_reply();
    let mut audio = fixture()["catalog.get — curated unit-billed transcription rate"]["response"]
        ["models"]["openai/gpt-transcribe"]
        .clone();
    assert!(audio.is_object());
    audio["model.type"] = json!("chat");
    audio["rate.output"] =
        json!({"state": "priced", "currency": "USD", "exponent": 0, "units": 999});
    audio["rate.input_audio.per_second"]["increment"] = json!({"kind": "stated"});
    audio["rate.input_audio.per_second"]["minimum_quantity"] = json!({"kind": "stated"});
    reply["models"]["openai/gpt-transcribe"] = audio;
    reply["models"]["google/gemini-3.5-transcribe-live"] = fixture()
        ["catalog.get — Gemini Transcribe Live token rates"]["response"]["models"]
        ["google/gemini-3.5-transcribe-live"]
        .clone();
    let snapshot = decode_catalog_get(&serde_json::to_vec(&reply).unwrap()).unwrap();
    for kind in ["transcribe", "stream_transcribe", "synthesize"] {
        let request: SelectEngineRequest = serde_json::from_value(json!({"consumer": "c", "kind": kind, "privacy": "remote_allowed", "requirements": {"duration_ms": 60_000, "input_bytes": 1000}})).unwrap();
        assert_eq!(
            snapshot.engine_cost(&request, "openai", "gpt-transcribe"),
            if kind == "synthesize" {
                None
            } else {
                Some(0.0045)
            }
        );
        assert_eq!(
            snapshot.engine_cost(&request, "elevenlabs", "eleven_flash_v2_5"),
            None
        );
        assert_eq!(
            snapshot.engine_cost(&request, "google", "gemini-3.5-transcribe-live"),
            if kind == "synthesize" {
                None
            } else {
                Some(0.00525)
            }
        );
    }
}

#[test]
fn media_decoding_preserves_chat_quality_without_media_grade_type_or_value_gates() {
    let row = json!({"existence": "absent", "model.type": "speech", "model.status": "deprecated", "quality.elo": 1200, "quality.eq": 90, "quality.grade.speech": 0, "quality.decommissioned": true});
    for marker in [None, Some("creator"), Some("operator")] {
        let snapshot = media_snapshot(json!({"p/m": row}), marker);
        if marker == Some("operator") {
            let quality = &snapshot.grades["p/m"];
            assert_eq!((quality.elo, quality.eq), (1200.0, 90.0));
        } else {
            assert!(snapshot.grades.is_empty());
        }
    }
}

#[test]
fn media_decoding_preserves_decommissioning_without_operator_or_grade_gates() {
    let row = json!({"existence": "absent", "model.type": "speech", "model.status": "deprecated", "quality.grade.speech": 0, "quality.decommissioned": true});
    for marker in [None, Some("creator"), Some("operator")] {
        let snapshot = media_snapshot(json!({"p/m": row}), marker);
        assert!(snapshot.is_decommissioned("p/m"));
    }
}

#[test]
fn mode_rates_use_served_plane_keys_without_mixing_base_dimensions() {
    let payload: Value = serde_json::from_str(include_str!(
        "../../fixtures/service-tier-v1/kimi-served-payloads.json"
    ))
    .unwrap();
    let model = "kimi-code-plan-global/k3.1-pro";
    let base = &payload["catalog.get — speed twin k3.1-pro plain"]["response"];
    let page = &payload["catalog.get — speed twin k3.1-pro apikey"]["response"];
    let catalog = PlaneCatalog::default()
        .with_test_catalog(&serde_json::to_vec(base).unwrap())
        .with_test_plane(&serde_json::to_vec(page).unwrap());
    let mode = catalog.mode_rates(model, Some("apikey"), "fast");
    assert_eq!(mode["rate.input"], BillingRate::Priced { rate: 4.0 });
    assert_eq!(mode["rate.output"], BillingRate::Priced { rate: 20.0 });
    for method in [None, Some("oauth")] {
        assert!(catalog.offers_tier(model, method, "fast"));
        assert_eq!(
            catalog.mode_rates(model, method, "fast")["rate.input"],
            BillingRate::Priced { rate: 0.0 }
        );
    }

    let mut stripped = page.clone();
    stripped["models"][model]
        .as_object_mut()
        .unwrap()
        .retain(|key, _| !key.ends_with(".mode.fast"));
    let fallback = catalog
        .clone()
        .with_test_plane(&serde_json::to_vec(&stripped).unwrap());
    assert_eq!(
        fallback.mode_rates(model, Some("apikey"), "fast"),
        catalog.mode_rates(model, None, "fast")
    );

    // Even a single unpriced mode key is an authoritative quote. The
    // missing output and cache rates must not become the base row's zeroes.
    stripped["models"][model]["rate.input.mode.fast"] = json!({"state":"unpriced"});
    let partial = catalog.with_test_plane(&serde_json::to_vec(&stripped).unwrap());
    assert!(partial.offers_tier(model, Some("apikey"), "fast"));
    assert_eq!(
        partial.mode_rates(model, Some("apikey"), "fast"),
        BTreeMap::from([("rate.input".into(), BillingRate::Unpriced)])
    );

    let mut no_base_modes = base.clone();
    no_base_modes["models"][model]
        .as_object_mut()
        .unwrap()
        .retain(|key, _| !key.ends_with(".mode.fast"));
    let plane_only = partial.with_test_catalog(&serde_json::to_vec(&no_base_modes).unwrap());
    assert!(plane_only.offers_tier(model, Some("apikey"), "fast"));
    assert!(!plane_only.offers_tier(model, None, "fast"));
}

#[test]
fn price_rate_lifetimes_survive_catalog_and_plane_ingestion_verbatim() {
    for (model, lifetimes) in [
        ("anthropic/claude", [("5m", 3.75), ("1h", 6.0)]),
        ("openai/gpt-6.1", [("30m", 3.125), ("12h", 5.0)]),
    ] {
        let mut entry = readable_entry(200_000);
        for (lifetime, rate) in lifetimes {
            entry[format!("rate.cache_write.ttl.{lifetime}")] = json!({"state": "priced", "currency": "USD", "exponent": 6, "units": (rate * 1_000_000.0) as i64});
            entry[format!("rate.cache_write.above_context.200000.ttl.{lifetime}")] = json!({"state": "priced", "currency": "USD", "exponent": 6, "units": (rate * 2_000_000.0) as i64});
            entry[format!("rate.cache_write.mode.fast.ttl.{lifetime}")] = json!({"state": "priced", "currency": "USD", "exponent": 6, "units": (rate * 3_000_000.0) as i64});
            entry[format!("rate.cache_write.above_context.200000.mode.fast.ttl.{lifetime}")] = json!({"state": "priced", "currency": "USD", "exponent": 6, "units": (rate * 4_000_000.0) as i64});
        }
        let snapshot = isolation_catalog(1, json!({model: entry.clone()}));
        let plane_page = model_rates(&json!({model: entry})).unwrap();
        let catalog = PlaneCatalog {
            base: snapshot.rates.clone(),
            ..Default::default()
        };
        assert_eq!(catalog.base, plane_page);
        let mode = catalog.mode_rates(model, None, "fast");
        let mut plane = BillingPlane {
            provider_id: model.split_once('/').unwrap().0.to_owned(),
            auth_method: "apikey".into(),
            kind: "upstream".into(),
            selection_reason: "catalog test".into(),
            rates: BTreeMap::new(),
        };
        catalog.attach_mode_rates(&mut plane, model, "fast");
        for (lifetime, rate) in lifetimes {
            let key = format!("rate.cache_write.ttl.{lifetime}");
            assert_eq!(
                catalog.base[model].rates[&key],
                BillingRate::Priced { rate }
            );
            let long = format!("rate.cache_write.above_context.200000.ttl.{lifetime}");
            assert_eq!(
                catalog.base[model].rates[&long],
                BillingRate::Priced { rate: rate * 2.0 }
            );
            assert_eq!(mode[&key], BillingRate::Priced { rate: rate * 3.0 });
            assert_eq!(mode[&long], BillingRate::Priced { rate: rate * 4.0 });
            assert_eq!(
                plane.rate(&format!(
                    "rate.cache_write.above_context.200000.mode.fast.ttl.{lifetime}"
                )),
                Some(rate * 4.0)
            );
        }
    }
}

/// Only `effort` options name variants; toggles and token budgets do not,
/// and a served `null` or empty list publishes none. The served shapes are
/// the ones in the producer fixture, set on its current one-model reply.
#[test]
fn reasoning_options_decode_to_the_published_effort_values() {
    let served = |options: Option<Value>| {
        let mut reply: Value =
            serde_json::from_slice(&get_reply("catalog.get — one model, current")).unwrap();
        for facts in reply["models"].as_object_mut().unwrap().values_mut() {
            let facts = facts.as_object_mut().unwrap();
            match &options {
                Some(options) => {
                    facts.insert("capability.reasoning_options".into(), options.clone());
                }
                None => {
                    facts.remove("capability.reasoning_options");
                }
            }
        }
        decode_catalog_get(&serde_json::to_vec(&reply).unwrap())
            .unwrap()
            .facts[0]
            .reasoning_efforts
            .clone()
    };
    let efforts = |values: &[&str]| Some(values.iter().map(|v| (*v).to_string()).collect());
    assert_eq!(
        served(Some(json!([
            {"type": "toggle"},
            {"type": "effort", "values": ["low", "medium", "high"]},
            {"max": 127999, "min": 1024, "type": "budget_tokens"}
        ]))),
        efforts(&["low", "medium", "high"])
    );
    assert_eq!(
        served(Some(json!([{"min": 1024, "type": "budget_tokens"}]))),
        efforts(&[])
    );
    assert_eq!(served(Some(json!([]))), efforts(&[]));
    assert_eq!(served(Some(Value::Null)), efforts(&[]));
    assert_eq!(
        served(None),
        None,
        "a catalog that does not serve the key leaves the row unread"
    );
}

/// Routing's catalog reads carry no fact filter, so Fusiform serves every
/// fact family, the `model.` facts (identity and status) included. A filter
/// listing only `rate.`, `limit.` or `capability.` prefixes would drop them.
#[test]
fn catalog_reads_request_every_fact_family_including_model_facts() {
    let arguments =
        serde_json::to_value(CatalogGetRequest::all_with_retired()).unwrap()["arguments"].clone();
    let keys = arguments
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(keys, ["include_retired", "paged"], "no fact filter is sent");

    let mut reply: Value =
        serde_json::from_slice(&get_reply("catalog.get — one model, current")).unwrap();
    for facts in reply["models"].as_object_mut().unwrap().values_mut() {
        facts["model.status"] = json!("deprecated");
        facts["model.canonical_id"] = json!("acme/one-1");
    }
    let snapshot = decode_catalog_get(&serde_json::to_vec(&reply).unwrap()).unwrap();
    assert_eq!(
        snapshot.facts[0].upstream_status.as_deref(),
        Some("deprecated")
    );
    assert_eq!(
        snapshot.facts[0].canonical_id.as_deref(),
        Some("acme/one-1")
    );
}

fn muse_reply() -> Value {
    let mut reply: Value =
        serde_json::from_slice(include_bytes!("../../fixtures/muse-curated.json")).unwrap();
    // The fixture omits catalog_version and resolved_at_ms, required for
    // polling. Add those fields without changing its model and curated rows.
    reply["catalog_version"] = json!(1);
    reply["resolved_at_ms"] = json!(-1);
    reply
}

fn stored_muse_facts(rig: &Rig) -> Vec<striatum_core::ModelFact> {
    use striatum_core::{FactSource, RouteStateStore as _};
    let store = rig.store();
    // Hard admission rejects unscored facts before checking credentials.
    // Score only these test fixtures so the credential policy is exercised;
    // do not add a Muse placement to the production catalog.
    for model in ["muse-wonder-full-1.0", "unrestricted"] {
        store
            .upsert_fact(&crate::tests::fact("meta", model), FactSource::Seed)
            .unwrap();
    }
    let snapshot = decode_catalog_get(&serde_json::to_vec(&muse_reply()).unwrap()).unwrap();
    assert_eq!(snapshot.facts[0].auth_methods, Some(vec!["oauth".into()]));
    store
        .apply_fusiform_catalog(&snapshot.facts, snapshot.cursor.clone())
        .unwrap();
    drop(store);
    rig.store()
        .get_facts()
        .unwrap()
        .into_iter()
        .filter(|fact| fact.provider_id == "meta")
        .collect()
}

fn muse_credential(method: &str, mapped: bool) -> cortexkit_claustrum_client::ListedCredential {
    cortexkit_claustrum_client::ListedCredential {
        id: format!("{method}:meta"),
        categories: vec!["llm-provider".into()],
        credential_type: method.into(),
        auth_method: Some(method.into()),
        serves: vec!["meta".into()],
        provider_ids: if mapped {
            vec!["meta".into()]
        } else {
            Vec::new()
        },
        state: "active".into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn new_vault_mapping_wakes_catalog_and_ingests_prices_and_auth_at_unchanged_version() {
    use striatum_core::RouteStateStore as _;
    let rig = Rig::new("mapped-muse-ingest");
    let store = rig.store();
    let mut reply = muse_reply();
    reply["models"]["meta/muse-wonder-1.0"] = json!({
        "existence": "present", "rate.input": {"state":"priced","currency":"USD","exponent":0,"units":4},
        "rate.output": {"state":"priced","currency":"USD","exponent":0,"units":20}
    });
    reply["models"]["meta/muse-spark-1.3-contributor"] = json!({
        "existence": "present", "rate.input": {"state":"priced","currency":"USD","exponent":3,"units":100},
        "rate.output": {"state":"priced","currency":"USD","exponent":3,"units":200},
        "rate.cache_read": {"state":"priced","currency":"USD","exponent":3,"units":2}
    });
    reply["curated"]
        .as_array_mut()
        .unwrap()
        .push(json!({"model":"meta/muse-wonder-1.0","auth_methods":["oauth"]}));
    reply["curated"]
        .as_array_mut()
        .unwrap()
        .push(json!({"model":"meta/muse-spark-1.3-contributor","auth_methods":["oauth"]}));
    let snapshot = decode_catalog_get(&serde_json::to_vec(&reply).unwrap()).unwrap();
    let credentials = Arc::new(Mutex::new(
        crate::broca_credentials::BrocaCredentials::default(),
    ));
    apply_mapped_catalog(&store, &snapshot, Some(&credentials), None).unwrap();
    assert!(store
        .get_fact_by_route_key("meta/muse-wonder-1.0")
        .unwrap()
        .is_none());
    let wake = Arc::clone(&credentials.lock().unwrap().catalog_rebind_wake);
    credentials.lock().unwrap().apply_listing(
        &cortexkit_claustrum_client::ScopedCredentialListing {
            view: "mapped".into(),
            credentials: vec![muse_credential("oauth", true)],
            ..Default::default()
        },
        1,
    );
    tokio::time::timeout(Duration::from_secs(1), wake.notified())
        .await
        .expect("a mapping must wake the catalog loop, not wait ten minutes");
    assert!(credentials
        .lock()
        .unwrap()
        .plane_keys()
        .contains(&("meta".into(), "oauth".into())));
    apply_mapped_catalog(&store, &snapshot, Some(&credentials), None).unwrap();
    let fact = store
        .get_fact_by_route_key("meta/muse-wonder-1.0")
        .unwrap()
        .unwrap();
    assert_eq!(fact.cost_per_m_tok_out, Some(20.0));
    assert_eq!(fact.input_rate, Some(4.0));
    assert_eq!(fact.auth_methods, Some(vec!["oauth".into()]));
    let contributor = store
        .get_fact_by_route_key("meta/muse-spark-1.3-contributor")
        .unwrap()
        .unwrap();
    assert_eq!(contributor.input_rate, Some(0.10));
    assert_eq!(contributor.cost_per_m_tok_out, Some(0.20));
    assert_eq!(contributor.cache_read_rate, Some(0.002));
    assert_eq!(
        fact.score_provenance,
        striatum_core::ScoreProvenance::Unscored
    );
    assert_eq!(
        store.fusiform_catalog_cursor().unwrap(),
        Some(snapshot.cursor.clone())
    );
}

#[test]
fn muse_golden_curated_auth_methods_gate_credential_admission() {
    use striatum_core::{admit_routes, ExclusionPolicy, ModelRequirements, DEFAULT_ROUTING_CONFIG};
    let rig = Rig::new("muse-auth-admission");
    let facts = stored_muse_facts(&rig);
    let restricted = "meta/muse-wonder-full-1.0";
    for (methods, admitted) in [
        (vec!["apikey"], false),
        (vec!["oauth"], true),
        (vec!["apikey", "oauth"], true),
    ] {
        let mut cache = crate::broca_credentials::BrocaCredentials::default();
        cache.apply_listing(
            &cortexkit_claustrum_client::ScopedCredentialListing {
                credentials: methods
                    .iter()
                    .map(|method| muse_credential(method, true))
                    .collect(),
                view: "muse-test".into(),
                ..Default::default()
            },
            1,
        );
        let (routes, fallback) = cache.served_routes(&facts, 1);
        assert!(fallback.is_none());
        assert!(routes.iter().any(|key| key == "meta/unrestricted"));
        let available = facts
            .iter()
            .map(ModelFact::route_id)
            .filter(|id| routes.contains(&id.legacy_route_key()))
            .collect();
        let admission = admit_routes(
            &facts,
            None,
            ExclusionPolicy::default(),
            None,
            &available,
            &ModelRequirements { iq: 0.0, eq: 0.0 },
            &DEFAULT_ROUTING_CONFIG,
        );
        assert_eq!(
            admission
                .admitted
                .iter()
                .any(|row| row.route.id().legacy_route_key() == restricted),
            admitted,
            "credential methods {methods:?}"
        );
        if !admitted {
            assert!(admission
                .rejected
                .iter()
                .any(|row| row.route_id.legacy_route_key() == restricted
                    && row.reason == "not_available"));
        }
        cache.refresh_serving_methods(
            &crate::account_quota::AccountQuotaState::default(),
            &facts,
            1,
            &[],
        );
        if methods.contains(&"oauth") {
            assert!(cache
                .plane_keys()
                .contains(&("meta".into(), "oauth".into())));
        }
        if methods.len() > 1 {
            assert!(
                !cache
                    .plane_keys()
                    .contains(&("meta".into(), "apikey".into())),
                "an ineligible key must not make the restricted model's billing method ambiguous"
            );
        }
    }
}

#[test]
fn muse_requires_fresh_provider_membership_even_with_catalog_fallback() {
    let rig = Rig::new("muse-no-auto-route");
    let facts = stored_muse_facts(&rig);
    let restricted = "meta/muse-wonder-full-1.0";
    let mut cache = crate::broca_credentials::BrocaCredentials::default();
    assert!(!cache
        .served_routes(&facts, 1)
        .0
        .contains(&restricted.into()));
    cache.apply_listing(
        &cortexkit_claustrum_client::ScopedCredentialListing {
            credentials: vec![muse_credential("oauth", false)],
            view: "unmapped".into(),
            ..Default::default()
        },
        1,
    );
    assert!(
        cache
            .served_routes(&facts, 1)
            .0
            .contains(&restricted.into()),
        "one catalog vendor in serves supplies account-set membership"
    );
    assert!(cache
        .served_routes(&facts, 1)
        .0
        .contains(&"meta/unrestricted".into()));
    cache.apply_listing(
        &cortexkit_claustrum_client::ScopedCredentialListing {
            credentials: vec![muse_credential("oauth", true)],
            view: "mapped".into(),
            ..Default::default()
        },
        1,
    );
    assert!(cache
        .served_routes(&facts, 1)
        .0
        .contains(&restricted.into()));
    assert!(
        !cache
            .served_routes(&facts, 1 + 16 * 60 * 1000)
            .0
            .contains(&restricted.into()),
        "a stale listing cannot prove the allowed credential is still mapped"
    );
}

#[test]
fn curated_auth_methods_refresh_all_variants_and_fingerprint() {
    use striatum_core::{FactSource, RouteStateStore as _};
    let rig = Rig::new("muse-auth-refresh");
    let facts = stored_muse_facts(&rig);
    let store = rig.store();
    let mut variant = facts
        .iter()
        .find(|fact| fact.model_id == "muse-wonder-full-1.0")
        .unwrap()
        .clone();
    variant.variant = Some("high".into());
    variant.auth_methods = None;
    store.upsert_fact(&variant, FactSource::Override).unwrap();
    assert_eq!(
        store
            .get_fact_by_route_key("meta/muse-wonder-full-1.0/high")
            .unwrap()
            .unwrap()
            .auth_methods,
        Some(vec!["oauth".into()]),
        "a new score variant must inherit the served model's policy before the next catalog poll"
    );
    let mut reply = muse_reply();
    let apply = |reply: &Value| {
        let snapshot = decode_catalog_get(&serde_json::to_vec(reply).unwrap()).unwrap();
        store
            .apply_fusiform_catalog(&snapshot.facts, snapshot.cursor.clone())
            .unwrap();
    };
    apply(&reply);
    let restricted_fingerprint = store.catalog_fingerprint().unwrap();
    for key in [
        "meta/muse-wonder-full-1.0",
        "meta/muse-wonder-full-1.0/high",
    ] {
        assert_eq!(
            store
                .get_fact_by_route_key(key)
                .unwrap()
                .unwrap()
                .auth_methods,
            Some(vec!["oauth".into()])
        );
    }
    reply["curated"][0]["auth_methods"] = json!([]);
    reply["catalog_version"] = json!(2);
    apply(&reply);
    assert_ne!(restricted_fingerprint, store.catalog_fingerprint().unwrap());
    assert_eq!(
        store
            .get_fact_by_route_key("meta/muse-wonder-full-1.0/high")
            .unwrap()
            .unwrap()
            .auth_methods,
        Some(Vec::new())
    );
    let empty_policy = store.get_facts().unwrap();
    let mut cache = crate::broca_credentials::BrocaCredentials::default();
    cache.apply_listing(
        &cortexkit_claustrum_client::ScopedCredentialListing {
            credentials: vec![muse_credential("oauth", true)],
            view: "empty-policy".into(),
            ..Default::default()
        },
        1,
    );
    assert!(
        !cache
            .served_routes(&empty_policy, 1)
            .0
            .iter()
            .any(|key| key.starts_with("meta/muse-wonder-full-1.0")),
        "an empty allowlist denies every credential, including OAuth"
    );
    reply.as_object_mut().unwrap().remove("curated");
    reply["catalog_version"] = json!(3);
    apply(&reply);
    let fact = store
        .get_fact_by_route_key("meta/muse-wonder-full-1.0/high")
        .unwrap()
        .unwrap();
    assert_eq!(
        fact.auth_methods, None,
        "absence removes a prior catalog restriction"
    );
    assert_eq!(
        fact.scores, variant.scores,
        "catalog policy must not rewrite score overrides"
    );
}

#[test]
fn all_pinned_plane_cases_and_refusals_decode() {
    let fixture = fixture();
    let mut served = 0;
    let mut refused = 0;
    for (name, case) in fixture.as_object().unwrap() {
        if case["request"]["arguments"].get("auth_method").is_none() {
            continue;
        }
        let payload = case.get("response").unwrap_or(&case["error"]);
        let decoded = decode_plane_get(&serde_json::to_vec(payload).unwrap())
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        let wrapped = json!({"result": payload});
        assert_eq!(
            decoded,
            decode_plane_get(&serde_json::to_vec(&wrapped).unwrap()).unwrap()
        );
        match decoded {
            PlaneReply::Served(page) => {
                served += 1;
                assert_eq!(
                    page.plane.auth_method,
                    case["request"]["arguments"]["auth_method"]
                );
                assert_eq!(
                    page.plane.provider_id,
                    case["request"]["arguments"]["provider_id"]
                );
            }
            PlaneReply::Refused { code, .. } => {
                refused += 1;
                assert_eq!(code, case["error"]["code"]);
            }
        }
    }
    assert_eq!((served, refused), (25, 5));
    let pin: Value =
        serde_json::from_str(include_str!("../../fixtures/served-payloads.pin.json")).unwrap();
    assert_eq!(pin["commit"], "9591c735106d7d31f6ba917be96b00810be81af0");
    assert_eq!(
        pin["sha256"],
        format!(
            "{:x}",
            Sha256::digest(include_bytes!("../../fixtures/served-payloads.json"))
        )
    );
}

fn fixture_plane(name: &str, model: &str) -> BillingPlane {
    let PlaneReply::Served(page) = decode_plane_get(&get_reply(name)).unwrap() else {
        panic!("served fixture")
    };
    BillingPlane {
        provider_id: page.plane.provider_id,
        auth_method: page.plane.auth_method,
        kind: page.plane.kind,
        selection_reason: "roster".into(),
        rates: page.rates[model].rates.to_map(),
    }
}

fn cache_write_tokens() -> striatum_core::task_profile::TokenVector {
    striatum_core::task_profile::TokenVector {
        cache_write: 1000.0,
        ..Default::default()
    }
}

#[test]
fn chatgpt_cache_writes_are_priced_at_input_via_billed_as() {
    let mut fact = crate::tests::fact("openai", "gpt-5.6-luna");
    fact.cache_write_rate = Some(99.0);
    fact.billing_plane = Some(fixture_plane(
        "chatgpt luna — named, unfiltered",
        "openai/gpt-5.6-luna",
    ));
    let price = cache_write_tokens().list_cost(&fact).unwrap();
    assert!((price - 0.0002).abs() < 1e-12);
}

#[test]
fn anthropic_oauth_uses_quota_proxy_prices_not_the_api_fact() {
    let mut fact = crate::tests::fact("anthropic", "claude-sonnet-4-5");
    fact.cache_write_rate = Some(99.0);
    fact.billing_plane = Some(fixture_plane(
        "oauth anthropic — quota weights",
        "anthropic/claude-sonnet-4-5",
    ));
    assert_eq!(fact.billing_plane.as_ref().unwrap().kind, "quota_proxy");
    assert_eq!(
        fact.basket_rate(striatum_core::BasketDimension::CacheWrite),
        Some(3.75)
    );
    assert!((cache_write_tokens().list_cost(&fact).unwrap() - 0.00375).abs() < 1e-12);
}

fn fallback_catalog() -> PlaneCatalog {
    PlaneCatalog {
        version: Some(0),
        base: model_rates(&json!({"openai/example": {
            "rate.input": {"state":"priced", "currency":"USD", "units":2000000000_i64, "exponent":9},
            "rate.output": {"state":"priced", "currency":"USD", "units":4000000000_i64, "exponent":9, "inherited_from":{"basis":"family"}}
        }})).unwrap(),
        pages: ["oauth", "apikey"].into_iter().map(|method| (("openai".into(), method.into()), PlaneReply::Refused { code:"no_coverage".into(), message:"undeclared".into() })).collect(),
        ..Default::default()
    }
}

#[test]
fn subscription_no_coverage_refuses_unmarked_rates_and_ranks_as_max() {
    let mut fact = crate::tests::fact("openai", "example");
    fact.billing_plane = Some(fallback_catalog().for_route(
        "openai/example",
        &crate::broca_credentials::ServingMethod {
            auth_method: Some("oauth".into()),
            reason: "single listed method".into(),
        },
        false,
    ));
    let tokens = striatum_core::task_profile::TokenVector {
        fresh_input: 1000.0,
        ..Default::default()
    };
    assert_eq!(
        fact.basket_rate(striatum_core::BasketDimension::FreshInput),
        None
    );
    assert_eq!(
        fact.basket_rate(striatum_core::BasketDimension::OutputExcludingReasoning),
        Some(4.0)
    );
    assert_eq!(tokens.list_cost(&fact), None);
    fact.billing_plane.as_mut().unwrap().rates.clear();
    fact.cost_per_m_tok_out = None;
    fact.cost_tier = None;
    assert_eq!(striatum_core::selection_cost(&fact), 1.0);
}

#[test]
fn apikey_no_coverage_keeps_ordinary_catalog_rates() {
    let plane = fallback_catalog().for_route(
        "openai/example",
        &crate::broca_credentials::ServingMethod {
            auth_method: Some("apikey".into()),
            reason: "single listed method".into(),
        },
        false,
    );
    assert_eq!(plane.rate("rate.input"), Some(2.0));
    assert_eq!(plane.rate("rate.output"), Some(4.0));
    assert_eq!(plane.rate("rate.reasoning"), Some(4.0));
}

fn antigravity_catalog(marked: bool) -> PlaneCatalog {
    let mut entry = json!({"existence":"present"});
    for (key, units) in [
        ("rate.input", 2_000_000_000_i64),
        ("rate.output", 10_000_000_000),
        ("rate.reasoning", 10_000_000_000),
        ("rate.cache_read", 100_000_000),
        ("rate.cache_write", 2_000_000_000),
    ] {
        entry[key] = json!({"state":"priced", "currency":"USD", "units":units, "exponent":9});
        if marked {
            entry[key]["inherited_from"] = json!({
                "basis":"alias", "provider_id":"google", "model_id":"gemini-4-carbon"
            });
        }
    }
    PlaneCatalog::default().with_test_catalog(
        &serde_json::to_vec(&json!({"catalog_version":1,"resolved_at_ms":1000,
            "models":{"google/antigravity-gemini-4-carbon":entry}}))
        .unwrap(),
    )
}

fn antigravity_task_objective(
    catalog: &PlaneCatalog,
    configured: bool,
) -> striatum_core::model_router::ObjectiveBreakdown {
    use striatum_core::model_router::{
        ModelRouteStateSnapshot, RouteRuntimeState, SelectModelRouteInput,
    };
    use striatum_core::subscription::{QuotaAccount, SubscriptionPlan, SubscriptionPool};
    use striatum_core::task_profile::{ProfileLevel, TaskProfile, TokenVector};
    let key = "google/antigravity-gemini-4-carbon";
    let mut fact = crate::tests::fact("google", "antigravity-gemini-4-carbon");
    fact.subscription_multiplier = Some(15.0);
    fact.billing_plane = Some(catalog.for_route(
        key,
        &crate::broca_credentials::ServingMethod {
            auth_method: Some("antigravity".into()),
            reason: "selected account class".into(),
        },
        configured,
    ));
    let runtime = RouteRuntimeState {
        subscription_pool: Some(Arc::new(SubscriptionPool {
            provider: "google".into(),
            now_ms: 1000,
            plans: vec![SubscriptionPlan {
                tier: None,
                plan: None,
                measured: None,
                fee_usd: 200.0,
                accounts: vec![QuotaAccount {
                    weekly_used: 50.0,
                    weekly_remaining_fraction: 0.5,
                    hours_to_reset: 84.0,
                    short_walled: false,
                    short_windows: vec![],
                    banked_resets: 0,
                    banked_expires_at_ms: None,
                    banked_credit_expiries_ms: Vec::new(),
                    banked_kind_expiries_ms: Vec::new(),
                    scoped_windows: Vec::new(),
                    prepaid_credits: false,
                }],
            }],
            ..Default::default()
        })),
        ..Default::default()
    };
    let profile = TaskProfile {
        tokens: TokenVector {
            fresh_input: 1000.0,
            output_excluding_reasoning: 2000.0,
            reasoning: 300.0,
            cached_read: 4000.0,
            cache_write: 500.0,
        },
        level: ProfileLevel::OwnCell,
        task_count: 20,
        own_task_count: 20,
        own_weight: 1.0,
        keeps_tokenizer: true,
    };
    let route = fact.route_id().to_owned_id();
    striatum_core::model_router::select_model_route_with_profiles(
        SelectModelRouteInput {
            target_agent: "athena".into(),
            target_is_head: false,
            requirements: striatum_core::ModelRequirements { iq: 20.0, eq: 0.0 },
            available_models: striatum_core::RouteSet::from_capacities([
                striatum_core::CapacityId::from_legacy_key(key)
                    .unwrap()
                    .to_owned_id(),
            ]),
            facts: vec![fact],
            runtime_snapshot: Some(ModelRouteStateSnapshot {
                by_capacity: [(
                    striatum_core::CapacityId::from_legacy_key(key)
                        .unwrap()
                        .to_owned_id(),
                    runtime,
                )]
                .into(),
                ..Default::default()
            }),
            exclude_route_keys: vec![],
            computed_operator_exclusions: Vec::new(),
            operator_exclude_keys: vec![],
            required_capabilities: None,
            is_subscription_route: Some(Box::new(|_| true)),
            min_best_effort_adequacy: None,
            prefer_prompt_cache: false,
            providers_without_prompt_cache: Default::default(),
            providers_without_cache_write_reports: Default::default(),
        },
        &Default::default(),
        None,
        &[],
        &Default::default(),
        &[(route, profile)].into(),
    )
    .unwrap()
    .score
    .objective
}

#[test]
fn antigravity_missing_or_refused_plane_prices_alias_with_multiplier_and_pressure() {
    for refusal in [None, Some("no_coverage"), Some("unavailable")] {
        let mut catalog = antigravity_catalog(true);
        if let Some(code) = refusal {
            catalog.pages.insert(
                ("google".into(), "antigravity".into()),
                PlaneReply::Refused {
                    code: code.into(),
                    message: "no subscription token plane".into(),
                },
            );
        }
        let objective = antigravity_task_objective(&catalog, false);
        let task = objective.task_pricing.unwrap();
        let list = 0.0264;
        assert_eq!(
            task.unpriced_dimensions,
            Vec::<String>::new(),
            "{refusal:?}"
        );
        assert!((task.list_cost_usd.unwrap() - list).abs() < 1e-12);
        assert_eq!(task.value_multiplier, 15.0);
        assert_eq!(task.pressure, 2.0);
        assert!((task.final_cost_usd.unwrap() - list / 15.0 * 2.0).abs() < 1e-12);
        assert!(!objective.price_unknown);
    }
}

#[test]
fn missing_or_refused_metered_planes_do_not_gain_subscription_fallback() {
    for method in ["apikey", "gateway"] {
        for refusal in [None, Some("unavailable")] {
            let mut catalog = antigravity_catalog(true);
            if let Some(code) = refusal {
                catalog.pages.insert(
                    ("google".into(), method.into()),
                    PlaneReply::Refused {
                        code: code.into(),
                        message: "unavailable".into(),
                    },
                );
            }
            let plane = catalog.for_route(
                "google/antigravity-gemini-4-carbon",
                &crate::broca_credentials::ServingMethod {
                    auth_method: Some(method.into()),
                    reason: "selected account class".into(),
                },
                true,
            );
            assert!(plane.rates.is_empty(), "{method} {refusal:?}");
        }
    }
}

#[test]
fn antigravity_unmarked_rates_need_the_existing_configured_multiplier_override() {
    let catalog = antigravity_catalog(false);
    let objective = antigravity_task_objective(&catalog, false);
    let task = objective.task_pricing.unwrap();
    assert_eq!(task.unpriced_dimensions.len(), 5);
    assert_eq!(task.final_cost_usd, None);
    assert_eq!(objective.cost, 1.0);
    assert!(objective.price_unknown);
    let mut partial = antigravity_catalog(true);
    Arc::make_mut(
        partial
            .base
            .get_mut("google/antigravity-gemini-4-carbon")
            .unwrap(),
    )
    .rates
    .insert("rate.cache_read".into(), BillingRate::Unpriced);
    let partial_objective = antigravity_task_objective(&partial, false);
    assert!(partial_objective.price_unknown);
    assert_eq!(partial_objective.cost, 1.0);
    assert_eq!(
        partial_objective.task_pricing.unwrap().unpriced_dimensions,
        ["cached_read"]
    );
    let configured = antigravity_task_objective(&catalog, true);
    assert!(!configured.price_unknown);
    assert_eq!(configured.task_pricing.unwrap().value_multiplier, 15.0);
}

/// OpenCode's free models on the production path: Fusiform states input and
/// output as `stated_zero` and serves no cache-write rate, and price_facts
/// attaches an apikey plane built from those catalog rates before selection.
/// The free route prices at zero; its priced sibling bills cache writes at
/// its stated input rate even though the plane has no separate write rate.
#[test]
fn free_route_prices_at_zero_through_the_plane_price_facts_attaches() {
    use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
    use striatum_core::BasketDimension::CacheWrite;
    let zero = json!({"state": "stated_zero"});
    let half_dollar =
        json!({"state": "priced", "currency": "USD", "units": 500_000_000_i64, "exponent": 9});
    let mut credentials = crate::broca_credentials::BrocaCredentials::default();
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "opencode-apikey".into(),
            credentials: vec![ListedCredential {
                id: "opencode-key".into(),
                auth_method: Some("apikey".into()),
                categories: vec!["llm-provider".into()],
                provider_ids: vec!["opencode".into()],
                credential_type: "apikey".into(),
                state: "active".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
        1,
    );
    credentials.billing_catalog = PlaneCatalog {
        version: Some(1),
        base: model_rates(&json!({
            "opencode/free": {"rate.input": zero, "rate.output": zero, "rate.cache_read": zero},
            "opencode/paid": {"rate.input": zero, "rate.output": half_dollar, "rate.cache_read": zero},
        }))
        .unwrap(),
        pages: [(
            ("opencode".into(), "apikey".into()),
            PlaneReply::Refused {
                code: "no_coverage".into(),
                message: "undeclared".into(),
            },
        )]
        .into_iter()
        .collect(),
        ..Default::default()
    };
    // The fact's own rate fields mirror the live store row (input, output and
    // cache-read set, cache-write and reasoning absent). Once price_facts
    // attaches a billing plane, basket_rate reads the plane's rates instead.
    let mut facts = vec![
        crate::tests::fact("opencode", "free"),
        crate::tests::fact("opencode", "paid"),
    ];
    for fact in &mut facts {
        fact.input_rate = Some(0.0);
        fact.cache_read_rate = Some(0.0);
        fact.cache_write_rate = None;
        fact.reasoning_rate = None;
    }
    facts[0].cost_per_m_tok_out = Some(0.0);
    facts[1].cost_per_m_tok_out = Some(0.5);
    credentials.price_facts(&mut facts, &striatum_core::RoutePricing::default());

    let free = &facts[0];
    let plane = free.billing_plane.as_ref().unwrap();
    assert_eq!(plane.auth_method, "apikey");
    assert_eq!(plane.kind, "no_coverage fallback");
    assert!(!plane.rates.contains_key("rate.cache_write"));
    assert_eq!(free.basket_rate(CacheWrite), Some(0.0));
    assert_eq!(cache_write_tokens().list_cost(free), Some(0.0));
    assert_eq!(striatum_core::selection_cost(free), 0.0);

    let paid = &facts[1];
    assert_eq!(paid.basket_rate(CacheWrite), Some(0.0));
    assert_eq!(cache_write_tokens().list_cost(paid), Some(0.0));

    // A cache-write rate the plane explicitly marks unpriced is a statement,
    // not an absence: it stays unknown even on a free route.
    let mut refused = free.clone();
    refused
        .billing_plane
        .as_mut()
        .unwrap()
        .rates
        .insert("rate.cache_write".into(), BillingRate::Unpriced);
    assert_eq!(refused.basket_rate(CacheWrite), None);
    assert_eq!(cache_write_tokens().list_cost(&refused), None);
}

#[test]
fn chatgpt_roster_with_an_apikey_also_listed_prices_on_chatgpt() {
    use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
    let listing = ScopedCredentialListing {
        view: "mixed-openai".into(),
        credentials: vec![
            ListedCredential {
                id: "arbitrary-login-id".into(),
                auth_method: Some("chatgpt".into()),
                categories: vec!["llm-provider".into()],
                provider_ids: vec!["openai".into()],
                refresh_adapter: Some("openai".into()),
                credential_type: "oauth".into(),
                state: "active".into(),
                account_id: Some("account-a".into()),
                ..Default::default()
            },
            ListedCredential {
                id: "arbitrary-api-id".into(),
                auth_method: Some("apikey".into()),
                categories: vec!["llm-provider".into()],
                provider_ids: vec!["openai".into()],
                credential_type: "apikey".into(),
                state: "active".into(),
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let mut state = crate::account_quota::AccountQuotaState::default();
    crate::account_quota::apply_roster_listing(&mut state, &listing, 1);
    crate::account_quota::apply_usage_reply(
        &mut state,
        &serde_json::to_vec(&json!({"result":[{
            "provider":"codex", "apiProvider":"openai", "account":"account-a", "source":"vault",
            "fetchedAt":"2026-10-07T00:00:00Z", "usage":{}
        }]}))
        .unwrap(),
        1,
    )
    .unwrap();
    let mut credentials = crate::broca_credentials::BrocaCredentials::default();
    credentials.apply_listing(&listing, 1);
    let mut facts = vec![crate::tests::fact("openai", "gpt-5.6-luna")];
    credentials.refresh_serving_methods(&state, &facts, 1, &[]);
    credentials.billing_catalog.pages.insert(
        ("openai".into(), "chatgpt".into()),
        decode_plane_get(&get_reply("chatgpt luna — named, unfiltered")).unwrap(),
    );
    credentials.price_facts(&mut facts, &striatum_core::RoutePricing::default());
    let plane = facts[0].billing_plane.as_ref().unwrap();
    assert_eq!(plane.auth_method, "chatgpt");
    assert_eq!(plane.selection_reason, "roster");
    assert_eq!(plane.rate("rate.cache_write"), Some(0.2));
}

#[tokio::test]
async fn refusals_decode_without_failing_poll_and_version_change_refreshes_planes() {
    use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
    let rig = Rig::new("plane-poll");
    let store = Arc::new(rig.store());
    let facts = vec![
        crate::tests::fact("google", "example"),
        crate::tests::fact("openai", "example"),
    ];
    let listing = ScopedCredentialListing {
        view: "planes".into(),
        credentials: vec![
            ListedCredential {
                provider_ids: vec!["google".into()],
                refresh_adapter: Some("antigravity".into()),
                auth_method: Some("antigravity".into()),
                credential_type: "oauth".into(),
                state: "active".into(),
                categories: vec!["llm-provider".into()],
                ..Default::default()
            },
            ListedCredential {
                provider_ids: vec!["openai".into()],
                credential_type: "bogus".into(),
                auth_method: Some("bogus".into()),
                state: "active".into(),
                categories: vec!["llm-provider".into()],
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let credentials = Arc::new(Mutex::new(
        crate::broca_credentials::BrocaCredentials::default(),
    ));
    {
        let mut guard = credentials.lock().unwrap();
        guard.apply_listing(&listing, 1);
        guard.refresh_serving_methods(
            &crate::account_quota::AccountQuotaState::default(),
            &facts,
            1,
            &[],
        );
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stream = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (mut server, _) = listener.accept().await.unwrap();
    let peer = tokio::spawn(async move {
        let mut planes = 0;
        let mut gets = 0;
        loop {
            let frame = read_frame(&mut server).await.unwrap().unwrap();
            if frame.header.ty == FrameType::Goodbye {
                break;
            }
            let request: Value = serde_json::from_slice(&frame.body).unwrap();
            let plane = request["arguments"].get("auth_method").is_some();
            let payload = if plane {
                planes += 1;
                assert!(request["arguments"].get("at_ms").is_none());
                let code = if request["arguments"]["auth_method"] == "bogus" {
                    "bad_request"
                } else {
                    "no_coverage"
                };
                json!({"code":code,"message":"refused"})
            } else if request["name"] == CATALOG_STATUS {
                json!({"catalog_version":1})
            } else {
                gets += 1;
                let mut payload = fixture()["catalog.get — one model, current"]["response"].clone();
                payload["catalog_version"] = json!(1);
                payload
            };
            let response = Frame::build(
                if plane {
                    FrameType::Error
                } else {
                    FrameType::Response
                },
                Flags::new(false, Priority::Interactive, false),
                frame.header.channel,
                frame.header.epoch,
                frame.header.corr,
                serde_json::to_vec(&payload).unwrap(),
            )
            .unwrap();
            write_frame(&mut server, &response).await.unwrap();
        }
        (gets, planes)
    });
    let mut client = FusiformCatalogConsumer {
        stream,
        credentials: Some(Arc::clone(&credentials)),
        route_channel: 1,
        route_epoch: 1,
        next_corr: 1,
        background: false,
    };
    let mut snapshot = decode_catalog_get(&get_reply("catalog.get — one model, current")).unwrap();
    client.refresh_planes(Some(&snapshot)).await.unwrap();
    client.refresh_planes(None).await.unwrap(); // no network request
    Arc::make_mut(&mut snapshot).cursor.catalog_version = 1;
    client.refresh_planes(Some(&snapshot)).await.unwrap(); // both refusals retried
    store
        .apply_fusiform_catalog(&snapshot.facts, snapshot.cursor.clone())
        .unwrap();
    let health = Arc::new(Mutex::new(CatalogReachHealth::new(100)));
    assert_eq!(
        poll_cycle(&mut client, &store, &health, None,)
            .await
            .unwrap()
            .get_calls,
        0
    );
    assert_eq!(peer.await.unwrap(), (0, 4));
    assert_eq!(
        store
            .fusiform_catalog_cursor()
            .unwrap()
            .unwrap()
            .catalog_version,
        1
    );
    let mut priced = facts;
    credentials
        .lock()
        .unwrap()
        .price_facts(&mut priced, &striatum_core::RoutePricing::default());
    assert_eq!(
        priced[0].billing_plane.as_ref().unwrap().kind,
        "no_coverage fallback"
    );
    assert_eq!(
        priced[1].billing_plane.as_ref().unwrap().kind,
        "refused: bad_request"
    );
}

#[test]
fn tool_surface_result_envelope_and_bare_payload_decode_identically() {
    // Live wire: the ToolProvider surface answers {"result": <payload>}; the
    // producer fixture pins the bare payload. Both must yield one snapshot.
    let bare = get_reply("catalog.get — one model, current");
    let wrapped = serde_json::to_vec(
        &json!({ "result": fixture()["catalog.get — one model, current"]["response"] }),
    )
    .unwrap();
    let a = decode_catalog_get(&bare).unwrap();
    let b = decode_catalog_get(&wrapped).unwrap();
    assert_eq!(a.facts.len(), b.facts.len());
    assert_eq!(a.facts[0].provider_id, b.facts[0].provider_id);
    assert_eq!(a.facts[0].model_id, b.facts[0].model_id);
    let status_wrapped =
        serde_json::to_vec(&json!({ "result": fixture()["catalog.status"]["response"] })).unwrap();
    assert_eq!(
        decode_catalog_status(&status_wrapped)
            .unwrap()
            .catalog_version,
        decode_catalog_status(&get_reply("catalog.status"))
            .unwrap()
            .catalog_version
    );
}

/// The live request asks Fusiform for retired models too; without that flag a
/// withdrawn model is simply missing from the reply and its fact row never
/// learns it is gone.
#[test]
fn catalog_get_request_asks_for_retired_models() {
    let body: Value = serde_json::to_value(CatalogGetRequest::all_with_retired()).unwrap();
    assert_eq!(body["name"], json!("catalog.get"));
    assert_eq!(body["arguments"]["include_retired"], json!(true));
    assert_eq!(body["arguments"]["paged"], json!(true));
}

#[test]
fn rate_value_decodes_all_three_producer_states() {
    // Producer enum (fusiform-core RateValue): priced | stated_zero | unpriced.
    // The fixture only exercises `priced`; the live catalog carries the others.
    let priced: CatalogRate = serde_json::from_value(json!({
        "currency": "USD", "exponent": 9, "state": "priced", "units": 15000000000_i64,
        "unit_provenance": {"kind": "assumed_by_policy", "policy": "models-dev-usd-v1"}
    }))
    .unwrap();
    assert_eq!(rate_cost(Some(&priced)), OutputPrice::Known(15.0));
    let zero: CatalogRate = serde_json::from_value(json!({ "state": "stated_zero" })).unwrap();
    assert_eq!(rate_cost(Some(&zero)), OutputPrice::Known(0.0));
    let unpriced: CatalogRate =
        serde_json::from_value(json!({ "state": "unpriced", "reason": "source_omitted" })).unwrap();
    assert_eq!(rate_cost(Some(&unpriced)), OutputPrice::NotPublished);
}

#[test]
fn an_absent_rate_is_not_published_and_a_declined_rate_says_so() {
    // The ollama-cloud shape: Fusiform serves the model with limits and
    // capabilities and NO rate.output key at all, because the upstream catalog
    // it reads publishes no price for those models. All 23 ollama-cloud rows in
    // the live routing store are this case (checked 2026-09-06 in Fusiform's
    // own store, which holds no price record for that provider at all).
    assert_eq!(rate_cost(None), OutputPrice::NotPublished);
    let served: CatalogModelFacts = serde_json::from_value(json!({
        "existence": "present",
        "capability.tool_call": true,
        "limit.context": 262_144,
        "limit.output": 65_536
    }))
    .unwrap();
    assert!(served.input_rate.is_none());
    assert!(served.cache_read_rate.is_none());
    assert!(served.cache_write_rate.is_none());
    assert!(served.output_rate.is_none());
    assert!(served.reasoning_rate.is_none());

    // A rate this consumer declines must be distinguishable from one that was
    // never published: the first is a consumer gap to fix, the second is not.
    let foreign: CatalogRate = serde_json::from_value(json!({
        "currency": "EUR", "exponent": 9, "state": "priced", "units": 15000000000_i64
    }))
    .unwrap();
    let OutputPrice::Refused(detail) = rate_cost(Some(&foreign)) else {
        panic!("a non-USD rate must be reported as refused, not as unpublished");
    };
    assert!(detail.contains("EUR"), "{detail}");

    let oversized: CatalogRate = serde_json::from_value(json!({
        "currency": "USD", "exponent": 30, "state": "priced", "units": 1_i64
    }))
    .unwrap();
    assert!(matches!(
        rate_cost(Some(&oversized)),
        OutputPrice::Refused(_)
    ));
}

#[test]
fn unpublished_unpriced_and_refused_rates_remain_absent_and_zero_is_served() {
    let mut response = fixture()["catalog.get — one model, current"]["response"].clone();
    let model = response["models"]["anthropic/claude-sonnet-4-5"]
        .as_object_mut()
        .unwrap();
    model.insert("rate.input".to_string(), json!({ "state": "stated_zero" }));
    model.insert(
        "rate.cache_read".to_string(),
        json!({ "state": "unpriced", "reason": "source_omitted" }),
    );
    model.insert(
        "rate.cache_write".to_string(),
        json!({ "currency": "EUR", "exponent": 9, "state": "priced", "units": 1_i64 }),
    );
    model.remove("rate.reasoning");

    let snapshot = decode_catalog_get(&serde_json::to_vec(&response).unwrap()).unwrap();
    let fact = &snapshot.facts[0];
    assert_eq!(fact.input_rate, Some(0.0));
    assert_eq!(fact.cache_read_rate, None);
    assert_eq!(fact.cache_write_rate, None);
    assert_eq!(fact.reasoning_rate, None);
    assert_eq!(fact.cost_per_mtok_out, Some(15.0));

    let rig = Rig::new("zero-and-absent-rates");
    let store = rig.store();
    store
        .apply_fusiform_catalog_for_providers(
            &snapshot.facts,
            snapshot.cursor.clone(),
            &["anthropic".into()].into(),
        )
        .unwrap();
    use striatum_core::RouteStateStore as _;
    let stored = store
        .get_fact_by_route_key("anthropic/claude-sonnet-4-5")
        .unwrap()
        .expect("fixture fact survives catalog sync");
    assert_eq!(stored.input_rate, Some(0.0));
    assert_eq!(stored.cache_read_rate, None);
    assert_eq!(stored.cache_write_rate, None);
    assert_eq!(stored.reasoning_rate, None);

    response["models"]["anthropic/claude-sonnet-4-5"]["rate.reasoning"] =
        json!({ "currency": "USD", "exponent": 9, "state": "priced", "units": 2_000_000_000_i64 });
    let priced_reasoning = decode_catalog_get(&serde_json::to_vec(&response).unwrap())
        .unwrap()
        .facts
        .last()
        .cloned()
        .unwrap();
    assert_eq!(priced_reasoning.reasoning_rate, Some(2.0));

    response["models"]["anthropic/claude-sonnet-4-5"]["rate.reasoning"] =
        json!({ "currency": "USD", "exponent": 19, "state": "priced", "units": 1_i64 });
    let refused_reasoning = decode_catalog_get(&serde_json::to_vec(&response).unwrap())
        .unwrap()
        .facts
        .last()
        .cloned()
        .unwrap();
    assert_eq!(refused_reasoning.reasoning_rate, None);
}

#[test]
fn producer_real_served_payload_fixture_decodes_and_is_digest_pinned() {
    let digest = format!(
        "{:x}",
        Sha256::digest(include_bytes!("../../fixtures/served-payloads.json"))
    );
    assert_eq!(
        digest,
        "f1db41fcacab26fba926e7ddc98822336dd07cde1cda9c01dae29ef192558723"
    );
    let snapshot = decode_catalog_get(&get_reply("catalog.get — one model, current")).unwrap();
    assert_eq!(snapshot.cursor.catalog_version, 0);
    assert_eq!(snapshot.cursor.resolved_at_ms, -1);
    assert_eq!(snapshot.facts.len(), 1);
    let fact = &snapshot.facts[0];
    assert_eq!(
        (fact.provider_id.as_str(), fact.model_id.as_str()),
        ("anthropic", "claude-sonnet-4-5")
    );
    assert_eq!(fact.supports_vision, Some(true));
    assert_eq!(fact.supports_tool_use, Some(true));
    assert_eq!(fact.context_window, Some(1_000_000.0));
    assert_eq!(fact.max_output_tokens, Some(64_000));
    assert_eq!(fact.cost_per_mtok_out, Some(15.0));
    assert_eq!(fact.input_rate, Some(3.0));
    assert_eq!(fact.cache_read_rate, Some(0.3));
    assert_eq!(fact.cache_write_rate, Some(3.75));
    assert_eq!(fact.reasoning_rate, None);
    assert_eq!(fact.cost_tier, Some(3.0));

    let status = decode_catalog_status(&get_reply("catalog.status")).unwrap();
    assert_eq!(status.catalog_version, 0);
}

#[test]
#[ignore = "measurement requires FUSIFORM_SERVED_PAYLOADS pointing at the producer golden payloads"]
fn measure_golden_chat_exclusions() {
    let path = std::env::var("FUSIFORM_SERVED_PAYLOADS").expect("producer golden payload path");
    let bytes = std::fs::read(path).unwrap();
    let payloads: Value = serde_json::from_slice(&bytes).unwrap();
    let rig = Rig::new("golden-chat-exclusions");
    let mut model = rig.store().get_facts().unwrap().remove(0);
    let mut seen = BTreeSet::new();
    let mut excluded = BTreeSet::new();
    let mut catalogs = 0;
    for (name, payload) in payloads.as_object().unwrap() {
        let response = &payload["response"];
        if response.get("models").is_none() {
            continue;
        }
        let snapshot = decode_catalog_get(&serde_json::to_vec(response).unwrap())
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        catalogs += 1;
        for fact in snapshot.parts().0 {
            let route = format!("{}/{}", fact.provider_id, fact.model_id);
            seen.insert(route.clone());
            model.model_type = fact.model_type.clone();
            model.model_kind = fact.model_kind.clone();
            if let Some(reason) =
                striatum_core::model_facts::llm_classification_rejection(&model, false)
            {
                excluded.insert((route, reason));
            }
        }
    }
    assert!(catalogs > 0);
    println!("producer_sha256={:x}", Sha256::digest(&bytes));
    println!(
        "catalogs={catalogs} distinct_rows={} newly_excluded={}",
        seen.len(),
        excluded.len()
    );
    for (route, reason) in excluded {
        println!("{route}\t{reason}");
    }
}

#[test]
fn fixture_catalog_rates_reach_the_model_fact_used_by_selection_cost() {
    use striatum_core::RouteStateStore as _;

    let rig = Rig::new("rate-card-selection-fact");
    let store = rig.store();
    let snapshot = decode_catalog_get(&get_reply("catalog.get — one model, current")).unwrap();
    store
        .apply_fusiform_catalog_for_providers(
            &snapshot.facts,
            snapshot.cursor.clone(),
            &["anthropic".into()].into(),
        )
        .unwrap();

    let fact = store
        .get_fact_by_route_key("anthropic/claude-sonnet-4-5")
        .unwrap()
        .expect("fixture fact survives catalog sync");
    assert_eq!(fact.input_rate, Some(3.0));
    assert_eq!(fact.cache_read_rate, Some(0.3));
    assert_eq!(fact.cache_write_rate, Some(3.75));
    assert_eq!(fact.reasoning_rate, None);
    assert_eq!(fact.cost_per_m_tok_out, Some(15.0));
}

#[test]
fn bootstrap_creates_unscored_pair_with_payload_vision_without_defaulting_unknown() {
    let rig = Rig::new("bootstrap");
    let store = rig.store();
    let current = decode_catalog_get(&get_reply("catalog.get — one model, current")).unwrap();
    store
        .apply_fusiform_catalog_for_providers(
            &current.facts,
            current.cursor.clone(),
            &["anthropic".into()].into(),
        )
        .unwrap();
    let row = store
        .get_catalog_facts()
        .unwrap()
        .into_iter()
        .find(|row| row.fact.provider_id == "anthropic" && row.fact.model_id == "claude-sonnet-4-5")
        .unwrap();
    assert_eq!(
        row.fact.score_provenance,
        striatum_core::ScoreProvenance::Unscored
    );
    assert_eq!(row.fact.supports_vision, Some(true));
    assert_eq!(row.facts_source.as_deref(), Some("fusiform"));

    let unknown = decode_catalog_get(&get_reply(
        "catalog.get — a model whose reasoning capability is unknown",
    ))
    .unwrap();
    // First-sight rows are minted only under operator-known providers; make the
    // fixture's synthetic provider known with one placeholder fact so the
    // capability arm (not the provider scope) is what this test exercises.
    use striatum_core::route_state_store::RouteStateStore as _;
    let mut placeholder = row.fact.clone();
    placeholder.provider_id = "synthetic".to_string();
    placeholder.model_id = "placeholder".to_string();
    store
        .upsert_fact(&placeholder, striatum_core::FactSource::Seed)
        .unwrap();
    store
        .apply_fusiform_catalog(&unknown.facts, unknown.cursor.clone())
        .unwrap();
    let unknown_row = store
        .get_catalog_facts()
        .unwrap()
        .into_iter()
        .find(|row| row.fact.provider_id == "synthetic" && row.fact.model_id == "unknown-reasoning")
        .unwrap();
    assert_eq!(
        unknown_row.fact.supports_vision, None,
        "unknown capability must not default true"
    );
}

#[derive(Clone)]
struct FakeWire {
    status: CatalogStatusReply,
    snapshot: Arc<CatalogSnapshot>,
    get_calls: usize,
    closed: bool,
}

impl CatalogWire for FakeWire {
    async fn catalog_get(&mut self) -> Result<Arc<CatalogSnapshot>, FusiformCatalogError> {
        self.get_calls += 1;
        Ok(self.snapshot.clone())
    }

    async fn catalog_status(&mut self) -> Result<CatalogStatusReply, FusiformCatalogError> {
        Ok(self.status.clone())
    }

    async fn close(&mut self) -> Result<(), FusiformCatalogError> {
        self.closed = true;
        Ok(())
    }
}

#[tokio::test]
async fn cursor_unchanged_skips_get_and_advance_issues_exactly_one_get() {
    let rig = Rig::new("cursor");
    let store = Arc::new(rig.store());
    let initial = decode_catalog_get(&get_reply("catalog.get — one model, current")).unwrap();
    store
        .apply_fusiform_catalog(&initial.facts, initial.cursor.clone())
        .unwrap();
    let health = Arc::new(Mutex::new(CatalogReachHealth::new(600_000)));

    let mut unchanged = FakeWire {
        status: CatalogStatusReply {
            catalog_version: 0,
            trust: None,
        },
        snapshot: initial.clone(),
        get_calls: 0,
        closed: false,
    };
    let outcome = poll_cycle(&mut unchanged, &store, &health, None)
        .await
        .unwrap();
    assert_eq!(outcome.get_calls, 0);
    assert_eq!(unchanged.get_calls, 0);
    assert!(unchanged.closed);

    let mut advanced_snapshot = initial;
    Arc::make_mut(&mut advanced_snapshot).cursor.catalog_version = 1;
    let mut advanced = FakeWire {
        status: CatalogStatusReply {
            catalog_version: 1,
            trust: None,
        },
        snapshot: advanced_snapshot,
        get_calls: 0,
        closed: false,
    };
    let outcome = poll_cycle(&mut advanced, &store, &health, None)
        .await
        .unwrap();
    assert_eq!(outcome.get_calls, 1);
    assert_eq!(advanced.get_calls, 1);
    assert!(advanced.closed);
    assert_eq!(
        store
            .fusiform_catalog_cursor()
            .unwrap()
            .unwrap()
            .catalog_version,
        1
    );
}

#[tokio::test]
async fn health_reach_flips_on_first_successful_catalog_get() {
    let rig = Rig::new("health");
    let store = Arc::new(rig.store());
    let snapshot = decode_catalog_get(&get_reply("catalog.get — one model, current")).unwrap();
    let health = Arc::new(Mutex::new(CatalogReachHealth::new(600_000)));
    assert_eq!(
        health.lock().unwrap().snapshot(now_ms())["reach"],
        "never-reached"
    );
    let mut wire = FakeWire {
        status: CatalogStatusReply {
            catalog_version: 0,
            trust: None,
        },
        snapshot,
        get_calls: 0,
        closed: false,
    };
    bootstrap_cycle(&mut wire, &store, &health, None)
        .await
        .unwrap();
    assert_eq!(
        health.lock().unwrap().snapshot(now_ms())["reach"],
        "reached"
    );
    assert_eq!(wire.get_calls, 1);
}

#[tokio::test]
async fn catalog_sync_lists_unserved_overrides_and_reports_each_route_once() {
    use striatum_core::{FactSource, RouteStateStore as _};

    let rig = Rig::new("health-unserved-override");
    let store = Arc::new(rig.store());
    store
        .upsert_fact(
            &crate::tests::fact("test", "unserved-override"),
            FactSource::Override,
        )
        .unwrap();
    let initial = decode_catalog_get(&get_reply("catalog.get — one model, current")).unwrap();
    let health = Arc::new(Mutex::new(CatalogReachHealth::new(600_000)));
    let mut bootstrap = FakeWire {
        status: CatalogStatusReply {
            catalog_version: 0,
            trust: None,
        },
        snapshot: initial.clone(),
        get_calls: 0,
        closed: false,
    };
    bootstrap_cycle(&mut bootstrap, &store, &health, None)
        .await
        .unwrap();

    let snapshot = health.lock().unwrap().snapshot(now_ms());
    assert!(snapshot["unservedRoutes"]
        .as_array()
        .unwrap()
        .contains(&json!("test/unserved-override")));
    let reported_before = health.lock().unwrap().reported_unserved_routes.len();
    assert!(reported_before > 0);
    assert!(health
        .lock()
        .unwrap()
        .reported_unserved_routes
        .contains("test/unserved-override"));

    let mut advanced = initial;
    let next_version = advanced.cursor.catalog_version + 1;
    Arc::make_mut(&mut advanced).cursor.catalog_version = next_version;
    let mut poll = FakeWire {
        status: CatalogStatusReply {
            catalog_version: next_version,
            trust: None,
        },
        snapshot: advanced,
        get_calls: 0,
        closed: false,
    };
    poll_cycle(&mut poll, &store, &health, None).await.unwrap();
    assert_eq!(poll.get_calls, 1);
    assert_eq!(
        health.lock().unwrap().reported_unserved_routes.len(),
        reported_before,
        "a continuing stale route is logged only once"
    );
    assert!(health.lock().unwrap().snapshot(now_ms())["unservedRoutes"]
        .as_array()
        .unwrap()
        .contains(&json!("test/unserved-override")));
}

fn isolation_catalog(version: i64, models: Value) -> Arc<CatalogSnapshot> {
    decode_catalog_get(
        &serde_json::to_vec(&json!({
            "catalog_version": version,
            "resolved_at_ms": version * 1_000,
            "models": models,
        }))
        .unwrap(),
    )
    .unwrap()
}

fn readable_entry(context: u64) -> Value {
    json!({
        "existence": "present",
        "limit.context": context,
        "rate.output": {"state": "priced", "currency": "USD", "exponent": 0, "units": 2},
    })
}

fn catalog_page(model: &str, quality_scores: Option<Value>) -> CatalogPage {
    let mut entry = readable_entry(32_000);
    entry["quality.elo"] = json!(1400.0);
    entry["quality.eq"] = json!(120.0);
    serde_json::from_value(json!({
        "source": "fusiform",
        "catalog_version": 42,
        "resolved_at_ms": 42000,
        "models": {format!("test/{model}"): entry},
        "quality_scores": quality_scores,
    }))
    .unwrap()
}

#[test]
fn catalog_release_matches_the_narrow_decision_index() {
    let before_rig = Rig::new("catalog-narrow-decision-index");
    let after_rig = Rig::new("catalog-covering-decision-index");
    let descriptor = striatum_store::dev_descriptor(
        "fusiform-catalog-test",
        before_rig.dir.join("route.db").to_string_lossy(),
    );
    let old = SqliteRouteStateStore::open_at_version_for_test(&descriptor, 105).unwrap();
    let index_sql = |store: &SqliteRouteStateStore| {
        store
            .with_reader_for_test(|conn| {
                conn.query_row(
                    "SELECT sql FROM sqlite_schema WHERE name='model_route_decisions_created_at_idx'",
                    [],
                    |row| row.get::<_, String>(0),
                )
            })
            .unwrap()
    };
    let narrow_index = index_sql(&old);
    drop(old);
    // Both releases need the current schema. Restore only the historical
    // index so the replay compares the two index shapes, not two schemas.
    let before = SqliteRouteStateStore::open(&descriptor).unwrap();
    before
        .with_writer_for_test(|conn| {
            conn.execute_batch("DROP INDEX model_route_decisions_created_at_idx;")?;
            conn.execute_batch(&narrow_index)
        })
        .unwrap();
    let after = after_rig.store();
    assert_ne!(index_sql(&before), index_sql(&after));

    let snapshot = |released| {
        let mut models = serde_json::Map::new();
        for n in 0..64 {
            if released && n == 1 {
                continue;
            }
            let mut row = readable_entry(32_000 + n);
            if released && (2..=3).contains(&n) {
                row["existence"] = json!("absent");
                row["quality.decommissioned"] = json!(true);
            }
            if released && (7..=9).contains(&n) {
                row["rate.output"]["units"] = json!(3);
            }
            models.insert(format!("test/model-{n:03}"), row);
        }
        if released {
            models.insert("test/new-model".into(), readable_entry(32_000));
        }
        let page = json!({
            "source": "fusiform",
            "catalog_version": if released { 43 } else { 42 },
            "resolved_at_ms": 42_000,
            "models": models,
        });
        decode::CatalogPage::read(&serde_json::to_vec(&page).unwrap(), true)
            .unwrap()
            .finish()
    };
    let initial = snapshot(false);
    let release = snapshot(true);
    let decision_time = now_ms() as i64;
    let replay = |store: &SqliteRouteStateStore| {
        let credentials = crate::broca_credentials::SharedBrocaCredentials::default();
        let health = Arc::new(Mutex::new(CatalogReachHealth::new(1_000)));
        store
            .with_writer_for_test(|conn| {
                conn.execute_batch("DELETE FROM model_route_state; DELETE FROM model_facts;")
            })
            .unwrap();
        let _clock = striatum_store::replay::Inputs::new(42_000).install();
        apply_mapped_catalog(store, &initial, Some(&credentials), Some("test")).unwrap();
        store
            .with_writer_for_test(|conn| {
                conn.execute(
                    "INSERT INTO model_route_decisions
                     (id,target_agent,requirements_json,selected_route_key,score_json,rejected_json,anchor_version,created_at)
                     VALUES ('recent','test','{}','test/model-002','{}','[]',1,?1),
                            ('old','test','{}','test/model-003','{}','[]',1,?1-31*86400000),
                            ('refused','test','{}',NULL,'{}','[]',1,?1)",
                    [decision_time],
                )
            })
            .unwrap();
        let _clock = striatum_store::replay::Inputs::new(43_000).install();
        apply_mapped_catalog(store, &release, Some(&credentials), Some("test")).unwrap();
        report_unserved_routes(store, &health).unwrap();
        assert_eq!(
            health.lock().unwrap().unserved_routes,
            ["test/model-001", "test/model-002", "test/model-003"]
        );
        assert!(store
            .get_fact_by_route_key("test/model-001")
            .unwrap()
            .is_none());
        assert!(store
            .get_fact_by_route_key("test/model-002")
            .unwrap()
            .is_some());
        assert!(store
            .get_fact_by_route_key("test/model-003")
            .unwrap()
            .is_none());
        let credentials = credentials.lock().unwrap();
        let retired: Vec<_> = (0..64)
            .map(|n| format!("model-{n:03}"))
            .filter(|model| credentials.catalog_retirements.contains("test", model))
            .collect();
        assert_eq!(retired, ["model-002", "model-003"]);
    };
    replay(&before);
    replay(&after);

    for sql in [
        "SELECT * FROM model_facts ORDER BY route_key",
        "SELECT * FROM model_route_state ORDER BY route_key",
        "SELECT * FROM model_route_decisions ORDER BY id",
        "SELECT * FROM fusiform_catalog_cursor",
        "SELECT * FROM routing_operator_decommissioned ORDER BY route_key",
    ] {
        let rows = |store: &SqliteRouteStateStore| {
            store
                .with_reader_for_test(|conn| {
                    let mut statement = conn.prepare(sql)?;
                    let columns = statement.column_count();
                    let rows = statement.query_map([], |row| {
                        (0..columns)
                            .map(|col| row.get::<_, rusqlite::types::Value>(col))
                            .collect::<rusqlite::Result<Vec<_>>>()
                    })?;
                    rows.collect::<rusqlite::Result<Vec<_>>>()
                })
                .unwrap()
        };
        assert_eq!(rows(&before), rows(&after), "{sql}");
    }
}

#[test]
fn catalog_pages_merge_quality_disclosures_and_apply() {
    let scores = |time| Some(json!({"graded_by": "operator", "graded_at_ms": time}));
    let mut whole = catalog_page("first", scores(100));
    whole.append(catalog_page("second", None)).unwrap();
    whole.append(catalog_page("third", scores(200))).unwrap();
    let snapshot = decode_catalog_get(&serde_json::to_vec(&whole).unwrap()).unwrap();
    assert_eq!(snapshot.quality_scores.as_ref().unwrap().graded_at_ms, 200);
    assert_eq!(snapshot.facts.len(), 3);
    let rig = Rig::new("page-quality");
    let store = rig.store();
    apply_mapped_catalog(&store, &snapshot, None, Some("test")).unwrap();
    assert_eq!(
        store
            .get_catalog_facts()
            .unwrap()
            .iter()
            .filter(|row| row.fact.provider_id == "test")
            .count(),
        3
    );
    let quality = store.operator_quality().unwrap();
    assert_eq!(quality.len(), 3);
    assert!(quality.contains_key("test/third"));

    let mut no_disclosure = catalog_page("first", None);
    no_disclosure
        .append(catalog_page("second", scores(200)))
        .unwrap();
    no_disclosure
        .append(catalog_page("third", scores(100)))
        .unwrap();
    assert_eq!(no_disclosure.quality_scores.unwrap().graded_at_ms, 200);
}

#[test]
fn catalog_pages_reject_identity_and_grader_changes() {
    for field in ["source", "catalog_version", "resolved_at_ms", "graded_by"] {
        let scores = Some(json!({"graded_by": "operator", "graded_at_ms": 100}));
        let mut whole = catalog_page("first", scores.clone());
        let mut page = catalog_page("second", scores);
        match field {
            "source" => page.source = "other".into(),
            "catalog_version" => page.catalog_version += 1,
            "resolved_at_ms" => page.resolved_at_ms += 1,
            "graded_by" => page.quality_scores.as_mut().unwrap().graded_by = "other".into(),
            _ => unreachable!(),
        }
        assert_eq!(
            whole.append(page).unwrap_err().to_string(),
            "Fusiform catalog page identity changed during read",
            "{field}"
        );
    }
}

#[test]
fn each_unreadable_catalog_entry_is_skipped_without_rejecting_the_others() {
    let snapshot = isolation_catalog(
        2,
        json!({
            "test/fine": readable_entry(32_000),
            "test/unknown-existence": {"existence": "deprecated"},
            "test/bad-rate": {
                "existence": "present",
                "rate.input": {"state": "priced", "currency": "USD"},
            },
            "test/bad-type": {"existence": "present", "limit.context": "lots"},
            "no-provider-split": readable_entry(1),
            "/empty-provider": readable_entry(1),
            "empty-model/": readable_entry(1),
        }),
    );
    let served: Vec<(&str, &str, Option<f64>)> = snapshot
        .facts
        .iter()
        .map(|fact| {
            (
                fact.provider_id.as_str(),
                fact.model_id.as_str(),
                fact.context_window,
            )
        })
        .collect();
    assert_eq!(served, vec![("test", "fine", Some(32_000.0))]);
    assert_eq!(snapshot.rates.keys().collect::<Vec<_>>(), vec!["test/fine"]);
    // Only well-formed keys are retained; a key naming no provider/model
    // pair matches no stored row and protects nothing.
    assert_eq!(
        snapshot.retained,
        BTreeSet::from([
            ("test".to_string(), "bad-rate".to_string()),
            ("test".to_string(), "bad-type".to_string()),
            ("test".to_string(), "unknown-existence".to_string()),
        ])
    );
}

#[test]
fn an_unusable_row_beside_the_models_is_left_out_without_rejecting_the_catalog() {
    let mut reply = json!({
        "catalog_version": 3, "resolved_at_ms": 3_000,
        "models": {
            "test/fine": readable_entry(1), "test/marked": readable_entry(1),
            "test/twice": readable_entry(1), "test/unclear-methods": readable_entry(1),
        },
        "curated": [
            {"model": "test/unclear-methods", "auth_methods": "oauth"},
            {"model": "test/fine", "auth_methods": ["oauth"]},
            7,
        ],
        "login_methods": [
            {"auth_methods": ["apikey"]},
            {"model": "test/twice", "auth_methods": ["oauth"]},
            {"model": "test/twice", "auth_methods": ["apikey"]},
            {"model": "test/fine", "auth_methods": ["apikey"]},
        ],
        "overrides": [
            {"key": "test/fine"},
            {"key": "test/marked", "fact": "workload.lookup.excluded", "local": true},
        ],
    });
    reply["models"]["test/marked"]["workload.lookup.excluded"] = json!(true);
    let snapshot = decode_catalog_get(&serde_json::to_vec(&reply).unwrap()).unwrap();
    let methods: Vec<_> = snapshot
        .facts
        .iter()
        .map(|fact| (fact.model_id.as_str(), fact.auth_methods.clone()))
        .collect();
    assert_eq!(
        methods,
        [
            ("fine", Some(vec!["oauth".to_string()])),
            ("marked", None),
            ("twice", Some(vec!["oauth".to_string()])),
        ],
        "the first of two rows for a model counts"
    );
    assert_eq!(
        snapshot.retained,
        BTreeSet::from([("test".to_string(), "unclear-methods".to_string())]),
        "a model that may be limited to a subscription keeps its stored row"
    );
    let marked = snapshot.model("test/marked").unwrap();
    let lookup = &marked.catalog_efforts.as_ref().unwrap().workloads["lookup"];
    assert!(lookup.excluded_by_user, "the readable mark still counts");
}

#[tokio::test]
async fn unreadable_entry_keeps_its_stored_row_while_an_omitted_route_is_withdrawn() {
    use striatum_core::{FactSource, RouteStateStore as _};

    let rig = Rig::new("entry-isolation");
    let store = Arc::new(rig.store());
    for model in ["kept", "gone", "fine"] {
        store
            .upsert_fact(&crate::tests::fact("test", model), FactSource::Seed)
            .unwrap();
    }
    let row = |model: &str| {
        store
            .get_catalog_facts()
            .unwrap()
            .into_iter()
            .find(|row| row.fact.provider_id == "test" && row.fact.model_id == model)
            .map(|row| serde_json::to_value(row).unwrap())
    };
    let health = Arc::new(Mutex::new(CatalogReachHealth::new(600_000)));
    let mut bootstrap = FakeWire {
        status: CatalogStatusReply {
            catalog_version: 1,
            trust: None,
        },
        snapshot: isolation_catalog(
            1,
            json!({
                "test/kept": readable_entry(100_000),
                "test/gone": readable_entry(100_000),
                "test/fine": readable_entry(100_000),
            }),
        ),
        get_calls: 0,
        closed: false,
    };
    bootstrap_cycle(&mut bootstrap, &store, &health, None)
        .await
        .unwrap();
    let kept_before = row("kept").unwrap();
    assert_eq!(kept_before["fusiformPresent"], json!(true));
    assert!(row("gone").is_some());

    // Version 2 serves `kept` with an existence value this consumer cannot
    // read and no longer serves `gone` at all.
    let mut poll = FakeWire {
        status: CatalogStatusReply {
            catalog_version: 2,
            trust: None,
        },
        snapshot: isolation_catalog(
            2,
            json!({
                "test/kept": {"existence": "deprecated"},
                "test/fine": readable_entry(200_000),
            }),
        ),
        get_calls: 0,
        closed: false,
    };
    poll_cycle(&mut poll, &store, &health, None).await.unwrap();
    assert_eq!(poll.get_calls, 1);

    assert_eq!(
        row("kept"),
        Some(kept_before),
        "an unreadable entry's stored row stays exactly as it was"
    );
    assert_eq!(row("fine").unwrap()["contextWindow"], json!(200_000.0));
    let unserved = health.lock().unwrap().snapshot(now_ms())["unservedRoutes"].clone();
    assert_eq!(
        unserved,
        json!(["test/gone"]),
        "the omitted route is still withdrawn and the unreadable one is not"
    );
    assert!(
        row("gone").is_none(),
        "the withdrawn, never-picked route is pruned"
    );
}

#[test]
fn unreadable_entry_keeps_its_previous_base_rates() {
    let previous = isolation_catalog(
        1,
        json!({"test/kept": readable_entry(1), "test/gone": readable_entry(1)}),
    );
    let next = isolation_catalog(
        2,
        json!({"test/kept": {"existence": "deprecated"}, "test/fine": readable_entry(1)}),
    );
    let base = base_rates_after(previous.rates.clone(), &next);
    assert_eq!(
        base.keys().collect::<Vec<_>>(),
        vec!["test/fine", "test/kept"]
    );
    assert_eq!(base["test/kept"], previous.rates["test/kept"]);
}
