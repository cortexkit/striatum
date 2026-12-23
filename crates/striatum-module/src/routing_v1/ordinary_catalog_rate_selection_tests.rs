use super::{advertised_media, key, media_credentials, reserved, select, Harness};
use crate::fusiform_catalog::{decode_catalog_get, media_batch2_tests::Capture, PlaneCatalog};
use serde_json::{json, Value};
use std::collections::BTreeMap;

const BEFORE: &[u8] =
    include_bytes!("../../fixtures/fusiform-74103148/served-payloads.parent.json");
const AFTER: &[u8] = include_bytes!("../../fixtures/fusiform-74103148/served-payloads.json");
const FLARE: &str = "gpt-image-2.6-flare";
const REALTIME: &str = "gpt-realtime-2.1";
const IMAGE: &str = "colliculus.agent.image";
const VOICE: &str = "colliculus.voice_front_token";
const CACHED_IMAGE: &str = "rate.cached_input_image";

#[tokio::test]
async fn cached_image_rate_golden_preserves_openai_media_picks_and_prices() {
    advertised_media(async {
        let _clock = crate::InjectedClock::set(super::samples::NOW as u64);
        let harness = Harness::new("ordinary-catalog-rates");
        crate::routing_v1::consumers::replace_catalog(&json!([
            {"module_id":"colliculus","nonce_verified":true,"role_declarations":{
                "routing/v1":{"consumers":[
                    {"name":IMAGE,"kind":"image"},
                    {"name":VOICE,"kind":"realtime","selectors":["callosum"],
                        "ladder":[format!("openai/{REALTIME}")]}
                ]},
                "media-provider/v1":{"engines":[
                    {"kind":"image","provider":"openai","model":FLARE,"local":false,
                        "formats":["image/png"],"max_input_bytes":10000,"latency_class":"interactive"},
                    {"kind":"realtime","provider":"openai","model":REALTIME,"local":false,
                        "formats":["audio/L16;rate=16000;channels=1"],"latency_class":"realtime"}
                ]}
            }}
        ]));
        let mut credential = key("fixture-openai-media");
        credential.provider_ids = vec!["openai".into()];
        harness.set_credentials(media_credentials(vec![credential]));

        let image = harness.bind(reserved("colliculus"), None).await;
        let voice = harness.bind(reserved("callosum"), None).await;
        let before = Capture::read(BEFORE);
        let after = Capture::read(AFTER);
        for (case, model, route, request, input_price) in [
            (
                "catalog.get — GPT Image Flare",
                FLARE,
                &image,
                json!({"consumer":IMAGE,"kind":"image","privacy":"remote_allowed",
                    "requirements":{"input_bytes":4096}}),
                5.0,
            ),
            (
                "catalog.get — GPT-Realtime-2.1 audio rates",
                REALTIME,
                &voice,
                json!({"consumer":VOICE,"kind":"realtime","privacy":"remote_allowed",
                    "requirements":{}}),
                4.0,
            ),
        ] {
            let model_route = format!("openai/{model}");
            let before_reply = before.reply(case);
            let after_reply = after.reply(case);
            assert_eq!(
                PlaneCatalog::default().with_test_catalog(before_reply),
                PlaneCatalog::default().with_test_catalog(after_reply),
                "LLM basket rates changed for {model_route}"
            );

            let mut answers = Vec::new();
            for (reply, has_cached_image_rate) in [(before_reply, false), (after_reply, true)] {
                let snapshot = decode_catalog_get(reply).unwrap();
                assert_eq!(snapshot.input_price(&model_route), Some(input_price));
                let rates = snapshot.media_rates(&model_route).unwrap();
                assert_eq!(rates.contains_key(CACHED_IMAGE), has_cached_image_rate);
                if has_cached_image_rate {
                    assert_eq!(rates[CACHED_IMAGE].state.as_deref(), Some("priced"));
                    assert_eq!(rates[CACHED_IMAGE].unit_price, None);
                }
                harness.credentials().lock().unwrap().catalog_snapshot = Some(snapshot);
                let mut answer = select(route, &request).await;
                assert_eq!(answer["engine"]["provider"], "openai");
                assert_eq!(answer["engine"]["model"], model);
                // Image and realtime selection do not meter per-token media charges.
                assert!(answer.get("price").is_none(), "{answer}");
                assert!(answer
                    .as_object_mut()
                    .unwrap()
                    .remove("decision_id")
                    .unwrap()
                    .is_string());
                answers.push(answer);
            }
            assert_eq!(answers[0], answers[1], "selection changed for {model_route}");
        }
    })
    .await;
}

const STANDBY_GOLDEN: &[u8] = include_bytes!("../../fixtures/served-payloads-813d6a59.json");
const GPT_LIVE: &str = "gpt-live-1.2";
const STANDBY: &str = "rate.standby.per_second";

/// The paused-inference price on GPT-Live-1.2 is read as media rate metadata
/// and leaves the call engine pick and its unpriced answer as they were.
#[tokio::test]
async fn gpt_live_standby_rate_stays_out_of_routing_prices() {
    advertised_media(async {
        let _clock = crate::InjectedClock::set(super::samples::NOW as u64);
        let harness = Harness::new("gpt-live-standby-rate");
        crate::routing_v1::consumers::replace_catalog(&json!([
            {"module_id":"colliculus","nonce_verified":true,"role_declarations":{
                "routing/v1":{"consumers":[
                    {"name":VOICE,"kind":"realtime","selectors":["callosum"],
                        "ladder":[format!("openai/{GPT_LIVE}")]}
                ]},
                "media-provider/v1":{"engines":[
                    {"kind":"realtime","provider":"openai","model":GPT_LIVE,"local":false,
                        "formats":["audio/L16;rate=16000;channels=1"],"latency_class":"realtime"}
                ]}
            }}
        ]));
        let mut credential = key("fixture-openai-media");
        credential.provider_ids = vec!["openai".into()];
        harness.set_credentials(media_credentials(vec![credential]));
        let voice = harness.bind(reserved("callosum"), None).await;

        // The golden case asks for rate facts only, which routing would retain
        // unapplied, so the row gets the presence and type a full read carries.
        let mut with: serde_json::Value = serde_json::from_slice(
            Capture::read(STANDBY_GOLDEN).reply("catalog.get — GPT-Live-1.2 sourced standby rate"),
        )
        .unwrap();
        let route = format!("openai/{GPT_LIVE}");
        let row = with["models"][&route].as_object_mut().unwrap();
        row.insert("existence".into(), json!("present"));
        row.insert("model.type".into(), json!("realtime"));
        let with_standby = serde_json::to_vec(&with).unwrap();
        let mut without = with.clone();
        assert!(without["models"][&route]
            .as_object_mut()
            .unwrap()
            .remove(STANDBY)
            .is_some());
        let without_standby = serde_json::to_vec(&without).unwrap();

        let request = json!({"consumer":VOICE,"kind":"realtime","privacy":"remote_allowed",
            "requirements":{}});
        let mut answers = Vec::new();
        for (reply, has_standby) in [(&without_standby, false), (&with_standby, true)] {
            let snapshot = decode_catalog_get(reply).unwrap();
            let rates = snapshot.media_rates(&route).unwrap();
            assert_eq!(rates.contains_key(STANDBY), has_standby);
            if has_standby {
                assert_eq!(rates[STANDBY].state.as_deref(), Some("priced"));
                assert!(rates[STANDBY].unit_price.is_some_and(|price| price > 0.0));
                assert_eq!(rates[STANDBY].per, Some(60));
            }
            harness.credentials().lock().unwrap().catalog_snapshot = Some(snapshot);
            let mut answer = select(&voice, &request).await;
            assert_eq!(answer["engine"]["provider"], "openai");
            assert_eq!(answer["engine"]["model"], GPT_LIVE);
            // Realtime selection meters no media charge, so a new rate can't price it.
            assert!(answer.get("price").is_none(), "{answer}");
            assert!(answer
                .as_object_mut()
                .unwrap()
                .remove("decision_id")
                .unwrap()
                .is_string());
            answers.push(answer);
        }
        assert_eq!(answers[0], answers[1], "selection changed for {route}");
    })
    .await;
}

const GPT_LIVE_DECLARATIONS: [(&str, &[u8], &[u8]); 2] = [
    (
        GPT_LIVE,
        include_bytes!(
            "../../fixtures/colliculus-gpt-live-4fc120ee/routing-v1-call-model-gpt-live.json"
        ),
        include_bytes!(
            "../../fixtures/colliculus-gpt-live-4fc120ee/media-provider-v1-call-model-gpt-live.json"
        ),
    ),
    (
        REALTIME,
        include_bytes!(
            "../../fixtures/colliculus-gpt-live-4fc120ee/routing-v1-call-model-default.json"
        ),
        include_bytes!(
            "../../fixtures/colliculus-gpt-live-4fc120ee/media-provider-v1-call-model-default.json"
        ),
    ),
];

/// Voice and Media's GPT-Live declarations, under each call model, place the
/// call token on that model's engine through the OpenAI API key.
#[tokio::test]
async fn gpt_live_call_model_ladders_pick_their_engine_on_the_api_key() {
    advertised_media(async {
        let _clock = crate::InjectedClock::set(super::samples::NOW as u64);
        // Both call models' catalog rows, as full reads carry them: GPT-Live
        // from the standby golden (a rate-only case, so presence and type are
        // added) and GPT-Realtime-2.1 from its audio rates case.
        let mut live: Value = serde_json::from_slice(
            Capture::read(STANDBY_GOLDEN)
                .reply("catalog.get \u{2014} GPT-Live-1.2 sourced standby rate"),
        )
        .unwrap();
        let realtime: Value = serde_json::from_slice(
            Capture::read(AFTER).reply("catalog.get \u{2014} GPT-Realtime-2.1 audio rates"),
        )
        .unwrap();
        let live_route = format!("openai/{GPT_LIVE}");
        let row = live["models"][&live_route].as_object_mut().unwrap();
        row.insert("existence".into(), json!("present"));
        row.insert("model.type".into(), json!("realtime"));
        let realtime_route = format!("openai/{REALTIME}");
        live["models"][&realtime_route] = realtime["models"][&realtime_route].clone();
        let catalog = serde_json::to_vec(&live).unwrap();

        for (expected, routing, media) in GPT_LIVE_DECLARATIONS {
            let harness = Harness::new("gpt-live-call-model");
            let mut media: Value = serde_json::from_slice(media).unwrap();
            // The recorded media slot holds only the new GPT-Live engine; the
            // live slot also declares today's call engine under the same key.
            media["engines"].as_array_mut().unwrap().push(json!({
                "kind":"realtime","provider":"openai-platform","model":REALTIME,"local":false,
                "formats":["audio/L16;rate=24000;channels=1"],"latency_class":"realtime"}));
            crate::routing_v1::consumers::replace_catalog(&json!([
                {"module_id":"colliculus","nonce_verified":true,"role_declarations":{
                    "routing/v1": serde_json::from_slice::<Value>(routing).unwrap(),
                    "media-provider/v1": media,
                }}
            ]));
            let mut credential = key("fixture-openai-platform");
            credential.provider_ids = vec!["openai-platform".into()];
            credential.serves = vec!["openai".into()];
            credential.fusiform_provider_id = Some("openai".into());
            harness.set_credentials(media_credentials(vec![credential]));
            harness.credentials().lock().unwrap().catalog_snapshot =
                Some(decode_catalog_get(&catalog).unwrap());

            let voice = harness.bind(reserved("callosum"), None).await;
            let answer = select(
                &voice,
                &json!({"consumer":VOICE,"kind":"realtime","privacy":"remote_allowed",
                    "requirements":{}}),
            )
            .await;
            assert_eq!(answer["engine"]["provider"], "openai-platform", "{answer}");
            assert_eq!(answer["engine"]["model"], expected, "{answer}");
            assert!(answer.get("price").is_none(), "{answer}");
        }
    })
    .await;
}

const GEMINI_LIVE_GOLDEN: &[u8] = include_bytes!("../../fixtures/served-payloads-a09bc6cf.json");
const DUPLEX: &str = "gemini-live-duplex-1";

/// Voice and Media's real declarations with Gemini Live Duplex as the call
/// model and with its default. A call that names Duplex alone runs on it or
/// not at all, although the other call engines could serve it.
#[tokio::test]
async fn duplex_call_model_is_the_only_engine_for_its_calls() {
    advertised_media(async {
        let _clock = crate::InjectedClock::set(super::samples::NOW as u64);
        let golden = Capture::read(GEMINI_LIVE_GOLDEN);
        let mut catalog: Value =
            serde_json::from_slice(golden.reply("catalog.get \u{2014} curated Gemini Live Duplex 1"))
                .unwrap();
        let live: Value =
            serde_json::from_slice(golden.reply("catalog.get \u{2014} curated Gemini Live 1")).unwrap();
        catalog["models"]["google/gemini-live-1"] = live["models"]["google/gemini-live-1"].clone();
        // The golden's GPT-Live case asks for rate facts only, so the row gets
        // the presence and type a full read carries.
        let standby: Value = serde_json::from_slice(
            Capture::read(STANDBY_GOLDEN)
                .reply("catalog.get \u{2014} GPT-Live-1.2 sourced standby rate"),
        )
        .unwrap();
        let gpt_live = format!("openai/{GPT_LIVE}");
        let mut row = standby["models"][&gpt_live].clone();
        row["existence"] = json!("present");
        row["model.type"] = json!("realtime");
        catalog["models"][&gpt_live] = row;
        let catalog = serde_json::to_vec(&catalog).unwrap();

        let mut openai = key("fixture-openai-platform");
        openai.provider_ids = vec!["openai-platform".into()];
        openai.serves = vec!["openai".into()];
        openai.fusiform_provider_id = Some("openai".into());
        let mut google = key("fixture-google");
        google.provider_ids = vec!["google".into()];
        for (routing, media, keys, expected) in [
            (
                &include_bytes!("../../fixtures/colliculus-duplex-8b121c0a/routing-v1-call-model-gemini-live-duplex-1.json")[..],
                &include_bytes!("../../fixtures/colliculus-duplex-8b121c0a/media-provider-v1-call-model-gemini-live-duplex-1.json")[..],
                vec![openai.clone(), google.clone()],
                Some(("google", DUPLEX)),
            ),
            (
                include_bytes!("../../fixtures/colliculus-duplex-8b121c0a/routing-v1-call-model-gemini-live-duplex-1.json"),
                include_bytes!("../../fixtures/colliculus-duplex-8b121c0a/media-provider-v1-call-model-gemini-live-duplex-1.json"),
                vec![openai.clone()],
                None,
            ),
            (
                include_bytes!("../../fixtures/colliculus-duplex-8b121c0a/routing-v1-call-model-default.json"),
                include_bytes!("../../fixtures/colliculus-duplex-8b121c0a/media-provider-v1-call-model-default.json"),
                vec![openai, google],
                Some(("openai-platform", GPT_LIVE)),
            ),
        ] {
            let harness = Harness::new("duplex-call-model");
            crate::take_operator_warnings();
            crate::routing_v1::consumers::replace_catalog(&json!([
                {"module_id":"colliculus","nonce_verified":true,"role_declarations":{
                    "routing/v1": serde_json::from_slice::<Value>(routing).unwrap(),
                    "media-provider/v1": serde_json::from_slice::<Value>(media).unwrap(),
                }}
            ]));
            let warnings = crate::take_operator_warnings();
            assert!(warnings.is_empty(), "{warnings:?}");
            harness.set_credentials(media_credentials(keys));
            harness.credentials().lock().unwrap().catalog_snapshot =
                Some(decode_catalog_get(&catalog).unwrap());

            let voice = harness.bind(reserved("callosum"), None).await;
            let request = json!({"consumer":VOICE,"kind":"realtime","privacy":"remote_allowed",
                "requirements":{}});
            let Some((provider, model)) = expected else {
                let (frame, refusal) = voice.call("route.select", &request).await;
                assert_eq!(frame, subc_protocol::FrameType::Error, "{refusal}");
                assert_eq!(refusal["code"], "no_route", "{refusal}");
                continue;
            };
            let answer = select(&voice, &request).await;
            assert_eq!(answer["engine"]["provider"], provider, "{answer}");
            assert_eq!(answer["engine"]["model"], model, "{answer}");
            // Calls are billed per second, which selection doesn't estimate.
            assert!(answer.get("price").is_none(), "{answer}");
        }
    })
    .await;
}

const TIME_WINDOW_GOLDEN: &[u8] = include_bytes!("../../fixtures/served-payloads-62368b98.json");
const DEEPSEEK: &str = "deepseek/deepseek-flash";

fn api_key() -> crate::broca_credentials::ServingMethod {
    crate::broca_credentials::ServingMethod {
        auth_method: Some("apikey".into()),
        reason: "peak-hour fixture".into(),
    }
}

/// The settlement rates routing quotes for `plane`'s DeepSeek route.
fn deepseek_price(
    plane: &striatum_core::BillingPlane,
    tier: Option<&str>,
    input_tokens: u64,
) -> striatum_core::price_rates::PriceRates {
    let mut fact = crate::tests::fact("deepseek", "deepseek-flash");
    fact.billing_plane = Some(plane.clone());
    striatum_core::price_rates::resolve_price_rates(
        &fact,
        Default::default(),
        striatum_core::price_rates::PriceRateRequest {
            service_tier: tier,
            input_tokens: Some(input_tokens),
            ..Default::default()
        },
    )
    .unwrap()
}

fn assert_no_peak_keys(plane: &striatum_core::BillingPlane, context: &str) {
    assert!(
        plane.rates.keys().all(|key| !key.ends_with(".window.peak")),
        "{context}: {:?}",
        plane.rates.keys().collect::<Vec<_>>()
    );
}

/// Peak-hour prices on the DeepSeek and Ollama Cloud DeepSeek rows leave the
/// stored catalog facts and every quoted rate at the base (off-peak) price.
#[tokio::test]
async fn peak_hour_rates_stay_out_of_stored_facts_and_quoted_prices() {
    let _clock = crate::InjectedClock::set(super::samples::NOW as u64);
    let harness = Harness::new("peak-hour-rates");
    let capture = Capture::read(TIME_WINDOW_GOLDEN);
    let methods = ["fast", "flex", "priority", "peak", "window.peak"];
    for (case, provider, rows) in [
        (
            "catalog.get \u{2014} time windows: DeepSeek peak rates and both schedules",
            "deepseek",
            &[(DEEPSEEK, Some(0.6))][..],
        ),
        (
            "catalog.get \u{2014} time windows: Ollama Cloud scoped to its DeepSeek rows",
            "ollama-cloud",
            &[("ollama-cloud/deepseek-v4.1-flash", None)],
        ),
    ] {
        // The cases ask for rate facts only, which routing would retain
        // unapplied, so each row gets the presence a full read carries.
        let mut reply: Value = serde_json::from_slice(capture.reply(case)).unwrap();
        for row in reply["models"].as_object_mut().unwrap().values_mut() {
            row["existence"] = json!("present");
        }
        let bytes = serde_json::to_vec(&reply).unwrap();
        let snapshot = decode_catalog_get(&bytes).unwrap();
        crate::fusiform_catalog::apply_mapped_catalog(
            harness.store(),
            &snapshot,
            None,
            Some(provider),
        )
        .unwrap();
        let stored = harness.store().get_catalog_facts().unwrap();

        // Without a served API-key plane the ordinary catalog's rates are the
        // API card, as they are when Fusiform has no plane for the provider.
        let catalog = PlaneCatalog::default()
            .with_test_catalog(&bytes)
            .with_test_refusal(
                provider,
                "apikey",
                br#"{"code":"no_coverage","message":"no plane in this fixture"}"#,
            );
        for (route, reasoning) in rows {
            let (provider_id, model_id) = route.split_once('/').unwrap();
            let fact = &stored
                .iter()
                .find(|row| row.fact.provider_id == provider_id && row.fact.model_id == model_id)
                .unwrap_or_else(|| panic!("{case}: {route} was not stored"))
                .fact;
            assert_eq!(fact.input_rate, Some(0.15), "{route}");
            assert_eq!(fact.cache_read_rate, Some(0.003), "{route}");
            assert_eq!(fact.cost_per_m_tok_out, Some(0.6), "{route}");
            assert_eq!(fact.reasoning_rate, *reasoning, "{route}");

            for method in methods {
                assert!(catalog.mode_rates(route, Some("apikey"), method).is_empty());
            }
            let plane = catalog.for_route(route, &api_key(), false);
            assert_no_peak_keys(&plane, route);
            assert_eq!(plane.rate("rate.input"), Some(0.15), "{route}");
            assert_eq!(plane.rate("rate.cache_read"), Some(0.003), "{route}");
            assert_eq!(plane.rate("rate.output"), Some(0.6), "{route}");
            assert_eq!(plane.rate("rate.reasoning"), Some(0.6), "{route}");
        }
    }

    // DeepSeek's API-key plane carries the same peak prices beside its base.
    let plane_reply = capture.reply("apikey deepseek \u{2014} cache-write fill");
    let served: Value = serde_json::from_slice(plane_reply).unwrap();
    let peaks: Vec<&String> = served["models"][DEEPSEEK]
        .as_object()
        .unwrap()
        .keys()
        .filter(|key| key.ends_with(".window.peak"))
        .collect();
    assert_eq!(peaks.len(), 4);
    let catalog = PlaneCatalog::default().with_test_plane(plane_reply);
    let plane = catalog.for_route(DEEPSEEK, &api_key(), false);
    assert_no_peak_keys(&plane, "DeepSeek API-key plane");
    for method in methods {
        assert!(catalog
            .mode_rates(DEEPSEEK, Some("apikey"), method)
            .is_empty());
    }
    for input_tokens in [1_000, 1_000_000] {
        let price = deepseek_price(&plane, None, input_tokens);
        assert_eq!(
            (
                price.input,
                price.output,
                price.cache_read,
                price.cache_write
            ),
            (0.15, 0.6, Some(0.003), Some(0.15))
        );
        assert_eq!(
            price.reasoning,
            striatum_core::price_rates::ReasoningRate::Separate(0.6)
        );
    }
}

/// No served row combines a peak price with a band or a mode yet. These keys
/// follow the published selector order (above_context, then mode, then
/// window), so a band, mode or combined quote still picks its off-peak price.
#[test]
fn peak_hour_rates_never_stand_in_for_band_or_mode_rates() {
    let priced = |units: u64| json!({"state":"priced","currency":"USD","units":units,"exponent":9});
    let mut reply: Value = serde_json::from_slice(
        Capture::read(TIME_WINDOW_GOLDEN).reply("apikey deepseek \u{2014} cache-write fill"),
    )
    .unwrap();
    let row = reply["models"][DEEPSEEK].as_object_mut().unwrap();
    for (role, band, mode, combined) in [
        ("input", 450_000_000_u64, 50_000_000, 600_000_000),
        ("output", 1_800_000_000, 200_000_000, 2_400_000_000),
    ] {
        for (selector, units) in [
            ("above_context.128000", band),
            ("mode.flex", mode),
            ("above_context.128000.mode.flex", combined),
        ] {
            row.insert(format!("rate.{role}.{selector}"), priced(units));
            row.insert(
                format!("rate.{role}.{selector}.window.peak"),
                priced(units * 2),
            );
        }
    }
    let catalog = PlaneCatalog::default().with_test_plane(&serde_json::to_vec(&reply).unwrap());
    let plane = catalog.for_route(DEEPSEEK, &api_key(), false);
    assert_eq!(
        plane
            .rates
            .keys()
            .filter(|key| key.ends_with(".window.peak"))
            .count(),
        6,
        "only band and mode peak keys reach the plane, as inert entries"
    );
    let flex: BTreeMap<String, f64> = catalog
        .mode_rates(DEEPSEEK, Some("apikey"), "flex")
        .into_iter()
        .map(|(key, rate)| {
            let striatum_core::BillingRate::Priced { rate } = rate else {
                panic!("{key}: {rate:?}");
            };
            (key, rate)
        })
        .collect();
    assert_eq!(
        flex,
        BTreeMap::from([
            ("rate.input".into(), 0.05),
            ("rate.input.above_context.128000".into(), 0.6),
            ("rate.output".into(), 0.2),
            ("rate.output.above_context.128000".into(), 2.4),
        ])
    );
    for (tier, input_tokens, input, output) in [
        (None, 1_000, 0.15, 0.6),
        (None, 200_000, 0.45, 1.8),
        (Some("flex"), 1_000, 0.05, 0.2),
        (Some("flex"), 200_000, 0.6, 2.4),
    ] {
        let price = deepseek_price(&plane, tier, input_tokens);
        assert_eq!(
            (price.input, price.output),
            (input, output),
            "{tier:?} at {input_tokens} input tokens"
        );
    }
}
