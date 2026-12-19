use super::{advertised_media, key, media_credentials, reserved, select, Harness};
use crate::fusiform_catalog::{decode_catalog_get, media_batch2_tests::Capture, PlaneCatalog};
use serde_json::{json, Value};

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
