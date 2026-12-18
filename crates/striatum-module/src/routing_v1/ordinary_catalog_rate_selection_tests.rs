use super::{advertised_media, key, media_credentials, reserved, select, Harness};
use crate::fusiform_catalog::{decode_catalog_get, media_batch2_tests::Capture, PlaneCatalog};
use serde_json::json;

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
