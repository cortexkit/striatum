use super::{request, reserved, result, rig, route_key};
use crate::fusiform_catalog::{
    apply_mapped_catalog,
    media_batch2_tests::{Capture, AFTER, BEFORE, DECISION},
};
use serde_json::json;

#[tokio::test]
async fn media_batch2_classifier_does_not_use_endpoint_presence() {
    let before = Capture::read(BEFORE);
    let after = Capture::read(AFTER);
    assert_eq!(before.decision_row(false), after.decision_row(false));
    let mut observations = Vec::new();
    for (capture, endpoint) in [(before, false), (after, true)] {
        let _clock = crate::InjectedClock::set(1_800_000_000_000);
        let harness =
            rig(
                |catalog| {
                    catalog["quality_scores"] = json!({"graded_by":"operator", "graded_at_ms":1});
                    catalog["models"][DECISION] = capture.decision_row(endpoint);
                },
                |describe| {
                    describe["result"]["models"].as_array_mut().unwrap().push(json!({
                    "model":DECISION, "max_questions":64, "max_items":16,
                    "context_tokens":200_000, "images":{"max":4},"egress_host":"api.openai.com",
                    "price":{"input_per_mtok_usd":0.1,"output_per_mtok_usd":0}
                }));
                },
            );
        let shared = harness.credentials();
        let snapshot = shared.lock().unwrap().catalog_snapshot.clone().unwrap();
        apply_mapped_catalog(harness.store(), &snapshot, Some(&shared), None).unwrap();
        {
            let creds = shared.lock().unwrap();
            assert!(creds
                .listed_credentials()
                .iter()
                .any(|key| key.auth_method.as_deref() == Some("apikey")
                    && key.provider_ids.iter().any(|provider| provider == "openai")));
            assert_eq!(creds.wire_api_models.contains(DECISION), endpoint);
            assert!(!creds.wire_apis.contains_key(DECISION));
        }
        let caller = harness.bind(reserved("broca"), None).await;
        let mut answers = Vec::new();
        for pin in [false, true] {
            let mut params =
                request(json!({"iq":40,"input_tokens":564,"max_cost_usd":1.0,"questions":1}));
            if pin {
                params["pin"] = json!(DECISION);
            }
            let mut answer = result(caller.call("route.select", &params).await);
            assert_eq!(route_key(&answer), DECISION, "{answer}");
            assert_eq!(answer["runner"]["module"], "broca");
            assert_eq!(answer["price"]["rates_per_mtok"]["input"], 0.1);
            answer.as_object_mut().unwrap().remove("decision_id");
            answers.push(answer);
        }
        observations.push(answers);
    }
    assert_eq!(observations[0], observations[1]);
}
