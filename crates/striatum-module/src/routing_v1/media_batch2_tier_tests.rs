use super::{reserved, select_sol, setup_for_method, MODEL, RUNNER};
use crate::fusiform_catalog::{
    apply_mapped_catalog,
    media_batch2_tests::{Capture, AFTER, BEFORE, DECISION, SOL_REPLY},
};
use serde_json::{json, Value};
use subc_protocol::FrameType;

#[tokio::test]
async fn media_batch2_golden_swap_keeps_tier_and_head_picker_answers() {
    // Use a time before the captured Pro 500 rates expire.
    let _clock = crate::InjectedClock::set(1_797_500_000_000);
    let mut observations = Vec::new();
    for (golden, endpoint) in [(BEFORE, false), (AFTER, true)] {
        let capture = Capture::read(golden);
        let (harness, _) =
            setup_for_method(&["pro_500"], true, true, "chatgpt", "openai.responses");
        let snapshot = capture.tier_snapshot(endpoint);
        let shared = harness.credentials();
        apply_mapped_catalog(harness.store(), &snapshot, Some(&shared), None).unwrap();
        {
            let mut creds = shared.lock().unwrap();
            assert_eq!(creds.wire_api_models.contains(DECISION), endpoint);
            assert!(!creds.wire_apis.contains_key(DECISION));
            // The fixture supplies a ChatGPT Pro 500 account; the captured
            // catalog supplies the model's tier rates and wire family.
            let billing = creds
                .billing_catalog
                .clone()
                .with_test_catalog(capture.reply(SOL_REPLY))
                .with_wire_apis(&snapshot.wire_apis);
            creds.publish_billing_catalog(billing);
            let prices: Value =
                serde_json::from_slice(capture.reply("plan.prices — every curated row")).unwrap();
            creds.publish_plan_prices(&prices);
            super::super::conformance_tests::publish_runner_serves(
                &mut creds,
                RUNNER,
                &json!({
                    "generation":"tier-and-head-fixture", "entries":[{"provider":"openai","models":[MODEL,"gpt-6-luna-decisions"]}]
                }),
            );
        }

        let route = harness.bind(reserved("tier-owner"), None).await;
        let mut answers = Vec::new();
        for tier in ["fast", "ultrafast"] {
            let (frame, reply) = route.call("route.select", &select_sol(tier)).await;
            assert_eq!(frame, FrameType::Response, "{reply}");
            let mut answer = reply["result"].clone();
            assert_eq!(answer["route"]["model"], MODEL, "{reply}");
            assert_eq!(answer["service_tier_chosen"], tier, "{reply}");
            answer.as_object_mut().unwrap().remove("decision_id");
            answers.push(answer);
        }

        let picker = harness.bind(reserved("occipital"), None).await;
        let (frame, reply) = picker
            .call("route.head_choices", &json!({"runner_module":RUNNER}))
            .await;
        assert_eq!(frame, FrameType::Response, "{reply}");
        let models = reply["result"]["models"].as_array().unwrap();
        assert_eq!(models.len(), 1, "{reply}");
        assert_eq!(models[0]["provider"], "openai");
        assert_eq!(models[0]["model"], MODEL);
        assert_eq!(
            models[0]["service_tiers"],
            json!(["fast", "standard", "ultrafast"])
        );
        answers.push(reply["result"].clone());
        observations.push(answers);
    }
    assert_eq!(observations[0], observations[1]);
}
