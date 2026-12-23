//! Plans whose accounts say little about them: one that only its price page marks
//! as a plan.

use super::draft_effects_tests::{MASON, NOW};
use super::paid_choice_tests::{computer, NOVA, PAID_ONE};
use super::*;

const SIMULATE: &str = "route.settings_simulate";
fn simulated_job(page: &Value) -> Value {
    json!({"base": page["base"], "edits": [], "task": MASON, "iq": 40, "eq": 20})
}

async fn simulate(route: &Route, page: &Value) -> Value {
    let (frame, reply) = route.call(SIMULATE, &simulated_job(page)).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    reply["result"].clone()
}

/// Selection takes such a key for a plan, also before the vault has said how it
/// is billed. The page and the question about paid keys have to agree.
#[tokio::test]
async fn a_key_priced_from_plan_quota_is_a_plan_and_opens_no_question() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, person, module) = computer(&[PAID_ONE], &[]).await;
    let asked = call(&person, json!({})).await;
    assert_eq!(find(&asked["plans"], NOVA)["billing"], "pay_per_token");
    assert!(asked["paid_choice"].is_object());
    {
        let credentials = harness.credentials();
        let mut credentials = credentials.lock().unwrap();
        assert!(credentials
            .listed_credentials()
            .iter()
            .all(|row| { row.charge_basis == cortexkit_claustrum_client::ChargeBasis::Unknown }));
        let models: serde_json::Map<_, _> = PAID_ONE
            .models
            .iter()
            .map(|name| {
                let rate = json!({"state": "priced", "currency": "USD", "units": 2, "exponent": 0});
                let row = json!({"existence": "present", "rate.input": rate, "rate.output": rate});
                (format!("{NOVA}/{name}"), row)
            })
            .collect();
        let plane = json!({
            "plane": {"provider_id": NOVA, "auth_method": "apikey", "kind": "quota_proxy"},
            "models": models,
        });
        let billing = credentials
            .billing_catalog
            .clone()
            .with_test_plane(plane.to_string().as_bytes());
        credentials.publish_billing_catalog(billing);
    }
    let shown = call(&person, json!({})).await;
    let plan = find(&shown["plans"], NOVA);
    assert_eq!(plan["billing"], "subscription");
    assert_eq!(plan["paid_automatic"], Value::Null);
    assert!(
        shown.get("paid_choice").is_none(),
        "{}",
        shown["paid_choice"]
    );
    let simulated = simulate(&person, &shown).await;
    assert_eq!(simulated["pick"]["billing"], "subscription", "{simulated}");

    // A refused job doesn't ask for the key either.
    let mut large = super::paid_choice_tests::job(MASON);
    large["requirements"]["context_window"] = json!(900_000);
    let (frame, reply) = module.call("route.select", &large).await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert!(reply["detail"].get("paid_choice").is_none(), "{reply}");
}
