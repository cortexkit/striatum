//! The catalog's marks and a panel that asks for a service level.

use super::*;
use crate::routing_v1::effort_preview::{seed_for_test, test_graded};

const MARKED: &str = "gpt-example-marked";

/// [`setup`] with a second model, which the catalog keeps from the panel's kind
/// of work. Only the second login offers the first model at the fast level.
fn setup_marked() -> Arc<Harness> {
    let (harness, mut credentials) = setup(&["unknown", "pro_200"], true, true);
    let unmarked = harness
        .store()
        .get_facts()
        .unwrap()
        .into_iter()
        .find(|fact| fact.provider_id == "openai" && fact.model_id == MODEL)
        .unwrap();
    let mut marked = unmarked.clone();
    marked.model_id = MARKED.into();
    marked.family = Some("example-family".into());
    let facts = [unmarked, marked];
    harness.install_facts(&facts);
    let mut efforts = test_graded("low", &["low"]);
    efforts
        .workloads
        .entry("reason".into())
        .or_default()
        .excluded = true;
    seed_for_test(harness.store_path(), &format!("openai/{MARKED}"), efforts);

    let mut catalog = served()["catalog.get — provider default endpoint"]["response"].clone();
    let mut row = catalog["models"][format!("openai/{MODEL}")].clone();
    row.as_object_mut()
        .unwrap()
        .retain(|key, _| !key.contains(".mode."));
    catalog["models"][format!("openai/{MARKED}")] = row;
    let wires = [MODEL, MARKED]
        .map(|model| (format!("openai/{model}"), "openai.responses".into()))
        .into_iter()
        .collect();
    credentials.publish_billing_catalog(
        crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&facts)
            .with_test_catalog(&serde_json::to_vec(&catalog).unwrap())
            .with_wire_apis(&wires),
    );
    credentials.wire_apis = wires.into();
    super::super::conformance_tests::publish_runner_serves(
        &mut credentials,
        RUNNER,
        &json!({"generation":"marked-model",
            "entries":[{"provider":"openai", "models":[MODEL, MARKED]}]}),
    );
    harness.set_credentials(credentials);
    harness.edit_config(|config| {
        config["panels"]["audit"] = json!({"top_k":1, "by":"iq", "extra":0, "floor":0});
        config["consumers"]["mason"]["workload"] = json!("reason");
    });
    harness
}

/// The only login that offers the model at this level pauses, while another
/// login of the model is free. The model returns in a moment, so the panel waits
/// for it and doesn't seat the marked one.
#[tokio::test]
async fn a_pause_of_the_only_login_for_a_service_level_keeps_the_marks() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = setup_marked();
    let owner = harness.bind(reserved("tier-owner"), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let unmarked = format!("openai/{MODEL}");
    let ask = |exclude: &[&str]| {
        json!({"class":"audit", "consumer":"mason", "seed":"fixed", "service_tier":"fast",
            "available_routes":[format!("openai/{MODEL}"), format!("openai/{MARKED}")],
            "exclude":exclude})
    };
    let whole = owner.call("route.select_panel", &ask(&[])).await;
    assert_eq!(whole.0, FrameType::Response, "{}", whole.1);
    let seat = &whole.1["result"]["seats"][0]["answer"];
    assert_eq!(seat["route"]["model"], MODEL, "{}", whole.1);
    assert_eq!(seat["service_tier_chosen"], "fast", "{}", whole.1);

    let busy = account_request("busy", Some("fast"));
    let admitted = runner.call("route.account_for", &busy).await;
    assert_eq!(admitted.0, FrameType::Response, "{}", admitted.1);
    assert_eq!(
        admitted.1["result"]["account"]["account_id"], "account-1",
        "{}",
        admitted.1
    );
    let pause = json!({"event_id":"pause", "kind":"transient_backoff", "admission_id":"busy",
        "retry_at_ms":NOW + 30_000});
    let observed = runner.call("route.account_observe", &pause).await;
    assert_eq!(observed.0, FrameType::Response, "{}", observed.1);

    let waiting = owner.call("route.select_panel", &ask(&[])).await;
    assert_eq!(waiting.0, FrameType::Response, "{}", waiting.1);
    let result = &waiting.1["result"];
    assert_eq!(result["seats"], json!([]), "{result}");
    let causes = result["shortfall"]["detail"]["causes"].as_array().unwrap();
    assert!(
        causes
            .iter()
            .any(|cause| cause["model"] == json!(unmarked) && cause["reason"] == "quota_exhausted"),
        "{result}"
    );

    // Without the model to wait for, the marked one takes the seat.
    let lifted = owner.call("route.select_panel", &ask(&[&unmarked])).await;
    assert_eq!(lifted.0, FrameType::Response, "{}", lifted.1);
    let seat = &lifted.1["result"]["seats"][0]["answer"];
    assert_eq!(seat["route"]["model"], MARKED, "{}", lifted.1);
}
