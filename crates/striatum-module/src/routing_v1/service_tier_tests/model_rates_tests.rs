use super::*;
use crate::fusiform_catalog::{decode_catalog_get, PlaneCatalog};

const SOL: &str = "gpt-6.2-sol";
const ASTRA: &str = "gpt-6.2-astra";
const CAPTURED_AT: u64 = 1_795_996_800_000;
const BEFORE: &str = "before model speed tiers";
const CURRENT: &str = "current model speed tiers";
const SOL_ULTRAFAST: &str = "Pro 200 Sol Ultrafast";
const EVERY_PLAN: &str = "every curated row";

fn prices(case: &str) -> Value {
    let imported: Value = serde_json::from_str(include_str!(
        "../../../fixtures/fusiform-plan-prices-64bce392.json"
    ))
    .unwrap();
    let response = &imported[format!("plan.prices — {case}")]["response"];
    assert!(response["prices"].is_array(), "missing case: {case}");
    response.clone()
}

fn setup_models(prices: &Value) -> Arc<Harness> {
    let (harness, mut credentials) = setup(&["pro_200"], true, true);
    let listing = ScopedCredentialListing {
        view: "model-rate-accounts".into(),
        credentials: credentials.listed_credentials().to_vec(),
        ..Default::default()
    };
    credentials.apply_listing(&listing, crate::now_ms());
    let standard = harness
        .store()
        .get_facts()
        .unwrap()
        .into_iter()
        .find(|fact| fact.provider_id == "openai" && fact.model_id == MODEL)
        .unwrap();
    let facts: Vec<_> = [MODEL, SOL, ASTRA]
        .into_iter()
        .map(|model| striatum_core::ModelFact {
            model_id: model.into(),
            ..standard.clone()
        })
        .collect();

    // Keep the model and runner gates open for all three models to isolate
    // the account plan's offer. Only the plan prices come from the new capture.
    let mut catalog = served()["catalog.get — provider default endpoint"]["response"].clone();
    let legacy = catalog["models"][format!("openai/{MODEL}")].clone();
    for model in [SOL, ASTRA] {
        catalog["models"][format!("openai/{model}")] = legacy.clone();
        credentials
            .wire_apis
            .insert(format!("openai/{model}"), "openai.responses".into());
    }
    let bytes = serde_json::to_vec(&catalog).unwrap();
    let snapshot = decode_catalog_get(&bytes).unwrap();
    let (updates, cursor) = snapshot.parts();
    harness
        .store()
        .apply_fusiform_catalog(updates, cursor)
        .unwrap();
    harness.install_facts(&facts);
    credentials.catalog_snapshot = Some(snapshot);
    let plane_models: serde_json::Map<_, _> = [MODEL, SOL, ASTRA]
        .into_iter()
        .map(|model| {
            (
                format!("openai/{model}"),
                json!({"rate.output":{"state":"priced","currency":"USD","units":10,"exponent":0}}),
            )
        })
        .collect();
    let plane = serde_json::to_vec(&json!({
        "plane":{"provider_id":"openai","auth_method":"oauth","kind":"quota_proxy"},
        "models":plane_models,
    }))
    .unwrap();
    credentials.publish_billing_catalog(
        PlaneCatalog::ordinary_test_catalog(&facts)
            .with_test_catalog(&bytes)
            .with_test_plane(&plane)
            .with_wire_apis(&credentials.wire_apis),
    );
    credentials.publish_plan_prices(prices);
    super::super::conformance_tests::publish_runner_serves(
        &mut credentials,
        RUNNER,
        &json!({"generation":"model-rate-fixture", "entries":[{"provider":"openai", "models":[MODEL,SOL,ASTRA]}]}),
    );
    harness.set_credentials(credentials);
    harness
}

async fn select_model(
    route: &super::super::conformance_tests::Route,
    model: &str,
    tier: &str,
) -> Value {
    let mut request = select(tier);
    request["pin"] = json!(format!("openai/{model}"));
    request["detail"] = json!(true);
    let (kind, reply) = route.call("route.select", &request).await;
    assert_eq!(kind, FrameType::Response, "{reply}");
    assert_eq!(
        reply["result"]["route"],
        json!({"provider":"openai", "model":model})
    );
    reply["result"].clone()
}

fn selection_draw(reply: &Value) -> f64 {
    reply["detail"]["score"]["objective"]["taskPricing"]["listCostUsd"]
        .as_f64()
        .unwrap_or_else(|| panic!("missing quota draw: {reply}"))
}

async fn assert_fast_draw(route: &super::super::conformance_tests::Route, model: &str, rate: f64) {
    let fast = select_model(route, model, "fast").await;
    assert_eq!(fast["service_tier_chosen"], "fast");
    let draw = selection_draw(&fast);
    // The test's OAuth plane prices standard at $10 per million output tokens.
    assert_eq!(draw, 10.0 * rate, "{model} fast included-quota draw");
}

#[tokio::test]
async fn service_tier_pro_200_ultrafast_is_model_specific() {
    let _clock = crate::InjectedClock::set(CAPTURED_AT);
    let harness = setup_models(&prices(SOL_ULTRAFAST));
    let route = harness.bind(reserved("tier-owner"), None).await;
    assert_eq!(
        select_model(&route, MODEL, "ultrafast").await["service_tier_chosen"],
        "fast"
    );
    let selection = select_model(&route, SOL, "ultrafast").await;
    assert_eq!(selection["service_tier_chosen"], "ultrafast");
    let runner = harness.bind(reserved(RUNNER), None).await;
    let (kind, admitted) = runner.call("route.account_for", &json!({
        "provider":"openai", "model":SOL, "conversation_key":"session", "admission_id":"one",
        "decision_id":selection["decision_id"],
    })).await;
    assert_eq!(kind, FrameType::Response, "{admitted}");
    assert_eq!(admitted["result"]["account"]["credential_id"], "oauth:0");
}

#[tokio::test]
async fn service_tier_fast_draw_uses_the_named_model_rate() {
    let _clock = crate::InjectedClock::set(CAPTURED_AT);
    let harness = setup_models(&prices(CURRENT));
    let route = harness.bind(reserved("tier-owner"), None).await;
    assert_fast_draw(&route, MODEL, 2.5).await;
    assert_fast_draw(&route, SOL, 2.0).await;
}

#[tokio::test]
async fn head_choices_service_tier_ultrafast_is_model_specific() {
    let _clock = crate::InjectedClock::set(CAPTURED_AT);
    let harness = setup_models(&prices(EVERY_PLAN));
    let caller = harness.bind(reserved("occipital"), None).await;
    let (kind, reply) = caller
        .call("route.head_choices", &json!({"runner_module":RUNNER}))
        .await;
    assert_eq!(kind, FrameType::Response, "{reply}");
    let models = reply["result"]["models"].as_array().unwrap();
    for (model, expected) in [
        (MODEL, json!(["fast", "standard"])),
        (ASTRA, json!(["fast", "standard"])),
        (SOL, json!(["fast", "standard", "ultrafast"])),
    ] {
        let choice = models
            .iter()
            .find(|choice| choice["provider"] == "openai" && choice["model"] == model)
            .unwrap_or_else(|| panic!("missing {model}: {reply}"));
        assert_eq!(choice["service_tiers"], expected, "{model}");
    }
}

#[tokio::test]
async fn service_tier_expired_model_rates_return_to_plan_wide_offers() {
    let prices = prices(CURRENT);
    // Check both sides of each deadline, using the two deadlines from the capture.
    let fast_review = 1_798_588_800_000;
    let ultrafast_review = 1_803_801_600_000;
    for (now, rate, tier) in [
        (ultrafast_review + 1, 2.5, "fast"),
        (ultrafast_review, 2.5, "ultrafast"),
        (fast_review + 1, 2.5, "ultrafast"),
        (fast_review, 2.0, "ultrafast"),
    ] {
        let _clock = crate::InjectedClock::set(now);
        let harness = setup_models(&prices);
        let route = harness.bind(reserved("tier-owner"), None).await;
        assert_fast_draw(&route, SOL, rate).await;
        assert_eq!(
            select_model(&route, SOL, "ultrafast").await["service_tier_chosen"],
            tier,
            "at {now}"
        );
    }
}

#[tokio::test]
async fn service_tier_before_model_rates_uses_only_plan_wide_offers() {
    let _clock = crate::InjectedClock::set(CAPTURED_AT - 1);
    let harness = setup_models(&prices(BEFORE));
    let route = harness.bind(reserved("tier-owner"), None).await;
    for model in [MODEL, SOL] {
        assert_eq!(
            select_model(&route, model, "ultrafast").await["service_tier_chosen"],
            "fast"
        );
        assert_fast_draw(&route, model, 2.5).await;
    }
}

#[tokio::test]
async fn service_tier_malformed_model_rate_leaves_other_offers_intact() {
    let _clock = crate::InjectedClock::set(CAPTURED_AT);
    let mut prices = prices(CURRENT);
    let entries = prices["service_tier_models"].as_array_mut().unwrap();
    let fast = entries
        .iter_mut()
        .find(|entry| entry["tier"] == "pro_200" && entry["mode"] == "fast")
        .unwrap();
    fast["included_usage_rate"]["exponent"] = json!(7);
    let harness = setup_models(&prices);
    let route = harness.bind(reserved("tier-owner"), None).await;
    assert_fast_draw(&route, SOL, 2.5).await;
    assert_eq!(
        select_model(&route, SOL, "ultrafast").await["service_tier_chosen"],
        "ultrafast"
    );
}

#[test]
fn service_tier_missing_model_credit_rate_does_not_inherit_the_plan_rate() {
    let mut prices = prices(CURRENT);
    let ultrafast = prices["service_tier_models"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|entry| entry["tier"] == "pro_500" && entry["mode"] == "ultrafast")
        .unwrap();
    ultrafast
        .as_object_mut()
        .unwrap()
        .remove("credit_rate")
        .unwrap();
    let row = ListedCredential {
        plan_tier: Some("openai/pro_500".into()),
        ..Default::default()
    };
    let rate = |credits| {
        crate::service_tiers::plan_rate(
            &prices,
            &row,
            ("openai", SOL),
            "ultrafast",
            credits,
            CAPTURED_AT,
        )
    };
    assert_eq!(rate(true), None);
    assert_eq!(rate(false), Some(6.0));
}
