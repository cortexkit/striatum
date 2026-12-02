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
    model_rate_fixture(prices, &["pro_200"], "oauth", true)
}

fn model_rate_fixture(
    prices: &Value,
    plans: &[&str],
    method: &str,
    api_has_ultrafast: bool,
) -> Arc<Harness> {
    let (kind, wire) = match method {
        "chatgpt" => ("quota_proxy", "openai.chatgpt_responses"),
        "apikey" => ("upstream", "openai.responses"),
        "oauth" => ("quota_proxy", "openai.responses"),
        _ => panic!("unknown fixture method {method}"),
    };
    let (harness, mut credentials) = setup_for_method(plans, true, true, method, wire);
    let listing = ScopedCredentialListing {
        view: "model-rate-accounts".into(),
        credentials: credentials
            .listed_credentials()
            .iter()
            .cloned()
            .map(|mut row| {
                if method == "apikey" {
                    row.credential_type = method.into();
                }
                row
            })
            .collect(),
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
            billing_plane: standard.billing_plane.clone().map(|mut plane| {
                plane.kind = kind.into();
                plane
            }),
            ..standard.clone()
        })
        .collect();

    let mut catalog = served()["catalog.get — provider default endpoint"]["response"].clone();
    let mut legacy = catalog["models"][format!("openai/{MODEL}")].clone();
    // The API catalog has no Ultrafast price for these models, and subscription
    // planes carry no mode rates because they never bill those API charges.
    if !api_has_ultrafast {
        legacy
            .as_object_mut()
            .unwrap()
            .retain(|key, _| !key.ends_with(".mode.ultrafast"));
    }
    for model in [SOL, ASTRA] {
        catalog["models"][format!("openai/{model}")] = legacy.clone();
        credentials
            .wire_apis
            .insert(format!("openai/{model}"), wire.into());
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
        "plane":{"provider_id":"openai","auth_method":method,"kind":kind},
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
    if method == "apikey" {
        harness.edit_config(|config| config["providers"]["openai"]["subscription"] = json!(false));
    }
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
async fn head_choices_service_tier_uses_subscription_plan_without_api_ultrafast() {
    let _clock = crate::InjectedClock::set(CAPTURED_AT);
    let mut observed = Vec::new();
    for (method, plan, model_rates) in [
        ("chatgpt", "plus", true),
        ("chatgpt", "pro_100", true),
        ("chatgpt", "pro_200", true),
        ("chatgpt", "pro_500", true),
        ("chatgpt", "pro_500", false),
        // An API-key login stays on the metered rule: even with a plan that
        // lists Ultrafast, it gets no tier the API catalog has no price for.
        ("apikey", "pro_500", true),
    ] {
        let mut prices = prices(CURRENT);
        if !model_rates {
            prices
                .as_object_mut()
                .unwrap()
                .remove("service_tier_models");
        }
        let harness = model_rate_fixture(&prices, &[plan], method, false);
        let caller = harness.bind(reserved("occipital"), None).await;
        let (kind, reply) = caller
            .call("route.head_choices", &json!({"runner_module":RUNNER}))
            .await;
        assert_eq!(kind, FrameType::Response, "{reply}");
        let models = reply["result"]["models"].as_array().unwrap();
        let choice = |model| {
            models
                .iter()
                .find(|row| row["provider"] == "openai" && row["model"] == model)
                .unwrap_or_else(|| panic!("missing {model} for {method}/{plan}: {reply}"))
        };
        for model in [SOL, ASTRA] {
            assert_eq!(
                choice(model)["billing"],
                if method == "apikey" {
                    "per_token"
                } else {
                    "subscription"
                }
            );
        }
        observed.push((
            method,
            plan,
            model_rates,
            choice(SOL)["service_tiers"].clone(),
            choice(ASTRA)["service_tiers"].clone(),
        ));
    }
    let fast = json!(["fast", "standard"]);
    let ultrafast = json!(["fast", "standard", "ultrafast"]);
    assert_eq!(
        observed,
        [
            ("chatgpt", "plus", true, fast.clone(), fast.clone()),
            ("chatgpt", "pro_100", true, fast.clone(), fast.clone()),
            ("chatgpt", "pro_200", true, ultrafast.clone(), fast.clone()),
            ("chatgpt", "pro_500", true, ultrafast.clone(), ultrafast),
            ("chatgpt", "pro_500", false, fast.clone(), fast.clone()),
            ("apikey", "pro_500", true, fast.clone(), fast),
        ]
    );
}

#[tokio::test]
async fn select_service_tier_uses_subscription_plan_without_api_ultrafast() {
    let _clock = crate::InjectedClock::set(CAPTURED_AT);
    let harness = model_rate_fixture(&prices(CURRENT), &["pro_200"], "chatgpt", false);
    let route = harness.bind(reserved("tier-owner"), None).await;
    assert_eq!(
        select_model(&route, ASTRA, "ultrafast").await["service_tier_chosen"],
        "fast"
    );
    let mut request = select("ultrafast");
    request["pin"] = json!(format!("openai/{SOL}:xhigh"));
    request["detail"] = json!(true);
    let (kind, reply) = route.call("route.select", &request).await;
    assert_eq!(kind, FrameType::Response, "{reply}");
    let selection = &reply["result"];
    assert_eq!(selection["route"]["model"], SOL);
    assert_eq!(selection["service_tier_chosen"], "ultrafast");
    // The served subscription plane prices standard at $10 per million output tokens.
    assert_eq!(selection_draw(selection), 60.0);
    let runner = harness.bind(reserved(RUNNER), None).await;
    let (kind, admitted) = runner
        .call(
            "route.account_for",
            &json!({
                "provider":"openai", "model":SOL, "conversation_key":"sol", "admission_id":"sol",
                "decision_id":selection["decision_id"],
            }),
        )
        .await;
    assert_eq!(kind, FrameType::Response, "{admitted}");
    assert_eq!(admitted["result"]["service_tier_chosen"], "ultrafast");
    assert_eq!(admitted["result"]["account"]["credential_id"], "chatgpt:0");
}

#[tokio::test]
async fn bound_service_tier_uses_subscription_plan_without_api_ultrafast() {
    let _clock = crate::InjectedClock::set(CAPTURED_AT);
    let harness = model_rate_fixture(&prices(CURRENT), &["pro_200", "pro_500"], "chatgpt", false);
    let route = harness.bind(reserved("tier-owner"), None).await;
    let decision = select_model(&route, ASTRA, "standard").await;
    let id = decision["decision_id"].as_str().unwrap();
    let runner = harness.bind(reserved(RUNNER), None).await;
    let request = |admission_id| {
        json!({
            "provider":"openai", "model":ASTRA, "conversation_key":admission_id,
            "admission_id":admission_id, "decision_id":id,
        })
    };
    // Exercise admission's own revalidation even if selection cannot yet bind
    // Ultrafast, as with a decision issued before a plan or catalog refresh.
    harness
        .store()
        .record_service_tier(id, "ultrafast", &["chatgpt:0".into(), "chatgpt:1".into()])
        .unwrap();
    let (kind, admitted) = runner.call("route.account_for", &request("eligible")).await;
    assert_eq!(kind, FrameType::Response, "{admitted}");
    assert_eq!(admitted["result"]["service_tier_chosen"], "ultrafast");
    assert_eq!(admitted["result"]["account"]["credential_id"], "chatgpt:1");
    harness
        .store()
        .record_service_tier(id, "ultrafast", &["chatgpt:0".into()])
        .unwrap();
    let (kind, refused) = runner
        .call("route.account_for", &request("ineligible"))
        .await;
    assert_eq!(kind, FrameType::Error, "{refused}");
    assert_eq!(refused["code"], "account_unservable");
    assert_eq!(refused["detail"]["reason"], "bound_tier_unavailable");
    assert!(harness
        .store()
        .v1_admission(&format!("reserved:{RUNNER}"), "ineligible")
        .unwrap()
        .is_none());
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
