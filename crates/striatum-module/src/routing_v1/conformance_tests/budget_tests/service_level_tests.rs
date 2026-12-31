use super::time_window_tests::{schedules_reply, WEEKDAY_PEAK};
use super::*;
use crate::fusiform_catalog::PlaneCatalog;
use crate::routing_v1::budget::{Attempt, Budget, PriceInputs, Question, Surface};
use cortexkit_role_budget::BUDGET_RUN_ESTIMATE_CAPABILITY;
use cortexkit_role_routing::errors::{Refusal, RefusalCode};
use cortexkit_role_routing::service_tier::ServiceTier;
use serde_json::Map;

const WIRE: &str = "openai.responses";

fn price(units: u64) -> Value {
    json!({"state":"priced","currency":"USD","units":units,"exponent":0})
}

fn rates(tier: &str, input: u64, output: u64) -> Map<String, Value> {
    let suffix = if tier == "standard" {
        String::new()
    } else {
        format!(".mode.{tier}")
    };
    [
        (format!("rate.input{suffix}"), price(input)),
        (format!("rate.output{suffix}"), price(output)),
    ]
    .into_iter()
    .collect()
}

async fn tier_setup(
    served: Map<String, Value>,
    ordinary: Map<String, Value>,
    peak: bool,
) -> (KitSubject, Route) {
    let (subject, runner) = setup(true, true).await;
    subject
        .configure_service_tiers(&BTreeMap::from([(
            "account-1".into(),
            vec![ServiceTier::Fast, ServiceTier::Ultrafast],
        )]))
        .await
        .unwrap();
    let harness = subject.harness();
    let catalog = fixture::continue_catalog();
    let (rank, model) = catalog
        .models
        .iter()
        .enumerate()
        .find(|(_, model)| model.route_key() == fixture::HOLD_FIRST)
        .unwrap();
    let mut fact = catalog_fact(model, rank);
    fact.max_output_tokens = Some(64);
    harness
        .store()
        .upsert_fact(&fact, FactSource::Override)
        .unwrap();
    let shared = harness.credentials();
    let mut credentials = shared.lock().unwrap();
    credentials
        .wire_apis
        .insert(fixture::HOLD_FIRST.into(), WIRE.into());
    credentials.runner_service_tiers.insert(
        fixture::RUNNER_ONE.into(),
        super::super::super::runners::service_tiers_from_describe(&json!({
            "capabilities":["service_tier"], "service_tiers":{
                (WIRE):{"levels":["fast","ultrafast"],"served":"reported"}
            }
        }))
        .unwrap(),
    );
    publish_fixture_models(&mut credentials, fixture::RUNNER_ONE, &[fact.clone()], true);
    let mut catalog: Value = if peak {
        serde_json::from_slice(&schedules_reply(&fact.provider_id)).unwrap()
    } else {
        json!({"catalog_version":1,"resolved_at_ms":0,"models":{}})
    };
    catalog["models"][fixture::HOLD_FIRST] = Value::Object(ordinary);
    catalog["models"][fixture::HOLD_FIRST]["existence"] = json!("present");
    let plane = json!({
        "plane":{"provider_id":fact.provider_id,"auth_method":"apikey","kind":"upstream"},
        "models":{(fixture::HOLD_FIRST):served},
        "time_windows":catalog["time_windows"].as_array().cloned().unwrap_or_default(),
    });
    let billing = PlaneCatalog::ordinary_test_catalog(&[fact])
        .with_test_catalog(&serde_json::to_vec(&catalog).unwrap())
        .with_test_plane(&serde_json::to_vec(&plane).unwrap())
        .with_wire_apis(&credentials.wire_apis);
    credentials.publish_billing_catalog(billing);
    (subject, runner)
}

// Test reserved prices directly through budget admission for levels that the
// current routing contract cannot put on a public account request yet.
async fn synthetic_admit(
    harness: &Harness,
    tier: &str,
    select_task_usd: Option<f64>,
) -> Result<Value, Refusal> {
    let shared = harness.credentials();
    let budget = Budget::for_connection(&shared).unwrap();
    let mut fact = harness
        .store()
        .get_facts()
        .unwrap()
        .into_iter()
        .find(|fact| format!("{}/{}", fact.provider_id, fact.model_id) == fixture::HOLD_FIRST)
        .unwrap();
    let catalog = {
        let credentials = shared.lock().unwrap();
        credentials.price_for_method(&mut fact, "apikey", &Default::default());
        credentials.billing_catalog.clone()
    };
    let caller = crate::routing_v1::Caller::for_event(fixture::RUNNER_ONE);
    let attempt = budget
        .admit(
            Question {
                renewal: false,
                connected: true,
                store: harness.store(),
                credentials: &shared,
                surface: Surface::RoutingV1,
                selection: None,
                on_pin: false,
                continuation_question: None,
                params: &Value::Null,
                original: (caller.principal.clone(), tier.to_owned()),
                caller: &caller,
                card: None,
                settings: &RequestSettings::read(&harness.config_path_for_test()),
                choice: None,
            },
            None,
            |_, pass| {
                let result = json!({
                    "reason":{"decision_id":pass.decision_id()},
                    "account":{"account_id":"account-1","credential_id":"credential-1","method":"apikey"},
                    "service_tier_chosen":tier,
                });
                pass.check(&result, "same-input", None, select_task_usd, (&fact.provider_id, &fact.model_id, None), 1024, false, |_| false, |_| {
                    PriceInputs { fact: Some(fact.clone()), catalog: Some(&catalog), ..Default::default() }
                })
                .map_err(|_| Refusal::new(RefusalCode::parse("account_selection_unavailable"), "Fixture rolled back."))?;
                Ok(json!({"budget_hold":pass.hold()}))
            },
        )
        .await;
    match attempt {
        Attempt::Answered(answer) => answer,
        Attempt::SettingsChanged { .. } => panic!("nobody changed the settings"),
    }
}

async fn assert_admitted_at(
    runner: &Route,
    owner: &Provider,
    params: &Value,
    tier: &str,
    nanos: u64,
) {
    let (frame, reply) = runner.call("route.account_for", params).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    assert_eq!(reply["result"]["service_tier_chosen"], tier, "{reply}");
    assert_eq!(reply["result"]["budget_hold"]["hold_id"], HOLD, "{reply}");
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.last().unwrap()["method"], "budget.verdict");
    assert_eq!(
        calls.last().unwrap()["params"]["est_cost_nanos"],
        nanos,
        "{tier}"
    );
}

#[tokio::test]
async fn discounted_service_levels_hold_standard_even_with_a_linked_task_price() {
    let mut served = rates("standard", 4, 8);
    served.extend(rates("flex", 2, 8));
    served.extend(rates("spot", 2, 4));
    let (subject, _) = tier_setup(served, Map::new(), false).await;
    let harness = subject.harness();
    let owner = Provider::register(
        &harness,
        super::unpriced_tests::owner_with(&[BUDGET_RUN_ESTIMATE_CAPABILITY]),
        vec![Some(allow()); 2],
    )
    .await;
    for tier in ["flex", "spot"] {
        // The linked task price reflects the discount, not the pre-report reserve.
        let reply = synthetic_admit(&harness, tier, Some(0.002)).await.unwrap();
        assert_eq!(reply["budget_hold"]["hold_id"], HOLD);
        // 1,024 input tokens at $4/M + 64 output tokens at $8/M.
        let calls = owner.calls.lock().unwrap();
        let ask = &calls.last().unwrap()["params"];
        assert_eq!(ask["est_cost_nanos"], 4_608_000, "{tier}");
        assert!(ask.get("est_covers").is_none(), "{ask}");
    }
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
}

/// A selection keeps the price of one task that it answered, and the spending
/// question about its run names that amount instead of the request's own size.
#[tokio::test]
async fn an_admission_asks_for_the_price_that_its_selection_answered() {
    use striatum_core::task_profile::{ProfileLevel, TaskProfile, TokenVector};
    let (subject, runner) = tier_setup(rates("standard", 4, 8), Map::new(), false).await;
    let harness = subject.harness();
    let owner = Provider::register(
        &harness,
        super::unpriced_tests::owner_with(&[BUDGET_RUN_ESTIMATE_CAPABILITY]),
        vec![Some(allow())],
    )
    .await;
    // Finished tasks used 500 input tokens, at $4/M.
    let profiles = |_: &str, _: f64, facts: &[striatum_core::RouteId<&str>]| {
        crate::select::TaskProfileLookup {
            profiles: facts
                .iter()
                .map(|fact| {
                    (
                        fact.to_owned_id(),
                        TaskProfile {
                            tokens: TokenVector {
                                fresh_input: 500.0,
                                ..Default::default()
                            },
                            level: ProfileLevel::OwnCell,
                            task_count: 20,
                            own_task_count: 20,
                            own_weight: 1.0,
                            keeps_tokenizer: true,
                        },
                    )
                })
                .collect(),
            providers_without_cache_write_reports: Default::default(),
        }
    };
    let caller = harness.bind(reserved(fixture::CONSUMER), None).await;
    let selected = caller
        .select_with_profiles(
            &json!({"consumer":fixture::SUMMARY,"requirements":{"iq":50},"pin":fixture::HOLD_FIRST}),
            &profiles,
        )
        .await
        .unwrap();
    assert_eq!(selected["price"]["estimated_task_usd"], json!(0.002));

    let mut params = request("priced-selection");
    params["decision_id"] = selected["decision_id"].clone();
    let (frame, reply) = runner.call("route.account_for", &params).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0]["params"]["est_cost_nanos"], 2_000_000);
    assert_eq!(calls[0]["params"]["est_covers"], "run");
}

#[tokio::test]
async fn premium_service_levels_hold_the_chosen_published_rates() {
    let mut served = rates("standard", 4, 8);
    served.extend(rates("fast", 6, 12));
    served.extend(rates("priority", 5, 10));
    // When the credential's billing plane has no Ultrafast rates, use the ordinary catalog quote.
    let (subject, runner) = tier_setup(served, rates("ultrafast", 10, 20), false).await;
    let owner =
        Provider::register(&subject.harness(), running_owner(), vec![Some(allow()); 3]).await;
    for (tier, nanos) in [("fast", 6_912_000), ("ultrafast", 11_520_000)] {
        let mut params = request(tier);
        params["service_tier"] = json!(tier);
        assert_admitted_at(&runner, &owner, &params, tier, nanos).await;
    }
    let reply = synthetic_admit(&subject.harness(), "priority", None)
        .await
        .unwrap();
    assert_eq!(reply["budget_hold"]["hold_id"], HOLD);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[2]["params"]["est_cost_nanos"], 5_760_000);
}

#[tokio::test]
async fn first_step_peak_multiplier_applies_to_cached_input_too() {
    let _clock = crate::InjectedClock::set(WEEKDAY_PEAK);
    let mut served = rates("standard", 4, 8);
    served.insert("rate.cache_read".into(), price(1));
    for caller_bearing in [false, true] {
        let (subject, _) = tier_setup(served.clone(), Map::new(), true).await;
        let runner = strict_runner(&subject).await;
        let owner =
            Provider::register(&subject.harness(), strict_owner(), vec![Some(allow())]).await;
        let mut params = on_account_surface(request("fixture-peak-first-step"), caller_bearing);
        params["request_input_tokens"] = json!(1_024);
        params["expected_cache_read_tokens"] = json!(768);
        let (frame, grant) = runner.call("route.account_for", &params).await;
        assert_eq!(frame, FrameType::Response, "{grant}");
        // 2 × (256 × $4 + 768 × $1 + 64 × $8) per million tokens.
        let nanos = 4_608_000;
        assert_eq!(
            owner.calls.lock().unwrap()[0]["params"]["est_cost_nanos"],
            nanos
        );
        assert_eq!(grant["result"]["budget_hold"]["first_step_nanos"], nanos);
    }
}

#[tokio::test]
async fn long_context_service_level_hold_keeps_the_peak_multiplier() {
    let _clock = crate::InjectedClock::set(WEEKDAY_PEAK);
    let mut served = rates("standard", 4, 8);
    served.extend(rates("ultrafast", 10, 20));
    served.insert(
        "rate.input.above_context.1024.mode.ultrafast".into(),
        price(16),
    );
    served.insert(
        "rate.output.above_context.1024.mode.ultrafast".into(),
        price(24),
    );
    let (subject, runner) = tier_setup(served, Map::new(), true).await;
    let owner =
        Provider::register(&subject.harness(), running_owner(), vec![Some(allow()); 2]).await;
    for (tokens, nanos) in [(1024, 23_040_000), (1025, 35_872_000)] {
        let mut params = request(&format!("long-context-{tokens}"));
        params["service_tier"] = json!("ultrafast");
        params["request_input_tokens"] = json!(tokens);
        assert_admitted_at(&runner, &owner, &params, "ultrafast", nanos).await;
    }
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
}

/// Without a chosen level and without a linked task price, the hold still uses
/// the prices of the request's own size, doubled in peak hours.
#[tokio::test]
async fn long_context_standard_hold_uses_the_step_of_the_request_size() {
    let _clock = crate::InjectedClock::set(WEEKDAY_PEAK);
    let mut served = rates("standard", 4, 8);
    for (step, input, output) in [(1024, 16, 24), (2048, 32, 48)] {
        served.insert(format!("rate.input.above_context.{step}"), price(input));
        served.insert(format!("rate.output.above_context.{step}"), price(output));
    }
    for (tokens, nanos) in [
        (1024, 9_216_000),
        (1025, 35_872_000),
        (2048, 68_608_000),
        (2049, 137_280_000),
    ] {
        let (subject, runner) = tier_setup(served.clone(), Map::new(), true).await;
        let owner =
            Provider::register(&subject.harness(), running_owner(), vec![Some(allow())]).await;
        let mut params = request(&format!("long-context-standard-{tokens}"));
        params["request_input_tokens"] = json!(tokens);
        let (frame, reply) = runner.call("route.account_for", &params).await;
        assert_eq!(frame, FrameType::Response, "{reply}");
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "{calls:?}");
        assert_eq!(
            calls[0]["params"]["est_cost_nanos"], nanos,
            "{tokens} input tokens"
        );
    }
}

/// The account's own prices quote only Fast input, while the ordinary catalog
/// quotes both. The account isn't offered Fast, so the run is chosen and held at
/// Standard, never at the ordinary catalog's Fast rates.
#[tokio::test]
async fn partial_served_level_quote_cannot_borrow_ordinary_catalog_rates() {
    let mut served = rates("standard", 4, 8);
    served.insert("rate.input.mode.fast".into(), price(6));
    let (subject, runner) = tier_setup(served, rates("fast", 6, 12), false).await;
    let harness = subject.harness();
    let owner = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
    let mut params = request("partial-fast-quote");
    params["service_tier"] = json!("fast");
    // 1,024 input tokens at $4/M + 64 output tokens at $8/M.
    assert_admitted_at(&runner, &owner, &params, "standard", 4_608_000).await;

    // The budget keeps its own check for a level chosen without a full quote.
    let refusal = synthetic_admit(&harness, "fast", None).await.unwrap_err();
    assert_eq!(refusal.code.as_str(), "account_selection_unavailable");
    assert_eq!(refusal.detail["service_tier"], "fast");
    assert_eq!(owner.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_discounted_level_needs_a_complete_standard_reserve_quote() {
    let mut served = rates("spot", 2, 4);
    served.insert("rate.input".into(), price(4));
    let (subject, _) = tier_setup(served, Map::new(), false).await;
    let harness = subject.harness();
    let owner = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
    let refusal = synthetic_admit(&harness, "spot", None).await.unwrap_err();
    assert_eq!(refusal.code.as_str(), "account_selection_unavailable");
    assert_eq!(refusal.detail["service_tier"], "standard");
    assert!(owner.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_chosen_level_without_its_own_quote_does_not_hold_standard() {
    let (subject, _) = tier_setup(rates("standard", 4, 8), Map::new(), false).await;
    let harness = subject.harness();
    let owner = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
    for tier in ["flex", "future-tier"] {
        let refusal = synthetic_admit(&harness, tier, None).await.unwrap_err();
        assert_eq!(refusal.code.as_str(), "account_selection_unavailable");
        assert_eq!(refusal.detail["service_tier"], tier);
    }
    assert!(owner.calls.lock().unwrap().is_empty());
}
