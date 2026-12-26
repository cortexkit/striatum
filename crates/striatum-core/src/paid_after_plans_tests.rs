//! Pay-per-use routes wait while a plan covers a job, in a selection and in a
//! panel. The providers are named by how they bill.

use super::*;
use crate::concurrency_availability::{AccountConcurrency, ConcurrencyAvailability};
use crate::panel::{
    select_panel_with_policy, ClassPanelPolicy, PanelCauseReason, PanelClass, PanelDiversity,
    PanelExtraOrder, PanelOrder, PanelSelection, PanelSpec, SelectPanelInput,
};

const PLAN: &str = "plan";

fn model(provider: &str, id: &str, elo: f64, price: f64) -> ModelFact {
    serde_json::from_value(serde_json::json!({
        "providerID": provider, "modelID": id, "family": id,
        "scores": { "elo": elo, "eq": elo, "speed": 50.0 },
        "confidence": "curated", "costPerMTokOut": price, "inputRate": price,
        "contextWindow": 200_000.0
    }))
    .unwrap()
}

fn on(paid_after_plans: bool) -> RoutingConfig {
    RoutingConfig {
        paid_after_plans,
        ..Default::default()
    }
}

fn pick(
    facts: &[ModelFact],
    config: RoutingConfig,
    full: Option<&str>,
    keyless: Option<&str>,
) -> SelectedModelRoute {
    let mut concurrency = ConcurrencyAvailability::default();
    if let Some(route) = full {
        let account = AccountConcurrency {
            account_id: "account".into(),
            count: 1,
            cap: 1,
            reset_at_ms: 1,
        };
        concurrency.full_routes.insert(route.into(), vec![account]);
    }
    let input = SelectModelRouteInput {
        target_agent: "worker".into(),
        target_is_head: false,
        requirements: ModelRequirements { iq: 90.0, eq: 0.0 },
        available_models: facts.iter().map(|fact| fact_route_key(fact)).collect(),
        facts: facts.to_vec(),
        runtime_snapshot: Some(ModelRouteStateSnapshot {
            keyless_routes: keyless.into_iter().map(str::to_owned).collect(),
            ..Default::default()
        }),
        exclude_route_keys: Vec::new(),
        operator_exclude_keys: Vec::new(),
        required_capabilities: None,
        is_subscription_route: Some(Box::new(|route| route.fact.provider_id == PLAN)),
        min_best_effort_adequacy: None,
        prefer_prompt_cache: false,
        providers_without_prompt_cache: HashSet::new(),
        providers_without_cache_write_reports: HashSet::new(),
    };
    evaluate_model_route_with_concurrency(
        input,
        &config,
        None,
        &[],
        &HashMap::new(),
        &RouteTaskProfiles::new(),
        None,
        Some(&concurrency),
        false,
    )
    .unwrap()
}

#[test]
fn a_cheaper_paid_route_waits_only_for_a_plan_that_can_do_the_job() {
    let facts = [
        model(PLAN, "covered", 1900.0, 20.0),
        model("paid", "cheap", 1900.0, 1.0),
    ];
    assert_eq!(pick(&facts, on(false), None, None).route_key, "paid/cheap");
    let selected = pick(&facts, on(true), None, None);
    assert_eq!(selected.route_key, "plan/covered");
    let passed = selected
        .rejected
        .iter()
        .find(|route| route.route_key == "paid/cheap")
        .unwrap();
    assert_eq!(passed.reason, REASON_AFTER_PLANS);
    assert!(
        selected
            .explanation
            .iter()
            .any(|line| line.contains("after_plans): paid/cheap")),
        "{:?}",
        selected.explanation
    );

    // The plan's accounts are at their limit of parallel requests.
    let full = pick(&facts, on(true), Some("plan/covered"), None);
    assert_eq!(full.route_key, "paid/cheap");
    // Another model of the plan has room, although its id begins with the full one's.
    let below = [
        model(PLAN, "covered", 1900.0, 20.0),
        model(PLAN, "covered/small", 1900.0, 20.0),
        facts[1].clone(),
    ];
    let room = pick(&below, on(true), Some("plan/covered"), None);
    assert_eq!(room.route_key, "plan/covered/small");
    // The plan has only a model that isn't good enough.
    let weak = [model(PLAN, "covered", 1000.0, 20.0), facts[1].clone()];
    assert_eq!(pick(&weak, on(true), None, None).route_key, "paid/cheap");
}

#[test]
fn a_free_route_is_no_paid_route() {
    let facts = [
        model(PLAN, "covered", 1900.0, 20.0),
        model("keyless", "listed-price", 1900.0, 1.0),
    ];
    let keyless = pick(&facts, on(true), None, Some("keyless/listed-price"));
    assert_eq!(keyless.route_key, "keyless/listed-price");
    let facts = [facts[0].clone(), model("zero", "price", 1900.0, 0.0)];
    assert_eq!(pick(&facts, on(true), None, None).route_key, "zero/price");
}

fn seats(facts: &[ModelFact], config: RoutingConfig, policy: ClassPanelPolicy) -> Vec<String> {
    let input = SelectPanelInput {
        package_tokens: None,
        selection: PanelSelection::NPick,
        roster: Vec::new(),
        available_models: facts.iter().map(|fact| fact_route_key(fact)).collect(),
        availability_substrate: crate::AvailabilitySubstrate::Host,
        availability_label: "host".into(),
        panel_spec: PanelSpec {
            size: policy.top_k + policy.extra,
            iq_floor: 0.0,
            diversity: PanelDiversity::Family,
            class: PanelClass::Audit,
            temperature_spread: None,
        },
        facts: facts.to_vec(),
        runtime_snapshot: None,
        exclude_route_keys: Vec::new(),
        operator_exclude_keys: Vec::new(),
        required_capabilities: None,
        is_subscription_route: Some(Box::new(|route| route.fact.provider_id == PLAN)),
    };
    let panel = select_panel_with_policy(input, &config, &policy).unwrap();
    let seats = panel
        .members
        .iter()
        .map(|member| member.route_key.clone())
        .collect();
    if config.paid_after_plans {
        for cause in &panel.rejected_causes {
            assert_eq!(cause.reason, PanelCauseReason::AfterPlans, "{cause:?}");
        }
    }
    seats
}

#[test]
fn plans_fill_the_seats_of_a_panel_and_paid_routes_the_rest() {
    let facts = [
        model("paid", "strongest", 2000.0, 1.0),
        model(PLAN, "one", 1950.0, 5.0),
        model(PLAN, "two", 1940.0, 5.0),
        model("paid", "last", 1930.0, 1.0),
    ];
    let policy = |top_k, extra| ClassPanelPolicy {
        top_k,
        by: PanelOrder::Iq,
        extra,
        extra_by: (extra > 0).then_some(PanelExtraOrder::Iq),
        floor: Some(50),
    };
    let by_price = seats(&facts, on(false), policy(2, 0));
    assert_eq!(by_price, ["paid/strongest", "plan/one"]);
    let plans = seats(&facts, on(true), policy(2, 0));
    assert_eq!(plans, ["plan/one", "plan/two"]);
    let rest = seats(&facts, on(true), policy(2, 1));
    assert_eq!(rest, ["plan/one", "plan/two", "paid/strongest"]);
    let extra = seats(&facts, on(true), policy(1, 1));
    assert_eq!(extra, ["plan/one", "plan/two"], "also for the extra seat");
}
