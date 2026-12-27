//! Pay-per-use routes wait while a plan covers a job, in a selection and in a
//! panel. The providers are named by how they bill.

use super::*;
use crate::concurrency_availability::{AccountConcurrency, ConcurrencyAvailability};
use crate::panel::{
    select_panel_with_availability, ClassPanelPolicy, PanelCauseReason, PanelClass,
    PanelExtraOrder, PanelOrder, PanelPhase, PanelSelectionContext, PanelSpec, SelectPanelInput,
    SelectedPanel,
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
    evaluate(facts, config, full, keyless, None).unwrap()
}

fn evaluate(
    facts: &[ModelFact],
    config: RoutingConfig,
    full: Option<&str>,
    keyless: Option<&str>,
    required_capabilities: Option<RequiredCapabilities>,
) -> Result<SelectedModelRoute, NoRouteError> {
    let requirements = ModelRequirements { iq: 90.0, eq: 0.0 };
    evaluate_for(
        facts,
        config,
        full,
        keyless,
        required_capabilities,
        requirements,
    )
}

fn evaluate_for(
    facts: &[ModelFact],
    config: RoutingConfig,
    full: Option<&str>,
    keyless: Option<&str>,
    required_capabilities: Option<RequiredCapabilities>,
    requirements: ModelRequirements,
) -> Result<SelectedModelRoute, NoRouteError> {
    let mut concurrency = ConcurrencyAvailability::default();
    if let Some(route) = full {
        let account = AccountConcurrency {
            account_id: "account".into(),
            count: 1,
            cap: 1,
            reset_at_ms: 1,
        };
        concurrency.full_routes.insert(
            crate::CapacityId::from_legacy_key(route)
                .unwrap()
                .to_owned_id(),
            vec![account],
        );
    }
    let input = SelectModelRouteInput {
        target_agent: "worker".into(),
        target_is_head: false,
        requirements,
        available_models: facts.iter().map(ModelFact::route_id).collect(),
        facts: facts.to_vec(),
        runtime_snapshot: Some(ModelRouteStateSnapshot {
            keyless_routes: keyless
                .into_iter()
                .map(|name| {
                    crate::RouteId::with_capacity(
                        crate::CapacityId::from_legacy_key(name).unwrap(),
                        None,
                    )
                    .to_owned_id()
                })
                .collect(),
            ..Default::default()
        }),
        exclude_route_keys: Vec::new(),
        computed_operator_exclusions: Vec::new(),
        operator_exclude_keys: Vec::new(),
        required_capabilities,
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
        &Default::default(),
        &RouteTaskProfiles::new(),
        None,
        Some(&concurrency),
        false,
    )
}

#[test]
fn a_busy_plan_wait_names_the_exact_model_even_if_a_sibling_prints_the_same() {
    let mut effort = model(PLAN, "team", 1900.0, 20.0);
    effort.variant = Some("small".into());
    let literal = model(PLAN, "team/small", 1900.0, 20.0);
    let key = model("paid", "cheap", 1900.0, 1.0);
    for (busy, mut other) in [(effort.clone(), literal.clone()), (literal, effort)] {
        let capacity = busy.route_id().capacity().legacy_capacity_key();
        let choose = |sibling: &ModelFact| {
            evaluate(
                &[busy.clone(), sibling.clone(), key.clone()],
                on(true),
                Some(&capacity),
                None,
                None,
            )
        };
        assert_eq!(choose(&other).unwrap().route_id.as_view(), other.route_id());
        other.scores.elo = 1000.0;
        let wait = choose(&other).unwrap_err();
        assert_eq!(wait.reason, RouteFailureReason::ConcurrencyFull);
        assert_eq!(
            wait.earliest_reset_route.unwrap().as_view(),
            busy.route_id()
        );
    }
}

#[test]
fn a_cheaper_paid_route_waits_only_for_a_plan_that_can_do_the_job() {
    let facts = [
        model(PLAN, "covered", 1900.0, 20.0),
        model("paid", "cheap", 1900.0, 1.0),
    ];
    assert_eq!(
        pick(&facts, on(false), None, None)
            .route_id
            .legacy_route_key(),
        "paid/cheap"
    );
    let selected = pick(&facts, on(true), None, None);
    assert_eq!(selected.route_id.legacy_route_key(), "plan/covered");
    let passed = selected
        .rejected
        .iter()
        .find(|route| route.route_id.legacy_route_key() == "paid/cheap")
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

    let full = evaluate(&facts, on(true), Some("plan/covered"), None, None).unwrap_err();
    assert_eq!(full.reason, RouteFailureReason::ConcurrencyFull);
    assert_eq!(full.earliest_reset, Some(1.0));
    assert_eq!(
        full.earliest_reset_route
            .as_ref()
            .map(|r| r.legacy_route_key())
            .as_deref(),
        Some("plan/covered")
    );
    assert!(full.rejected.iter().any(|route| {
        route.route_id.legacy_route_key() == "paid/cheap" && route.reason == REASON_AFTER_PLANS
    }));
    assert_eq!(
        pick(&facts, on(false), Some("plan/covered"), None)
            .route_id
            .legacy_route_key(),
        "paid/cheap"
    );
    // Another model of the plan has room, although its id begins with the full one's.
    let below = [
        model(PLAN, "covered", 1900.0, 20.0),
        model(PLAN, "covered/small", 1900.0, 20.0),
        facts[1].clone(),
    ];
    let room = pick(&below, on(true), Some("plan/covered"), None);
    assert_eq!(room.route_id.legacy_route_key(), "plan/covered/small");
    // The plan has only a model that isn't good enough.
    let weak = [model(PLAN, "covered", 1000.0, 20.0), facts[1].clone()];
    assert_eq!(
        pick(&weak, on(true), None, None)
            .route_id
            .legacy_route_key(),
        "paid/cheap"
    );
    assert_eq!(
        pick(&weak, on(true), Some("plan/covered"), None)
            .route_id
            .legacy_route_key(),
        "paid/cheap"
    );

    let mut needs_more_context = facts.clone();
    needs_more_context[0].context_window = Some(8_000.0);
    assert_eq!(
        evaluate(
            &needs_more_context,
            on(true),
            Some("plan/covered"),
            None,
            Some(RequiredCapabilities {
                vision: None,
                min_context: Some(10_000.0)
            }),
        )
        .unwrap()
        .route_id
        .legacy_route_key(),
        "paid/cheap"
    );
}

/// Whoever prefers a paid route needs to know that a plan is busy even when a
/// free route wins, and that a plan too weak for the job doesn't count.
#[test]
fn only_plans_that_can_do_the_job_and_have_no_room_count_as_busy() {
    let plan = model(PLAN, "covered", 1900.0, 20.0);
    let key = model("paid", "cheap", 1900.0, 1.0);
    let facts = [
        plan.clone(),
        key.clone(),
        model("zero", "price", 1900.0, 0.0),
    ];
    let full = Some("plan/covered");
    let free_wins = pick(&facts, on(true), full, None);
    assert_eq!(free_wins.route_id.legacy_route_key(), "zero/price");
    assert!(free_wins.plans_busy);
    assert!(!pick(&facts, on(true), None, None).plans_busy);
    assert!(!pick(&facts, on(false), full, None).plans_busy);
    let mut with_room = facts.to_vec();
    with_room.push(model(PLAN, "other", 1900.0, 20.0));
    assert!(!pick(&with_room, on(true), full, None).plans_busy);

    let wait = |facts: &[ModelFact]| {
        let error = evaluate(facts, on(true), full, None, None).unwrap_err();
        assert_eq!(error.reason, RouteFailureReason::ConcurrencyFull);
        error.plans_busy
    };
    assert!(wait(&[plan, key]));
    // Each of the plan's two models is weak in one respect, so neither clears
    // the bar and nothing waits for them.
    let scores = |id: &str, elo: f64, eq: f64| {
        let mut fact = model(PLAN, id, elo, 20.0);
        fact.scores.eq = eq;
        fact
    };
    let mut weak = [
        scores("covered", 1900.0, 1600.0),
        scores("covered", 1600.0, 1900.0),
    ];
    weak[1].variant = Some("high".into());
    let demand = ModelRequirements {
        iq: 100.0,
        eq: 100.0,
    };
    let error = evaluate_for(&weak, on(true), full, None, None, demand).unwrap_err();
    assert_eq!(error.reason, RouteFailureReason::ConcurrencyFull);
    assert!(!error.plans_busy);
}

/// The module asks once more without the paid routes when one was picked. What
/// is good enough must not depend on whether they take part.
#[test]
fn paid_routes_that_are_left_out_still_set_the_bar() {
    let without = |plan: f64| {
        let facts = [
            model(PLAN, "covered", plan, 20.0),
            model("paid", "cheap", 1900.0, 1.0),
        ];
        let config = RoutingConfig {
            without_paid: true,
            allow_best_effort: false,
            ..on(true)
        };
        let input = SelectModelRouteInput {
            target_agent: "worker".into(),
            target_is_head: false,
            requirements: ModelRequirements { iq: 90.0, eq: 0.0 },
            available_models: facts.iter().map(ModelFact::route_id).collect(),
            facts: facts.to_vec(),
            runtime_snapshot: None,
            exclude_route_keys: Vec::new(),
            computed_operator_exclusions: Vec::new(),
            operator_exclude_keys: Vec::new(),
            required_capabilities: None,
            is_subscription_route: Some(Box::new(|route| route.fact.provider_id == PLAN)),
            min_best_effort_adequacy: None,
            prefer_prompt_cache: false,
            providers_without_prompt_cache: HashSet::new(),
            providers_without_cache_write_reports: HashSet::new(),
        };
        select_model_route_with_config(input, &config)
    };
    assert_eq!(
        without(1900.0).unwrap().route_id.legacy_route_key(),
        "plan/covered"
    );
    let refused = without(1000.0).unwrap_err();
    assert_eq!(refused.reason, RouteFailureReason::NoAdequateRoute);
    let paid = refused
        .rejected
        .iter()
        .find(|row| row.route_id.legacy_route_key() == "paid/cheap");
    assert_eq!(paid.unwrap().reason, REASON_AFTER_PLANS);
}

#[test]
fn a_free_route_is_no_paid_route() {
    let facts = [
        model(PLAN, "covered", 1900.0, 20.0),
        model("keyless", "listed-price", 1900.0, 1.0),
    ];
    let keyless = pick(&facts, on(true), None, Some("keyless/listed-price"));
    assert_eq!(keyless.route_id.legacy_route_key(), "keyless/listed-price");
    let facts = [facts[0].clone(), model("zero", "price", 1900.0, 0.0)];
    assert_eq!(
        pick(&facts, on(true), None, None)
            .route_id
            .legacy_route_key(),
        "zero/price"
    );
}

/// Models that a plan covers although their provider has paid ones as well.
const COVERED: [&str; 2] = ["mixed/base", "mixed/other-pro"];

fn panel(
    facts: &[ModelFact],
    config: RoutingConfig,
    policy: ClassPanelPolicy,
    class: PanelClass,
    seed: &str,
) -> SelectedPanel {
    let input = SelectPanelInput {
        package_tokens: None,
        available_models: facts.iter().map(ModelFact::route_id).collect(),
        availability_substrate: crate::AvailabilitySubstrate::Host,
        availability_label: "host".into(),
        panel_spec: PanelSpec {
            class,
            temperature_spread: None,
        },
        facts: facts.to_vec(),
        runtime_snapshot: None,
        exclude_route_keys: Vec::new(),
        computed_operator_exclusions: Vec::new(),
        operator_exclude_keys: Vec::new(),
        required_capabilities: None,
        is_subscription_route: Some(Box::new(|route| {
            route.fact.provider_id == PLAN
                || COVERED.contains(&route.id().capacity().legacy_capacity_key().as_str())
        })),
    };
    let context = PanelSelectionContext {
        seed: seed.into(),
        ..Default::default()
    };
    select_panel_with_availability(input, &config, &policy, &context, &Default::default()).unwrap()
}

fn members(panel: &SelectedPanel) -> Vec<String> {
    panel
        .members
        .iter()
        .map(|member| member.legacy_route_key())
        .collect()
}

#[test]
fn plans_fill_the_seats_of_a_panel_and_paid_routes_the_rest() {
    let facts = [
        model("paid", "strongest", 2000.0, 1.0),
        model(PLAN, "one", 1950.0, 5.0),
        model(PLAN, "two", 1940.0, 5.0),
        model("paid", "last", 1930.0, 1.0),
    ];
    let seats = |paid_after_plans, top_k, extra| {
        let policy = ClassPanelPolicy {
            top_k,
            by: PanelOrder::Iq,
            extra,
            extra_by: (extra > 0).then_some(PanelExtraOrder::Iq),
            floor: Some(50),
        };
        let panel = panel(&facts, on(paid_after_plans), policy, PanelClass::Audit, "");
        if paid_after_plans {
            for cause in &panel.rejected_causes {
                assert_eq!(cause.reason, PanelCauseReason::AfterPlans, "{cause:?}");
            }
        }
        members(&panel)
    };
    assert_eq!(seats(false, 2, 0), ["paid/strongest", "plan/one"]);
    assert_eq!(seats(true, 2, 0), ["plan/one", "plan/two"]);
    assert_eq!(
        seats(true, 2, 1),
        ["plan/one", "plan/two", "paid/strongest"]
    );
    assert_eq!(
        seats(true, 1, 1),
        ["plan/one", "plan/two"],
        "also for the extra seat"
    );
}

fn of_family(provider: &str, id: &str, family: &str) -> ModelFact {
    ModelFact {
        family: Some(family.into()),
        ..model(provider, id, 1900.0, 1.0)
    }
}

fn random_extra(top_k: usize) -> ClassPanelPolicy {
    ClassPanelPolicy {
        top_k,
        by: PanelOrder::Iq,
        extra: 1,
        extra_by: Some(PanelExtraOrder::Random),
        floor: Some(50),
    }
}

/// A reseller can list a family many times. The lot falls on routes, so these
/// would win most draws if they took part beside the family's plan.
#[test]
fn the_random_seat_goes_to_the_plan_of_a_family_that_a_key_serves_too() {
    let mut facts = vec![
        model(PLAN, "first", 2000.0, 5.0),
        model(PLAN, "second", 1950.0, 5.0),
        of_family(PLAN, "third", "third"),
    ];
    facts.extend((0..20).map(|index| of_family("paid", &format!("third-{index:02}"), "third")));
    for seed in 0..50 {
        let panel = panel(
            &facts,
            on(true),
            random_extra(2),
            PanelClass::Audit,
            &format!("seed-{seed}"),
        );
        assert_eq!(
            members(&panel),
            ["plan/first", "plan/second", "plan/third"],
            "seed {seed}"
        );
    }
}

/// The expected order was worked out apart from this code, from the hash of the
/// seed and the number of the draw. That number goes on from the plans to the
/// paid routes, so the first paid draw is the third draw of all.
#[test]
fn the_random_order_draws_plans_first_and_then_the_families_without_one() {
    let mut facts = vec![model(PLAN, "top", 2000.0, 5.0)];
    facts.extend(["a", "b"].map(|family| of_family(PLAN, family, family)));
    facts.extend(["a", "c", "d", "e"].map(|family| of_family("paid", family, family)));
    let panel = panel(
        &facts,
        on(true),
        random_extra(1),
        PanelClass::Audit,
        "consult-42",
    );
    assert_eq!(members(&panel), ["plan/top", "plan/b"]);
    let spares: Vec<_> = panel
        .runner_up
        .iter()
        .filter(|spare| spare.phase == PanelPhase::Extra)
        .map(|spare| spare.legacy_route_key())
        .collect();
    assert_eq!(spares, ["plan/a", "paid/d", "paid/c", "paid/e"]);
}

#[test]
fn a_paid_sibling_never_takes_the_place_of_a_covered_one() {
    let seat = |facts: &[ModelFact], class, paid_after_plans| {
        let policy = ClassPanelPolicy {
            top_k: 1,
            by: PanelOrder::Iq,
            extra: 0,
            extra_by: None,
            floor: Some(80),
        };
        members(&panel(facts, on(paid_after_plans), policy, class, ""))
    };
    // An audit would rather have the stronger sibling, an evaluation the base
    // model. The plan covers the other one each time.
    let base = [
        model("mixed", "base", 1900.0, 5.0),
        model("mixed", "base-pro", 2000.0, 1.0),
    ];
    assert_eq!(seat(&base, PanelClass::Audit, true), ["mixed/base"]);
    let pro = [
        model("mixed", "other", 1900.0, 1.0),
        model("mixed", "other-pro", 2000.0, 5.0),
    ];
    assert_eq!(seat(&pro, PanelClass::Evaluate, true), ["mixed/other-pro"]);
    // A covered model that isn't good enough for a seat holds none back.
    let weak = [
        model("mixed", "base", 1500.0, 5.0),
        model("mixed", "base-pro", 2000.0, 1.0),
    ];
    assert_eq!(seat(&weak, PanelClass::Audit, true), ["mixed/base-pro"]);
    // Where plans don't come first, the class decides.
    assert_eq!(seat(&base, PanelClass::Audit, false), ["mixed/base-pro"]);
    assert_eq!(seat(&pro, PanelClass::Evaluate, false), ["mixed/other"]);
}
