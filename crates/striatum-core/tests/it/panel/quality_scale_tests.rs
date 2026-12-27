//! `quality_at_100` fixes the Elo score that difficulty 100 stands for. These
//! tests pin the bars themselves, so they don't share arithmetic with the code.

use super::*;
use striatum_core::{
    model_router::{
        evaluate_model_route_with_profiles, price_selection_shortlist, NoRouteError,
        RouteEvaluation, RouteTaskProfiles,
    },
    SelectedModelRoute,
};

const STRONGEST: f64 = 2_300.0;

fn config(quality_at_100: Option<f64>) -> RoutingConfig {
    RoutingConfig {
        quality_at_100,
        ..DEFAULT_ROUTING_CONFIG
    }
}

fn facts() -> Vec<ModelFact> {
    [
        ("strongest", STRONGEST),
        ("middle", 2_150.0),
        ("weak", 1_900.0),
    ]
    .into_iter()
    .map(|(model, elo)| fact(model, elo, Some(model)))
    .collect()
}

fn request(facts: Vec<ModelFact>, iq: f64, eq: f64) -> SelectModelRouteInput<'static> {
    SelectModelRouteInput {
        target_agent: "tester".into(),
        target_is_head: false,
        requirements: ModelRequirements { iq, eq },
        available_models: availability(&facts),
        facts,
        runtime_snapshot: None,
        exclude_route_keys: Vec::new(),
        computed_operator_exclusions: Vec::new(),
        operator_exclude_keys: Vec::new(),
        required_capabilities: None,
        is_subscription_route: None,
        min_best_effort_adequacy: None,
        prefer_prompt_cache: false,
        providers_without_prompt_cache: HashSet::new(),
        providers_without_cache_write_reports: HashSet::new(),
    }
}

fn evaluate(
    iq: f64,
    eq: f64,
    quality_at_100: Option<f64>,
) -> (Result<SelectedModelRoute, NoRouteError>, RouteEvaluation) {
    let mut evaluation = RouteEvaluation::default();
    let result = evaluate_model_route_with_profiles(
        request(facts(), iq, eq),
        &config(quality_at_100),
        None,
        &[],
        &Default::default(),
        &RouteTaskProfiles::new(),
        Some(&mut evaluation),
    );
    (result, evaluation)
}

fn near(actual: f64, expected: f64) {
    assert!(
        (actual - expected).abs() < 0.001,
        "expected {expected}, got {actual}"
    );
}

#[test]
fn without_the_setting_bars_follow_the_strongest_model_and_records_stay_unchanged() {
    for (iq, bar) in [
        (10.0, 1_027.372),
        (35.0, 1_592.765),
        (50.0, 1_804.543),
        (80.0, 2_127.205),
        (90.0, 2_216.730),
        (100.0, 2_300.0),
    ] {
        let (result, evaluation) = evaluate(iq, 40.0, None);
        near(evaluation.bar["elo"], bar);
        assert_eq!(evaluation.quality_scale, None);
        let selected = result.unwrap();
        near(
            selected.score.metrics[&striatum_core::ModelMetric::Elo].target,
            bar,
        );
        let record = serde_json::to_value(&selected.score).unwrap();
        assert!(record.get("qualityScale").is_none(), "{record}");
    }
}

#[test]
fn a_lower_score_at_100_lowers_every_iq_bar_and_leaves_eq_alone() {
    for (iq, bar) in [
        (10.0, 938.036),
        (50.0, 1_647.627),
        (80.0, 1_942.231),
        (100.0, 2_100.0),
    ] {
        let (result, evaluation) = evaluate(iq, 70.0, Some(2_100.0));
        near(evaluation.bar["elo"], bar);
        assert_eq!(
            evaluation.top_routable["elo"], STRONGEST,
            "the strongest model is reported as it is"
        );
        let scale = evaluation.quality_scale.unwrap();
        assert_eq!((scale.elo, scale.eq), (2_100.0, 1_600.0));
        assert_eq!(evaluation.bar["eq"], evaluate(iq, 70.0, None).1.bar["eq"]);
        let record = serde_json::to_value(&result.unwrap().score).unwrap();
        assert_eq!(
            record["qualityScale"],
            json!({"elo": 2100.0, "eq": 1600.0, "demandExponent": 0.35})
        );
        near(record["metrics"]["elo"]["target"].as_f64().unwrap(), bar);
    }
    // Both models above the fixed score qualify at 100; without it one does.
    let routes = |quality| {
        evaluate(100.0, 0.0, quality)
            .1
            .adequate
            .into_iter()
            .map(|route| (route.route_id.legacy_route_key(), route.adequacy))
            .collect::<Vec<_>>()
    };
    assert_eq!(routes(None), [("p/strongest".to_owned(), 1.0)]);
    assert_eq!(
        routes(Some(2_100.0)),
        [
            ("p/strongest".to_owned(), 1.0),
            ("p/middle".to_owned(), 1.0)
        ],
        "a fit never exceeds one"
    );
}

#[test]
fn a_score_at_or_above_the_strongest_model_changes_no_bar_or_choice() {
    for quality in [STRONGEST, 5_000.0] {
        for iq in [0.0, 10.0, 50.0, 80.0, 100.0] {
            let (expected, before) = evaluate(iq, 40.0, None);
            let (actual, after) = evaluate(iq, 40.0, Some(quality));
            assert_eq!(after.bar, before.bar);
            assert_eq!(after.quality_scale.unwrap().elo, STRONGEST);
            let (expected, mut actual) = (expected.unwrap(), actual.unwrap());
            actual.score.quality_scale = None;
            assert_eq!(actual, expected, "quality {quality} iq {iq}");
        }
    }
}

#[test]
fn a_model_above_the_scale_pays_the_same_surcharge_as_one_exactly_at_it() {
    let surcharges = |iq: f64, quality: Option<f64>| {
        price_selection_shortlist(request(facts(), iq, 0.0), &config(quality))
            .unwrap()
            .routes
            .into_iter()
            .map(|route| (route.route_key, route.overqualification))
            .collect::<HashMap<_, _>>()
    };
    // At 80 no model can be more than 20 points above the request, on either
    // scale, so nobody pays.
    for quality in [None, Some(2_100.0)] {
        assert!(surcharges(80.0, quality).values().all(|term| *term == 0.0));
    }
    // At 20 a model counted as 100 is 80 points above the request:
    // 0.05 * (2^((80 - 40) / 10) - 1).
    let today = surcharges(20.0, None);
    near(today["p/strongest"], 0.75);
    let fixed = surcharges(20.0, Some(2_100.0));
    near(fixed["p/strongest"], 0.75);
    near(fixed["p/middle"], 0.75);
    assert!(
        today["p/middle"] < 0.3,
        "2150 against 2300 counts as about 82, not 100"
    );
}

#[test]
fn a_refusal_judges_blocked_routes_on_the_fixed_scale_and_records_it() {
    let refuse = |quality| {
        let mut input = request(facts(), 100.0, 0.0);
        let wall = RouteRuntimeState {
            cooldown_until: Some(2_000.0),
            ..Default::default()
        };
        input.runtime_snapshot = Some(ModelRouteStateSnapshot {
            now: 1_000.0,
            by_route: ["strongest", "middle"]
                .map(|model| {
                    (
                        striatum_core::RouteId::from_parts("p", model, None).to_owned_id(),
                        wall.clone(),
                    )
                })
                .into(),
            ..Default::default()
        });
        striatum_core::select_model_route_with_config(
            input,
            &RoutingConfig {
                allow_best_effort: false,
                ..config(quality)
            },
        )
        .unwrap_err()
    };
    let adequate = |error: &NoRouteError| {
        let mut keys = error
            .adequate_blockers
            .keys()
            .map(striatum_core::RouteId::legacy_route_key)
            .collect::<Vec<_>>();
        keys.sort();
        keys
    };
    let today = refuse(None);
    assert_eq!(adequate(&today), ["p/strongest"]);
    assert_eq!(today.quality_scale, None);
    near(today.best_rejected.unwrap().adequacy, 1_900.0 / 2_300.0);
    let fixed = refuse(Some(2_100.0));
    assert_eq!(adequate(&fixed), ["p/middle", "p/strongest"]);
    near(
        fixed.best_rejected.as_ref().unwrap().adequacy,
        1_900.0 / 2_100.0,
    );
    let scale = fixed.quality_scale.unwrap();
    assert_eq!((scale.scale.elo, scale.demand_exponent), (2_100.0, 0.35));
}

#[test]
fn a_panel_class_floor_uses_the_fixed_scale() {
    let panel = |quality| -> SelectedPanel {
        select_panel_with_policy(
            panel_input(facts()),
            &config(quality),
            &ClassPanelPolicy {
                top_k: 3,
                by: PanelOrder::Iq,
                extra: 0,
                extra_by: None,
                floor: Some(90),
            },
        )
        .unwrap()
    };
    let seats = |panel: &SelectedPanel| {
        panel
            .members
            .iter()
            .map(|member| member.legacy_route_key())
            .collect::<Vec<_>>()
    };
    // Floor 90 is 2216.7 against 2300 and 2024.0 against 2100.
    let today = panel(None);
    assert_eq!(seats(&today), ["p/strongest"]);
    let fixed = panel(Some(2_100.0));
    assert_eq!(seats(&fixed), ["p/strongest", "p/middle"]);
    let policy = |panel: &SelectedPanel| serde_json::to_value(&panel.policy).unwrap();
    assert!(policy(&today).get("qualityScale").is_none());
    assert_eq!(
        policy(&fixed)["qualityScale"],
        json!({"elo": 2100.0, "eq": 1600.0, "demandExponent": 0.35})
    );
    assert!(fixed.shortfall.unwrap().detail.contains("2023.97"));
}
