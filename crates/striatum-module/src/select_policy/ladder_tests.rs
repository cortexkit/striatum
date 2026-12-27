use super::{apply_explicit_variant, select_in_order, LadderEntry};
use crate::config_policy::{ConsumerLadderSource, ConsumerMode, ConsumerPolicy};
use striatum_core::model_router::{select_model_route, NoRouteError, SelectedModelRoute};
use striatum_core::{
    ModelFact, ModelRouteStateSnapshot, RouteId, RouteRuntimeState, RouteSet, SelectModelRouteInput,
};

fn fact(provider: &str, model: &str, effort: Option<&str>) -> ModelFact {
    let mut row = crate::tests::fact(provider, model);
    row.variant = effort.map(str::to_owned);
    row
}

fn run_order(
    names: &[&str],
    operator: bool,
    facts: &[ModelFact],
    walls: &[(&ModelFact, f64)],
    mut observe: impl FnMut(&RouteSet, &Result<SelectedModelRoute, NoRouteError>),
) -> Result<SelectedModelRoute, NoRouteError> {
    let policy = ConsumerPolicy {
        mode: Some(ConsumerMode::Ladder),
        ladder: Some(names.iter().map(|name| (*name).to_owned()).collect()),
        ladder_source: Some(if operator {
            ConsumerLadderSource::OperatorSettings
        } else {
            ConsumerLadderSource::Request
        }),
        ..Default::default()
    };
    let available = facts.iter().map(ModelFact::route_id).collect();
    let ladder: Vec<_> = names
        .iter()
        .map(|name| LadderEntry::resolve(name, facts, operator, false))
        .collect();
    let snapshot = ModelRouteStateSnapshot {
        now: 100.0,
        by_route: walls
            .iter()
            .map(|(fact, until)| {
                (
                    fact.route_id().to_owned_id(),
                    RouteRuntimeState {
                        cooldown_until: Some(*until),
                        ..Default::default()
                    },
                )
            })
            .collect(),
        ..Default::default()
    };
    select_in_order(&available, &policy, facts, &ladder, |only, variant, _| {
        let mut input = SelectModelRouteInput {
            target_agent: "worker".into(),
            target_is_head: false,
            requirements: striatum_core::ModelRequirements { iq: 10.0, eq: 0.0 },
            available_models: only.clone(),
            facts: facts.to_vec(),
            runtime_snapshot: Some(snapshot.clone()),
            exclude_route_keys: Vec::new(),
            computed_operator_exclusions: Vec::new(),
            operator_exclude_keys: Vec::new(),
            required_capabilities: None,
            is_subscription_route: None,
            min_best_effort_adequacy: None,
            prefer_prompt_cache: false,
            providers_without_prompt_cache: Default::default(),
            providers_without_cache_write_reports: Default::default(),
        };
        apply_explicit_variant(&mut input, variant);
        let result = select_model_route(input);
        observe(only, &result);
        result
    })
}

#[test]
fn operator_collision_tries_only_the_full_model_and_carries_only_its_refusal() {
    let facts = [
        fact("p", "team", Some("small")),
        fact("p", "team/small", None),
        fact("q", "next", None),
    ];
    let effort = facts[0].route_id();
    let full_model = facts[1].route_id();
    let mut calls = 0;
    let mut first_probe = None;
    let result = run_order(
        &["p/team/small", "q/next"],
        true,
        &facts,
        &[(&facts[0], 200.0), (&facts[1], 300.0)],
        |only, result| {
            calls += 1;
            if calls == 1 {
                let failure = result.as_ref().unwrap_err();
                first_probe = Some((
                    only.exact().count(),
                    only.contains(effort),
                    failure.earliest_reset,
                ));
            }
        },
    )
    .unwrap();
    assert_eq!(calls, 2);
    assert_eq!(result.route_id.as_view(), facts[2].route_id());
    let carried: Vec<_> = result
        .rejected
        .iter()
        .filter(|row| row.reason == "cooldown_active")
        .collect();
    assert_eq!(
        (first_probe, carried.len()),
        (Some((1, false, Some(300.0))), 1),
        "operator entry must try, recover and carry the refusal of only the full model"
    );
    assert_eq!(carried[0].route_id.as_view(), full_model);
    assert!(carried[0].detail.as_ref().unwrap().contains("until_ms=300"));
}

#[test]
fn operator_name_without_the_full_model_tries_the_matching_effort() {
    let facts = [fact("p", "team", Some("small"))];
    let result = run_order(&["p/team/small"], true, &facts, &[], |only, _| {
        assert_eq!(
            only.exact().map(RouteId::as_view).collect::<Vec<_>>(),
            [facts[0].route_id()]
        );
    })
    .unwrap();
    assert_eq!(result.route_id.as_view(), facts[0].route_id());
}

#[test]
fn raw_ladder_name_tries_both_renderings() {
    let facts = [
        fact("p", "team", Some("small")),
        fact("p", "team/small", None),
    ];
    let result = run_order(
        &["p/team/small"],
        false,
        &facts,
        &[(&facts[1], 300.0)],
        |only, _| {
            assert_eq!(only.exact().count(), 2);
            assert!(facts
                .iter()
                .all(|fact| only.contains_exact(fact.route_id())));
        },
    )
    .unwrap();
    assert_eq!(result.route_id.as_view(), facts[0].route_id());
}

#[test]
fn operator_effort_only_model_stays_out_of_the_base_row_recovery_gate() {
    let facts = [fact("p", "team", Some("large")), fact("q", "next", None)];
    let entry = LadderEntry::resolve("p/team:large", &facts, true, false).unwrap();
    assert!(!entry.permits_recovery(facts[0].route_id()));
    let result = run_order(&["p/team:large"], true, &facts, &[], |only, _| {
        assert!(only.contains_exact(facts[0].route_id()));
    })
    .unwrap();
    assert_eq!(
        result.route_id.as_view(),
        RouteId::from_parts("p", "team", Some("large"))
    );
}

#[test]
fn declared_ladder_recovery_uses_the_parsed_base_spelling_exactly() {
    let facts = [
        fact("p", "team/small", None),
        fact("p", "team", Some("small")),
        fact("p", "team/small", Some("low")),
    ];
    for classifier in [false, true] {
        let entry = LadderEntry::resolve("p/team/small:high", &facts, false, classifier).unwrap();
        assert_eq!(
            facts
                .each_ref()
                .map(|fact| entry.permits_recovery(fact.route_id())),
            [true, true, false],
            "only exact renderings of the parsed base spelling enter recovery"
        );
        assert!(facts
            .iter()
            .all(|fact| !entry.target.names_route(fact.route_id())));
        assert_eq!(entry.variant(), None);
    }
}

#[test]
fn declared_ladder_keeps_a_literal_colon_model_whole() {
    let facts = [fact("p", "team", None), fact("p", "team:high", None)];
    let entry = LadderEntry::resolve("p/team:high", &facts, false, false).unwrap();
    assert!(!entry.permits_recovery(facts[0].route_id()));
    assert!(entry.permits_recovery(facts[1].route_id()));
    assert!(!entry.target.names_route(facts[0].route_id()));
    assert!(entry.target.names_route(facts[1].route_id()));
    assert_eq!(entry.variant(), None);
}
