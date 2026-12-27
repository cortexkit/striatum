use super::*;
use crate::routing_v1::{efforts::Diagnostics, panels_tests::in_memory_fact};
use striatum_core::model_router::{evaluate_model_route_with_profiles, RejectedRoute};
use striatum_core::{ModelRequirements, SelectModelRouteInput};

const CONSUMER: &str = "preview-task";
const SHARED_NAME: &str = "p/team/small";

fn siblings() -> [ModelFact; 2] {
    let mut effort = in_memory_fact("p", "team", Some("small"));
    let mut literal = in_memory_fact("p", "team/small", None);
    for (fact, price) in [(&mut effort, 2.0), (&mut literal, 5.0)] {
        fact.billing_plane = None;
        fact.cost_per_m_tok_out = Some(price);
        assert_eq!(fact.route_id().legacy_route_key(), SHARED_NAME);
    }
    assert_ne!(effort.route_id(), literal.route_id());
    [effort, literal]
}

fn rejected(fact: &ModelFact, reason: &str) -> RejectedRoute {
    RejectedRoute {
        route_id: fact.route_id().to_owned_id(),
        reason: reason.into(),
        detail: None,
        credential_ids: Vec::new(),
    }
}

#[test]
fn unverified_count_keeps_the_same_named_sibling_that_reached_quality() {
    let [effort, literal] = siblings();
    for (blocked, reached) in [(&effort, &literal), (&literal, &effort)] {
        let diagnostics = Diagnostics {
            minimum_unverified: [effort.route_id(), literal.route_id()]
                .map(|route| route.to_owned_id())
                .into(),
            ..Default::default()
        };
        let mut evidence = SweepEvidence::default();
        assert_eq!(evidence.minimum_unverified_count(&diagnostics), 2);
        evidence.scoring.excluded = vec![
            rejected(blocked, "cooldown_active"),
            rejected(reached, "below_floor"),
        ];
        assert_eq!(evidence.minimum_unverified_count(&diagnostics), 1);
    }
}

#[test]
fn operator_exclusion_reads_the_billing_of_its_own_fact() {
    let [free, paid] = siblings();
    let operator = LiveConfig::default();
    for facts in [[free.clone(), paid.clone()], [paid.clone(), free.clone()]] {
        let mut evidence = SweepEvidence::default();
        evidence.scoring.excluded = vec![
            rejected(&free, REASON_EXCLUDED_BY_OPERATOR),
            rejected(&paid, REASON_AFTER_PLANS),
        ];
        evidence.annotate(
            &operator,
            CONSUMER,
            &facts,
            &HashSet::new(),
            &[free.route_id().to_owned_id()].into(),
            &RouteSet::default(),
        );
        assert_eq!(
            evidence.exclusion_rows(&operator, CONSUMER, false),
            [
                json!({"route": SHARED_NAME, "reason": REASON_EXCLUDED_BY_OPERATOR, "setting": "built_in"}),
                json!({"route": SHARED_NAME, "reason": REASON_AFTER_PLANS, "setting": "/paid_keys"}),
            ]
        );
    }
}

#[test]
fn operator_prefix_setting_uses_the_last_actual_denial_in_fact_order() {
    use crate::config_policy::EntityPolicy;

    let operator = LiveConfig::default()
        .with_rules_at(
            "p/team",
            EntityPolicy {
                pin_only_for: Some(vec![CONSUMER.into()]),
                ..Default::default()
            },
        )
        .with_rules_at(
            SHARED_NAME,
            EntityPolicy {
                pin_only_for: Some(Vec::new()),
                ..Default::default()
            },
        );
    let shorter = in_memory_fact("p", "team", None);
    let [longer, allowed] = siblings();
    let child = in_memory_fact("p", "team/small/deep", None);
    let same_name = in_memory_fact("p", "team/small", Some("deep"));
    assert_eq!(child.route_id().legacy_route_key(), "p/team/small/deep");
    assert_eq!(same_name.route_id().legacy_route_key(), "p/team/small/deep");
    assert_ne!(child.route_id(), same_name.route_id());

    let free = [longer.route_id(), same_name.route_id()]
        .map(|route| route.to_owned_id())
        .into();
    for (first, second, setting) in [
        (&shorter, &longer, "built_in"),
        (&longer, &shorter, "/models/p~1team/pin_only_for"),
    ] {
        // The permitted sibling follows its denied sibling under the longer
        // prefix. The free route that spells exactly like the child is not
        // an ancestor, even though it comes last and would be denied.
        let facts = [first, second, &allowed, &child, &same_name].map(ModelFact::clone);
        let mut evidence = SweepEvidence::default();
        evidence.scoring.excluded = vec![rejected(&child, REASON_EXCLUDED_BY_OPERATOR)];
        evidence.annotate(
            &operator,
            CONSUMER,
            &facts,
            &HashSet::new(),
            &free,
            &RouteSet::default(),
        );
        assert_eq!(
            evidence.exclusion_rows(&operator, CONSUMER, false),
            [
                json!({"route": "p/team/small/deep", "reason": REASON_EXCLUDED_BY_OPERATOR, "setting": setting})
            ]
        );
    }
}

#[test]
fn after_plans_setting_does_not_label_the_same_named_siblings_backoff() {
    let facts = siblings();
    let operator = LiveConfig::default();
    let mut evidence = SweepEvidence::default();
    evidence.scoring.excluded = vec![
        rejected(&facts[0], REASON_AFTER_PLANS),
        rejected(&facts[1], "backoff_active"),
    ];
    evidence.annotate(
        &operator,
        CONSUMER,
        &facts,
        &HashSet::new(),
        &HashSet::new(),
        &RouteSet::default(),
    );
    assert_eq!(
        evidence.exclusion_rows(&operator, CONSUMER, false),
        [
            json!({"route": SHARED_NAME, "reason": REASON_AFTER_PLANS, "setting": "/paid_keys"}),
            json!({"route": SHARED_NAME, "reason": "backoff_active"}),
        ]
    );
}

#[test]
fn keyless_adequate_route_does_not_relabel_its_same_named_paid_sibling() {
    let facts = siblings();
    let mut available_models = RouteSet::default();
    for fact in &facts {
        available_models.insert_row(fact.route_id());
    }
    let mut evidence = SweepEvidence::default();
    evaluate_model_route_with_profiles(
        SelectModelRouteInput {
            target_agent: CONSUMER.into(),
            target_is_head: false,
            requirements: ModelRequirements { iq: 1.0, eq: 0.0 },
            available_models,
            facts: facts.to_vec(),
            runtime_snapshot: None,
            exclude_route_keys: vec![],
            operator_exclude_keys: vec![],
            computed_operator_exclusions: vec![],
            required_capabilities: None,
            is_subscription_route: None,
            min_best_effort_adequacy: None,
            prefer_prompt_cache: false,
            providers_without_prompt_cache: Default::default(),
            providers_without_cache_write_reports: Default::default(),
        },
        &Default::default(),
        None,
        &[],
        &Default::default(),
        &Default::default(),
        Some(&mut evidence.scoring),
    )
    .unwrap();
    let mut expected = serde_json::to_value(&evidence.scoring.adequate).unwrap();
    let rows = expected.as_array_mut().unwrap();
    let mut rates = Vec::new();
    for row in rows {
        assert_eq!(row["route"], SHARED_NAME);
        assert_eq!(row["billing"], "pay_per_token");
        let rate = row["rates_per_mtok"]["output"].as_f64().unwrap();
        rates.push(rate);
        if rate == 2.0 {
            row["billing"] = json!("free");
        }
    }
    rates.sort_by(f64::total_cmp);
    assert_eq!(rates, [2.0, 5.0]);
    evidence.annotate(
        &LiveConfig::default(),
        CONSUMER,
        &facts,
        &[facts[0].route_id().to_owned_id()].into(),
        &HashSet::new(),
        &RouteSet::default(),
    );
    assert_eq!(json!(evidence.scoring.adequate), expected);
}

#[test]
fn operator_text_matches_both_siblings_but_not_a_case_change_or_serving_alias() {
    let [effort, literal] = siblings();
    let case = in_memory_fact("p", "Team/small", None);
    let mut facts = vec![effort, literal, case];
    striatum_core::score_alias::append_alias_rows(
        &mut facts,
        &[("alias".into(), "p".into())].into(),
    );
    let operator = LiveConfig::default().with_rules_at(
        SHARED_NAME,
        crate::config_policy::EntityPolicy {
            pin_only: Some(true),
            ..Default::default()
        },
    );
    let mut evidence = SweepEvidence::default();
    evidence.scoring.excluded = facts
        .iter()
        .enumerate()
        .map(|(index, fact)| {
            rejected(
                fact,
                if index < 2 {
                    REASON_EXCLUDED_BY_OPERATOR
                } else {
                    "below_floor"
                },
            )
        })
        .collect();
    evidence.annotate(
        &operator,
        CONSUMER,
        &facts,
        &HashSet::new(),
        &HashSet::new(),
        &RouteSet::default(),
    );
    let rows = evidence.exclusion_rows(&operator, CONSUMER, false);
    assert_eq!(rows.len(), 6);
    let expected_setting = "/models/p~1team~1small/pin_only";
    assert_eq!(rows[0]["setting"], expected_setting);
    assert_eq!(rows[1], rows[0]);
    for (row, key) in rows[2..].iter().zip([
        "p/Team/small",
        "alias/team/small",
        "alias/team/small",
        "alias/Team/small",
    ]) {
        assert_eq!(*row, json!({"route": key, "reason": "below_floor"}));
    }
}

#[test]
fn alias_colon_pin_keeps_the_literal_model_ahead_of_explicit_effort_fallback() {
    use crate::work_model_pin::parse_pin_parts;

    let mut facts = vec![
        in_memory_fact("p", "team:size", Some("high")),
        in_memory_fact("p", "team:size:high", None),
    ];
    striatum_core::score_alias::append_alias_rows(
        &mut facts,
        &[("alias".into(), "p".into())].into(),
    );
    let pin = "alias/team:size:high";
    assert_eq!(
        parse_pin_parts(pin, &facts),
        Some(RouteId::from_parts("alias", "team:size:high", None)),
    );
    facts.retain(|fact| !(fact.provider_id == "alias" && fact.model_id == "team:size:high"));
    // The catalog provider still has the literal name, but it doesn't own
    // this serving provider's pin once the literal alias row is absent.
    assert_eq!(
        parse_pin_parts(pin, &facts),
        Some(RouteId::from_parts("alias", "team:size", Some("high"))),
    );
}
