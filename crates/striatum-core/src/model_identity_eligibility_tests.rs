use std::collections::HashSet;

use crate::model_router::CandidateQualityScore;
use crate::{
    select_model_route, select_panel_with_availability, AvailabilitySubstrate, ClassPanelPolicy,
    Confidence, ModelFact, ModelRequirements, ModelScores, PanelClass, PanelSelectionContext,
    PanelSpec, RequiredCapabilities, ScoreProvenance, SelectModelRouteInput, SelectPanelInput,
    DEFAULT_ROUTING_CONFIG,
};

fn colliding_facts() -> Vec<ModelFact> {
    [("team", Some("small"), false), ("team/small", None, true)]
        .into_iter()
        .map(|(model, variant, named_only)| ModelFact {
            provider_id: "p".into(),
            model_id: model.into(),
            variant: variant.map(str::to_owned),
            family: Some(model.into()),
            billing_plane: None,
            auth_methods: None,
            login_methods_documented: false,
            scores: ModelScores {
                elo: 1600.0,
                eq: 1500.0,
                speed: 80.0,
            },
            context_window: Some(200_000.0),
            max_output_tokens: Some(32_000),
            cost_tier: None,
            cost_per_m_tok_out: Some(2.0),
            input_rate: Some(1.0),
            cache_read_rate: None,
            cache_write_rate: None,
            reasoning_rate: None,
            supports_vision: None,
            supports_tool_use: None,
            prompt_defaults: None,
            confidence: Confidence::Curated,
            notes: None,
            speed_multiplier: None,
            speed_is_fleet_median: false,
            decommissioned: false,
            subscription_multiplier: None,
            score_provenance: ScoreProvenance::Curated,
            eq_source: None,
            upstream_status: None,
            model_type: Some("chat".into()),
            model_kind: None,
            mode_of: None,
            named_only,
        })
        .collect()
}

fn assert_separate_eligibility(candidates: &[CandidateQualityScore]) {
    let eligibility = |model| {
        let candidate = candidates
            .iter()
            .find(|row| row.model == model)
            .expect("reported row");
        assert_eq!(candidate.route_key, "p/team/small");
        candidate.eligible
    };
    assert!(eligibility("p/team"));
    assert!(
        !eligibility("p/team/small"),
        "the named-only row inherited eligibility from a different route"
    );
}

#[test]
fn core_eligibility_does_not_follow_a_colliding_route_key() {
    let facts = colliding_facts();
    let choose = |available_models| {
        select_model_route(SelectModelRouteInput {
            target_agent: "worker".into(),
            target_is_head: false,
            requirements: ModelRequirements { iq: 0.0, eq: 0.0 },
            available_models,
            facts: facts.clone(),
            runtime_snapshot: None,
            exclude_route_keys: Vec::new(),
            computed_operator_exclusions: Vec::new(),
            operator_exclude_keys: Vec::new(),
            required_capabilities: Some(RequiredCapabilities {
                min_context: Some(0.0),
                ..Default::default()
            }),
            is_subscription_route: None,
            min_best_effort_adequacy: None,
            prefer_prompt_cache: false,
            providers_without_prompt_cache: HashSet::new(),
            providers_without_cache_write_reports: HashSet::new(),
        })
    };
    // Offering only team/small must not make team at effort small available.
    let refused = choose([facts[1].route_id()].into_iter().collect()).unwrap_err();
    assert_eq!(
        refused.reason,
        crate::model_router::RouteFailureReason::NoAvailableModel
    );
    let chosen = choose(facts.iter().map(ModelFact::route_id).collect())
        .expect("the effort route is available");
    assert_eq!(chosen.model.model_id, "team");
    assert_separate_eligibility(&chosen.score.candidates);
}

#[test]
fn panel_eligibility_does_not_follow_a_colliding_route_key() {
    let class = PanelClass::Audit;
    let facts = colliding_facts();
    let panel = select_panel_with_availability(
        SelectPanelInput {
            package_tokens: None,
            panel_spec: PanelSpec {
                class,
                temperature_spread: None,
            },
            available_models: facts.iter().map(ModelFact::route_id).collect(),
            facts,
            runtime_snapshot: None,
            exclude_route_keys: Vec::new(),
            computed_operator_exclusions: Vec::new(),
            operator_exclude_keys: Vec::new(),
            required_capabilities: None,
            availability_substrate: AvailabilitySubstrate::Host,
            availability_label: "host".into(),
            is_subscription_route: None,
        },
        &DEFAULT_ROUTING_CONFIG,
        &ClassPanelPolicy {
            floor: None,
            ..ClassPanelPolicy::default_for_class(class)
        },
        &PanelSelectionContext::default(),
        &Default::default(),
    )
    .expect("the effort route can sit");
    assert_eq!(panel.members.len(), 1);
    assert_separate_eligibility(&panel.candidates);
}
