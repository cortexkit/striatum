use super::*;
use striatum_core::slot_saturation::{ConcurrencySlotState, ConcurrencySlots};
use striatum_core::{AvailabilityRejections, RouteId, SelectedModelRoute};

fn row(provider: &str, model: &str, effort: Option<&str>, price: f64) -> ModelFact {
    fact(FactBuilder {
        provider_id: provider.into(),
        model_id: model.into(),
        variant: effort.map(str::to_owned),
        scores: scores(1_800.0, 1_800.0, 50.0),
        cost_per_m_tok_out: Some(price),
        ..Default::default()
    })
}

fn exact(
    selected: &SelectedModelRoute,
    provider: &str,
    model: &str,
    effort: Option<&str>,
    capacity: &str,
) {
    assert_eq!(selected.model.provider_id, provider);
    assert_eq!(selected.model.model_id, model);
    assert_eq!(
        selected.route_id.as_view(),
        RouteId::from_parts(provider, model, effort)
    );
    assert_eq!(selected.route_id.capacity().legacy_capacity_key(), capacity);
    assert_eq!(selected.prompt_params.variant.as_deref(), effort);
}

fn pick(
    facts: Vec<ModelFact>,
    slots: Option<&ConcurrencySlots>,
    profiles: &RouteTaskProfiles,
) -> SelectedModelRoute {
    select_model_route_with_profiles(
        input(facts, req(40.0, 0.0), Extra::default()),
        &term_off(),
        slots,
        &[],
        &AvailabilityRejections::default(),
        profiles,
    )
    .unwrap()
}

#[test]
fn identity_ranking_colliding_routes_break_full_ties_structurally() {
    let graded = row("p", "team", Some("small"), 4.0);
    let nested = row("p", "team/small", None, 4.0);
    for pair in [[graded.clone(), nested.clone()], [nested, graded]] {
        let selected = pick(Vec::from(pair), None, &RouteTaskProfiles::new());
        exact(&selected, "p", "team", Some("small"), "p/team");
        assert_eq!(selected.route_id.legacy_route_key(), "p/team/small");
    }
}

#[test]
fn identity_ranking_uses_legacy_bytes_before_structural_order() {
    let bare = row("p", "a-b", None, 4.0);
    let graded = row("p", "a", Some("z"), 4.0);
    for pair in [[bare.clone(), graded.clone()], [graded, bare]] {
        exact(
            &pick(Vec::from(pair), None, &RouteTaskProfiles::new()),
            "p",
            "a-b",
            None,
            "p/a-b",
        );
    }
    let bare = row("acme", "m", None, 4.0);
    let dashed = row("acme-x", "m", None, 4.0);
    for pair in [[bare.clone(), dashed.clone()], [dashed, bare]] {
        let selected = pick(Vec::from(pair), None, &RouteTaskProfiles::new());
        exact(&selected, "acme-x", "m", None, "acme-x/m");
        assert_eq!(selected.score.candidates[0].route_key, "acme-x/m");
        assert_eq!(selected.score.candidates[1].route_key, "acme/m");
    }
}

#[test]
fn identity_ranking_slots_share_efforts_but_not_colliding_capacities() {
    for prefer_graded in [false, true] {
        let (graded_price, nested_price) = if prefer_graded {
            (3.0, 5.0)
        } else {
            (5.0, 3.0)
        };
        let graded = row("p", "team", Some("small"), graded_price);
        let nested = row("p", "team/small", None, nested_price);
        let (full, open) = if prefer_graded {
            (&graded, &nested)
        } else {
            (&nested, &graded)
        };
        let profiles = RouteTaskProfiles::new();
        let ranked = pick(vec![graded.clone(), nested.clone()], None, &profiles);
        assert_eq!(ranked.route_id.as_view(), full.route_id());
        let full_key = if prefer_graded {
            "p/team"
        } else {
            "p/team/small"
        };
        let slot = ConcurrencySlotState {
            key: full_key.into(),
            running: 2,
            limit: 2,
            queued: 3,
        };
        let slots = ConcurrencySlots::new([slot.clone()]);
        let selected = pick(
            vec![graded.clone(), nested.clone()],
            Some(&slots),
            &profiles,
        );
        if prefer_graded {
            exact(&selected, "p", "team/small", None, "p/team/small");
        } else {
            exact(&selected, "p", "team", Some("small"), "p/team");
        }
        assert_eq!(selected.route_id.as_view(), open.route_id());
        assert_eq!(selected.route_id.legacy_route_key(), "p/team/small");
        assert_slot_bytes(&selected, &slot);

        if prefer_graded {
            let sibling = row("p", "team", Some("large"), 4.0);
            let selected = pick(vec![graded, sibling, nested], Some(&slots), &profiles);
            exact(&selected, "p", "team/small", None, "p/team/small");
            let skipped = selected.slot_saturation.unwrap().skipped;
            assert_eq!(skipped.len(), 2);
            assert_eq!(skipped[1].route_id.legacy_route_key(), "p/team/large");
            assert_eq!(skipped[1].slot, slot);
        }
    }
}

fn assert_slot_bytes(selected: &SelectedModelRoute, slot: &ConcurrencySlotState) {
    let skipped = &selected.slot_saturation.as_ref().unwrap().skipped;
    assert_eq!(skipped.len(), 1);
    assert_eq!(skipped[0].route_id.legacy_route_key(), "p/team/small");
    assert_eq!(&skipped[0].slot, slot);
}

fn profile_key(row: &ModelFact) -> RouteId {
    row.route_id().to_owned_id()
}

#[test]
fn identity_ranking_exact_profiles_and_scores_do_not_cross_the_collision() {
    let graded = row("p", "team", Some("small"), 4.0);
    let mut nested = row("p", "team/small", None, 4.0);
    nested.scores.elo = 1_950.0;
    for (graded_output, nested_output) in [(200.0, 1_200.0), (1_200.0, 200.0)] {
        let profile = |tokens| TaskProfile {
            tokens: TokenVector {
                output_excluding_reasoning: tokens,
                ..Default::default()
            },
            level: ProfileLevel::OwnCell,
            task_count: 20,
            own_task_count: 20,
            own_weight: 1.0,
            keeps_tokenizer: true,
        };
        let profiles = [
            (profile_key(&graded), profile(graded_output)),
            (profile_key(&nested), profile(nested_output)),
        ]
        .into_iter()
        .collect();
        let selected = pick(vec![nested.clone(), graded.clone()], None, &profiles);
        if graded_output < nested_output {
            exact(&selected, "p", "team", Some("small"), "p/team");
        } else {
            exact(&selected, "p", "team/small", None, "p/team/small");
        }
        assert_eq!(selected.route_id.legacy_route_key(), "p/team/small");
        assert_eq!(
            selected
                .score
                .objective
                .task_pricing
                .unwrap()
                .profile
                .unwrap()
                .tokens
                .output_excluding_reasoning,
            200.0
        );
        for (capacity, elo) in [("p/team", 1_800.0), ("p/team/small", 1_950.0)] {
            let row = selected
                .score
                .candidates
                .iter()
                .find(|row| row.model == capacity)
                .unwrap();
            assert_eq!(row.route_key, "p/team/small");
            assert_eq!(row.elo, elo);
            assert!(row.eligible);
        }
    }
}

#[test]
fn identity_ranking_selected_route_wire_keeps_admitted_key_and_sent_effort_separate() {
    #[derive(serde::Serialize)]
    #[serde(rename_all = "camelCase")]
    struct LegacySelected<'a> {
        model: &'a striatum_core::SelectedModel,
        route_key: &'static str,
        capacity_key: &'static str,
        score: &'a striatum_core::model_router::SelectedRouteScore,
        prompt_params: &'a striatum_core::PromptParams,
        rejected: &'a [striatum_core::model_router::RejectedRoute],
        explanation: &'a [String],
        below_floor: Option<&'a striatum_core::model_router::BelowFloorWarning>,
        priced_with_basket: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        slot_saturation: Option<&'a striatum_core::slot_saturation::SlotSaturation>,
    }

    for (effort, slots) in [
        ("low", None),
        (
            "high",
            Some(ConcurrencySlots::new([ConcurrencySlotState {
                key: "p/team".into(),
                running: 1,
                limit: 1,
                queued: 0,
            }])),
        ),
    ] {
        let mut base = row("p", "team", None, 4.0);
        base.prompt_defaults = Some(ModelPromptDefaults {
            variant: Some(effort.into()),
            ..Default::default()
        });
        let selected = pick(vec![base], slots.as_ref(), &RouteTaskProfiles::new());
        assert_eq!(
            selected.route_id.as_view(),
            RouteId::from_parts("p", "team", None)
        );
        assert_eq!(selected.prompt_params.variant.as_deref(), Some(effort));
        assert_eq!(selected.slot_saturation.is_some(), slots.is_some());
        let legacy = LegacySelected {
            model: &selected.model,
            route_key: "p/team",
            capacity_key: "p/team",
            score: &selected.score,
            prompt_params: &selected.prompt_params,
            rejected: &selected.rejected,
            explanation: &selected.explanation,
            below_floor: selected.below_floor.as_ref(),
            priced_with_basket: selected.priced_with_basket,
            slot_saturation: selected.slot_saturation.as_ref(),
        };
        assert_eq!(
            serde_json::to_string(&selected).unwrap(),
            serde_json::to_string(&legacy).unwrap()
        );
    }
}
