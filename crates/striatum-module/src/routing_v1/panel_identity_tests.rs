use super::super::{conformance_tests, panels_tests, select};
use super::in_memory_tests::{colliding_facts, inputs, rank, rank_with_standing, request, Fixture};
use super::*;
use cortexkit_role_routing::select::{RouteRef, RunnerRef};
use striatum_core::ModelFact;

fn standing_seat(fact: &ModelFact, effort: Option<&str>) -> PanelSeat {
    let route = RouteRef {
        provider: fact.provider_id.clone(),
        model: fact.model_id.clone(),
        variant: effort.map(str::to_owned),
    };
    let answer = SelectAnswer::new(
        "standing".to_owned(),
        route.clone(),
        RunnerRef::new("example-runner".to_owned(), route),
        200_000,
        32_000,
        1,
        "standing fixture".to_owned(),
    );
    let mut seat = PanelSeat::new(0, PanelPhase::Top, answer);
    seat.family = fact.family.clone();
    seat
}

#[test]
fn canonical_id_belongs_to_only_the_catalog_row_that_supplied_it() {
    let fixture = Fixture::new();
    let deps = fixture.deps();
    let facts = colliding_facts();
    let shared = inputs(&deps, &facts);
    let accounts = crate::account_selection::Sweep::capture(deps.store).unwrap();
    let dry = DryRun {
        accounts: &accounts,
        inputs: &shared,
        profile_lookup: &select::live_profile_lookup,
    };
    let request = request();
    let history = BTreeSet::new();
    let ids = || {
        // Only the literal team/small catalog row supplied this ID.
        Ok(HashMap::from([(
            facts[1].route_id().to_owned_id(),
            "example-canonical".into(),
        )]))
    };
    let (panel, _, _) = rank(&request, &history, &deps, &dry, &facts, ids);
    assert_eq!(
        panel.members.len(),
        2,
        "the two model families do not share a canonical ID"
    );
    for (standing, remaining) in [(0, 1), (1, 0)] {
        let seat = standing_seat(&facts[standing], facts[standing].variant.as_deref());
        let (panel, rejected, _) =
            rank_with_standing(&request, &history, &[&seat], &deps, &dry, &facts, ids);
        assert_eq!(panel.members.len(), 1);
        assert_eq!(
            panel.members[0].route_id.as_view(),
            facts[remaining].route_id()
        );
        assert!(!rejected.iter().any(|r| r.cause.reason == "model_duplicate"));
    }
    let (panel, _, _) = rank(&request, &history, &deps, &dry, &facts, || {
        Ok(facts
            .iter()
            .map(|fact| (fact.route_id().to_owned_id(), "example-canonical".into()))
            .collect())
    });
    assert_eq!(
        panel.members.len(),
        1,
        "routes that share the ID cannot both sit"
    );
}

#[test]
fn canonical_id_of_reloaded_seat_comes_from_its_ungraded_catalog_row() {
    let fixture = Fixture::new();
    let deps = fixture.deps();
    let facts = [
        panels_tests::in_memory_fact("p", "m", None),
        panels_tests::in_memory_fact("q", "m2", None),
    ];
    let runner = &fixture.harness.operator_config().v1_runners()[0].module;
    conformance_tests::publish_runner_serves(
        &mut fixture.credentials.lock().unwrap(),
        runner,
        &json!({"generation":"standing-seat","entries":[
            {"provider":"p","models":["m"],"login":"none"},
            {"provider":"q","models":["m2"],"login":"none"}
        ]}),
    );
    let shared = inputs(&deps, &facts);
    let accounts = crate::account_selection::Sweep::capture(deps.store).unwrap();
    let dry = DryRun {
        accounts: &accounts,
        inputs: &shared,
        profile_lookup: &select::live_profile_lookup,
    };
    let request = request();
    let seat = standing_seat(&facts[0], Some("high"));
    assert_eq!(seat.answer.route.pin(), "p/m:high");
    let state = StoredPanel {
        request: request.clone(),
        answer: SelectPanelAnswer::new(
            "standing-panel",
            answer_policy(
                &request,
                scoring::ClassPanelPolicy::default_for_class(scoring::PanelClass::Audit),
            ),
            vec![seat],
        ),
        history: BTreeSet::from(["p/m".into()]),
        served_history: BTreeSet::from(["p/m:high".into()]),
        binding: None,
    };
    let state: StoredPanel = serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
    let (_, rejected, _) = rank_with_standing(
        &state.request,
        &state.served_history,
        &[&state.answer.seats[0]],
        &deps,
        &dry,
        &facts,
        || {
            Ok(facts
                .iter()
                .map(|fact| (fact.route_id().to_owned_id(), "example-canonical".into()))
                .collect())
        },
    );
    assert!(rejected
        .iter()
        .any(|r| r.cause.model == "q/m2" && r.cause.reason == "model_duplicate"));
}

fn rank_with_metered_row(facts: &[ModelFact]) -> (scoring::SelectedPanel, Vec<Rejected>) {
    let fixture = Fixture::new();
    fixture
        .harness
        .edit_config(|c| c["providers"]["p"] = json!({}));
    let deps = fixture.deps();
    let api = crate::broca_credentials::BrocaCredentials::api_test_credentials(facts);
    let mut credentials = fixture.credentials.lock().unwrap();
    credentials.apply_listing(
        &cortexkit_claustrum_client::ScopedCredentialListing {
            view: "in-memory-panel".into(),
            credentials: api.listed_credentials().to_vec(),
            ..Default::default()
        },
        super::super::now_ms(),
    );
    let runner = &fixture.harness.operator_config().v1_runners()[0].module;
    conformance_tests::publish_fixture_models(&mut credentials, runner, facts, false);
    drop(credentials);

    let shared = inputs(&deps, facts);
    let accounts = crate::account_selection::Sweep::capture(deps.store).unwrap();
    let dry = DryRun {
        accounts: &accounts,
        inputs: &shared,
        profile_lookup: &select::live_profile_lookup,
    };
    let (panel, rejected, _) = rank(&request(), &BTreeSet::new(), &deps, &dry, facts, || {
        Ok(HashMap::new())
    });
    (panel, rejected)
}

fn meter(fact: &mut ModelFact) {
    use striatum_core::billing::{BillingPlane, BillingRate};
    fact.billing_plane = Some(BillingPlane {
        provider_id: "p".into(),
        auth_method: "apikey".into(),
        kind: "upstream".into(),
        selection_reason: "metered fixture".into(),
        rates: [("rate.output".into(), BillingRate::Priced { rate: 1.0 })].into(),
    });
}

fn assert_computed_exclusion_isolated(metered_index: usize) {
    let mut facts = colliding_facts();
    facts[0].context_window = Some(120_000.0);
    meter(&mut facts[metered_index]);
    let (panel, rejected) = rank_with_metered_row(&facts);
    let reasons: Vec<_> = rejected.iter().map(|r| r.cause.reason.as_str()).collect();
    assert_eq!(
        reasons,
        ["excluded_by_operator"],
        "only the metered row requires a pin"
    );
    assert_eq!(panel.members.len(), 1);
    assert_eq!(
        panel.members[0].context_window,
        facts[1 - metered_index].context_window.map(|w| w as u64)
    );
}

#[test]
fn computed_exclusion_of_effort_does_not_remove_the_literal_path() {
    assert_computed_exclusion_isolated(0);
}

#[test]
fn computed_exclusion_of_literal_path_does_not_remove_the_effort() {
    assert_computed_exclusion_isolated(1);
}

#[test]
fn computed_base_exclusion_still_covers_a_longer_model_id() {
    let mut facts = colliding_facts();
    facts[0].variant = None;
    meter(&mut facts[0]);
    let (panel, rejected) = rank_with_metered_row(&facts);
    assert!(panel.members.is_empty());
    let causes: Vec<_> = rejected
        .iter()
        .map(|r| (r.cause.model.as_str(), r.cause.reason.as_str()))
        .collect();
    assert_eq!(
        causes,
        [
            ("p/team", "excluded_by_operator"),
            ("p/team/small", "excluded_by_operator")
        ]
    );
}

#[test]
fn package_cause_uses_the_window_of_its_own_capacity() {
    let fixture = Fixture::new();
    let deps = fixture.deps();
    let [effort, mut path] = colliding_facts();
    path.context_window = Some(50_000.0);
    let mut request = request();
    request.package_tokens = Some(70_000);
    let mut windows = Vec::new();
    for facts in [[path.clone(), effort.clone()], [effort, path]] {
        let shared = inputs(&deps, &facts);
        let accounts = crate::account_selection::Sweep::capture(deps.store).unwrap();
        let dry = DryRun {
            accounts: &accounts,
            inputs: &shared,
            profile_lookup: &select::live_profile_lookup,
        };
        let (_, rejected, _) = rank(&request, &BTreeSet::new(), &deps, &dry, &facts, || {
            Ok(HashMap::new())
        });
        let cause = rejected
            .iter()
            .find(|r| r.cause.reason == "package_too_large")
            .unwrap();
        assert_eq!(cause.cause.model, "p/team/small");
        windows.push(cause.cause.typed_detail().unwrap().unwrap().context_window);
    }
    assert_eq!(windows, [50_000, 50_000]);
}

#[test]
fn package_capacity_evidence_uses_the_served_effort_in_either_fact_order() {
    let fixture = Fixture::new();
    let deps = fixture.deps();
    let [mut effort, mut base] = colliding_facts();
    effort.context_window = Some(80_000.0);
    base.model_id = effort.model_id.clone();
    base.family = effort.family.clone();
    base.context_window = Some(50_000.0);
    let mut request = request();
    request.package_tokens = Some(70_000);
    let evidence = |facts: &[ModelFact], with_effort: bool| {
        let mut shared = inputs(&deps, facts);
        if !with_effort {
            Arc::make_mut(&mut shared.efforts.models).remove("p/team");
        }
        let accounts = crate::account_selection::Sweep::capture(deps.store).unwrap();
        let dry = DryRun {
            accounts: &accounts,
            inputs: &shared,
            profile_lookup: &select::live_profile_lookup,
        };
        let (_, rejected, _) = rank(&request, &BTreeSet::new(), &deps, &dry, facts, || {
            Ok(HashMap::new())
        });
        rejected
            .into_iter()
            .filter(|r| r.cause.reason == "package_too_large")
            .map(|r| r.cause)
            .collect::<Vec<_>>()
    };
    for (with_effort, expected_window) in [(true, 80_000), (false, 50_000)] {
        let base_first = evidence(&[base.clone(), effort.clone()], with_effort);
        let effort_first = evidence(&[effort.clone(), base.clone()], with_effort);
        assert_eq!(base_first, effort_first);
        assert_eq!(base_first.len(), 2);
        for cause in base_first {
            assert_eq!(cause.model, "p/team");
            assert_eq!(
                cause.typed_detail().unwrap().unwrap().context_window,
                expected_window
            );
        }
    }
}
