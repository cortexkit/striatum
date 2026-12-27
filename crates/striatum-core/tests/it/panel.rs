use std::collections::{HashMap, HashSet};

use serde_json::json;
use striatum_core::{
    demand_bar, model_facts_seed, select_model_route, select_panel_with_availability,
    AvailabilitySubstrate, ClassPanelPolicy, Confidence, InvalidPanelRequest, ModelFact,
    ModelPromptDefaults, ModelRequirements, ModelRouteStateSnapshot, ModelScores, PanelCauseReason,
    PanelClass, PanelExtraOrder, PanelOrder, PanelSelectionContext, PanelShortfallCode, PanelSpec,
    RequiredCapabilities, RouteRuntimeState, RoutingConfig, ScoreProvenance, SelectModelRouteInput,
    SelectPanelInput, SelectedPanel, DEFAULT_DEMAND_EXPONENT, DEFAULT_ROUTING_CONFIG,
};

mod named_only;
mod policy_pipeline;
mod policy_records;
mod quality_scale_tests;
mod shortfall_diagnostics;

fn fact(model: &str, elo: f64, family: Option<&str>) -> ModelFact {
    ModelFact {
        billing_plane: None,
        auth_methods: None,
        login_methods_documented: false,
        speed_is_fleet_median: false,
        decommissioned: false,
        provider_id: "p".into(),
        model_id: model.into(),
        variant: None,
        family: family.map(str::to_string),
        scores: ModelScores {
            elo,
            eq: 1_600.0,
            speed: 100.0,
        },
        context_window: Some(100_000.0),
        max_output_tokens: None,
        cost_tier: Some(1.0),
        cost_per_m_tok_out: Some(3.0),
        input_rate: None,
        cache_read_rate: None,
        cache_write_rate: None,
        reasoning_rate: None,
        supports_vision: Some(true),
        supports_tool_use: Some(true),
        prompt_defaults: None,
        confidence: Confidence::Curated,
        notes: None,
        speed_multiplier: None,
        subscription_multiplier: None,
        score_provenance: ScoreProvenance::Curated,
        eq_source: None,
        upstream_status: None,
        model_type: None,
        model_kind: None,
        mode_of: None,
        named_only: false,
    }
}

fn availability(facts: &[ModelFact]) -> striatum_core::RouteSet {
    facts.iter().map(ModelFact::route_id).collect()
}

fn panel_input(facts: Vec<ModelFact>) -> SelectPanelInput<'static> {
    SelectPanelInput {
        package_tokens: None,
        available_models: availability(&facts),
        availability_substrate: AvailabilitySubstrate::Host,
        availability_label: "host".to_string(),
        panel_spec: PanelSpec {
            class: PanelClass::Audit,
            temperature_spread: None,
        },
        facts,
        runtime_snapshot: None,
        exclude_route_keys: Vec::new(),
        computed_operator_exclusions: Vec::new(),
        operator_exclude_keys: Vec::new(),
        required_capabilities: None,
        is_subscription_route: None,
    }
}

/// Under the built-in policy of the input's class.
fn select_panel(input: SelectPanelInput<'_>) -> Result<SelectedPanel, InvalidPanelRequest> {
    let policy = ClassPanelPolicy::default_for_class(input.panel_spec.class);
    select_panel_with_policy(input, &DEFAULT_ROUTING_CONFIG, &policy)
}

fn select_panel_with_policy(
    input: SelectPanelInput<'_>,
    config: &RoutingConfig,
    policy: &ClassPanelPolicy,
) -> Result<SelectedPanel, InvalidPanelRequest> {
    select_panel_with_availability(
        input,
        config,
        policy,
        &PanelSelectionContext::default(),
        &Default::default(),
    )
}

/// The best `top_k` families, without a floor or an extra seat.
fn best(top_k: usize) -> ClassPanelPolicy {
    ClassPanelPolicy {
        top_k,
        by: PanelOrder::Iq,
        extra: 0,
        extra_by: None,
        floor: None,
    }
}

fn package_facts() -> Vec<ModelFact> {
    [
        ("small", 1900.0, "small-lineage", 500_000.0),
        ("kept", 1880.0, "kept-lineage", 1_000_000.0),
        ("duplicate", 1870.0, "kept-lineage", 1_000_000.0),
        ("replacement", 1860.0, "new-lineage", 1_000_000.0),
    ]
    .into_iter()
    .map(|(model, elo, family, window)| {
        let mut row = fact(model, elo, Some(family));
        row.context_window = Some(window);
        row.max_output_tokens = Some(64_000);
        row
    })
    .collect()
}

#[test]
fn package_refusal_names_binding_seat_limits_and_fitting_width() {
    let facts = package_facts();
    let mut input = panel_input(facts);
    input.panel_spec.class = PanelClass::Spec;
    input.package_tokens = Some(227_000);
    let panel = select_panel(input).unwrap();
    assert_eq!(panel.members.len(), 2);
    let refusal = panel.shortfall.unwrap();
    assert_eq!(refusal.code, PanelShortfallCode::PackageUnmeetable);
    assert_eq!(refusal.detail, "The evidence package is 227,000 tokens; only 2 of the 4 panel seats can read that much. p/small can read up to 210,000 tokens. A seat gives evidence half of its context window after reserving room for its answer and prompt; the other half is kept for the panel's discussion. Narrow the evidence (line ranges or fewer includes) or lower the number of models for this kind of panel in the AI Model Routing settings. Nothing was sent to a model and no evidence was cut.");
}

#[test]
fn package_refusal_bounds_the_rejected_seat_listing_in_selection_order() {
    let facts = (1..=6)
        .map(|index| {
            fact(
                &format!("small-{index}"),
                1900.0 - f64::from(index),
                Some(&format!("family-{index}")),
            )
        })
        .collect();
    let mut input = panel_input(facts);
    input.package_tokens = Some(1_234_567);
    let panel = select_panel_with_policy(input, &DEFAULT_ROUTING_CONFIG, &best(6)).unwrap();
    let refusal = panel.shortfall.unwrap();
    assert_eq!(refusal.code, PanelShortfallCode::PackageUnmeetable);
    assert_eq!(refusal.detail, "The evidence package is 1,234,567 tokens; none of the 6 panel seats can read that much. p/small-1 can read up to 26,000 tokens. p/small-2 can read up to 26,000 tokens. p/small-3 can read up to 26,000 tokens. p/small-4 can read up to 26,000 tokens. 2 more seats are too small. A seat gives evidence half of its context window after reserving room for its answer and prompt; the other half is kept for the panel's discussion. Narrow the evidence (line ranges or fewer includes) or lower the number of models for this kind of panel in the AI Model Routing settings. Nothing was sent to a model and no evidence was cut.");
}

#[test]
fn seats_and_runner_ups_fit_the_package() {
    let mut input = panel_input(package_facts());
    input.package_tokens = Some(227_000);
    let panel = select_panel(input).unwrap();
    assert!(!panel.members.is_empty());
    assert!(!panel.runner_up.is_empty());
    assert!(panel
        .members
        .iter()
        .all(|member| member.legacy_route_key() != "p/small"));
    assert!(panel
        .runner_up
        .iter()
        .all(|member| member.legacy_route_key() != "p/small"));
}

#[test]
fn operator_exclusion_fences_seats_and_names_its_own_cause() {
    let facts = vec![
        fact("fenced", 1_800.0, Some("a")),
        fact("kept", 1_700.0, Some("b")),
        fact("rerouted", 1_650.0, Some("c")),
    ];
    let mut input = panel_input(facts);
    input.operator_exclude_keys = vec!["p/fenced".into()];
    // The caller's own exclusion of a DIFFERENT route must stay distinguishable
    // from the operator's: one is fixed by editing a config, the other by asking
    // for something else.
    input.exclude_route_keys = vec!["p/rerouted".into()];
    let panel = select_panel(input).unwrap();

    assert_eq!(
        panel
            .members
            .iter()
            .map(|member| member.legacy_route_key())
            .collect::<Vec<_>>(),
        vec!["p/kept"]
    );
    let causes = &panel
        .shortfall
        .expect("a fenced panel reports its shortfall")
        .causes;
    let cause_for = |model: &str| {
        causes
            .iter()
            .find(|cause| cause.subject.legacy_model() == model)
            .map(|cause| cause.reason)
    };
    assert_eq!(
        cause_for("p/fenced"),
        Some(PanelCauseReason::ExcludedByOperator)
    );
    assert_eq!(cause_for("p/rerouted"), Some(PanelCauseReason::Excluded));
}

#[test]
fn iq_floor_uses_the_request_elo_frontier() {
    let top = 1_838.0;
    let target = demand_bar(top, 70.0, DEFAULT_DEMAND_EXPONENT);
    let facts = vec![
        fact("frontier", top, Some("frontier")),
        fact("at-boundary", target, Some("a")),
        fact("just-below", target - 0.01, Some("b")),
    ];
    let selected = select_panel_with_policy(
        panel_input(facts),
        &DEFAULT_ROUTING_CONFIG,
        &ClassPanelPolicy {
            top_k: 3,
            by: PanelOrder::Eq,
            extra: 0,
            extra_by: None,
            floor: Some(70),
        },
    )
    .unwrap();
    let routes: HashSet<_> = selected
        .members
        .iter()
        .map(|member| member.legacy_route_key())
        .collect();
    assert_eq!(
        routes,
        HashSet::from(["p/frontier".to_owned(), "p/at-boundary".to_owned()])
    );
    assert_eq!(
        selected.shortfall.unwrap().code,
        PanelShortfallCode::IqFloorUnmeetable
    );

    let selected = select_panel_with_policy(
        panel_input(vec![
            fact("frontier", top, Some("a")),
            fact("too-low", top - 0.1, Some("b")),
        ]),
        &DEFAULT_ROUTING_CONFIG,
        &ClassPanelPolicy {
            top_k: 2,
            by: PanelOrder::Eq,
            extra: 0,
            extra_by: None,
            floor: Some(100),
        },
    )
    .unwrap();
    assert_eq!(selected.members.len(), 1);
    assert_eq!(selected.members[0].legacy_route_key(), "p/frontier");

    let no_floor = select_panel_with_policy(
        panel_input(vec![
            fact("frontier", top, Some("a")),
            fact("low-elo", 15.0, Some("b")),
        ]),
        &DEFAULT_ROUTING_CONFIG,
        &best(2),
    )
    .unwrap();
    assert_eq!(no_floor.members[1].legacy_route_key(), "p/low-elo");
    assert!(no_floor.shortfall.is_none());
}

#[test]
fn admission_is_shared_not_reimplemented() {
    let mut excluded = fact("excluded", 60.0, Some("a"));
    excluded.supports_vision = Some(true);
    let unavailable = fact("unavailable", 60.0, Some("b"));
    let quota = fact("quota", 60.0, Some("c"));
    let mut incapable = fact("incapable", 60.0, Some("d"));
    incapable.supports_vision = Some(false);
    let winner = fact("winner", 60.0, Some("e"));
    let facts = vec![excluded, unavailable, quota, incapable, winner];
    let available = striatum_core::RouteSet::from_capacities(
        ["excluded", "quota", "incapable", "winner"]
            .map(|model| striatum_core::CapacityId::from_parts("p", model).to_owned_id()),
    );
    let snapshot = ModelRouteStateSnapshot {
        now: 10.0,
        by_route: HashMap::from([(
            striatum_core::RouteId::from_parts("p".to_owned(), "quota".to_owned(), None),
            RouteRuntimeState {
                quota_exhausted_until: Some(20.0),
                ..Default::default()
            },
        )]),
        ..Default::default()
    };
    let capabilities = Some(RequiredCapabilities {
        vision: Some(true),
        min_context: None,
    });
    let singular = select_model_route(SelectModelRouteInput {
        target_agent: "mason".into(),
        target_is_head: false,
        requirements: ModelRequirements { iq: 50.0, eq: 10.0 },
        available_models: available.clone(),
        facts: facts.clone(),
        runtime_snapshot: Some(snapshot.clone()),
        exclude_route_keys: vec!["p/excluded".into()],
        computed_operator_exclusions: Vec::new(),
        operator_exclude_keys: Vec::new(),
        required_capabilities: capabilities,
        is_subscription_route: None,
        min_best_effort_adequacy: None,
        prefer_prompt_cache: false,
        providers_without_prompt_cache: HashSet::new(),
        providers_without_cache_write_reports: HashSet::new(),
    })
    .unwrap();
    assert_eq!(singular.route_id.legacy_route_key(), "p/winner");
    let singular_rejections: HashMap<_, _> = singular
        .rejected
        .iter()
        .map(|rejected| {
            (
                rejected.route_id.legacy_route_key(),
                rejected.reason.as_str(),
            )
        })
        .collect();
    assert_eq!(singular_rejections["p/excluded"], "excluded");
    assert_eq!(singular_rejections["p/unavailable"], "not_available");
    assert_eq!(singular_rejections["p/quota"], "quota_exhausted");
    assert_eq!(singular_rejections["p/incapable"], "missing_vision");

    let mut input = panel_input(facts);
    input.available_models = available;
    input.runtime_snapshot = Some(snapshot.clone());
    input.exclude_route_keys = vec!["p/excluded".into()];
    input.required_capabilities = capabilities;
    let panel = select_panel(input).unwrap();
    assert_eq!(panel.members.len(), 1);
    assert_eq!(panel.members[0].legacy_route_key(), "p/winner");
    let causes = &panel.shortfall.unwrap().causes;
    for (model, reason) in [
        ("p/excluded", PanelCauseReason::Excluded),
        ("p/unavailable", PanelCauseReason::Unavailable),
        ("p/quota", PanelCauseReason::QuotaExhausted),
        ("p/incapable", PanelCauseReason::Capability),
    ] {
        assert!(causes
            .iter()
            .any(|cause| cause.subject.legacy_model() == model && cause.reason == reason));
    }

    let mut input = panel_input(vec![fact("quota", 60.0, Some("a"))]);
    input.runtime_snapshot = Some(snapshot);
    let panel = select_panel(input).unwrap();
    assert!(
        panel.members.is_empty(),
        "panel selection must not break glass"
    );
}

#[test]
fn availability_identity_panel_does_not_attribute_a_veto_to_a_colliding_row() {
    let mut effort = fact("team", 1800.0, Some("effort-family"));
    effort.variant = Some("small".into());
    let slash = fact("team/small", 1800.0, Some("slash-family"));
    let open = fact("open", 1800.0, Some("open-family"));
    let effort_id = effort.route_id().to_owned_id();
    let mut input = panel_input(vec![effort, slash, open]);
    // Both rows are unavailable, but only one has a recorded reason.
    input.available_models =
        striatum_core::RouteSet::from_capacities([striatum_core::CapacityId::from_parts(
            "p", "open",
        )
        .to_owned_id()]);
    let mut refusals = striatum_core::AvailabilityRejections::default();
    refusals.insert_row(effort_id.as_view(), "fixture exact veto".into());
    let panel = select_panel_with_availability(
        input,
        &DEFAULT_ROUTING_CONFIG,
        &best(2),
        &PanelSelectionContext::default(),
        &refusals,
    )
    .unwrap();
    assert_eq!(panel.members[0].legacy_route_key(), "p/open");
    assert_eq!(panel.availability_rejections.len(), 1);
    assert_eq!(
        panel.availability_rejections[0].subject.legacy_model(),
        "p/team/small"
    );
    assert_eq!(
        panel.availability_rejections[0].detail.as_deref(),
        Some("fixture exact veto")
    );
}

/// A rejection that says only "unavailable" cannot be acted on: whether the route
/// is unreachable for the sender or merely missing from the caller's host list
/// have different fixes. The cause names the list that was consulted.
#[test]
fn an_availability_rejection_names_the_substrate_whose_list_was_consulted() {
    // The caller names the list it consulted; core carries that label on every
    // availability rejection verbatim.
    let detail_for = |substrate: AvailabilitySubstrate, label: &str| {
        let facts = vec![fact("absent", 1_700.0, Some("a"))];
        let mut input = panel_input(facts);
        input.available_models = Default::default();
        input.availability_substrate = substrate;
        input.availability_label = label.to_string();
        let causes = select_panel(input)
            .unwrap()
            .shortfall
            .expect("an unavailable model leaves the panel short")
            .causes;
        let cause = causes
            .into_iter()
            .find(|cause| cause.subject.legacy_model() == "p/absent")
            .expect("the unavailable model is reported");
        assert_eq!(cause.reason, PanelCauseReason::Unavailable);
        cause.detail
    };

    assert_eq!(
        detail_for(AvailabilitySubstrate::Host, "host"),
        Some("host".to_string())
    );
    assert_eq!(
        detail_for(AvailabilitySubstrate::Broca, "runner reach"),
        Some("runner reach".to_string())
    );
    assert_eq!(
        detail_for(
            AvailabilitySubstrate::BrocaServedCatalog,
            "reachability unknown: judged against served catalog"
        ),
        Some("reachability unknown: judged against served catalog".to_string())
    );
}

/// A seat whose send failed on quota in one round is asked about again in the
/// next with the wall recorded on its route. It must read as a quota
/// wall carrying the reset it is waiting for, on either substrate's list: a
/// seat reported `unavailable` sends the reader looking for a missing provider
/// when the fix is waiting for the window to reset.
#[test]
fn a_seat_walled_by_quota_reads_as_quota_with_its_reset() {
    for substrate in [
        AvailabilitySubstrate::Host,
        AvailabilitySubstrate::BrocaServedCatalog,
    ] {
        for (cooldown_until, quota_exhausted_until) in
            [(Some(61_000.0), None), (None, Some(61_000.0))]
        {
            let walled = vec![fact("walled", 1_700.0, Some("a"))];
            let mut input = panel_input(walled);
            input.availability_substrate = substrate;
            input.runtime_snapshot = Some(ModelRouteStateSnapshot {
                now: 1_000.0,
                by_route: HashMap::from([(
                    striatum_core::RouteId::from_parts("p".to_owned(), "walled".to_owned(), None),
                    RouteRuntimeState {
                        cooldown_until,
                        quota_exhausted_until,
                        ..Default::default()
                    },
                )]),
                by_capacity: HashMap::from([(
                    striatum_core::CapacityId::from_parts("p".to_owned(), "walled".to_owned()),
                    RouteRuntimeState {
                        cooldown_until: cooldown_until.map(|_| 91_000.0),
                        quota_exhausted_until: quota_exhausted_until.map(|_| 91_000.0),
                        ..Default::default()
                    },
                )]),
                ..Default::default()
            });
            let panel = select_panel(input).unwrap();
            assert!(panel.members.is_empty(), "a walled model does not sit");
            let cause = panel
                .shortfall
                .expect("the walled model leaves the panel short")
                .causes
                .into_iter()
                .find(|cause| cause.subject.legacy_model() == "p/walled")
                .expect("the walled model is reported");
            assert_eq!(
                cause.reason,
                PanelCauseReason::QuotaExhausted,
                "{substrate:?}"
            );
            assert_eq!(cause.reset_at_ms, Some(91_000), "{substrate:?}");
            assert_eq!(serde_json::to_value(&cause).unwrap()["reset_at_ms"], 91_000);
            let detail = cause.detail.expect("a wall names its reset");
            assert!(detail.contains("until_ms=91000"), "{substrate:?}: {detail}");
        }
    }
}

#[test]
fn reserved_headroom_panel_cause_publishes_structured_reset_without_prose_timestamp() {
    use striatum_core::subscription::{QuotaAccount, SubscriptionPlan, SubscriptionPool};
    let account = |hours_to_reset| QuotaAccount {
        weekly_used: 99.0,
        weekly_remaining_fraction: 0.01,
        hours_to_reset,
        short_walled: false,
        short_windows: vec![],
        banked_resets: 0,
        banked_expires_at_ms: None,
        banked_credit_expiries_ms: Vec::new(),
        banked_kind_expiries_ms: Vec::new(),
        scoped_windows: Vec::new(),
        prepaid_credits: false,
    };
    let cause = |accounts| {
        let mut input = panel_input(vec![
            fact("sub", 1_700.0, Some("a")),
            fact("plain", 1_700.0, Some("b")),
        ]);
        input.is_subscription_route =
            Some(Box::new(|route| route.id().capacity().model() == "sub"));
        input.runtime_snapshot = Some(ModelRouteStateSnapshot {
            now: 1791682778812.0,
            by_capacity: HashMap::from([(
                striatum_core::CapacityId::from_parts("p".to_owned(), "sub".to_owned()),
                RouteRuntimeState {
                    subscription_pool: Some(std::sync::Arc::new(SubscriptionPool {
                        keep_free_percent: 20.0,
                        now_ms: 1791682778812,
                        plans: vec![SubscriptionPlan {
                            tier: None,
                            plan: None,
                            measured: None,
                            fee_usd: 0.0,
                            accounts,
                        }],
                        ..Default::default()
                    })),
                    ..Default::default()
                },
            )]),
            ..Default::default()
        });
        let panel = select_panel(input).unwrap();
        assert_eq!(panel.members.len(), 1);
        assert_eq!(panel.members[0].legacy_route_key(), "p/plain");
        let cause = panel
            .shortfall
            .unwrap()
            .causes
            .into_iter()
            .find(|cause| cause.subject.legacy_model() == "p/sub")
            .unwrap();
        assert_eq!(cause.reason, PanelCauseReason::QuotaExhausted);
        cause
    };
    let unread = cause(vec![]);
    assert_eq!(unread.reset_at_ms, None);
    let detail = unread.detail.unwrap();
    assert!(
        detail.starts_with("Usage Limits has no quota reading for this plan"),
        "{detail}"
    );
    let cause = cause(vec![account(2.0), account(1.0)]);
    assert_eq!(cause.reset_at_ms, Some(1791686378812));
    let wire = serde_json::to_value(cause).unwrap();
    assert_eq!(wire["reset_at_ms"], 1791686378812i64);
    assert_eq!(
        wire["detail"],
        "no live account has weekly quota above its keep-free margin"
    );
}

#[test]
fn family_diversity_groups_absent_lineage_with_other() {
    let facts = vec![
        fact("a1", 60.0, Some("a")),
        fact("a2", 59.0, Some("a")),
        fact("unlabeled", 58.0, None),
        fact("also-unlabeled", 57.0, None),
        fact("explicit-other", 56.0, Some("other")),
    ];
    let family = select_panel(panel_input(facts)).unwrap();
    assert_eq!(family.members.len(), 2);
    assert_eq!(family.members[1].legacy_route_key(), "p/unlabeled");
    assert_eq!(family.members[1].family.as_deref(), Some("other"));
    let shortfall = family.shortfall.unwrap();
    assert_eq!(shortfall.code, PanelShortfallCode::DiversityUnmeetable);
    assert!(shortfall
        .causes
        .iter()
        .any(|cause| cause.reason == PanelCauseReason::FamilyDuplicate));
    assert!(!shortfall
        .causes
        .iter()
        .any(|cause| cause.reason == PanelCauseReason::FamilyUnlabeled));
}

#[test]
fn seated_members_and_runner_ups_keep_fact_output_caps() {
    let mut capped = fact("capped", 61.0, Some("a"));
    capped.max_output_tokens = Some(8_000);
    capped.context_window = Some(500_000.0);
    let mut uncapped = fact("uncapped", 60.0, Some("b"));
    uncapped.max_output_tokens = None;
    uncapped.context_window = None;

    let panel = select_panel_with_policy(
        panel_input(vec![capped, uncapped]),
        &DEFAULT_ROUTING_CONFIG,
        &best(1),
    )
    .unwrap();

    assert_eq!(panel.members[0].max_output_tokens, Some(8_000));
    assert_eq!(panel.runner_up[0].max_output_tokens, None);
    let serialized = serde_json::to_value(&panel).unwrap();
    assert_eq!(serialized["members"][0]["maxOutputTokens"], json!(8_000));
    assert!(serialized["runnerUp"][0].get("maxOutputTokens").is_none());
    // The context window rides with the seat so the consult can size its
    // package from the seated models without a second catalog lookup.
    assert_eq!(panel.members[0].context_window, Some(500_000));
    assert_eq!(serialized["members"][0]["contextWindow"], json!(500_000));
    assert!(serialized["runnerUp"][0].get("contextWindow").is_none());
}

#[test]
fn ordering_temperature_and_promotion() {
    let mut high = fact("high", 61.0, Some("a"));
    high.cost_per_m_tok_out = Some(30.0);
    let mut fast_sub = fact("fast-sub", 60.0, Some("b"));
    fast_sub.scores.speed = 180.0;
    let mut slow_sub = fact("slow-sub", 60.0, Some("c"));
    slow_sub.scores.speed = 60.0;
    let facts = vec![slow_sub, high, fast_sub];
    let mut input = panel_input(facts);
    input.panel_spec.temperature_spread = Some(vec![0.2]);
    input.is_subscription_route = Some(Box::new(|route| {
        route.id().capacity().model().ends_with("sub")
    }));
    let panel = select_panel_with_policy(input, &DEFAULT_ROUTING_CONFIG, &best(2)).unwrap();
    assert_eq!(
        panel.members[0].legacy_route_key(),
        "p/high",
        "iq orders first"
    );
    assert_eq!(panel.members[1].legacy_route_key(), "p/fast-sub");
    assert_eq!(panel.members[0].temperature, Some(0.2));
    assert_eq!(
        panel.members[1].temperature, None,
        "short spreads right-pad absence"
    );
    assert_eq!(panel.runner_up[0].legacy_route_key(), "p/slow-sub");

    let failed_temperature = panel.members[0].temperature;
    let surviving_families: HashSet<_> = panel.members[1..]
        .iter()
        .filter_map(|member| member.family.as_deref())
        .collect();
    let promoted = panel
        .runner_up
        .iter()
        .find(|spare| {
            spare
                .family
                .as_deref()
                .is_some_and(|family| !surviving_families.contains(family))
        })
        .unwrap();
    assert_eq!(promoted.legacy_route_key(), "p/slow-sub");
    assert_eq!(
        failed_temperature,
        Some(0.2),
        "the promoted spare inherits the failed slot temperature"
    );

    let mut input = panel_input(vec![fact("one", 60.0, Some("a"))]);
    input.panel_spec.temperature_spread = Some(vec![0.1, 0.9]);
    let panel = select_panel_with_policy(input, &DEFAULT_ROUTING_CONFIG, &best(1)).unwrap();
    assert_eq!(panel.members[0].temperature, Some(0.1));
}

#[test]
fn shortfall_precedence_and_empty_success() {
    let mut input = panel_input(vec![fact("unavailable", 60.0, Some("a"))]);
    input.available_models = Default::default();
    let zero_admission = select_panel(input).unwrap();
    assert_eq!(
        zero_admission.shortfall.unwrap().code,
        PanelShortfallCode::SizeReduced,
        "zero admission outranks iq and diversity"
    );

    let mut below_input = panel_input(vec![
        fact("top", 100.0, Some("top")),
        fact("below", 40.0, None),
    ]);
    below_input.runtime_snapshot = Some(ModelRouteStateSnapshot {
        now: 1_000.0,
        by_route: HashMap::from([(
            striatum_core::RouteId::from_parts("p".to_owned(), "top".to_owned(), None),
            RouteRuntimeState {
                quota_exhausted_until: Some(2_000.0),
                ..Default::default()
            },
        )]),
        ..Default::default()
    });
    let below = select_panel(below_input).unwrap();
    assert_eq!(
        below.shortfall.unwrap().code,
        PanelShortfallCode::IqFloorUnmeetable,
        "the below-floor IQ top seat is refused; lowering the floor adds a family"
    );
    let diversity = select_panel(panel_input(vec![fact("one", 60.0, Some("a"))])).unwrap();
    assert_eq!(
        diversity.shortfall.unwrap().code,
        PanelShortfallCode::DiversityUnmeetable
    );

    for (top_k, extra, floor) in [(0, 0, None), (8, 1, None), (1, 0, Some(101))] {
        let policy = ClassPanelPolicy {
            extra,
            extra_by: Some(PanelExtraOrder::Iq),
            floor,
            ..best(top_k)
        };
        assert!(matches!(
            select_panel_with_policy(panel_input(Vec::new()), &DEFAULT_ROUTING_CONFIG, &policy),
            Err(InvalidPanelRequest(_))
        ));
    }
    let mut invalid_temperature = panel_input(Vec::new());
    invalid_temperature.panel_spec.temperature_spread = Some(vec![2.1]);
    assert!(select_panel(invalid_temperature).is_err());

    let serialized = serde_json::to_value(select_panel(panel_input(Vec::new())).unwrap()).unwrap();
    assert_eq!(serialized["members"], json!([]));
    assert!(!serialized["shortfall"]["causes"]
        .as_array()
        .unwrap()
        .is_empty());
}

#[test]
fn policy_eq_reuses_elo_floor_and_fact_prompt_defaults() {
    let top = 1_838.0;
    let target = demand_bar(top, 70.0, DEFAULT_DEMAND_EXPONENT);
    let mut at_boundary = fact("at-boundary", target, Some("a"));
    at_boundary.prompt_defaults = Some(ModelPromptDefaults {
        variant: Some("high".into()),
        temperature: Some(0.4),
        reasoning_effort: None,
    });
    let selected = select_panel_with_policy(
        panel_input(vec![
            fact("frontier", top, Some("frontier")),
            at_boundary,
            fact("below", target - 0.01, Some("b")),
        ]),
        &DEFAULT_ROUTING_CONFIG,
        &ClassPanelPolicy {
            top_k: 3,
            by: PanelOrder::Eq,
            extra: 0,
            extra_by: None,
            floor: Some(70),
        },
    )
    .unwrap();

    assert_eq!(selected.members.len(), 2);
    let boundary = selected
        .members
        .iter()
        .find(|member| member.legacy_route_key() == "p/at-boundary")
        .unwrap();
    assert_eq!(boundary.prompt_params["variant"], "high");
    assert_eq!(boundary.prompt_params["temperature"], 0.4);
    assert_eq!(
        selected.shortfall.unwrap().code,
        PanelShortfallCode::IqFloorUnmeetable
    );
}

#[test]
fn routes_with_the_same_capacity_key_collapse_without_static_metadata() {
    let base = fact("shared", 60.0, Some("family"));
    let mut variant = base.clone();
    variant.variant = Some("high".into());
    let mut input = panel_input(vec![variant, base]);
    input.panel_spec.class = PanelClass::Diagnose;

    let selected = select_panel(input).unwrap();

    assert_eq!(selected.members.len(), 1);
    assert_eq!(selected.members[0].legacy_route_key(), "p/shared");
    assert_eq!(selected.policy.sibling_collapses.len(), 1);
}

#[test]
fn curated_seed_contains_no_fast_model_ids() {
    assert!(model_facts_seed()
        .iter()
        .all(|fact| !fact.model_id.ends_with("-fast")));
}

#[test]
fn a_panel_needs_no_package_size() {
    // A caller may size its package from the seated models instead of naming a
    // size beforehand.
    let facts = vec![fact("one", 60.0, Some("a"))];
    let selected = select_panel(panel_input(facts)).unwrap();
    assert_eq!(selected.members.len(), 1);
    let serialized = serde_json::to_value(selected.policy).unwrap();
    assert!(serialized.get("proDowngradedForSize").is_none());
}
