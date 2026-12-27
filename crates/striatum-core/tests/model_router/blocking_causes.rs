use super::*;

fn collision_state_key(model: &str, variant: Option<&str>) -> striatum_core::RouteId {
    striatum_core::RouteId::from_parts("p", model, variant).to_owned_id()
}

#[test]
fn snapshot_exact_block_does_not_close_a_slash_collision() {
    for (blocked, effort, open) in [
        ("team", Some("small"), "team/small"),
        ("team/small", None, "team"),
    ] {
        let mut effort_row = current_route("team");
        effort_row.variant = Some("small".into());
        let snapshot = ModelRouteStateSnapshot {
            now: 1_000.0,
            by_route: HashMap::from([(
                collision_state_key(blocked, effort),
                RouteRuntimeState {
                    failure_backoff_until: Some(5_000.0),
                    ..Default::default()
                },
            )]),
            ..Default::default()
        };
        let selected = select_model_route(input(
            vec![effort_row, current_route("team/small")],
            req(20.0, 10.0),
            Extra {
                runtime_snapshot: Some(snapshot),
                ..Default::default()
            },
        ))
        .expect("the colliding, unfenced route is still selectable");
        assert_eq!(selected.model.model_id, open);
    }
}

#[test]
fn snapshot_recovery_lifts_a_synthetic_pins_unresolved_wall_only_in_its_copy() {
    use striatum_core::model_router::{
        earliest_admissible_recovery, resolve_legacy_route_states, LegacyRouteState,
    };
    let mut synthetic = current_route("team");
    synthetic.variant = Some("small".into());
    let mut snapshot = ModelRouteStateSnapshot {
        now: 1_000.0,
        legacy_routes: HashMap::from([(
            "p/team/small".into(),
            LegacyRouteState {
                capacity_key: "p".into(),
                provider_id: "p".into(),
                model_id: "different".into(),
                variant: None,
                state: RouteRuntimeState {
                    failure_backoff_until: Some(5_000.0),
                    ..Default::default()
                },
            },
        )]),
        ..Default::default()
    };
    resolve_legacy_route_states(&mut snapshot, &[current_route("team")]);
    let request = |snapshot| {
        input(
            vec![synthetic.clone()],
            req(20.0, 10.0),
            Extra {
                runtime_snapshot: Some(snapshot),
                ..Default::default()
            },
        )
    };
    let attempt = request(snapshot.clone());
    assert_eq!(
        select_model_route(request(snapshot.clone()))
            .unwrap_err()
            .rejected[0]
            .reason,
        "backoff_active"
    );
    assert_eq!(
        earliest_admissible_recovery(
            &attempt,
            &DEFAULT_ROUTING_CONFIG,
            &[],
            &Default::default(),
            &HashMap::new(),
            false,
        ),
        (Some(5_000.0), Some(synthetic.route_id().to_owned_id()))
    );
    assert_eq!(attempt.runtime_snapshot.as_ref().unwrap(), &snapshot);
    assert!(snapshot.by_route.is_empty());
    snapshot.now = 5_000.0;
    assert!(select_model_route(request(snapshot)).is_ok());
}

#[test]
fn blocking_causes_identify_only_adequate_routes_and_effective_wall_expiries() {
    use striatum_core::model_router::CredentialRefusalMark;
    let mut facts = Vec::new();
    for model in [
        "quota",
        "cooldown",
        "backoff",
        "excluded",
        "unentitled",
        "weak",
    ] {
        facts.push(fact(FactBuilder {
            provider_id: "p".into(),
            model_id: model.into(),
            scores: if model == "weak" {
                scores(1.0, 1.0, 1.0)
            } else {
                scores(1500.0, 140.0, 1.0)
            },
            ..Default::default()
        }));
    }
    let snapshot = ModelRouteStateSnapshot {
        now: 1_000.0,
        by_route: HashMap::from([
            (
                striatum_core::RouteId::from_parts("p", "quota", None).to_owned_id(),
                RouteRuntimeState {
                    quota_exhausted_until: Some(2_000.0),
                    ..Default::default()
                },
            ),
            (
                striatum_core::RouteId::from_parts("p", "cooldown", None).to_owned_id(),
                RouteRuntimeState {
                    cooldown_until: Some(3_000.0),
                    quota_exhausted_until: Some(4_000.0),
                    ..Default::default()
                },
            ),
            (
                striatum_core::RouteId::from_parts("p", "backoff", None).to_owned_id(),
                RouteRuntimeState {
                    failure_backoff_until: Some(5_000.0),
                    failure_backoff_reason: Some("three failed sends".into()),
                    ..Default::default()
                },
            ),
            (
                striatum_core::RouteId::from_parts("p", "unentitled", None).to_owned_id(),
                RouteRuntimeState {
                    credential_refusal: Some(CredentialRefusalMark {
                        reason: "credential_unentitled",
                        credential_ids: vec!["credential-1".into()],
                    }),
                    ..Default::default()
                },
            ),
        ]),
        by_capacity: HashMap::new(),
        ..Default::default()
    };
    let mut selection = input(
        facts,
        req(100.0, 100.0),
        Extra {
            runtime_snapshot: Some(snapshot),
            ..Default::default()
        },
    );
    selection.operator_exclude_keys = vec!["p/excluded".into(), "p/weak".into()];
    let error = select_model_route(selection).unwrap_err();
    let groups = serde_json::to_value(error.blocking_causes()).unwrap();
    for (reason, key, reset) in [
        ("quota_exhausted", "p/quota", Some(2_000.0)),
        ("cooldown_active", "p/cooldown", Some(4_000.0)),
        ("backoff_active", "p/backoff", Some(5_000.0)),
        ("excluded_by_operator", "p/excluded", None),
        ("credential_unentitled", "p/unentitled", None),
    ] {
        let group = groups
            .as_array()
            .unwrap()
            .iter()
            .find(|group| group["reason"] == reason)
            .unwrap();
        assert_eq!(group["adequateRoutes"].as_array().unwrap().len(), 1);
        assert_eq!(group["adequateRoutes"][0]["routeKey"], key);
        assert_eq!(group["adequateRoutes"][0]["resetAtMs"].as_f64(), reset);
    }
    let excluded = groups
        .as_array()
        .unwrap()
        .iter()
        .find(|group| group["reason"] == "excluded_by_operator")
        .unwrap();
    assert_eq!(excluded["count"], 2);
    assert_eq!(
        excluded["routes"].as_array().unwrap().len(),
        2,
        "full rejected routes remain recorded"
    );
    assert_eq!(error.rejected.len(), 6);
    let order: Vec<_> = groups
        .as_array()
        .unwrap()
        .iter()
        .map(|group| group["reason"].as_str().unwrap())
        .collect();
    assert_eq!(
        order,
        [
            "backoff_active",
            "cooldown_active",
            "credential_unentitled",
            "quota_exhausted",
            "excluded_by_operator",
        ],
        "a block that ends by itself comes before a setting"
    );
}

fn current_route(model: &str) -> ModelFact {
    fact(FactBuilder {
        provider_id: "p".into(),
        model_id: model.into(),
        scores: scores(1500.0, 140.0, 1.0),
        ..Default::default()
    })
}

fn retired_route(model: &str) -> ModelFact {
    ModelFact {
        decommissioned: true,
        ..current_route(model)
    }
}

#[test]
fn blocking_causes_put_adequate_unavailable_routes_before_retired_catalog_rows() {
    let current = ["sol", "terra", "kimi"];
    let mut facts: Vec<_> = (0..288)
        .map(|i| retired_route(&format!("retired-{i}")))
        .collect();
    facts.extend(current.map(current_route));
    let snapshot = ModelRouteStateSnapshot {
        now: 1_000.0,
        by_route: current
            .into_iter()
            .map(|model| {
                (
                    striatum_core::RouteId::from_parts("p", model, None).to_owned_id(),
                    RouteRuntimeState {
                        statically_routable: Some(true),
                        ..Default::default()
                    },
                )
            })
            .collect(),
        ..Default::default()
    };
    let error = select_model_route(input(
        facts,
        req(70.0, 0.0),
        Extra {
            available_models: Some(Default::default()),
            runtime_snapshot: Some(snapshot),
            ..Default::default()
        },
    ))
    .unwrap_err();

    let groups = error.blocking_causes();
    assert_eq!(groups.len(), 2);
    let unavailable = groups.iter().find(|g| g.reason == "not_available").unwrap();
    assert_eq!(unavailable.count, 3);
    assert_eq!(
        unavailable
            .adequate_routes
            .iter()
            .map(|route| route.route_key.as_str())
            .collect::<Vec<_>>(),
        ["p/sol", "p/terra", "p/kimi"]
    );
    let retired = groups
        .iter()
        .find(|g| g.reason == "decommissioned")
        .unwrap();
    assert_eq!(retired.count, 288);
    assert!(retired.adequate_routes.is_empty());
    assert_eq!(groups[0].reason, "not_available");
}

#[test]
fn quota_cooldown_refusal_lists_adequate_causes_first_and_keeps_alphabetical_ties() {
    let mut weak = current_route("weak");
    weak.scores = scores(1.0, 1.0, 1.0);
    let snapshot = ModelRouteStateSnapshot {
        now: 1_000.0,
        by_route: HashMap::from([
            (
                striatum_core::RouteId::from_parts("p", "cooldown", None).to_owned_id(),
                RouteRuntimeState {
                    cooldown_until: Some(2_000.0),
                    ..Default::default()
                },
            ),
            (
                striatum_core::RouteId::from_parts("p", "quota", None).to_owned_id(),
                RouteRuntimeState {
                    quota_exhausted_until: Some(3_000.0),
                    ..Default::default()
                },
            ),
        ]),
        ..Default::default()
    };
    let error = select_model_route(input(
        vec![
            current_route("quota"),
            weak,
            retired_route("old"),
            current_route("cooldown"),
        ],
        req(100.0, 100.0),
        Extra {
            available_models: Some(striatum_core::RouteSet::from_capacities(
                ["cooldown", "quota"]
                    .map(|model| striatum_core::CapacityId::from_parts("p", model).to_owned_id()),
            )),
            runtime_snapshot: Some(snapshot),
            ..Default::default()
        },
    ))
    .unwrap_err();

    assert_eq!(error.reason, RouteFailureReason::QuotaOrCooldownExhausted);
    let message = error.refusal_message();
    assert!(
        message.ends_with(concat!(
            "cooldown active: 1 (p/cooldown, until_ms=2000); ",
            "out of credit: 1 (p/quota, until_ms=3000); ",
            "decommissioned: 1 (p); not_available: 1 (p).",
        )),
        "{message}"
    );
}

#[test]
fn below_bar_refusal_names_adequate_blockers_before_unavailable_counts() {
    let rated = |provider: &str, model: &str, elo| {
        fact(FactBuilder {
            provider_id: provider.into(),
            model_id: model.into(),
            scores: scores(elo, 1700.0, 80.0),
            ..Default::default()
        })
    };
    let mut facts: Vec<_> = (0..267)
        .map(|i| retired_route(&format!("retired-{i}")))
        .collect();
    facts.extend((0..234).map(|i| rated("fenced", &format!("model-{i}"), 900.0)));
    facts.extend([
        rated("anthropic", "claude-opus-5-5", 1700.0),
        rated("openai", "strong", 1705.0),
        rated("openai", "weak", 900.0),
        rated("opencode-go", "muse-spark-1.3-contributor", 1275.0),
        rated("p", "offline", 900.0),
    ]);
    let snapshot = ModelRouteStateSnapshot {
        by_capacity: HashMap::from([(
            striatum_core::CapacityId::from_parts("anthropic", "claude-opus-5-5").to_owned_id(),
            RouteRuntimeState {
                subscription_pool: Some(std::sync::Arc::new(
                    striatum_core::subscription::SubscriptionPool {
                        provider: "anthropic".into(),
                        keep_free_percent: 30.0,
                        plans: vec![subscription_plan("max_20x", 200.0, &[75.0, 81.0])],
                        ..Default::default()
                    },
                )),
                ..Default::default()
            },
        )]),
        ..Default::default()
    };
    let mut selection = input(
        facts,
        req(80.0, 0.0),
        Extra {
            runtime_snapshot: Some(snapshot),
            is_subscription_route: Some(Box::new(|route| route.fact.provider_id == "anthropic")),
            ..Default::default()
        },
    );
    selection
        .available_models
        .remove_row(striatum_core::RouteId::from_parts("p", "offline", None));
    selection.exclude_route_keys = vec!["openai".into()];
    selection.operator_exclude_keys = vec!["fenced".into()];
    let error = select_model_route_with_config(
        selection,
        &RoutingConfig {
            allow_best_effort: false,
            ..DEFAULT_ROUTING_CONFIG
        },
    )
    .unwrap_err();

    assert_eq!(error.reason, RouteFailureReason::NoAdequateRoute);
    let message = error.refusal_message();
    let (opening, blockers) = message
        .split_once(" Adequate routes blocked: ")
        .unwrap_or_else(|| {
            let prefix: String = message.chars().take(240).collect();
            panic!("missing adequate blockers: {prefix}");
        });
    assert_eq!(
        opening,
        "no route clears the adequacy floor (0.95); best candidate opencode-go/muse-spark-1.3-contributor has adequacy 0.81; best effort disabled by consumer policy."
    );
    assert_eq!(
        blockers,
        concat!(
            "anthropic/claude-opus-5-5: subscription_reserve ",
            "(workers may spend only live quota above the per-account keep-free margin; subscription_reserve means no account has quota above that margin); ",
            "openai/strong: excluded. ",
            "Other unavailable routes: 267 decommissioned, 234 excluded_by_operator, 1 excluded, 1 not_available."
        )
    );
}

#[test]
fn below_bar_refusal_summarizes_unavailable_routes_without_adequate_blockers() {
    let facts = vec![
        current_route("high-elo"),
        ModelFact {
            scores: scores(750.0, 280.0, 1.0),
            ..current_route("high-eq")
        },
        retired_route("retired"),
    ];
    let error = select_model_route_with_config(
        input(facts, req(100.0, 100.0), Extra::default()),
        &RoutingConfig {
            allow_best_effort: false,
            ..DEFAULT_ROUTING_CONFIG
        },
    )
    .unwrap_err();

    assert_eq!(error.reason, RouteFailureReason::NoAdequateRoute);
    assert!(!error.message.contains("Adequate routes blocked:"));
    assert!(
        error
            .message
            .ends_with("consumer policy. Other unavailable routes: 1 decommissioned."),
        "{error}"
    );
}

/// A plan with a share kept free and no quota reading at all: the refusal names
/// the missing reading, and the code that callers wait by stays the same.
#[test]
fn a_plan_nobody_can_read_is_refused_with_the_missing_reading() {
    let refused = |others: Vec<ModelFact>, used: &[f64]| {
        let mut facts = vec![current_route("claude-opus")];
        facts[0].provider_id = "acme".into();
        facts.extend(others);
        let snapshot = ModelRouteStateSnapshot {
            by_capacity: HashMap::from([
                (
                    striatum_core::CapacityId::from_parts("acme", "claude-opus").to_owned_id(),
                    RouteRuntimeState {
                        subscription_pool: Some(std::sync::Arc::new(
                            striatum_core::subscription::SubscriptionPool {
                                provider: "acme".into(),
                                keep_free_percent: 20.0,
                                plans: vec![subscription_plan("max_20x", 200.0, used)],
                                ..Default::default()
                            },
                        )),
                        ..Default::default()
                    },
                ),
                (
                    striatum_core::CapacityId::from_parts("p", "paused").to_owned_id(),
                    RouteRuntimeState {
                        cooldown_until: Some(5_000.0),
                        ..Default::default()
                    },
                ),
            ]),
            ..Default::default()
        };
        let selection = input(
            facts,
            req(40.0, 0.0),
            Extra {
                runtime_snapshot: Some(snapshot),
                is_subscription_route: Some(Box::new(|route| route.fact.provider_id == "acme")),
                ..Default::default()
            },
        );
        select_model_route_with_config(
            selection,
            &RoutingConfig {
                allow_best_effort: false,
                ..DEFAULT_ROUTING_CONFIG
            },
        )
        .unwrap_err()
    };
    const SENTENCE: &str = "Usage Limits has no quota reading for this plan, so the share kept free for chats can't be checked. Set it to 0 for this plan, or check Usage Limits.";
    let detail = |error: &striatum_core::model_router::NoRouteError| -> serde_json::Value {
        let row = error
            .rejected
            .iter()
            .find(|row| row.route_id.legacy_route_key() == "acme/claude-opus")
            .unwrap();
        assert_eq!(row.reason, "subscription_reserve");
        serde_json::from_str(row.detail.as_deref().unwrap()).unwrap()
    };

    let alone = refused(Vec::new(), &[]);
    assert_eq!(alone.reason, RouteFailureReason::NoAvailableModel);
    assert_eq!(detail(&alone)["quota"], "unknown");
    assert_eq!(detail(&alone)["rule"], SENTENCE);
    let message = alone.refusal_message();
    assert!(
        message.ends_with(&format!(" acme: {SENTENCE}")),
        "{message}"
    );

    let paused = refused(vec![current_route("paused")], &[]);
    assert_eq!(paused.reason, RouteFailureReason::QuotaOrCooldownExhausted);
    let message = paused.refusal_message();
    assert!(
        message.contains("keep-free margin can't be checked: 1 (acme)")
            && message.ends_with(&format!(" acme: {SENTENCE}"))
            && !message.contains("below keep-free margin"),
        "{message}"
    );

    // With a reading, the reason is the quota.
    let used_up = refused(Vec::new(), &[95.0]);
    assert_eq!(detail(&used_up).get("quota"), None);
    assert!(!used_up.refusal_message().contains(SENTENCE));
}
