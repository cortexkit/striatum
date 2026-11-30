use super::*;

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
                "p/quota".into(),
                RouteRuntimeState {
                    quota_exhausted_until: Some(2_000.0),
                    ..Default::default()
                },
            ),
            (
                "p/cooldown".into(),
                RouteRuntimeState {
                    cooldown_until: Some(3_000.0),
                    quota_exhausted_until: Some(4_000.0),
                    ..Default::default()
                },
            ),
            (
                "p/backoff".into(),
                RouteRuntimeState {
                    failure_backoff_until: Some(5_000.0),
                    failure_backoff_reason: Some("three failed sends".into()),
                    ..Default::default()
                },
            ),
            (
                "p/unentitled".into(),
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
                    format!("p/{model}"),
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
            available_models: Some(HashSet::new()),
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
                "p/cooldown".into(),
                RouteRuntimeState {
                    cooldown_until: Some(2_000.0),
                    ..Default::default()
                },
            ),
            (
                "p/quota".into(),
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
            available_models: Some(HashSet::from(["p/cooldown".into(), "p/quota".into()])),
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
