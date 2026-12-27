//! Legacy selection and panel tests exercise the wire choices against quota and policy fixtures.

use super::{quota_cache_tests::health_report_for, *};

#[test]
fn snapshot_pricing_binds_legacy_rows_after_aliases_and_before_speed_twins_leave() {
    use striatum_core::model_router::LegacyRouteState;
    use striatum_core::{RouteId, RouteRuntimeState};
    let rig = Rig::new("snapshot-pricing-identities");
    let store = Arc::new(rig.open_store());
    let path = rig.dir.join("routing.jsonc");
    crate::test_config::write(&path, "{}").unwrap();
    let config = config_overrides::settle_live_config(&path);
    let credentials = Arc::new(Mutex::new(
        crate::broca_credentials::BrocaCredentials::default(),
    ));
    let targets = [("borrowed".into(), "catalog".into())].into();
    let sources = crate::SelectionPolicySources {
        live_config: &config,
        operator_config: &config,
        operator_config_path: &path,
        catalog_targets: &targets,
    };
    let mut effort = fact("p", "team");
    effort.variant = Some("small".into());
    let mut twin = fact("p", "team/small");
    twin.mode_of = Some(striatum_core::model_facts::SpeedTwin {
        mode: striatum_core::model_facts::SpeedTwinMode::Fast,
        model_id: "team".into(),
    });
    let mut facts = vec![effort, twin, fact("catalog", "model")];
    let mut snapshot = ModelRouteStateSnapshot {
        legacy_routes: [
            ("p/team/small".into(), ("p", "team/small")),
            ("borrowed/model".into(), ("borrowed", "unrelated")),
        ]
        .into_iter()
        .map(|(key, (provider, model))| {
            (
                key,
                LegacyRouteState {
                    capacity_key: provider.into(),
                    provider_id: provider.into(),
                    model_id: model.into(),
                    variant: Some("not-evidence".into()),
                    state: RouteRuntimeState {
                        cooldown_until: Some(5_000.0),
                        ..Default::default()
                    },
                },
            )
        })
        .collect(),
        ..Default::default()
    };
    crate::select::price_selection_inputs_for_sweep(
        &mut facts,
        &mut snapshot,
        "{}".into(),
        &sources,
        &store.get_selection_catalog().unwrap(),
        &store,
        &credentials,
        false,
        false,
        false,
        None,
    )
    .unwrap();
    assert!(facts.iter().all(|fact| fact.mode_of.is_none()));
    assert!(facts
        .iter()
        .any(|fact| fact.provider_id == "borrowed" && fact.model_id == "model"));
    assert!(snapshot.legacy_routes.is_empty());
    assert!(snapshot.unresolved_routes.is_empty());
    for (provider, model, effort, expected) in [
        ("p", "team/small", None, Some(5_000.0)),
        ("p", "team", Some("small"), None),
        ("borrowed", "model", None, Some(5_000.0)),
        ("catalog", "model", None, None),
    ] {
        assert_eq!(
            snapshot
                .route_state(RouteId::from_parts(provider, model, effort))
                .and_then(|state| state.cooldown_until),
            expected
        );
    }
}

#[test]
fn snapshot_quota_audit_retains_literal_keys_and_legacy_order() {
    use striatum_core::{CapacityId, RouteRuntimeState};
    let mut snapshot = ModelRouteStateSnapshot {
        now: 1_000.0,
        by_capacity: [("p", "m", 0.6), ("p-x", "m", 0.8)]
            .into_iter()
            .map(|(p, m, pressure)| {
                (
                    CapacityId::from_parts(p, m).to_owned_id(),
                    RouteRuntimeState {
                        quota_pressure: Some(pressure),
                        ..Default::default()
                    },
                )
            })
            .collect(),
        legacy_capacities: [(
            "p".into(),
            RouteRuntimeState {
                quota_pressure: Some(0.7),
                ..Default::default()
            },
        )]
        .into(),
        ..Default::default()
    };
    let signal = |snapshot: &ModelRouteStateSnapshot, windows: &[ProviderUsage]| {
        quota_signal_json(
            snapshot,
            &QuotaSignalView {
                windows,
                available: true,
                refreshed_at_ms: 1_000,
                retained_degraded_count: 0,
                last_error: None,
                restored_from_ms: None,
                stale_age_ms: None,
            },
        )
    };
    let windows: Vec<ProviderUsage> = serde_json::from_value(json!([{
        "provider": "fixture-quota", "apiProvider": "p",
        "usage": { "primary": { "usedPercent": 25.0 } }
    }]))
    .unwrap();
    let original = signal(&snapshot, &windows);
    assert!(original.contains(concat!(r#""signals":[{"capacityKey":"p","exhaustedUntil":null,"pressure":0.7,"windowModel":null},"#,
        r#"{"capacityKey":"p-x/m","exhaustedUntil":null,"pressure":0.8,"windowModel":null},"#,
        r#"{"capacityKey":"p/m","exhaustedUntil":null,"pressure":0.6,"windowModel":null}]"#)), "{original}");

    striatum_core::quota::merge_quota_overlay(&mut snapshot, &windows, &[fact("p", "m")], &[]);
    let fresh = signal(&snapshot, &windows);
    assert!(fresh.contains(concat!(r#""signals":[{"capacityKey":"p","exhaustedUntil":null,"pressure":0.7,"windowModel":null},"#,
        r#"{"capacityKey":"p-x/m","exhaustedUntil":null,"pressure":0.8,"windowModel":null},"#,
        r#"{"capacityKey":"p/m","exhaustedUntil":null,"pressure":0.0,"windowModel":"utilization_fallback"}]"#)), "{fresh}");
}

#[test]
fn identity_ranking_quota_signal_json_orders_capacity_bytes() {
    let snapshot = ModelRouteStateSnapshot {
        by_capacity: [("acme", 0.6), ("acme-x", 0.8)]
            .into_iter()
            .map(|(provider, pressure)| {
                (
                    striatum_core::CapacityId::from_parts(provider.to_owned(), "m".to_owned()),
                    striatum_core::RouteRuntimeState {
                        quota_pressure: Some(pressure),
                        ..Default::default()
                    },
                )
            })
            .collect(),
        ..Default::default()
    };
    let windows: Vec<ProviderUsage> = serde_json::from_value(json!([{
        "provider": "fixture-quota", "apiProvider": "acme",
        "usage": { "primary": { "usedPercent": 25.0 } }
    }]))
    .unwrap();
    let raw = quota_signal_json(
        &snapshot,
        &QuotaSignalView {
            windows: &windows,
            available: true,
            refreshed_at_ms: 1_000,
            retained_degraded_count: 0,
            last_error: None,
            restored_from_ms: None,
            stale_age_ms: None,
        },
    );
    assert_eq!(
        raw,
        concat!(
            r#"{"available":true,"healthyProviderCount":1,"refreshedAtMs":1000,"retainedDegradedCount":0,"signals":["#,
            r#"{"capacityKey":"acme-x/m","exhaustedUntil":null,"pressure":0.8,"windowModel":null},"#,
            r#"{"capacityKey":"acme/m","exhaustedUntil":null,"pressure":0.6,"windowModel":null}],"state":"present"}"#,
        )
    );
}

#[test]
fn quota_provenance_records_the_pacing_window_model() {
    let snapshot = ModelRouteStateSnapshot {
        now: 0.0,
        by_route: HashMap::new(),
        by_capacity: HashMap::from([(
            striatum_core::CapacityId::from_parts("openai".to_owned(), "gpt-5.6-sol".to_owned()),
            striatum_core::RouteRuntimeState {
                quota_pressure: Some(0.7),
                quota_window_model: Some(striatum_core::PaceWindowModel::UtilizationFallback),
                ..Default::default()
            },
        )]),
        ..Default::default()
    };
    let windows: Vec<ProviderUsage> = serde_json::from_value(json!([{
        "provider": "codex",
        "usage": { "primary": { "usedPercent": 70.0 } }
    }]))
    .unwrap();

    let value: serde_json::Value = serde_json::from_str(&quota_signal_json(
        &snapshot,
        &QuotaSignalView {
            windows: &windows,
            available: true,
            refreshed_at_ms: 1,
            retained_degraded_count: 0,
            last_error: None,
            restored_from_ms: None,
            stale_age_ms: None,
        },
    ))
    .unwrap();

    assert_eq!(
        value["signals"][0]["windowModel"],
        serde_json::Value::String("utilization_fallback".to_string())
    );
}

#[test]
fn an_auth_json_oauth_claim_is_not_a_non_host_auth_fact() {
    // Routing takes no auth file path at all: host auth kinds come only
    // from the request.
    assert!(provider_auth_types(None).is_empty());
    assert_eq!(
        provider_auth_types(Some(&HashMap::from([("example".into(), "apikey".into())])))["example"],
        "apikey"
    );
}

/// A selection prices and reserves every candidate with the routing
/// configuration it started with. Publishing another configuration while it
/// runs changes neither one candidate's speed multiplier nor the keep-free
/// reserve on the other candidate's subscription pool.
#[test]
fn prepared_inputs_price_and_reserve_every_candidate_on_the_held_configuration() {
    let rig = Rig::new("selection-input-held-pricing");
    let store = Arc::new(rig.open_store());
    store
        .upsert_fact(&fact("held-a", "model"), FactSource::Override)
        .unwrap();
    store
        .upsert_fact(&fact("held-b", "model"), FactSource::Override)
        .unwrap();
    let path = rig.dir.join("routing.jsonc");
    crate::test_config::write(
            &path,
            r#"{"models":{"held-a/model":{"speed_multiplier":0.5}},"providers":{"held-b":{"keep_free_percent":20}}}"#,
        )
        .unwrap();
    let held = config_overrides::settle_live_config(&path);
    crate::test_config::write(
            &path,
            r#"{"models":{"held-a/model":{"speed_multiplier":2.0}},"providers":{"held-b":{"keep_free_percent":0}}}"#,
        )
        .unwrap();
    let published = config_overrides::settle_live_config(&path);
    assert!(!Arc::ptr_eq(&held, &published));

    let quota = Arc::new(Mutex::new(QuotaCache::default()));
    let judged = |config: &config_overrides::LiveConfig| {
        let prepared =
            prepare_selection_inputs(&quota, &store, config, None, &Default::default()).unwrap();
        let a = prepared
            .facts
            .iter()
            .find(|fact| fact.provider_id == "held-a")
            .unwrap()
            .clone();
        let reserve = prepared.snapshot.by_capacity
            [&striatum_core::CapacityId::from_parts("held-b".to_owned(), "model".to_owned())]
            .subscription_pool
            .as_ref()
            .unwrap()
            .keep_free_percent;
        (a.speed_multiplier, a.scores.speed, reserve)
    };
    assert_eq!(judged(&held), (Some(0.5), 45.0, 20.0));
    assert_eq!(judged(&published), (Some(2.0), 180.0, 0.0));
}

#[test]
fn prepare_selection_inputs_preserves_the_catalog_observed_speed_overlay() {
    let rig = Rig::new("selection-input-observed-speed");
    let store = Arc::new(rig.open_store());
    let base = fact("observed-caller", "fixture");
    let mut sibling = base.clone();
    sibling.variant = Some("low".into());
    store.upsert_fact(&base, FactSource::Override).unwrap();
    store.upsert_fact(&sibling, FactSource::Override).unwrap();
    crate::routing_v1::efforts::seed_for_test(
        rig.dir.join("store.db"),
        "observed-caller/fixture",
        crate::routing_v1::efforts::test_graded("high", &["low", "high"]),
    );

    let observed_at = now_ms().saturating_sub(10_000) as f64;
    for index in 0..25 {
        store
            .record_speed_sample_delivery(&striatum_core::usage_facts::SpeedSampleObservation {
                id: format!("selection-input-observed-{index}"),
                route_key: "observed-caller/fixture/high".into(),
                provider_id: "observed-caller".into(),
                model_id: "fixture".into(),
                variant: Some("high".into()),
                service_tier: None,
                speed: None,
                output_tokens: 1_000.0 + index as f64,
                reasoning_tokens: None,
                duration_ms: 1_000.0,
                observed_at: observed_at + index as f64,
            })
            .unwrap();
    }

    let expected = store
        .get_facts_with_observed_speed(now_ms() as f64, &RoutePricing::default())
        .unwrap()
        .into_iter()
        .filter(|fact| fact.provider_id == "observed-caller")
        .collect::<Vec<_>>();
    let prepared = prepare_selection_inputs(
        &Arc::new(Mutex::new(QuotaCache::default())),
        &store,
        &config_overrides::LiveConfig::default(),
        None,
        &Default::default(),
    )
    .unwrap();
    let actual = prepared
        .facts
        .into_iter()
        .filter(|fact| fact.provider_id == "observed-caller")
        .collect::<Vec<_>>();

    assert_eq!(actual, expected);
    assert_eq!(actual.len(), 2);
    assert!(actual.iter().all(|fact| fact.scores.speed > 1_000.0));
    assert_eq!(actual[0].scores.speed, actual[1].scores.speed);
}

/// Each health check uses the latest credential listing. Completing the
/// provider mapping clears the "broca reachability unknown" detail, even if
/// an earlier Broca send fell back to the whole served catalog.
#[tokio::test]
async fn unknown_broca_reach_degrades_health_until_listing_maps_it() {
    let ModuleControlResponse::HealthCheck { status, detail, .. } =
        health_report_for_with_credentials(QuotaCache::default(), &empty_broca_credentials()).await
    else {
        panic!("health.check answers with a health report");
    };
    assert_eq!(status, HealthStatus::Degraded);
    assert_eq!(
        detail.as_deref(),
        Some("broca reachability unknown: credential listing unavailable")
    );
    let ModuleControlResponse::HealthCheck { status, detail, .. } =
        health_report_for(QuotaCache::default()).await
    else {
        panic!("health.check answers with a health report");
    };
    assert_eq!(status, HealthStatus::Ok);
    assert_eq!(detail, None);
}

/// A vault listing whose rows map `provider_ids` as given. Each row serves
/// the vendor its id names (`apikey:anthropic:work` serves `anthropic`), as
/// the vault lists them. `account_id` is the key's workspace, deliberately
/// different from the id's label.
fn platform_listing(rows: &[(&str, &[&str])]) -> SharedBrocaCredentials {
    let credentials = empty_broca_credentials();
    credentials.lock().unwrap().apply_listing(
        &cortexkit_claustrum_client::ScopedCredentialListing {
            credentials: rows
                .iter()
                .map(
                    |(id, providers)| cortexkit_claustrum_client::ListedCredential {
                        id: (*id).into(),
                        categories: vec!["llm-provider".into()],
                        auth_method: Some(
                            if id.starts_with("apikey:") {
                                "apikey"
                            } else if id.starts_with("chatgpt:") {
                                "chatgpt"
                            } else {
                                "oauth"
                            }
                            .into(),
                        ),
                        credential_type: if id.starts_with("apikey:") {
                            "apikey"
                        } else {
                            "oauth"
                        }
                        .into(),
                        state: "active".into(),
                        provider_ids: providers.iter().map(|p| (*p).into()).collect(),
                        serves: id
                            .split(':')
                            .nth(1)
                            .map(str::to_string)
                            .into_iter()
                            .collect(),
                        account_id: Some("workspace-7".into()),
                        ..Default::default()
                    },
                )
                .collect(),
            view: format!("platform-view-{}", rows.len()),
            ..Default::default()
        },
        now_ms(),
    );
    credentials
}

/// A vault listing with explicit rows: (id, provider_ids, account_id).
pub(super) fn vault_listing(rows: &[(&str, &[&str], Option<&str>)]) -> SharedBrocaCredentials {
    let credentials = empty_broca_credentials();
    credentials.lock().unwrap().apply_listing(
        &cortexkit_claustrum_client::ScopedCredentialListing {
            credentials: rows
                .iter()
                .map(
                    |(id, providers, account)| cortexkit_claustrum_client::ListedCredential {
                        id: (*id).into(),
                        categories: vec!["llm-provider".into()],
                        auth_method: Some(
                            if id.starts_with("apikey:") {
                                "apikey"
                            } else if id.starts_with("chatgpt:") {
                                "chatgpt"
                            } else {
                                "oauth"
                            }
                            .into(),
                        ),
                        credential_type: if id.starts_with("apikey:") {
                            "apikey"
                        } else {
                            "oauth"
                        }
                        .into(),
                        state: "active".into(),
                        provider_ids: providers.iter().map(|p| (*p).into()).collect(),
                        serves: id
                            .split(':')
                            .nth(1)
                            .map(str::to_string)
                            .into_iter()
                            .collect(),
                        account_id: account.map(str::to_string),
                        ..Default::default()
                    },
                )
                .collect(),
            view: format!("vault-view-{}", rows.len()),
            ..Default::default()
        },
        now_ms(),
    );
    credentials
}

#[test]
fn pool_membership_comes_from_the_listing_and_never_guesses() {
    let listing = platform_listing(&[("apikey:anthropic:work", &["anthropic-platform"])]);
    let credentials = listing.lock().unwrap();
    let keys = credentials
        .pool_keys("anthropic-platform", now_ms())
        .unwrap();
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0].credential_id, "apikey:anthropic:work");
    assert_eq!(keys[0].workspace, "workspace-7");
    assert_eq!(
        credentials
            .pool_keys("anthropic-platform-work", now_ms())
            .unwrap_err()
            .0,
        "explicit_provider_credential_unresolved"
    );
    assert_eq!(
        BrocaCredentials::default()
            .pool_keys("anthropic-platform", now_ms())
            .unwrap_err()
            .0,
        "explicit_provider_credential_unresolved",
        "an unread listing is unresolved, not a default key"
    );
}
