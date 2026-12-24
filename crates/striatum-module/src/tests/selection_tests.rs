//! Legacy selection and panel tests exercise the wire choices against quota and policy fixtures.

use super::{quota_cache_tests::health_report_for, *};

#[test]
fn quota_provenance_records_the_pacing_window_model() {
    let snapshot = ModelRouteStateSnapshot {
        now: 0.0,
        by_route: HashMap::new(),
        by_capacity: HashMap::from([(
            "openai/gpt-5.6-sol".to_string(),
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
            r#"{"model_routing":{"models":{"held-a/model":{"speed_multiplier":0.5}},"keep_free_percent":{"held-b":20}}}"#,
        )
        .unwrap();
    let held = config_overrides::settle_live_config(&path);
    crate::test_config::write(
            &path,
            r#"{"model_routing":{"models":{"held-a/model":{"speed_multiplier":2.0}},"keep_free_percent":{"held-b":0}}}"#,
        )
        .unwrap();
    let published = config_overrides::settle_live_config(&path);
    assert!(!Arc::ptr_eq(&held, &published));

    let quota = Arc::new(Mutex::new(QuotaCache::default()));
    let judged = |config: &config_overrides::LiveConfig| {
        let prepared = prepare_selection_inputs(&quota, &store, config).unwrap();
        let a = prepared
            .facts
            .iter()
            .find(|fact| fact.provider_id == "held-a")
            .unwrap()
            .clone();
        let reserve = prepared.snapshot.by_capacity["held-b/model"]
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
    crate::routing_v1::effort_preview::seed_for_test(
        rig.dir.join("store.db"),
        "observed-caller/fixture",
        crate::routing_v1::effort_preview::test_graded("high", &["low", "high"]),
    );

    let observed_at = now_ms().saturating_sub(10_000) as f64;
    for index in 0..25 {
        store
            .record_usage_observation(&UsageObservation {
                id: format!("selection-input-observed-{index}"),
                route_key: "observed-caller/fixture/high".into(),
                capacity_key: "observed-caller/fixture".into(),
                provider_id: "observed-caller".into(),
                input_tokens: None,
                output_tokens: 1_000.0 + index as f64,
                reasoning_tokens: None,
                cached_read_tokens: None,
                cache_write_tokens: None,
                duration_ms: 1_000.0,
                workload_class: None,
                account_key: None,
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

fn decision_explanation(store: &SharedStore, result: &serde_json::Value) -> String {
    store
        .get_decision_by_id(result["decisionID"].as_str().unwrap())
        .unwrap()
        .expect("the selection is recorded")
        .explanation_json
        .unwrap_or_default()
}

/// The routing file for the paid Anthropic API key: a provider with no
/// catalog rows, which borrows `anthropic`'s rows through its keys' `serves`
/// vendor and which `exclude.all` keeps out of automatic choice. Naming one
/// of its models still admits it.
fn platform_operator_config(rig: &Rig) -> PathBuf {
    let path = rig.dir.join("striatum.jsonc");
    crate::test_config::write(
        &path,
        r#"{ "model_routing": {
                "exclude": { "all": ["anthropic-platform"] }
            } }"#,
    )
    .unwrap();
    path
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
