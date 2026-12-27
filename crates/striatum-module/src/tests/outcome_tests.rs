//! Outcome and usage tests verify that legacy wire reports record only the evidence they carry.

use super::{selection_tests::vault_listing, *};

#[test]
fn record_cooldown_keeps_billing_but_does_not_infer_unscoped_quota() {
    let rig = Rig::new("record-cooldown-wall-class");
    let store = rig.open_store();
    for (route_key, wall_class, last_error) in [
            (
                "xai/grok-4.6",
                RouteWallClass::Billing,
                "personal-team-blocked:spending-limit: You have run out of credits or need a Grok subscription",
            ),
            (
                "p/plain-quota",
                RouteWallClass::Quota,
                "you have reached your usage limit",
            ),
        ] {
            record_cooldown_update(
                &store,
                &RecordCooldownParams {
                    route_key: route_key.into(),
                    capacity_key: route_key.into(),
                    credential_id: None,
                    cooldown_until: Some(5_000.0),
                    quota_exhausted_until: Some(5_000.0),
                    quota_pressure: None,
                    wall_class: Some(wall_class),
                    provider_wide: true,
                    increment_quota_error: true,
                    increment_failure: true,
                    last_error: Some(last_error.into()),
                },
            )
            .unwrap();
        }

    let snapshot = store.build_snapshot(1_000.0).unwrap();
    assert_eq!(
        snapshot.by_route
            [&striatum_core::RouteId::from_parts("xai".to_owned(), "grok-4.6".to_owned(), None)]
            .wall_class,
        Some(RouteWallClass::Billing)
    );
    assert_eq!(
        snapshot.by_route
            [&striatum_core::RouteId::from_parts("p".to_owned(), "plain-quota".to_owned(), None)]
            .wall_class,
        None
    );
    assert!(store
        .fence_rechecks()
        .unwrap()
        .iter()
        .all(|origin| !origin.quota));
}

#[test]
fn contract_outcome_round_trips_without_a_quota_horizon() {
    let outcome = RouteOutcome::ContractError;
    assert_eq!(parse_outcome(outcome.as_str(), None), Some(outcome));
    assert_eq!(outcome.retry_after_secs(), None);
    assert!(!striatum_core::is_terminal_send_failure(outcome));
}

#[test]
fn quota_outcome_requires_and_carries_retry_after_secs() {
    assert_eq!(
        parse_outcome("quota_exhausted", Some(580)),
        Some(RouteOutcome::QuotaExhausted {
            retry_after_secs: 580,
        })
    );
    assert_eq!(parse_outcome("quota_exhausted", None), None);
    assert_eq!(parse_outcome("quota_exhausted", Some(0)), None);
}

#[tokio::test]
async fn provider_outcome_wire_records_terminal_outcomes_and_frozen_reset_fence() {
    use striatum_core::route_state_store::ProviderOutcome;
    let rig = Rig::new("provider-reset-wire");
    let store = Arc::new(rig.open_store());
    let make_decision = || {
        store
            .record_decision(&DecisionInput {
                consumer: Some("mason".into()),
                selected_provider_id: Some("google".into()),
                selected_model_id: Some("antigravity-gemini-3.8-flash".into()),
                selected_variant: Some("high".into()),
                selected_route_key: Some("google/antigravity-gemini-3.8-flash/high".into()),
                ..Default::default()
            })
            .unwrap()
    };
    let failed = make_decision();
    let recovery = make_decision();
    store
        .set_decision_provider_identity(
            &failed,
            &ProviderOutcome {
                account_ref: "vault-account".into(),
                credential_id: Some("antigravity:google".into()),
                resets_at_ms: None,
                credential_refusal: None,
                ..Default::default()
            },
        )
        .unwrap();
    store
        .set_decision_provider_identity(
            &recovery,
            &ProviderOutcome {
                account_ref: "quota-account".into(),
                credential_id: Some("antigravity:google".into()),
                resets_at_ms: None,
                credential_refusal: None,
                ..Default::default()
            },
        )
        .unwrap();
    let reset = now_ms() as i64 + 75 * 3_600_000;
    for params in [
        json!({"decisionID":failed,"outcome":"interrupted","lastError":"account_limit_exhausted: transient HTTP 429",
                "providerOutcome":{"accountRef":"provider-email","resetsAtMs":reset}}),
        json!({"decisionID":recovery,"outcome":"completed"}),
    ] {
        let completing = params["outcome"] == "completed";
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            7,
            1,
            99,
            serde_json::to_vec(&json!({"method":ROUTE_SET_DECISION_OUTCOME_OP,"params":params}))
                .unwrap(),
        )
        .unwrap();
        let (tx, mut rx) = mpsc::channel(1);
        handle_set_decision_outcome(
            frame,
            &tx,
            &store,
            &config_overrides::live_config(Path::new("/nonexistent/provider-reset-wire.jsonc")),
            &SharedBrocaCredentials::default(),
        )
        .await
        .unwrap();
        let ack: serde_json::Value =
            serde_json::from_slice(&rx.recv().await.unwrap().body).unwrap();
        assert_eq!(ack["result"]["ok"], true, "{ack}");
        let id = if completing { &recovery } else { &failed };
        assert_eq!(
            store
                .get_decision_by_id(id)
                .unwrap()
                .unwrap()
                .outcome
                .as_deref(),
            Some(if completing {
                "completed"
            } else {
                "interrupted"
            }),
        );
    }
    let fences = store.account_route_fences(now_ms() as i64).unwrap();
    assert_eq!(fences.len(), 1);
    assert_eq!(fences[0].decision_id, failed);
    assert_eq!(fences[0].credential_id, "antigravity:google");
    assert_eq!(fences[0].until_ms, reset);
}

#[test]
fn provider_reset_fence_preserves_a_monthly_reset() {
    use striatum_core::route_state_store::ProviderOutcome;
    let rig = Rig::new("provider-monthly-reset");
    let store: SharedStore = Arc::new(rig.open_store());
    let decision = store
        .record_decision(&DecisionInput {
            selected_provider_id: Some("opencode-go".into()),
            selected_model_id: Some("deepseek-v4.1-flash".into()),
            ..Default::default()
        })
        .unwrap();
    let identity = ProviderOutcome {
        account_ref: "apikey:opencode-go".into(),
        credential_id: Some("apikey:opencode-go".into()),
        resets_at_ms: Some(1_795_357_028_612),
        credential_refusal: None,
        ..Default::default()
    };
    store
        .set_decision_provider_identity(&decision, &identity)
        .unwrap();
    let now = 1_793_604_325_063;
    record_provider_reset_fence(
        &store,
        &SharedBrocaCredentials::default(),
        &decision,
        &RouteOutcome::Interrupted,
        Some(&identity),
        true,
        None,
        now,
        None,
        None,
    )
    .unwrap();
    let fences = store.account_route_fences(now).unwrap();
    assert_eq!(fences.len(), 1);
    assert_eq!(fences[0].until_ms, 1_795_357_028_612);
}

#[test]
fn xai_spending_limit_with_fresh_zero_usage_is_a_non_quota_refusal() {
    use striatum_core::route_state_store::ProviderOutcome;
    let now = striatum_core::quota_extract::parse_rfc3339_ms("2026-11-10T13:57:00Z").unwrap();
    for used in [0.0, 100.0] {
        let rig = Rig::new("xai-contradictory-quota");
        let store: SharedStore = Arc::new(rig.open_store());
        let credentials = vault_listing(&[("oauth:xai", &["xai"], Some("xai-account"))]);
        let mut quota = account_quota::AccountQuotaState::default();
        quota.readings.readings.insert(("xai".into(),"xai-account".into()),account_quota::StoredReading {
                provider:"xai".into(),account_id:"xai-account".into(),received_at_ms:now-600_000,tombstoned_at_ms:None,
                entry:json!({"provider":"xai","apiProvider":"xai","account":"xai-account","fetchedAt":"2026-11-10T13:47:00Z",
                    "usage":{"secondary":{"usedPercent":used,"windowMinutes":10080}}}),
            });
        let decision = store
            .record_decision(&DecisionInput {
                selected_provider_id: Some("xai".into()),
                selected_model_id: Some("grok-4.3".into()),
                ..Default::default()
            })
            .unwrap();
        let identity = ProviderOutcome {
            account_ref: "xai-account".into(),
            credential_id: Some("oauth:xai".into()),
            ..Default::default()
        };
        store
            .set_decision_provider_identity(&decision, &identity)
            .unwrap();
        // The legacy runner typed the 403 spending-limit refusal as account
        // exhaustion, with no reset. Classification must use the reading,
        // not the provider's free-form personal-team-blocked message.
        record_provider_reset_fence(
            &store,
            &credentials,
            &decision,
            &RouteOutcome::Interrupted,
            Some(&identity),
            true,
            None,
            now,
            Some(&quota),
            None,
        )
        .unwrap();
        let quota_rows = store.account_route_fences(now).unwrap();
        let other_rows = store.non_quota_account_route_fences(now).unwrap();
        if used == 0.0 {
            assert!(quota_rows.is_empty());
            assert_eq!(other_rows.len(), 1);
            let clocks = store.fence_rechecks().unwrap();
            assert_eq!(clocks[0].kind, "non_quota_route");
            assert_eq!(clocks[0].next_recheck_at, now + 3_600_000);
            assert!(!store
                .account_transaction(|tx| tx.claim_fence_rechecks(&clocks, now + 15 * 60_000))
                .unwrap());
            // Another fresh zero reading does not heal the non-quota wall.
            assert_eq!(
                store
                    .non_quota_account_route_fences(now + 60_000)
                    .unwrap()
                    .len(),
                1
            );
            assert!(store
                .account_transaction(|tx| tx.claim_fence_rechecks(&clocks, now + 3_600_000))
                .unwrap());
            assert!(!store
                .account_transaction(|tx| tx.claim_fence_rechecks(&clocks, now + 3_600_000))
                .unwrap());
        } else {
            assert_eq!(quota_rows.len(), 1);
            assert!(other_rows.is_empty());
            assert_eq!(
                store.fence_rechecks().unwrap()[0].next_recheck_at,
                now + 15 * 60_000
            );
        }
    }
}

async fn report_legacy_outcome_for_fence_test(store: &SharedStore, params: serde_json::Value) {
    let frame = Frame::build(
        FrameType::Request,
        Flags::new(false, Priority::Interactive, false),
        7,
        1,
        99,
        serde_json::to_vec(&json!({"method":ROUTE_SET_DECISION_OUTCOME_OP,"params":params}))
            .unwrap(),
    )
    .unwrap();
    let (tx, mut rx) = mpsc::channel(1);
    handle_set_decision_outcome(
        frame,
        &tx,
        store,
        &config_overrides::live_config(Path::new("/nonexistent/fence-outcome.jsonc")),
        &SharedBrocaCredentials::default(),
    )
    .await
    .unwrap();
    let ack: serde_json::Value = serde_json::from_slice(&rx.recv().await.unwrap().body).unwrap();
    assert_eq!(ack["result"]["ok"], true, "{ack}");
}

#[test]
fn identity_ranking_pin_outcome_blocks_the_synthesized_route_not_its_sibling_effort() {
    let _clock = InjectedClock::set(1_800_000_000_000);
    let rig = Rig::new("synthetic-pin-outcome");
    let store: SharedStore = Arc::new(rig.open_store());
    let base = fact("p", "team");
    store.upsert_fact(&base, FactSource::Override).unwrap();
    let requirements = ModelRequirements { iq: 50.0, eq: 0.0 };
    let select = |pin: &str| {
        crate::work_model_pin::select_with_availability(
            pin,
            striatum_core::SelectModelRouteInput {
                target_agent: "mason".into(),
                target_is_head: false,
                requirements,
                available_models: std::iter::once(base.route_id()).collect(),
                facts: vec![base.clone()],
                runtime_snapshot: Some(store.build_snapshot(now_ms() as f64).unwrap()),
                exclude_route_keys: Vec::new(),
                computed_operator_exclusions: Vec::new(),
                operator_exclude_keys: Vec::new(),
                required_capabilities: None,
                is_subscription_route: None,
                min_best_effort_adequacy: None,
                prefer_prompt_cache: false,
                providers_without_prompt_cache: Default::default(),
                providers_without_cache_write_reports: Default::default(),
            },
            &striatum_core::DEFAULT_ROUTING_CONFIG,
            None,
            None,
            &Default::default(),
            &Default::default(),
            false,
            false,
        )
    };
    let failure_threshold = striatum_core::failure_backoff::FailureBackoffConfig::default()
        .consecutive_terminal_failure_threshold;
    for attempt in 1..=failure_threshold {
        let selected = select("p/team:small").unwrap_or_else(|error| panic!("{}", error.message));
        assert_eq!(
            selected.route_id.as_view(),
            striatum_core::RouteId::from_parts("p", "team", Some("small"))
        );
        assert_eq!(selected.prompt_params.variant.as_deref(), Some("small"));
        let decision = crate::select::decision_input_for(
            "mason",
            &requirements,
            Some(&selected),
            None,
            &crate::SelectParams::for_record(),
            None,
            None,
        );
        let id = store.record_decision(&decision).unwrap();
        let recorded = store.get_decision_by_id(&id).unwrap().unwrap();
        assert_eq!(recorded.selected_route_key.as_deref(), Some("p/team/small"));
        assert_eq!(recorded.selected_variant.as_deref(), Some("small"));
        store
            .set_decision_outcome(
                &id,
                &striatum_core::route_state_store::DecisionOutcomeUpdate {
                    outcome: striatum_core::RouteOutcome::SessionError,
                    observed_at_ms: now_ms() as i64 + i64::from(attempt),
                    provider_outcome: None,
                    last_error: Some("unclassified fixture failure".into()),
                    failure_backoff: Default::default(),
                },
            )
            .unwrap();
    }
    let blocked = select("p/team:small").unwrap_err();
    assert_eq!(blocked.cause.as_deref(), Some("backoff_active"));
    assert!(select("p/team:large").is_ok());
}

#[tokio::test]
async fn legacy_completed_cannot_heal_a_credential_that_did_not_serve() {
    use striatum_core::route_state_store::{CredentialRefusal, ProviderOutcome};
    let rig = Rig::new("mismatched-serving-success");
    let store: SharedStore = Arc::new(rig.open_store());
    store
        .record_credential_entitlement_fence(
            &CredentialRefusal {
                provider_id: "p".into(),
                credential_id: "B".into(),
                code: "billing_exhausted".into(),
            },
            None,
            100,
        )
        .unwrap();
    let decision = store
        .record_decision(&DecisionInput {
            selected_provider_id: Some("p".into()),
            selected_model_id: Some("m".into()),
            ..Default::default()
        })
        .unwrap();
    store
        .set_decision_provider_identity(
            &decision,
            &ProviderOutcome {
                account_ref: "account-A".into(),
                credential_id: Some("A".into()),
                ..Default::default()
            },
        )
        .unwrap();
    report_legacy_outcome_for_fence_test(
        &store,
        json!({"decisionID":decision,"outcome":"completed",
            "providerOutcome":{"accountRef":"account-B","credentialId":"B"}}),
    )
    .await;
    assert_eq!(
        store.credential_entitlement_fences().unwrap().len(),
        1,
        "B did not serve the decision frozen to A"
    );
}

#[tokio::test]
async fn anonymous_legacy_reported_credential_heals_only_its_claimed_authorization() {
    for reported in ["claimed", "other"] {
        let rig = Rig::new("anonymous-reported-credential");
        let store: SharedStore = Arc::new(rig.open_store());
        let at = now_ms() as i64;
        let _clock = InjectedClock::set((at + 1000) as u64);
        store
            .pool_wall(
                "p",
                "claimed",
                striatum_store::PoolWallKind::Billing,
                at + 1000,
                "credits",
                at,
            )
            .unwrap();
        let decision = store
            .record_decision(&DecisionInput {
                selected_provider_id: Some("p".into()),
                selected_model_id: Some("m".into()),
                ..Default::default()
            })
            .unwrap();
        let origins = store.fence_rechecks().unwrap();
        assert!(store
            .account_transaction(|tx| tx.grant_fence_rechecks(&origins, at + 1000, Some(&decision)))
            .unwrap());
        report_legacy_outcome_for_fence_test(
            &store,
            json!({"decisionID":decision,"outcome":"completed",
                    "providerOutcome":{"accountRef":"account","credentialId":reported}}),
        )
        .await;
        assert_eq!(store.fence_rechecks().unwrap().is_empty(), reported == "claimed",
                "an anonymous decision may heal only when the reported credential appears in its authorization");
    }
}

#[tokio::test]
async fn anonymous_legacy_probe_success_heals_its_actual_launch_authorization() {
    let rig = Rig::new("anonymous-probe-success");
    let store: SharedStore = Arc::new(rig.open_store());
    let receipt = now_ms() as i64;
    let _clock = InjectedClock::set((receipt + 1000) as u64);
    store
        .update_route_state(
            "p/m",
            "p/m",
            &striatum_core::RouteStateUpdate {
                cooldown_until: Some((receipt + 1000) as f64),
                observed_at_ms: Some(receipt - 3_599_000),
                unscoped_wall: true,
                ..Default::default()
            },
        )
        .unwrap();
    let decision = store
        .record_decision(&DecisionInput {
            selected_provider_id: Some("p".into()),
            selected_model_id: Some("m".into()),
            ..Default::default()
        })
        .unwrap();
    let origins = store.fence_rechecks().unwrap();
    assert!(!origins.is_empty());
    assert!(store
        .account_transaction(|tx| tx.grant_fence_rechecks(
            &origins,
            receipt + 1000,
            Some(&decision)
        ))
        .unwrap());
    report_legacy_outcome_for_fence_test(
        &store,
        json!({"decisionID":decision,"outcome":"completed"}),
    )
    .await;
    assert!(
        store.fence_rechecks().unwrap().is_empty(),
        "anonymous serving success must retire the route/provider origin it probed"
    );
}

#[tokio::test]
async fn inconclusive_legacy_probe_reopens_its_non_quota_clock_without_healing() {
    for (outcome, error) in [
        ("cancelled", None),
        ("interrupted", None),
        ("error", Some("provider_policy_refusal: request blocked")),
        ("error", Some("request_invalid: unsupported request shape")),
    ] {
        let rig = Rig::new("inconclusive-probe-clock");
        let store: SharedStore = Arc::new(rig.open_store());
        let receipt = now_ms() as i64;
        let _clock = InjectedClock::set((receipt + 1000) as u64);
        store
            .update_route_state(
                "p/m",
                "p/m",
                &striatum_core::RouteStateUpdate {
                    cooldown_until: Some((receipt + 1000) as f64),
                    observed_at_ms: Some(receipt - 3_599_000),
                    unscoped_wall: true,
                    ..Default::default()
                },
            )
            .unwrap();
        let decision = store
            .record_decision(&DecisionInput {
                selected_provider_id: Some("p".into()),
                selected_model_id: Some("m".into()),
                ..Default::default()
            })
            .unwrap();
        let origins = store.fence_rechecks().unwrap();
        assert!(store
            .account_transaction(|tx| tx.grant_fence_rechecks(
                &origins,
                receipt + 1000,
                Some(&decision)
            ))
            .unwrap());
        report_legacy_outcome_for_fence_test(
            &store,
            json!({"decisionID":decision,"outcome":outcome,"lastError":error}),
        )
        .await;
        let remaining = store.fence_rechecks().unwrap();
        assert_eq!(
            remaining.len(),
            1,
            "an inconclusive probe is not successful serving"
        );
        assert!(
            remaining[0].next_recheck_at <= receipt + 1000,
            "{outcome}/{error:?} must not hold a route for another hour"
        );
    }
}

#[tokio::test]
async fn legacy_credit_window_is_decoder_only_and_success_or_operator_clear_heals_it() {
    use striatum_core::route_state_store::ProviderOutcome;
    async fn report(
        store: &SharedStore,
        credentials: &SharedBrocaCredentials,
        params: serde_json::Value,
    ) {
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            7,
            1,
            99,
            serde_json::to_vec(&json!({"method":ROUTE_SET_DECISION_OUTCOME_OP,"params":params}))
                .unwrap(),
        )
        .unwrap();
        let (tx, mut rx) = mpsc::channel(1);
        handle_set_decision_outcome(
            frame,
            &tx,
            store,
            &config_overrides::live_config(Path::new("/nonexistent/credit-outcome.jsonc")),
            credentials,
        )
        .await
        .unwrap();
        let ack: serde_json::Value =
            serde_json::from_slice(&rx.recv().await.unwrap().body).unwrap();
        assert_eq!(ack["result"]["ok"], true, "{ack}");
    }
    for (member, used, retry) in [
        ("limitWindow", 0.0, None),
        ("limit_window", 100.0, Some(30)),
        ("limitWindow", 100.0, Some(7200)),
    ] {
        let receipt = now_ms() as i64;
        let _clock = InjectedClock::set(receipt as u64);
        let rig = Rig::new("legacy-credit-window");
        let store: SharedStore = Arc::new(rig.open_store());
        let credentials = vault_listing(&[("oauth:xai", &["xai"], Some("xai-account"))]);
        let quota =
            ACCOUNT_QUOTA.get_or_init(|| Arc::new(std::sync::Mutex::new(Default::default())));
        let mut state = account_quota::AccountQuotaState::default();
        account_quota::apply_provider_reply(&mut state, "grok", &serde_json::to_vec(&json!({
                "result":[{"provider":"grok","apiProvider":"xai","account":"xai-account","credentialRef":"oauth:xai",
                    "fetchedAt":account_selection::rfc3339(receipt),"usage":{"primary":{"usedPercent":used,"windowMinutes":10080}}}],
                "completeProviders":["grok"]
            })).unwrap(), receipt).unwrap();
        *quota.lock().unwrap() = state;
        let input = DecisionInput {
            selected_provider_id: Some("xai".into()),
            selected_model_id: Some("grok-4.3".into()),
            ..Default::default()
        };
        let failed = store.record_decision(&input).unwrap();
        let identity = ProviderOutcome {
            account_ref: "xai-account".into(),
            credential_id: Some("oauth:xai".into()),
            ..Default::default()
        };
        store
            .set_decision_provider_identity(&failed, &identity)
            .unwrap();
        let mut provider = json!({"accountRef":"xai-account","credentialId":"oauth:xai","providerCode":"account_limit_exhausted"});
        provider[member] = json!("credit");
        let mut params =
            json!({"decisionID":failed,"outcome":"interrupted","providerOutcome":provider});
        if let Some(retry) = retry {
            params["retryAfterSecs"] = json!(retry);
        }
        let decoded: SetDecisionOutcomeParams = serde_json::from_value(params.clone()).unwrap();
        let decoded = decoded.provider_outcome.unwrap();
        assert_eq!(decoded.limit_window.as_deref(), Some("credit"));
        let emitted = serde_json::to_value(&decoded.identity).unwrap();
        assert!(emitted.get("limitWindow").is_none() && emitted.get("limit_window").is_none());
        report(&store, &credentials, params).await;
        let fences = store.non_quota_account_route_fences(receipt).unwrap();
        assert_eq!(
            fences.len(),
            1,
            "credit is independent of the quota reading"
        );
        assert_eq!(
            fences[0].until_ms,
            receipt + retry.unwrap_or(3600).min(3600) * 1000
        );
        assert!(store.account_route_fences(receipt).unwrap().is_empty());
        assert!(store
            .fence_rechecks()
            .unwrap()
            .iter()
            .all(|clock| !clock.quota));

        if member == "limit_window" {
            let quota = quota.lock().unwrap().clone();
            credential_fences::lift_for_operator(&store, &credentials, &quota, "oauth:xai")
                .unwrap();
            assert!(store
                .non_quota_account_route_fences(receipt)
                .unwrap()
                .is_empty());
            continue;
        }

        // A later successful execution on the same serving identity proves
        // recovery, unlike even a freshly replenished quota allowance.
        let recovered = store.record_decision(&input).unwrap();
        store
            .set_decision_provider_identity(&recovered, &identity)
            .unwrap();
        report(
            &store,
            &credentials,
            json!({"decisionID":recovered,"outcome":"completed"}),
        )
        .await;
        assert!(store
            .non_quota_account_route_fences(receipt)
            .unwrap()
            .is_empty());
    }
}

async fn clear_fences_as(
    store: &SharedStore,
    channel: u16,
    principal: &str,
    credential: &str,
) -> Frame {
    let frame = Frame::build(
        FrameType::Request,
        Flags::new(false, Priority::Interactive, false),
        channel,
        1,
        99,
        serde_json::to_vec(&json!({"method": ROUTE_CLEAR_CREDENTIAL_FENCES_OP,
                "params": {"credentialId": credential}}))
        .unwrap(),
    )
    .unwrap();
    let (tx, mut rx) = mpsc::channel(1);
    // The request loop decides who may ask, before the handler runs.
    let no_settings = cortexkit_test_support::scratch_root().join("no-settings.jsonc");
    assert!(handle_frame(
        frame,
        &tx,
        &Arc::new(Mutex::new(QuotaCache::default())),
        store,
        &BoundRoutes::for_test(channel, 1, principal),
        &Arc::new(Mutex::new(None)),
        &no_settings,
        &empty_broca_credentials(),
        &Arc::new(Mutex::new(CatalogReachHealth::new(600_000))),
    )
    .await
    .unwrap());
    rx.recv().await.unwrap()
}

/// The operator op lifts every fence on the named credential at once, for
/// use right after a top-up. Only the operator's own routes may call it:
/// any other module principal, and unverified routes, are refused.
#[tokio::test]
async fn the_operator_op_lifts_fences_and_refuses_non_operators() {
    let rig = Rig::new("credential-fence-operator-lift");
    let store: SharedStore = Arc::new(rig.open_store());
    let refusal = |provider: &str| striatum_core::route_state_store::CredentialRefusal {
        provider_id: provider.into(),
        credential_id: "apikey:inception".into(),
        code: "billing_exhausted".into(),
    };
    let credentials = empty_broca_credentials();
    for provider in ["inception", "other"] {
        credential_fences::record(&store, &credentials, &refusal(provider), now_ms() as i64)
            .unwrap();
    }
    assert_eq!(store.credential_entitlement_fences().unwrap().len(), 2);
    let now = now_ms() as i64;
    for (provider, credential, model) in [
        ("inception", "apikey:inception", "model-a"),
        ("other", "apikey:inception", "model-b"),
        ("other", "apikey:other", "model-b"),
    ] {
        store
            .record_account_route_fence(&striatum_store::AccountRouteFence {
                provider: provider.into(),
                credential_id: credential.into(),
                model: model.into(),
                until_ms: now + 600_000,
                decision_id: "reset-decision".into(),
                recorded_at: now,
            })
            .unwrap();
    }
    // The daemon's direct principal represents the local shell operator.
    let reply = clear_fences_as(&store, 501, "direct", "apikey:inception").await;
    assert_eq!(reply.header.ty, FrameType::Response, "{reply:?}");
    let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(
        body["result"]["lifted"],
        json!([
            {"providerId": "inception", "code": "billing_exhausted"},
            {"providerId": "other", "code": "billing_exhausted"},
        ]),
        "the reply names what was lifted: {body}"
    );
    assert!(store.credential_entitlement_fences().unwrap().is_empty());
    let remaining = store.account_route_fences(now).unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].credential_id, "apikey:other");
    // The reserved Callosum principal represents the phone's operator bridge.
    credential_fences::record(&store, &credentials, &refusal("inception"), now_ms() as i64)
        .unwrap();
    let reply = clear_fences_as(&store, 502, "reserved:callosum", "apikey:inception").await;
    assert_eq!(reply.header.ty, FrameType::Response, "{reply:?}");
    let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(
        body["result"]["lifted"].as_array().unwrap().len(),
        1,
        "{body}"
    );
    assert!(store.credential_entitlement_fences().unwrap().is_empty());
    // Any other module principal is refused, naming its principal.
    credential_fences::record(&store, &credentials, &refusal("inception"), now_ms() as i64)
        .unwrap();
    let reply = clear_fences_as(&store, 503, "reserved:broca", "apikey:inception").await;
    assert_eq!(reply.header.ty, FrameType::Error, "{reply:?}");
    let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(body["code"], "not_permitted", "{body}");
    assert!(
        body["message"].as_str().unwrap().contains("reserved:broca"),
        "the refusal names the principal: {body}"
    );
    assert_eq!(store.credential_entitlement_fences().unwrap().len(), 1);
    // So is an unverified route.
    let reply = clear_fences_as(&store, 504, "unverified", "apikey:inception").await;
    assert_eq!(reply.header.ty, FrameType::Error, "{reply:?}");
    let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(body["code"], "not_permitted", "{body}");
    assert_eq!(store.credential_entitlement_fences().unwrap().len(), 1);
}

/// Routing deploys before core, and core may run against an older routing, so
/// neither side may reject the other's report: unknown members of
/// `providerOutcome` and of `credentialRefusal` are ignored.
#[test]
fn the_outcome_report_ignores_unknown_fields() {
    let params: SetDecisionOutcomeParams = serde_json::from_value(json!({
            "decisionID": "d", "outcome": "error", "futureField": 1,
            "providerOutcome": {"accountRef": "a", "futureField": true,
                "credentialRefusal": {"providerId": "p", "credentialId": "c", "code": "ENTITLEMENT_ERROR", "futureField": "x"}}
        }))
        .unwrap();
    let refusal = params
        .provider_outcome
        .unwrap()
        .identity
        .credential_refusal
        .unwrap();
    assert_eq!(
        (refusal.provider_id.as_str(), refusal.credential_id.as_str()),
        ("p", "c")
    );
    // A report from a core that predates the field still decodes.
    let old: SetDecisionOutcomeParams = serde_json::from_value(json!({
        "decisionID": "d", "outcome": "error", "providerOutcome": {"accountRef": "a"}
    }))
    .unwrap();
    assert_eq!(
        old.provider_outcome.unwrap().identity.credential_refusal,
        None
    );
}

fn usage_params(id: &str) -> serde_json::Value {
    json!({
        "messageID": id,
        "providerID": "provider",
        "modelID": "model",
        "variant": "high",
        "outputTokens": 100.0,
        "reasoningTokens": 0.0,
        "createdMs": 1_000.0,
        "completedMs": 2_000.0,
    })
}

async fn run_record_usage(store: &SharedStore, params: serde_json::Value) -> serde_json::Value {
    let frame = run_route_wire_request(
        store,
        json!({ "method": ROUTE_RECORD_USAGE_OP, "params": params }),
    )
    .await;
    serde_json::from_slice::<serde_json::Value>(&frame.body).unwrap()["result"].clone()
}

fn usage_row_count(rig: &Rig, id: Option<&str>) -> i64 {
    let connection = rusqlite::Connection::open(rig.dir.join("store.db")).unwrap();
    match id {
        Some(id) => connection
            .query_row(
                "SELECT COUNT(*) FROM model_route_usage WHERE id = ?1",
                [id],
                |row| row.get(0),
            )
            .unwrap(),
        None => connection
            .query_row("SELECT COUNT(*) FROM model_route_usage", [], |row| {
                row.get(0)
            })
            .unwrap(),
    }
}

#[tokio::test]
async fn route_record_usage_speed_sample_is_separate_and_idempotent() {
    let rig = Rig::new("record-speed-sample");
    let store = Arc::new(rig.open_store());
    let mut params = usage_params("generation");
    params["speed_sample"] = json!(true);
    params["service_tier"] = json!("fast");
    params["speed"] = json!("fast");
    params["reasoningTokens"] = json!(25);
    params["inputTokens"] = json!(999);
    params["workloadClass"] = json!("ephemeral");
    assert_eq!(
        run_record_usage(&store, params.clone()).await,
        json!({"recorded":true,"usage_recorded":false})
    );
    params["outputTokens"] = json!(9999);
    assert_eq!(
        run_record_usage(&store, params).await,
        json!({"recorded":false,"usage_recorded":false})
    );
    assert_eq!(usage_row_count(&rig, None), 0);
    let connection = rusqlite::Connection::open(rig.dir.join("store.db")).unwrap();
    let row = connection
        .query_row(
            "SELECT COUNT(*), service_tier, speed, output_tokens,
            reasoning_tokens FROM model_route_speed_samples",
            [],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, i64>(4)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(row, (1, "fast".into(), "fast".into(), 125, 25));
}

#[tokio::test]
async fn route_record_usage_speed_sample_defaults_and_invalid_durations() {
    let rig = Rig::new("record-speed-defaults");
    let store = Arc::new(rig.open_store());
    let mut params = usage_params("reasoning-only");
    params["speed_sample"] = json!(true);
    params["outputTokens"] = json!(0);
    params["reasoningTokens"] = json!(200);
    assert_eq!(
        run_record_usage(&store, params.clone()).await,
        json!({"recorded":true,"usage_recorded":false})
    );
    for (index, completed) in [1_000, 0].into_iter().enumerate() {
        params["messageID"] = json!(format!("invalid-{index}"));
        params["completedMs"] = json!(completed);
        assert_eq!(
            run_record_usage(&store, params.clone()).await,
            json!({"recorded":false,"usage_recorded":false})
        );
    }
    assert_eq!(usage_row_count(&rig, None), 0);
    let connection = rusqlite::Connection::open(rig.dir.join("store.db")).unwrap();
    let row = connection
        .query_row(
            "SELECT COUNT(*), service_tier, speed, output_tokens
            FROM model_route_speed_samples",
            [],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, i64>(3)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(row, (1, None, None, 200));
}

#[test]
fn provider_wide_cooldown_cools_all_capacity_keys_for_provider_and_only_that_provider() {
    let rig = Rig::new("provider-wide-cooldown");
    let store = rig.open_store();
    store
        .upsert_fact(&fact("p", "a"), FactSource::Override)
        .unwrap();
    store
        .upsert_fact(&fact("p", "b"), FactSource::Override)
        .unwrap();
    store
        .upsert_fact(&fact("q", "c"), FactSource::Override)
        .unwrap();

    let params = RecordCooldownParams {
        route_key: "p/a/high".into(),
        capacity_key: "p/a".into(),
        credential_id: None,
        cooldown_until: Some(7_000.0),
        quota_exhausted_until: Some(9_000.0),
        quota_pressure: None,
        wall_class: None,
        provider_wide: true,
        increment_quota_error: true,
        increment_failure: true,
        last_error: Some("quota exhausted".into()),
    };
    record_cooldown_update(&store, &params).unwrap();

    let snap = store.build_snapshot(1_000.0).unwrap();
    for capacity_key in ["p/a", "p/b"] {
        let state = snap
            .by_capacity
            .get(
                &striatum_core::CapacityId::from_legacy_key(capacity_key)
                    .unwrap()
                    .to_owned_id(),
            )
            .expect("provider capacity cooled");
        assert_eq!(state.cooldown_until, Some(7_000.0));
        assert_eq!(state.quota_exhausted_until, Some(9_000.0));
    }
    assert_eq!(
        snap.by_capacity
            .get(&striatum_core::CapacityId::from_parts(
                "q".to_owned(),
                "c".to_owned()
            ))
            .and_then(|state| state.cooldown_until),
        None,
        "other providers must stay untouched"
    );
}

#[tokio::test]
async fn typed_provider_report_classifies_without_reading_diagnostic_text() {
    let rig = Rig::new("typed-provider-error-report");
    let store = Arc::new(rig.open_store());
    for (class, outcome, expected) in [
        ("transient", "session_error", "interrupted"),
        ("permanent", "session_error", "session_error"),
        ("transient", "completed", "completed"),
    ] {
        let decision = store
            .record_decision(&DecisionInput {
                selected_route_key: Some("test/model".into()),
                selected_provider_id: Some("test".into()),
                selected_model_id: Some("model".into()),
                target_agent: "mason".into(),
                requirements_json: "{}".into(),
                score_json: "{}".into(),
                rejected_json: "[]".into(),
                ..Default::default()
            })
            .unwrap();
        let response = run_route_wire_request(&store, json!({
                "method": ROUTE_SET_DECISION_OUTCOME_OP,
                "params": {"decisionID": decision, "outcome": outcome,
                    "lastError":"opaque diagnostic identical for both reports",
                    "providerOutcome":{"accountRef":"account","errorClass":class,"providerCode":"server_is_overloaded"}}
            })).await;
        assert_eq!(response.header.ty, FrameType::Response);
        assert_eq!(
            store
                .get_decision_by_id(&decision)
                .unwrap()
                .unwrap()
                .outcome
                .as_deref(),
            Some(expected)
        );
    }
}
