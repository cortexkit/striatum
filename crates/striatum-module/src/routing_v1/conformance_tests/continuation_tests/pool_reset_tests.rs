use super::*;

mod retry_scope_tests;

const NOW: u64 = 1_800_000_000_000;
const MONDAY: u64 = 1_800_259_200_000;
const FRIDAY: u64 = 1_800_604_800_000;
const PROVIDER: &str = fixture::SUBSCRIPTION_PROVIDER;

fn catalog(count: usize, reversed: bool) -> Catalog {
    let mut catalog = fixture::continue_catalog();
    let first = catalog
        .accounts
        .iter()
        .find(|account| account.account_id == "account-1")
        .unwrap()
        .clone();
    catalog.accounts = (1..=count)
        .map(|number| {
            let mut account = first.clone();
            account.account_id = format!("account-{number}");
            account.credential_id = format!("credential-{number}");
            account
        })
        .collect();
    if reversed {
        catalog.accounts.reverse();
    }
    catalog
}

async fn install(subject: &KitSubject, count: usize, reversed: bool) {
    let catalog = catalog(count, reversed);
    subject.configure_catalog(&catalog).await.unwrap();
    *crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap() = account_state(&catalog.accounts, false);
}

async fn start(subject: &KitSubject, tier: Option<&str>, reset: Option<u64>) -> (Route, Value) {
    subject
        .configure_consumers(&fixture::consumers())
        .await
        .unwrap();
    let harness = subject.harness();
    let consumer = harness.bind(reserved(fixture::CONSUMER), None).await;
    let mut selection = json!({"consumer":fixture::SUMMARY,"pin":fixture::HOLD_FIRST,
        "requirements":{"iq":50},"task_ref":"continued-task"});
    if let Some(tier) = tier {
        selection["service_tier"] = json!(tier);
    }
    let selected = result(consumer.call("route.select", &selection).await);
    let runner = harness
        .bind(
            reserved(selected["runner"]["module"].as_str().unwrap()),
            None,
        )
        .await;
    let admitted = result(
        runner
            .call(
                "route.account_for",
                &json!({"provider":PROVIDER,
        "model":"model-c","decision_id":selected["decision_id"],"admission_id":"admission",
        "conversation_key":"conversation","initial_input_bytes":65536}),
            )
            .await,
    );
    assert_eq!(admitted["account"]["account_id"], "account-1", "{admitted}");
    if let Some(tier) = tier {
        assert_eq!(admitted["service_tier_chosen"], tier, "{admitted}");
    }
    result(
        runner
            .call(
                "route.account_observe",
                &json!({"event_id":"started",
        "kind":"admission_started","admission_id":"admission","run_id":"run"}),
            )
            .await,
    );
    let mut request = json!({"mode":"continue","run_id":"run","admission_id":"admission",
        "conversation_key":"conversation","previous_decision_id":selected["decision_id"],
        "selection_id":"selection","exhausted":{"credential_id":admitted["account"]["credential_id"],
        "account":"account-1","limit_window":"seven_day","observed_at_ms":NOW}});
    if let Some(reset) = reset {
        request["exhausted"]["resets_at_ms"] = json!(reset);
    }
    (runner, request)
}

fn subject() -> KitSubject {
    KitSubject {
        observe_blocks: Mutex::new(false),
        media: Mutex::new(Default::default()),
        harness: Mutex::new(Harness::new("continue-pool-reset")),
    }
}

fn reading(account: usize, used: f64, reset: u64) {
    quota_reading(
        account,
        json!({
            "primary":{"usedPercent":0,"windowMinutes":300},
            "secondary":{"usedPercent":used,"windowMinutes":10080,
                "resetsAt":account_selection::rfc3339(reset as i64)}
        }),
    );
}

fn quota_reading(account: usize, usage: Value) {
    let now = account_selection::now_ms();
    let reply = json!({"result":[{
        "provider":QUOTA_SOURCE,"apiProvider":PROVIDER,"account":format!("account-{account}"),
        "source":"vault","fetchedAt":account_selection::rfc3339(now),"usage":usage
    }]});
    account_quota::apply_provider_reply(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        QUOTA_SOURCE,
        &serde_json::to_vec(&reply).unwrap(),
        now,
    )
    .unwrap();
}

fn assert_no_pool_fences(store: &striatum_store::SqliteRouteStateStore) {
    let fences = store
        .account_read(|tx| tx.active_pool_fences(PROVIDER))
        .unwrap();
    assert!(fences.is_empty(), "{fences:?}");
}

fn credential_fence(subject: &KitSubject, account: usize, code: &str, observed_at: i64) {
    let credential_id = format!("credential-{account}");
    let harness = subject.harness();
    let fingerprint = {
        let shared = harness.credentials();
        let credentials = shared.lock().unwrap();
        if code == "signed_out" {
            credentials.signed_out_fingerprint(&credential_id)
        } else {
            credentials.refusal_fingerprint(&credential_id)
        }
    };
    let crate::broca_credentials::ListingLookup::Listed(fingerprint) = fingerprint else {
        panic!("expected a listed credential");
    };
    harness
        .store()
        .record_credential_entitlement_fence(
            &striatum_core::route_state_store::CredentialRefusal {
                provider_id: PROVIDER.into(),
                credential_id,
                code: code.into(),
            },
            Some(&fingerprint),
            observed_at,
        )
        .unwrap();
}

fn weekly(accounts: usize, reset: u64) -> Value {
    json!({"accounts":accounts,"resets_at_ms":reset,"limit_window":"seven_day"})
}

async fn held(runner: &Route, request: &Value, snapshot: &Value) -> Value {
    let answer = result(runner.call("route.account_for", request).await);
    assert_eq!(answer["kind"], "hold", "{answer}");
    assert!(
        matches!(
            answer["routing_code"].as_str(),
            Some("account_pool_exhausted" | "account_pool_reserve_limited")
        ),
        "{answer}"
    );
    assert_eq!(answer["pool_reset"], *snapshot, "{answer}");
    if snapshot.is_null() {
        assert!(answer.get("pool_reset").is_none(), "{answer}");
    }
    assert!(answer["detail"].get("pool_reset").is_none(), "{answer}");
    answer
}

#[tokio::test]
async fn seven_accounts_show_the_earliest_week_not_the_earlier_probe() {
    for reversed in [false, true] {
        for reserve_owns_monday in [false, true] {
            let _clock = crate::InjectedClock::set(NOW);
            let subject = subject();
            install(&subject, 1, reversed).await;
            let (runner, mut request) = start(&subject, None, Some(FRIDAY)).await;
            install(&subject, 8, reversed).await;
            subject.harness().edit_config(|config| {
                config["providers"][PROVIDER]["accounts"]["weekly_reserve_percent"] = json!(1);
            });
            let winner = if reserve_owns_monday { 7 } else { 2 };
            for account in 2..=7 {
                reading(
                    account,
                    if account == 7 { 99.0 } else { 100.0 },
                    if account == winner { MONDAY } else { FRIDAY },
                );
            }
            // A login excluded from the count can still have an earlier recheck.
            let signed_out_at = NOW as i64 - 1_000;
            credential_fence(&subject, 8, "signed_out", signed_out_at);
            for attempt in 0..3 {
                request["selection_id"] = json!(format!("headline-{attempt}"));
                let answer = held(&runner, &request, &weekly(7, MONDAY)).await;
                assert_eq!(answer["until_ms"], signed_out_at + 3_600_000, "{answer}");
                assert_eq!(
                    answer["detail"], "no compatible account is available",
                    "{answer}"
                );
            }
        }
    }
}

#[tokio::test]
async fn reports_use_exact_provider_times_or_count_without_a_retry_hint_date() {
    for source in ["request", "bound observation", "retry hint"] {
        let _clock = crate::InjectedClock::set(NOW);
        let subject = subject();
        install(&subject, 1, false).await;
        let reset = MONDAY + 123;
        let (runner, mut request) =
            start(&subject, None, (source == "request").then_some(reset)).await;
        let expected = match source {
            "bound observation" => {
                let answer = result(
                    runner
                        .call(
                            "route.account_observe",
                            &json!({"event_id":"limit",
                    "kind":"account_limit_exhausted","admission_id":"admission","run_id":"run",
                    "served_account_id":"account-1","credential_id":"credential-1",
                    "limit_window":"seven_day","observed_at_ms":NOW,"resets_at_ms":reset,
                    "resets_at_source":"header"}),
                        )
                        .await,
                );
                assert_eq!(answer["observation"]["bound"], true, "{answer}");
                weekly(1, reset)
            }
            "retry hint" => {
                request["exhausted"]["retry_after_s"] = json!(120);
                json!({"accounts":1})
            }
            _ => weekly(1, reset),
        };
        for attempt in 0..2 {
            request["selection_id"] = json!(format!("report-{attempt}"));
            held(&runner, &request, &expected).await;
        }
    }
}

#[tokio::test]
async fn a_set_back_report_no_longer_blocks_the_current_account() {
    let _clock = crate::InjectedClock::set(NOW);
    let subject = subject();
    install(&subject, 1, false).await;
    let short_reset = NOW + 14_400_000;
    let weekly_reset = NOW + 7_200_000;
    let (runner, mut request) = start(&subject, None, Some(short_reset)).await;
    request["exhausted"]["limit_window"] = json!("five_hour");
    let first = held(
        &runner,
        &request,
        &json!({"accounts":1,
        "resets_at_ms":short_reset,"limit_window":"five_hour"}),
    )
    .await;

    let _later = crate::InjectedClock::set(NOW + 1_000);
    // The failed window has been set back, but a separate confirmed limit
    // keeps the account from resuming. Its earlier reset must now win.
    reading(1, 100.0, weekly_reset);
    let observation = result(
        runner
            .call(
                "route.account_observe",
                &json!({"event_id":"weekly-limit",
        "kind":"account_limit_exhausted","admission_id":"admission","run_id":"run",
        "served_account_id":"account-1","credential_id":"credential-1","limit_window":"seven_day",
        "observed_at_ms":NOW + 1_000,"resets_at_ms":weekly_reset,"resets_at_source":"body"}),
            )
            .await,
    );
    assert_eq!(observation["observation"]["bound"], true, "{observation}");
    assert_eq!(
        held(&runner, &request, &first["pool_reset"]).await["pool_reset"],
        first["pool_reset"]
    );
    request["selection_id"] = json!("after-setback");
    held(&runner, &request, &weekly(1, weekly_reset)).await;
}

#[tokio::test]
async fn an_elapsed_report_without_a_block_does_not_hide_the_live_window_reset() {
    let short_reset = NOW + 7_200_000;
    let expected = json!({"accounts":1,"resets_at_ms":short_reset,"limit_window":"five_hour"});
    for (live_fence, week_used) in [(false, 60), (true, 50), (true, 60)] {
        let _clock = crate::InjectedClock::set(NOW);
        let subject = subject();
        install(&subject, 1, false).await;
        let (runner, request) = start(&subject, None, Some(NOW + 1_000)).await;
        let _later = crate::InjectedClock::set(NOW + 2_000);
        let short_used = if live_fence { 100 } else { 0 };
        quota_reading(
            1,
            json!({
                "primary":{"usedPercent":short_used,"windowMinutes":300,
                    "resetsAt":account_selection::rfc3339(short_reset as i64)},
                "secondary":{"usedPercent":week_used,"windowMinutes":10080,
                    "resetsAt":account_selection::rfc3339(FRIDAY as i64)}
            }),
        );
        let harness = subject.harness();
        let store = harness.store();
        assert_no_pool_fences(store);
        assert!(store.fence_rechecks().unwrap().is_empty());
        if live_fence {
            let observation = result(
                runner
                    .call(
                        "route.account_observe",
                        &json!({"event_id":"live-short-limit","kind":"account_limit_exhausted",
                            "admission_id":"admission","run_id":"run","served_account_id":"account-1",
                            "credential_id":"credential-1","limit_window":"five_hour",
                            "observed_at_ms":NOW + 2_000,"resets_at_ms":short_reset,
                            "resets_at_source":"body"}),
                    )
                    .await,
            );
            assert_eq!(observation["observation"]["bound"], true, "{observation}");
        }
        let assert_independent_fence_state = || {
            let fences = store
                .account_read(|tx| tx.active_pool_fences(PROVIDER))
                .unwrap();
            let origins = store.fence_rechecks().unwrap();
            assert_eq!(fences.len(), usize::from(live_fence), "{fences:?}");
            assert_eq!(origins.len(), usize::from(live_fence), "{origins:?}");
            if let Some(fence) = fences.first() {
                assert_eq!(fence.evidence.account_id, "account-1");
                assert_eq!(fence.evidence.observed_at, (NOW + 2_000) as i64);
                assert_eq!(fence.pool_key.as_ref().unwrap().window_minutes, Some(300));
                assert_eq!(origins[0].kind, "account");
            }
        };
        assert_independent_fence_state();
        let answer = result(runner.call("route.account_for", &request).await);
        assert_independent_fence_state();
        eprintln!("live_fence={live_fence} seven_day={week_used}: {answer}");
        if !live_fence {
            assert_eq!(answer["kind"], "offer", "{answer}");
            assert_eq!(answer["account"], "account-1", "{answer}");
            assert!(answer.get("pool_reset").is_none(), "{answer}");
        } else {
            assert_eq!(answer["kind"], "hold", "{answer}");
            assert_eq!(answer["routing_code"], "account_pool_exhausted", "{answer}");
            assert_eq!(answer["pool_reset"], expected, "{answer}");
        }
    }
}

#[tokio::test]
async fn a_runner_report_does_not_replace_another_window_at_the_same_time() {
    let report_reset = NOW + 7_200_000;
    for (with_origin, reported_at) in [(false, NOW), (true, NOW + 1_000), (true, NOW)] {
        let _clock = crate::InjectedClock::set(NOW);
        let subject = subject();
        install(&subject, 1, false).await;
        let (runner, mut request) = start(&subject, None, Some(report_reset)).await;
        request["exhausted"]["observed_at_ms"] = json!(reported_at);
        quota_reading(1, json!({"primary":{"usedPercent":60,"windowMinutes":300}}));
        let harness = subject.harness();
        let store = harness.store();
        if with_origin {
            let observation = result(
                runner
                    .call(
                        "route.account_observe",
                        &json!({"event_id":"undated-short-limit","kind":"account_limit_exhausted",
                            "admission_id":"admission","run_id":"run","served_account_id":"account-1",
                            "credential_id":"credential-1","limit_window":"five_hour",
                            "observed_at_ms":NOW}),
                    )
                    .await,
            );
            assert_eq!(observation["observation"]["bound"], true, "{observation}");
        }
        assert_no_pool_fences(store);
        let origins = store.fence_rechecks().unwrap();
        assert_eq!(origins.len(), usize::from(with_origin), "{origins:?}");
        let _later = crate::InjectedClock::set(NOW + 2_000);
        if let Some(origin) = origins.first() {
            assert_eq!(origin.kind, "non_quota_route");
            assert_eq!(origin.credential_id.as_deref(), Some("credential-1"));
            assert_eq!(origin.model.as_deref(), Some("model-c"));
            assert_eq!(origin.evidence_at, NOW as i64);
            let evidence: Value = serde_json::from_str(&origin.evidence).unwrap();
            assert_eq!(evidence[2], "five_hour", "{evidence}");
            assert_eq!(evidence[3]["used_percent"], 60.0, "{evidence}");

            let refused = runner
                .call(
                    "route.account_for",
                    &json!({"provider":PROVIDER,"model":"model-c","admission_id":"fresh",
                        "conversation_key":"fresh"}),
                )
                .await;
            assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
            assert_eq!(refused.1["code"], "account_pool_exhausted", "{}", refused.1);
            let detail = &refused.1["detail"];
            assert_eq!(
                detail["exclusions"][0]["reason"], "route_fenced",
                "{detail}"
            );
            assert_eq!(detail["pool_reset"], json!({"accounts":1}), "{detail}");
            eprintln!("ordinary admission with five-hour origin: {detail}");
        }
        let answer = result(runner.call("route.account_for", &request).await);
        eprintln!("with_origin={with_origin} reported_at={reported_at}: {answer}");
        assert_eq!(answer["kind"], "hold", "{answer}");
        assert_eq!(answer["routing_code"], "account_pool_exhausted", "{answer}");
        let expected = if with_origin {
            json!({"accounts":1})
        } else {
            weekly(1, report_reset)
        };
        assert_eq!(answer["pool_reset"], expected, "{answer}");
    }
}

#[tokio::test]
async fn final_hold_counts_original_eligible_accounts_after_the_code_rewrite() {
    for reversed in [false, true] {
        for quota_sibling in [false, true] {
            let _clock = crate::InjectedClock::set(NOW);
            let subject = subject();
            install(&subject, 1, reversed).await;
            let (runner, request) = start(&subject, None, Some(FRIDAY)).await;
            install(&subject, 3, reversed).await;
            credential_fence(&subject, 2, "billing_exhausted", NOW as i64 - 1_000);
            if quota_sibling {
                reading(3, 100.0, MONDAY);
            } else {
                credential_fence(&subject, 3, "signed_out", NOW as i64 - 1_000);
            }
            let expected = if quota_sibling {
                weekly(2, MONDAY)
            } else {
                weekly(1, FRIDAY)
            };
            let answer = held(&runner, &request, &expected).await;
            let code = if quota_sibling {
                "account_pool_reserve_limited"
            } else {
                "account_pool_exhausted"
            };
            assert_eq!(answer["routing_code"], code, "{answer}");
        }
    }
}

#[tokio::test]
async fn final_hold_replay_retains_the_original_snapshot_after_the_roster_and_clock_change() {
    for reversed in [false, true] {
        let _clock = crate::InjectedClock::set(NOW);
        let subject = subject();
        install(&subject, 1, reversed).await;
        let (runner, mut request) = start(&subject, None, Some(FRIDAY)).await;
        install(&subject, 2, reversed).await;
        reading(2, 100.0, MONDAY);
        let original = held(&runner, &request, &weekly(2, MONDAY)).await;
        let harness = subject.harness();
        let decisions = || harness.store().account_decisions("serve", 100).unwrap();
        let recorded = decisions();
        for decision in &recorded {
            assert!(!decision.decision_json.contains("pool_reset"));
            assert!(!decision
                .context_json
                .as_deref()
                .unwrap_or_default()
                .contains("pool_reset"));
        }

        let _later = crate::InjectedClock::set(MONDAY + 1_000);
        install(&subject, 3, reversed).await;
        reading(2, 100.0, FRIDAY);
        reading(3, 100.0, FRIDAY - 1_000);
        assert_eq!(held(&runner, &request, &weekly(2, MONDAY)).await, original);
        assert_eq!(decisions().len(), recorded.len(), "replay added a decision");

        request["selection_id"] = json!("new-selection");
        held(&runner, &request, &weekly(3, FRIDAY - 1_000)).await;
    }
}

#[tokio::test]
async fn replay_does_not_add_a_snapshot_to_a_hold_that_did_not_have_one() {
    for reversed in [false, true] {
        let _clock = crate::InjectedClock::set(NOW);
        let subject = subject();
        install(&subject, 1, reversed).await;
        let (runner, mut request) = start(&subject, None, None).await;
        request["exhausted"]["limit_window"] = json!("signed_out");
        let original = held(&runner, &request, &Value::Null).await;

        let _later = crate::InjectedClock::set(MONDAY + 1_000);
        install(&subject, 2, reversed).await;
        reading(2, 100.0, FRIDAY);
        assert_eq!(held(&runner, &request, &Value::Null).await, original);

        request["selection_id"] = json!("new-selection-with-quota");
        held(&runner, &request, &weekly(1, FRIDAY)).await;
    }
}

async fn fast_tier(subject: &KitSubject) {
    use cortexkit_role_routing::service_tier::ServiceTier;
    subject
        .configure_service_tiers(&BTreeMap::from([
            ("account-1".into(), vec![ServiceTier::Fast]),
            ("account-2".into(), vec![ServiceTier::Standard]),
        ]))
        .await
        .unwrap();
}

#[tokio::test]
async fn bound_tier_preparation_freezes_its_snapshot() {
    for reversed in [false, true] {
        let _clock = crate::InjectedClock::set(NOW);
        let subject = subject();
        install(&subject, 1, reversed).await;
        fast_tier(&subject).await;
        let (runner, mut request) = start(&subject, Some("fast"), Some(MONDAY)).await;
        install(&subject, 2, reversed).await;
        fast_tier(&subject).await;
        // The tier check sees no live Fast accounts. The stored route block
        // names no window, so shared timestamps do not tie it to the report.
        let store = subject.harness();
        store
            .store()
            .record_account_route_fence(&striatum_store::AccountRouteFence {
                provider: PROVIDER.into(),
                credential_id: "credential-1".into(),
                model: "model-c".into(),
                until_ms: MONDAY as i64,
                recorded_at: NOW as i64,
                decision_id: request["previous_decision_id"].as_str().unwrap().into(),
            })
            .unwrap();
        reading(2, 100.0, NOW + 60_000);
        let count_only = json!({"accounts":1});
        let original = held(&runner, &request, &count_only).await;
        // Preparation's detail is preserved instead of the final hold's message.
        assert_eq!(original["detail"]["exclusions"], json!([]), "{original}");
        assert_eq!(original["until_ms"], NOW + 900_000, "{original}");
        assert_eq!(
            original["detail"]["reset_at_ms"],
            NOW + 900_000,
            "{original}"
        );
        assert_eq!(original["detail"]["retry_after_s"], 900, "{original}");

        let _later = crate::InjectedClock::set(MONDAY + 1_000);
        install(&subject, 3, reversed).await;
        fast_tier(&subject).await;
        reading(1, 0.0, FRIDAY);
        reading(2, 100.0, FRIDAY);
        assert_eq!(held(&runner, &request, &count_only).await, original);

        request["selection_id"] = json!("tier-after-reset");
        let offer = result(runner.call("route.account_for", &request).await);
        assert_eq!(offer["kind"], "offer", "{offer}");
        assert!(offer.get("pool_reset").is_none(), "{offer}");
    }
}

#[tokio::test]
async fn bound_tier_waiting_for_a_reserved_probe_has_no_snapshot() {
    for reversed in [false, true] {
        let _clock = crate::InjectedClock::set(NOW);
        let subject = subject();
        install(&subject, 1, reversed).await;
        fast_tier(&subject).await;
        let (runner, mut request) = start(&subject, Some("fast"), None).await;
        install(&subject, 2, reversed).await;
        fast_tier(&subject).await;
        request["exhausted"]["limit_window"] = json!("signed_out");

        // Leave the only Fast login due for an entitlement probe owned by
        // another selection. There is no usage limit behind this reservation.
        credential_fence(&subject, 1, "ENTITLEMENT_ERROR", NOW as i64 - 3_600_001);
        let harness = subject.harness();
        let credentials = harness.credentials();
        let mut probes = crate::account_selection::ClassContext::load(
            harness.store(),
            &credentials,
            harness.operator_config(),
            crate::ACCOUNT_QUOTA.get(),
            NOW as i64,
        )
        .unwrap();
        probes
            .reserve_selection_probes(harness.store(), &credentials)
            .unwrap();
        let original = held(&runner, &request, &Value::Null).await;
        assert_eq!(original["detail"]["exclusions"], json!([]), "{original}");
        assert!(original["until_ms"].as_u64().unwrap() > NOW, "{original}");
        drop(probes);

        let _later = crate::InjectedClock::set(MONDAY + 1_000);
        install(&subject, 3, reversed).await;
        fast_tier(&subject).await;
        reading(2, 100.0, FRIDAY);
        assert_eq!(held(&runner, &request, &Value::Null).await, original);
    }
}
