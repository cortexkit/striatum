use super::*;
use crate::routing_v1::conformance_tests::{
    declare_fixture_decision_accounts, publish_fixture_providers, Route,
};
use cortexkit_claustrum_client::ChargeBasis;
use cortexkit_role_routing::capabilities::COST_NOTHING_EXTRA;

const NOW: u64 = 1_800_000_000_000;
const COVERED: &str = "apikey:pool-vendor:main";
const ALTERNATE: &str = "apikey:pool-vendor:second-plan";
const RUNNER: &str = "zeta-runner";

fn fixture(alternate: bool) -> Arc<Harness> {
    let mut keys = vec![
        ListedCredential {
            charge_basis: ChargeBasis::MeteredApi,
            ..key("apikey:pool-vendor:metered", &[POOL], &[POOL_VENDOR])
        },
        key("apikey:pool-vendor:unknown", &[POOL], &[POOL_VENDOR]),
    ];
    if alternate {
        keys.push(ListedCredential {
            charge_basis: ChargeBasis::SubscriptionIncluded,
            ..key(ALTERNATE, &[POOL], &[POOL_VENDOR])
        });
    }
    let harness = harness_with_pool_keys(Some(&["apikey"]), &keys);
    let shared = harness.credentials();
    {
        let mut credentials = shared.lock().unwrap();
        declare_fixture_decision_accounts(&mut credentials, RUNNER);
        let mut rows = credentials.listed_credentials().to_vec();
        rows.iter_mut()
            .find(|row| row.id == COVERED)
            .unwrap()
            .charge_basis = ChargeBasis::SubscriptionIncluded;
        let listing = ScopedCredentialListing {
            view: "fixture-cost-pool".into(),
            credentials: rows,
            ..Default::default()
        };
        assert!(credentials.apply_listing(&listing, NOW));
        crate::account_quota::apply_roster_listing(
            &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
            &listing,
            NOW as i64,
        );
    }
    let mut readings = vec![(COVERED, NOW, 20, Some(NOW + 600_000))];
    if alternate {
        readings.push((ALTERNATE, NOW, 20, Some(NOW + 600_000)));
    }
    super::super::select::key_readings(&harness, POOL, &readings);
    harness
}

fn request() -> Value {
    let mut request = select("mason");
    request["cost"] = json!("nothing_extra");
    request["pin"] = json!(format!("{POOL}/{POOL_MODEL_SHORT}"));
    request
}

fn reservations(harness: &Harness) -> (i64, i64) {
    harness.store().with_reader_for_test(|conn| {
        conn.query_row(
            "SELECT (SELECT count(*) FROM pool_key_lease), (SELECT count(*) FROM account_admission)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
    }).unwrap()
}

fn assert_selection(reply: (FrameType, Value)) -> Value {
    let (kind, body) = reply;
    assert_eq!(kind, FrameType::Response, "{body}");
    let chosen = &body["result"];
    assert_eq!(chosen["runner"]["module"], RUNNER, "{body}");
    assert_eq!(chosen["runner"]["auth"], json!({"pool": POOL}), "{body}");
    assert_eq!(chosen["cost"], "nothing_extra", "{body}");
    chosen.clone()
}

async fn admit(runner: &Route, selected: &Value, id: &str) -> (FrameType, Value) {
    runner
        .call(
            "route.account_for",
            &json!({
                "provider":selected["route"]["provider"], "model":selected["route"]["model"],
                "pool":selected["runner"]["auth"]["pool"], "decision_id":selected["decision_id"],
                "conversation_key":id, "admission_id":id,
            }),
        )
        .await
}

fn exhaust_pool_allowance_with_credits(harness: &Harness) {
    let at = |ms| crate::account_selection::rfc3339(ms as i64);
    let reset = at(NOW + 600_000);
    let reading = json!({
        "provider":"fixture-quota", "apiProvider":POOL, "account":COVERED,
        "credentialRef":COVERED, "source":"vault", "fetchedAt":at(NOW + 1),
        "usage":{
            "primary":{"windowMinutes":300,"usedPercent":7,"resetsAt":reset},
            "secondary":{"windowMinutes":10080,"usedPercent":100,"resetsAt":reset},
        },
        "spend":[{"id":"credits","label":"Credits","funding":"purchased","basis":"reported",
            "spendable":true,"remaining":{"minor":5000,"exponent":2,"unit":"USD"}}],
    });
    harness.set_quota_cache_for_test(crate::QuotaCache {
        windows: vec![serde_json::from_value(reading.clone()).unwrap()],
        refreshed_at_ms: NOW + 1,
        available: true,
        ..Default::default()
    });
    crate::account_quota::apply_provider_reply(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        "fixture-quota",
        &serde_json::to_vec(&json!({"result":[reading],"completeProviders":["fixture-quota"]}))
            .unwrap(),
        NOW as i64 + 1,
    )
    .unwrap();
}

#[tokio::test]
async fn restricted_pool_select_filters_old_and_wrong_method_runners_before_ranking() {
    const OLD: &str = "first-runner";
    const WRONG_METHOD: &str = "another-runner";
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture(false);
    harness.edit_config(|config| {
        config["runners"] = json!([{"module": OLD}, {"module": WRONG_METHOD}, {"module": RUNNER}]);
    });
    {
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        let mut cache = super::super::runners::DescribeCache::default();
        let old: Value = serde_json::from_str(include_str!(
            "../../../fixtures/broca-runner-serves-1126/role-describe-default-before.json"
        ))
        .unwrap();
        credentials.runner_describe_connected.insert(OLD.into());
        assert!(cache.reply(OLD, Some(&old), &mut credentials, NOW as i64));
        assert!(!credentials.runner_decision_accounts_only.contains_key(OLD));
        publish_fixture_providers(&mut credentials, OLD, &[POOL], true);

        credentials
            .runner_describe_connected
            .insert(WRONG_METHOD.into());
        assert!(cache.reply(WRONG_METHOD, Some(&json!({
            "capabilities":["decision_accounts_only", "routed_accounts"], "routed_accounts":["oauth"],
        })), &mut credentials, NOW as i64));
        declare_fixture_decision_accounts(&mut credentials, WRONG_METHOD);
        publish_fixture_providers(&mut credentials, WRONG_METHOD, &[POOL], true);
        // The ordinary cache may have methods absent from the verified
        // reply that authorized this runner for restricted decisions.
        credentials
            .runner_routed_accounts
            .insert(WRONG_METHOD.into(), vec!["apikey".into()]);
    }
    let caller = harness.bind(reserved("example-consumer"), None).await;
    let pin = request();
    super::super::describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let mut ranked = pin.clone();
        ranked.as_object_mut().unwrap().remove("pin");
        ranked["available_routes"] = json!([format!("{POOL}/{POOL_MODEL_SHORT}")]);
        assert_selection(caller.call("route.select", &ranked).await);
        assert_selection(caller.call("route.select", &pin).await);
        assert_eq!(reservations(&harness), (0, 0));

        for module in [OLD, WRONG_METHOD] {
            let mut ranked_runner = ranked.clone();
            ranked_runner["runners"] = json!([module]);
            let (kind, body) = caller.call("route.select", &ranked_runner).await;
            assert_eq!(kind, FrameType::Error, "{body}");
            assert_eq!(body["detail"]["reason"], "harness_unavailable", "{body}");
            assert_eq!(
                body["detail"]["causes"][0]["code"], "runner_unavailable",
                "{body}"
            );

            let mut pinned_runner = pin.clone();
            pinned_runner["runners"] = json!([module]);
            let (kind, body) = caller.call("route.select", &pinned_runner).await;
            assert_eq!(kind, FrameType::Error, "{body}");
            assert_eq!(body["code"], "pin_unavailable", "{body}");
            assert_eq!(body["detail"]["reason"], "not_available", "{body}");
            assert_eq!(
                body["detail"]["causes"][0]["code"], "runner_unavailable",
                "{body}"
            );
            pinned_runner.as_object_mut().unwrap().remove("cost");
            let (kind, body) = caller.call("route.select", &pinned_runner).await;
            assert_eq!(kind, FrameType::Response, "{body}");
            assert_eq!(body["result"]["runner"]["module"], module, "{body}");
        }

        {
            let shared = harness.credentials();
            let mut credentials = shared.lock().unwrap();
            super::super::runners::fixture_decision_role(
                &mut credentials,
                RUNNER,
                NOW as i64 - 300_000,
            );
        }
        let before = reservations(&harness);
        let (kind, body) = caller.call("route.select", &ranked).await;
        assert_eq!(kind, FrameType::Error, "{body}");
        assert_eq!(
            body["detail"]["causes"][0]["code"], "runner_unavailable",
            "{body}"
        );
        assert_eq!(reservations(&harness), before);
    })
    .await;
}

#[tokio::test]
async fn restricted_pool_admission_never_substitutes_a_metered_or_unknown_sibling() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture(false);
    harness.edit_config(|config| config["accounts"]["paid_credits"] = json!(true));
    let caller = harness.bind(reserved("example-consumer"), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let request = request();
    super::super::describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let included = assert_selection(caller.call("route.select", &request).await);
        let later = assert_selection(caller.call("route.select", &request).await);
        assert_eq!(reservations(&harness), (0, 0));
        let (kind, body) = admit(&runner, &included, "included").await;
        assert_eq!(kind, FrameType::Response, "{body}");
        assert_eq!(
            body["result"]["account"]["credential_id"], COVERED,
            "{body}"
        );
        assert!(body["result"].get("cost").is_none(), "{body}");

        exhaust_pool_allowance_with_credits(&harness);
        let before = reservations(&harness);
        let (kind, body) = admit(&runner, &later, "exhausted").await;
        assert_eq!(kind, FrameType::Error, "{body}");
        assert_eq!(body["code"], "account_pool_exhausted", "{body}");
        assert_eq!(reservations(&harness), before);
    })
    .await;
}

#[tokio::test]
async fn restricted_pool_admission_never_claims_a_newly_due_billing_probe() {
    let _clock = crate::InjectedClock::set(NOW);
    for alternate in [false, true] {
        let harness = fixture(alternate);
        let caller = harness.bind(reserved("example-consumer"), None).await;
        let runner = harness.bind(reserved(RUNNER), None).await;
        let store = harness.store();
        let selected = assert_selection(
            super::super::describe::with_candidate_capabilities(
                &[COST_NOTHING_EXTRA],
                caller.call("route.select", &request()),
            )
            .await,
        );
        assert_eq!(reservations(&harness), (0, 0));
        store
            .pool_wall(
                POOL,
                COVERED,
                striatum_store::PoolWallKind::Billing,
                NOW as i64,
                "fixture billing refusal",
                NOW as i64 - 60_000,
            )
            .unwrap();
        let read_clock = || {
            store
                .fence_rechecks()
                .unwrap()
                .into_iter()
                .find(|clock| clock.credential_id.as_deref() == Some(COVERED))
                .unwrap()
        };
        let before = read_clock();
        assert!(before.due_at() <= NOW as i64, "{before:?}");
        let (kind, body) = admit(&runner, &selected, "raced-billing-wall").await;
        if alternate {
            assert_eq!(kind, FrameType::Response, "{body}");
            assert_eq!(
                body["result"]["account"]["credential_id"], ALTERNATE,
                "{body}"
            );
        } else {
            assert_eq!(kind, FrameType::Error, "{body}");
            assert_eq!(body["code"], "account_unservable", "{body}");
            assert!(body["detail"].get("reset_at_ms").is_none(), "{body}");
        }
        let unchanged = read_clock();
        assert_eq!(unchanged.last_claimed_at, before.last_claimed_at);
        assert_eq!(unchanged.next_recheck_at, before.next_recheck_at);
        assert_eq!(unchanged.claim_owner, before.claim_owner);

        // The same due block still authorizes a probe on the ordinary writer path.
        let outcome = crate::account_writer::pool_acquire_for_route(
            store,
            &striatum_store::PoolAcquire {
                provider: POOL,
                session_id: "ordinary-probe",
                now_ms: NOW as i64,
                keys: &[striatum_core::key_pool::PoolKey::new(
                    COVERED, None, "active",
                )],
                lease_ms: 60_000,
                affinity_idle_ms: 60_000,
            },
            &[POOL],
            POOL_MODEL_SHORT,
            &[],
            &Default::default(),
            None,
            None,
        )
        .unwrap();
        assert!(
            matches!(outcome, striatum_store::PoolAcquireOutcome::Leased(lease) if lease.credential_id == COVERED)
        );
        assert_eq!(read_clock().last_claimed_at, Some(NOW as i64));
    }
}

#[tokio::test]
async fn restricted_pool_admission_resumes_after_the_standing_billing_block_clears() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture(false);
    let caller = harness.bind(reserved("example-consumer"), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let store = harness.store();
    let shared = harness.credentials();
    let fingerprint = shared
        .lock()
        .unwrap()
        .pool_billing_fingerprint(COVERED)
        .unwrap();
    store
        .pool_wall_with_listing(
            POOL,
            COVERED,
            striatum_store::PoolWallKind::Billing,
            NOW as i64,
            "fixture billing refusal",
            NOW as i64 - 60_000,
            Some(&fingerprint),
        )
        .unwrap();
    let request = request();
    super::super::describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (kind, body) = caller.call("route.select", &request).await;
        assert_eq!(reservations(&harness), (0, 0));
        assert_eq!(kind, FrameType::Error, "{body}");
        let blocked = store
            .fence_rechecks()
            .unwrap()
            .into_iter()
            .find(|clock| clock.credential_id.as_deref() == Some(COVERED))
            .unwrap();
        assert!(blocked.due_at() <= NOW as i64);
        assert!(blocked.claim_owner.is_none());
        assert!(blocked.last_claimed_at.is_none());

        // A replacement in Vault clears the billing refusal through the
        // ordinary listing repair path, not through a successful probe.
        {
            let mut credentials = shared.lock().unwrap();
            let mut rows = credentials.listed_credentials().to_vec();
            rows.iter_mut()
                .find(|row| row.id == COVERED)
                .unwrap()
                .record_version += 1;
            let listing = ScopedCredentialListing {
                view: "fixture-cost-replacement".into(),
                credentials: rows,
                ..Default::default()
            };
            assert!(credentials.apply_listing(&listing, NOW));
            crate::account_quota::apply_roster_listing(
                &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
                &listing,
                NOW as i64,
            );
        }
        crate::credential_fences::live_with_eligibility(store, &shared, true).unwrap();
        let rechecks = || {
            store
                .fence_rechecks()
                .unwrap()
                .into_iter()
                .any(|clock| clock.credential_id.as_deref() == Some(COVERED))
        };
        assert!(!rechecks(), "the block must be cleared before retrying");
        let selected = assert_selection(caller.call("route.select", &request).await);
        assert_eq!(reservations(&harness), (0, 0));
        let (kind, body) = admit(&runner, &selected, "repaired-listing").await;
        assert_eq!(kind, FrameType::Response, "{body}");
        assert_eq!(
            body["result"]["account"]["credential_id"], COVERED,
            "{body}"
        );
        assert!(body["result"].get("cost").is_none(), "{body}");
        assert!(store
            .account_read(|tx| tx.probe_authorization_owners())
            .unwrap()
            .is_empty());
        assert!(!rechecks());
    })
    .await;
}
