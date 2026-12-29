use super::*;
use crate::routing_v1::conformance_tests::{
    declare_fixture_decision_accounts, publish_fixture_providers, Route,
};
use cortexkit_claustrum_client::ChargeBasis;
use cortexkit_role_routing::capabilities::COST_NOTHING_EXTRA;
use std::collections::BTreeSet;
use std::sync::Mutex;

const NOW: u64 = 1_800_000_000_000;
const COVERED: &str = "apikey:pool-vendor:main";
const ALTERNATE: &str = "apikey:pool-vendor:second-plan";
const QUOTA_RESET: u64 = NOW + 600_000;
static QUOTA_ON_ACQUIRE: Mutex<BTreeSet<usize>> = Mutex::new(BTreeSet::new());

pub(super) fn quota_before_panel_acquire(store: &striatum_store::SqliteRouteStateStore, now: i64) {
    use striatum_core::accounts::{
        ConfirmationSource, Fence, FenceScope, GeneralWindow, ResetTime,
    };

    if !QUOTA_ON_ACQUIRE
        .lock()
        .unwrap()
        .remove(&(std::ptr::from_ref(store) as usize))
    {
        return;
    }
    let scope = FenceScope::General(GeneralWindow::FiveHour);
    let fence = Fence {
        account_id: COVERED.into(),
        pool: Some(scope.clone().into()),
        recovery_set: Vec::new(),
        observed_at_ms: now,
        reset: ResetTime::At(QUOTA_RESET as i64),
        retry_hint_ms: None,
        source: ConfirmationSource::BrocaAccountLimit,
    };
    store
        .account_transaction(|tx| {
            tx.insert_fence(&striatum_store::AccountFenceRow {
                fence_id: "late-panel-five-hour-quota".into(),
                provider: POOL.into(),
                account_id: fence.account_id.clone(),
                scope_json: serde_json::to_string(&scope).unwrap(),
                fence_json: serde_json::to_string(&fence).unwrap(),
                source: "broca_limit_exhausted".into(),
                observed_at: now,
                principal: "test".into(),
                admission_id: None,
                observation_id: None,
                created_at: now,
                cleared_at: None,
                cleared_reason: None,
            })
        })
        .unwrap();
}

fn late_quota_panel(restricted: bool) -> Arc<Harness> {
    let mut facts = routing_facts();
    for (fact, family) in facts.iter_mut().zip(["claude", "gpt"]) {
        fact.family = Some(family.into());
    }
    let methods = ["apikey"];
    let harness = configure_pool_facts(
        Harness::new("late-panel-quota"),
        restricted.then_some(&methods[..]),
        &[],
        &facts,
    );
    let shared = harness.credentials();
    let mut credentials = shared.lock().unwrap();
    let mut rows = credentials.listed_credentials().to_vec();
    let spare = "apikey:catalog:main";
    for row in rows
        .iter_mut()
        .filter(|row| row.id == COVERED || row.id == spare)
    {
        row.charge_basis = ChargeBasis::SubscriptionIncluded;
        // The synthetic readings identify each account by its credential ID.
        row.account_id = Some(row.id.clone());
    }
    let listing = ScopedCredentialListing {
        view: "fixture-covered-panel-pool".into(),
        credentials: rows,
        ..Default::default()
    };
    assert!(credentials.apply_listing(&listing, NOW));
    declare_fixture_decision_accounts(&mut credentials, RUNNER);
    drop(credentials);
    crate::account_quota::apply_roster_listing(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        &listing,
        NOW as i64,
    );
    super::super::select::readings_by_provider(
        &harness,
        [
            (POOL, COVERED, NOW - 1, 20, Some(QUOTA_RESET)),
            (BORROWED, spare, NOW - 1, 20, Some(QUOTA_RESET)),
        ],
    );
    harness.edit_config(|config| {
        config["panels"]["audit"] = json!({"top_k":1,"by":"iq","extra":0,"floor":0});
    });
    harness
}

async fn keeps_shortfall_on_late_pinned_quota(refill: bool, restricted: bool) {
    let harness = late_quota_panel(restricted);
    let caller = harness.bind(reserved("example-consumer"), None).await;
    let caller = &caller;
    let pool_route = format!("{POOL}/{POOL_MODEL_SHORT}");
    let mut request = json!({"class":"audit","consumer":"mason","seed":"fixed",
        "available_routes":[pool_route, PLAIN]});
    if restricted {
        request["cost"] = json!("nothing_extra");
    }
    let send = |body: Value| async move {
        let (kind, reply) = caller.call("route.select_panel", &body).await;
        assert_eq!(kind, FrameType::Response, "{body}: {reply}");
        reply["result"].clone()
    };

    let baseline = send(request.clone()).await;
    let selected = &baseline["seats"][0]["answer"];
    assert_eq!(selected["route"]["provider"], POOL, "{baseline}");
    if restricted {
        assert_eq!(
            selected["runner"]["auth"],
            json!({"pool": POOL}),
            "{baseline}"
        );
    } else {
        assert_eq!(
            selected["runner"]["auth"]["credential_id"], COVERED,
            "{baseline}"
        );
    }
    harness.edit_config(|config| config["panels"]["audit"]["top_k"] = json!(2));
    let open = send(request.clone()).await;
    let seats = open["seats"].as_array().unwrap();
    assert_eq!(seats.len(), 2, "{open}");
    assert_eq!(seats[0]["answer"]["route"]["provider"], POOL, "{open}");
    assert_eq!(seats[1]["answer"]["route"]["provider"], BORROWED, "{open}");
    assert_ne!(seats[0]["family"], seats[1]["family"], "{open}");
    harness.edit_config(|config| config["panels"]["audit"]["top_k"] = json!(1));

    let saved = if refill {
        // Start with a genuine shortfall and keep the original request's route
        // list and cost when both candidates become available again.
        harness.edit_config(|config| {
            for route in [pool_route.as_str(), PLAIN] {
                config["models"][route]["not_for"] = json!(["mason"]);
            }
        });
        let empty = send(request).await;
        assert_eq!(empty["seats"], json!([]), "{empty}");
        assert!(empty.get("shortfall").is_some(), "{empty}");
        harness.edit_config(|config| {
            for route in [pool_route.as_str(), PLAIN] {
                config["models"][route]
                    .as_object_mut()
                    .unwrap()
                    .remove("not_for");
            }
        });
        let id = empty["panel_id"].as_str().unwrap();
        request = json!({"replace":{"panel_id":id,"slot":0}});
        let previous = harness
            .store()
            .v1_panel(id, "reserved:example-consumer")
            .unwrap()
            .unwrap();
        Some((id.to_owned(), previous))
    } else {
        None
    };

    if restricted {
        // A decision-only runner first asks for the key after receiving its seat.
        let answer = send(request).await;
        let seat = if refill {
            &answer["seat"]
        } else {
            &answer["seats"][0]
        };
        let selected = &seat["answer"];
        assert_eq!(selected["route"]["provider"], POOL, "{answer}");
        assert_eq!(reservations(&harness), (0, 0));
        super::super::select::readings_by_provider(
            &harness,
            [
                (POOL, COVERED, NOW, 100, Some(QUOTA_RESET)),
                (BORROWED, "apikey:catalog:main", NOW, 20, Some(QUOTA_RESET)),
            ],
        );
        let runner = harness.bind(reserved(RUNNER), None).await;
        let (kind, body) = admit(&runner, selected, "late-panel-limit").await;
        assert_eq!(kind, FrameType::Error, "{body}");
        assert_eq!(body["code"], "account_pool_exhausted", "{body}");
        assert_eq!(body["detail"]["reset_at_ms"], QUOTA_RESET, "{body}");
        assert_eq!(reservations(&harness), (0, 0));
        return;
    }

    // Exhaust the key after the panel ranked its model and the pinned selection
    // found room. An earlier limit could exclude the model before either check.
    let address = Arc::as_ptr(harness.store()) as usize;
    QUOTA_ON_ACQUIRE.lock().unwrap().insert(address);
    let answer = send(request).await;
    assert!(
        !QUOTA_ON_ACQUIRE.lock().unwrap().remove(&address),
        "did not try a lease: {answer}"
    );
    let detail = if let Some((id, previous)) = saved {
        assert_eq!(answer["cause"], "no_candidate", "{answer}");
        assert!(answer.get("seat").is_none(), "{answer}");
        assert_eq!(
            harness
                .store()
                .v1_panel(&id, "reserved:example-consumer")
                .unwrap()
                .as_deref(),
            Some(previous.as_str())
        );
        &answer["detail"]
    } else {
        assert_eq!(answer["seats"], json!([]), "{answer}");
        &answer["shortfall"]["detail"]
    };
    assert!(
        detail["causes"].as_array().unwrap().iter().any(|cause| {
            cause["model"] == pool_route
                && cause["reason"] == "pin_unavailable"
                && cause["detail"]["detail"]["reason"] == "quota_exhausted"
                && cause["reset_at_ms"].as_u64().is_some_and(|at| at > NOW)
        }),
        "{answer}"
    );
}

#[tokio::test]
async fn late_pinned_quota_keeps_the_panel_shortfall_with_a_covered_spare() {
    let _clock = crate::InjectedClock::set(NOW);
    super::super::describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        for restricted in [false, true] {
            keeps_shortfall_on_late_pinned_quota(false, restricted).await;
        }
    })
    .await;
}

#[tokio::test]
async fn late_pinned_quota_keeps_the_refill_shortfall_with_a_covered_spare() {
    let _clock = crate::InjectedClock::set(NOW);
    super::super::describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        for restricted in [false, true] {
            keeps_shortfall_on_late_pinned_quota(true, restricted).await;
        }
    })
    .await;
}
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
