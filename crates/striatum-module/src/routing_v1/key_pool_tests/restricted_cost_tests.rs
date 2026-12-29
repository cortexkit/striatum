use super::*;
use cortexkit_claustrum_client::ChargeBasis;
use cortexkit_role_routing::capabilities::COST_NOTHING_EXTRA;
use std::collections::{BTreeMap, BTreeSet};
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

fn late_quota_panel() -> Arc<Harness> {
    let mut facts = routing_facts();
    for (fact, family) in facts.iter_mut().zip(["claude", "gpt"]) {
        fact.family = Some(family.into());
    }
    let harness = configure_pool_facts(Harness::new("late-panel-quota"), None, &[], &facts);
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
    let harness = late_quota_panel();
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
    assert_eq!(
        selected["runner"]["auth"]["credential_id"], COVERED,
        "{baseline}"
    );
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
                && if restricted {
                    cause["reset_at_ms"] == QUOTA_RESET
                } else {
                    cause["reset_at_ms"].as_u64().is_some_and(|at| at > NOW)
                }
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
    let harness = harness_with_pool_keys(None, &keys);
    let shared = harness.credentials();
    {
        let mut credentials = shared.lock().unwrap();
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

#[tokio::test]
async fn restricted_lease_never_substitutes_a_metered_or_unknown_sibling() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture(false);
    let caller = harness.bind(reserved("example-consumer"), None).await;
    let request = request();
    super::super::describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (kind, body) = caller.call("route.select", &request).await;
        assert_eq!(kind, FrameType::Response, "{body}");
        assert_eq!(
            body["result"]["runner"]["auth"]["credential_id"], COVERED,
            "{body}"
        );
        assert_eq!(body["result"]["cost"], "nothing_extra", "{body}");

        // The covered key becomes busy after account preflight but before the
        // legacy pool lease. The other keys are still in the listing.
        let store = Arc::as_ptr(harness.store()) as usize;
        WALL_ON_ACQUIRE.lock().unwrap().insert(store);
        let (kind, body) = caller.call("route.select", &request).await;
        assert!(
            !WALL_ON_ACQUIRE.lock().unwrap().remove(&store),
            "did not try a lease: {body}"
        );
        assert_eq!(kind, FrameType::Error, "{body}");
        assert_eq!(body["code"], "pin_unavailable", "{body}");
    })
    .await;
}

static DUE_ON_ACQUIRE: Mutex<BTreeSet<usize>> = Mutex::new(BTreeSet::new());
static BEFORE: Mutex<BTreeMap<usize, striatum_store::FenceRecheck>> = Mutex::new(BTreeMap::new());

pub(super) fn due_before_acquire(store: &striatum_store::SqliteRouteStateStore, now: i64) {
    let address = std::ptr::from_ref(store) as usize;
    if DUE_ON_ACQUIRE.lock().unwrap().remove(&address) {
        store
            .pool_wall(
                POOL,
                COVERED,
                striatum_store::PoolWallKind::Billing,
                now,
                "fixture billing refusal",
                now - 60_000,
            )
            .unwrap();
        let clock = store
            .fence_rechecks()
            .unwrap()
            .into_iter()
            .find(|clock| clock.credential_id.as_deref() == Some(COVERED))
            .unwrap();
        assert!(clock.due_at() <= now, "{clock:?}");
        BEFORE.lock().unwrap().insert(address, clock);
    }
}

#[tokio::test]
async fn restricted_lease_cannot_become_a_recovery_probe_between_preflight_and_acquire() {
    let _clock = crate::InjectedClock::set(NOW);
    for alternate in [false, true] {
        let harness = fixture(alternate);
        let caller = harness.bind(reserved("example-consumer"), None).await;
        let store = harness.store();
        let address = Arc::as_ptr(store) as usize;
        DUE_ON_ACQUIRE.lock().unwrap().insert(address);
        let (kind, body) = super::super::describe::with_candidate_capabilities(
            &[COST_NOTHING_EXTRA],
            caller.call("route.select", &request()),
        )
        .await;
        let before = BEFORE
            .lock()
            .unwrap()
            .remove(&address)
            .expect("must reach the lease after preflight");
        if alternate {
            assert_eq!(kind, FrameType::Response, "{body}");
            assert_eq!(
                body["result"]["runner"]["auth"]["credential_id"], ALTERNATE,
                "{body}"
            );
        } else {
            assert_eq!(kind, FrameType::Error, "{body}");
            assert_eq!(body["code"], "pin_unavailable", "{body}");
            assert_eq!(body["detail"]["reason"], "quota_exhausted", "{body}");
            assert!(body["detail"].get("reset_at_ms").is_none(), "{body}");
        }
        let read_clock = || {
            store
                .fence_rechecks()
                .unwrap()
                .into_iter()
                .find(|clock| clock.credential_id.as_deref() == Some(COVERED))
                .unwrap()
        };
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
async fn restricted_lease_resumes_after_the_standing_billing_block_clears() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture(false);
    let caller = harness.bind(reserved("example-consumer"), None).await;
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
        let (kind, body) = caller.call("route.select", &request).await;
        assert_eq!(kind, FrameType::Response, "{body}");
        assert_eq!(
            body["result"]["runner"]["auth"]["credential_id"], COVERED,
            "{body}"
        );
        assert_eq!(body["result"]["cost"], "nothing_extra", "{body}");
        assert!(store
            .account_read(|tx| tx.probe_authorization_owners())
            .unwrap()
            .is_empty());
        assert!(!rechecks());
    })
    .await;
}
