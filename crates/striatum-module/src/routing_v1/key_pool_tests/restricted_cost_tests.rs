use super::*;
use cortexkit_claustrum_client::ChargeBasis;
use cortexkit_role_routing::capabilities::COST_NOTHING_EXTRA;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

const NOW: u64 = 1_800_000_000_000;
const COVERED: &str = "apikey:pool-vendor:main";
const ALTERNATE: &str = "apikey:pool-vendor:second-plan";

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
