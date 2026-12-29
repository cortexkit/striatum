//! The key-pool store: a lease counts as a run in flight until it expires, a
//! session keeps its workspace across runs, walls skip a key, and a pool with
//! no admissible key refuses instead of guessing.

use std::sync::atomic::{AtomicU64, Ordering};

use striatum_core::key_pool::{pick_pool_key, PoolKey};
use striatum_store::{
    dev_descriptor, BlockState, PoolAcquire, PoolAcquireOutcome, PoolLease, PoolWallKind,
    SqliteRouteStateStore,
};

static NEXT_RIG: AtomicU64 = AtomicU64::new(0);
const PROVIDER: &str = "anthropic-platform";
const LEASE_MS: i64 = 600_000;
const IDLE_MS: i64 = 7 * 24 * 3_600_000;

struct Rig {
    dir: std::path::PathBuf,
}

impl Rig {
    fn new(label: &str) -> Self {
        let id = NEXT_RIG.fetch_add(1, Ordering::Relaxed);
        let dir = cortexkit_test_support::scratch_root().join(format!(
            "prefrontal-key-pool-{label}-{}-{id}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self { dir }
    }

    fn open(&self) -> SqliteRouteStateStore {
        let path = self.dir.join("store.db").to_string_lossy().into_owned();
        SqliteRouteStateStore::open(&dev_descriptor("striatum", path))
            .expect("open route-state store")
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn acquire(
    store: &SqliteRouteStateStore,
    keys: &[PoolKey],
    session: &str,
    now: i64,
) -> PoolAcquireOutcome {
    store
        .pool_acquire(&PoolAcquire {
            provider: PROVIDER,
            session_id: session,
            keys,
            now_ms: now,
            lease_ms: LEASE_MS,
            affinity_idle_ms: IDLE_MS,
        })
        .unwrap()
}

fn leased(outcome: PoolAcquireOutcome) -> PoolLease {
    match outcome {
        PoolAcquireOutcome::Leased(lease) => lease,
        PoolAcquireOutcome::Exhausted(blocked) => panic!("no key: {blocked:?}"),
    }
}

#[test]
fn read_pool_key_view_matches_new_lease_without_touching_the_store() {
    let rig = Rig::new("read-pool");
    let store = rig.open();
    let keys = [
        PoolKey::new("apikey:test:busy", Some("ws-old"), "active"),
        PoolKey::new("apikey:test:retry", Some("ws-new"), "active"),
        PoolKey::new("apikey:test:billing", Some("ws-third"), "active"),
    ];
    let now = 31_000;
    leased(acquire(&store, &keys[..1], "already-bound", 1_000));
    for (key, kind, until, reason) in [
        (&keys[1], PoolWallKind::RateLimited, now, "rate_limited"),
        (&keys[2], PoolWallKind::Billing, 50_000, "billing_exhausted"),
    ] {
        store
            .pool_wall(PROVIDER, &key.credential_id, kind, until, reason, 1_000)
            .unwrap();
    }
    store
        .with_writer_for_test(|conn| {
            conn.execute(
                "UPDATE block SET managed=0,next_recheck_at=0 WHERE kind='pool_billing'",
                [],
            )
        })
        .unwrap();

    let row_counts = || {
        store
            .with_reader_for_test(|conn| {
                conn.query_row(
                    "SELECT (SELECT count(*) FROM pool_key_lease),
                    (SELECT count(*) FROM pool_session_affinity),
                    (SELECT count(*) FROM retirement_tombstone)",
                    [],
                    |r| {
                        Ok((
                            r.get::<_, i64>(0)?,
                            r.get::<_, i64>(1)?,
                            r.get::<_, i64>(2)?,
                        ))
                    },
                )
            })
            .unwrap()
    };
    let blocks = store.with_reader_for_test(BlockState::load).unwrap();
    let rows = row_counts();
    let acquisitions = store.writer_acquisition_count_for_test();
    let commits = store.writer_commit_count_for_test();
    let view = store
        .read_pool_key_view(PROVIDER, "test", now, &blocks)
        .unwrap();
    assert_eq!(store.writer_acquisition_count_for_test(), acquisitions);
    assert_eq!(store.writer_commit_count_for_test(), commits);
    assert_eq!(row_counts(), rows);
    assert_eq!(
        store.with_reader_for_test(BlockState::load).unwrap(),
        blocks
    );

    assert_eq!(view.states[&keys[0].credential_id].in_flight, 1);
    assert_eq!(view.states[&keys[1].credential_id].cooldown_until_ms, None);
    assert_eq!(
        view.states[&keys[2].credential_id].walled_until_ms,
        Some(50_000)
    );
    assert_eq!(view.rechecks.len(), 1);
    assert_eq!(
        view.rechecks[0].credential_id.as_deref(),
        Some(keys[2].credential_id.as_str())
    );
    let pick = pick_pool_key(&keys, &view.states, None, now).unwrap();
    assert_eq!(
        (&pick.credential_id, pick.workspace.as_str()),
        (&keys[1].credential_id, "ws-new")
    );
    assert_eq!(pick.moved_from, None);
    let lease = leased(acquire(&store, &keys, "new-session", now));
    assert_eq!(
        (pick.credential_id, pick.workspace),
        (lease.credential_id, lease.workspace)
    );
    assert_eq!(row_counts(), (rows.0 + 1, rows.1 + 1, rows.2 + 1));
}

#[test]
fn read_pool_key_view_propagates_a_lease_read_failure() {
    let rig = Rig::new("read-pool-error");
    let store = rig.open();
    let blocks = store.with_reader_for_test(BlockState::load).unwrap();
    store
        .with_writer_for_test(|conn| {
            conn.execute(
                "INSERT INTO pool_key_lease
                 (lease_id,provider,session_id,credential_id,workspace,acquired_at,valid_until)
                 VALUES ('invalid-lease',?1,'session',x'ffff','workspace',0,2000)",
                [PROVIDER],
            )
        })
        .unwrap();
    let Err(error) = store.read_pool_key_view(PROVIDER, "test", 1_000, &blocks) else {
        panic!("a failed lease read must not look like an empty pool");
    };
    assert!(error.to_string().contains("credential_id"), "{error}");
}

#[test]
fn concurrent_sessions_spread_across_keys_by_runs_in_flight() {
    let rig = Rig::new("spread");
    let store = rig.open();
    let keys = [
        PoolKey::new("apikey:anthropic", None, "active"),
        PoolKey::new("apikey:anthropic:b", None, "active"),
    ];
    let first = leased(acquire(&store, &keys, "ses-1", 1_000));
    let second = leased(acquire(&store, &keys, "ses-2", 1_001));
    assert_ne!(
        first.credential_id, second.credential_id,
        "the second run takes the idle key"
    );
    // A third session finds one run on each key and takes the least recently used.
    let third = leased(acquire(&store, &keys, "ses-3", 1_002));
    assert_eq!(third.credential_id, first.credential_id);
}

#[test]
fn a_lease_stops_counting_after_expiry() {
    let rig = Rig::new("expiry");
    let store = rig.open();
    let keys = [
        PoolKey::new("apikey:anthropic:a", None, "active"),
        PoolKey::new("apikey:anthropic:b", None, "active"),
    ];
    let lease = leased(acquire(&store, &keys, "ses-1", 1_000));
    assert_eq!(
        store
            .pool_key_states(PROVIDER, 1_000 + LEASE_MS - 1)
            .unwrap()[&lease.credential_id]
            .in_flight,
        1
    );
    // Nothing renews it: past its validity it no longer counts.
    assert_eq!(
        store
            .pool_key_states(PROVIDER, 1_000 + LEASE_MS + 1)
            .unwrap()[&lease.credential_id]
            .in_flight,
        0
    );
}

#[test]
fn a_session_keeps_its_workspace_across_a_revival_and_moves_only_when_it_is_walled() {
    let rig = Rig::new("affinity");
    let store = rig.open();
    let keys = [
        PoolKey::new("apikey:anthropic:w1a", Some("ws-1"), "active"),
        PoolKey::new("apikey:anthropic:w1b", Some("ws-1"), "active"),
        PoolKey::new("apikey:anthropic:w2a", Some("ws-2"), "active"),
    ];
    let launch = leased(acquire(&store, &keys, "ses-1", 1_000));
    let bound = launch.workspace.clone();
    // Its lease runs out; other sessions load the bound workspace.
    let later = 1_000 + LEASE_MS + 1;
    for session in ["ses-x", "ses-y"] {
        let other = leased(acquire(&store, &keys, session, later));
        let _ = other;
    }
    let revival = leased(acquire(&store, &keys, "ses-1", later + 100));
    assert_eq!(
        revival.workspace, bound,
        "a revival stays in its prompt-cache workspace"
    );
    assert_eq!(revival.moved_from, None);
    // Every key of the bound workspace is walled: the next run moves and says why.
    for key in keys.iter().filter(|key| key.workspace == bound) {
        store
            .pool_wall(
                PROVIDER,
                &key.credential_id,
                PoolWallKind::Billing,
                later + 10_000,
                "billing_exhausted",
                later + 200,
            )
            .unwrap();
    }
    let moved = leased(acquire(&store, &keys, "ses-1", later + 300));
    assert_ne!(moved.workspace, bound);
    assert_eq!(moved.moved_from.as_deref(), Some(bound.as_str()));
    assert!(moved.move_reason.unwrap().contains("billing_exhausted"));
}

#[test]
fn a_walled_key_is_skipped_and_an_all_walled_pool_refuses_with_every_reason() {
    let rig = Rig::new("walls");
    let store = rig.open();
    let keys = [
        PoolKey::new("apikey:anthropic", None, "active"),
        PoolKey::new("apikey:anthropic:b", None, "active"),
        PoolKey::new("apikey:anthropic:c", None, "needs_reauth"),
    ];
    store
        .pool_wall(
            PROVIDER,
            "apikey:anthropic",
            PoolWallKind::Billing,
            50_000,
            "billing_exhausted",
            1_000,
        )
        .unwrap();
    let lease = leased(acquire(&store, &keys, "ses-1", 1_000));
    assert_eq!(lease.credential_id, "apikey:anthropic:b");
    store
        .pool_wall(
            PROVIDER,
            "apikey:anthropic:b",
            PoolWallKind::RateLimited,
            31_000,
            "rate_limited",
            1_000,
        )
        .unwrap();
    // The session's live lease is on a key that just became inadmissible, so it
    // is released and nothing else is admissible.
    let PoolAcquireOutcome::Exhausted(blocked) = acquire(&store, &keys, "ses-1", 1_001) else {
        panic!("an all-walled pool must refuse");
    };
    let reasons: Vec<(String, String, Option<i64>)> = blocked
        .into_iter()
        .map(|block| (block.credential_id, block.reason, block.reset_at_ms))
        .collect();
    assert_eq!(
        reasons,
        vec![
            (
                "apikey:anthropic".into(),
                "billing_exhausted".into(),
                Some(50_000)
            ),
            (
                "apikey:anthropic:b".into(),
                "rate_limited".into(),
                Some(31_000)
            ),
            (
                "apikey:anthropic:c".into(),
                "vault_state:needs_reauth".into(),
                None
            ),
        ]
    );
    // The cooldown passes and the key is admissible again.
    assert_eq!(
        leased(acquire(&store, &keys, "ses-1", 31_001)).credential_id,
        "apikey:anthropic:b"
    );
}

/// Once a blocked key is due, one run tests it. Until that run ends, the key
/// takes no other work, and the same conversation must not wait for it.
#[test]
fn a_session_whose_last_run_tests_a_blocked_key_takes_a_free_key() {
    let rig = Rig::new("probe-and-free-key");
    let store = rig.open();
    let keys = [
        PoolKey::new("apikey:anthropic:w1", Some("ws-1"), "active"),
        PoolKey::new("apikey:anthropic:w2", Some("ws-2"), "active"),
    ];
    let bound = leased(acquire(&store, &keys, "ses-1", 1_000));
    let walled_at = 1_000 + LEASE_MS + 1;
    let due = walled_at + 10_000;
    store
        .pool_wall(
            PROVIDER,
            &bound.credential_id,
            PoolWallKind::Billing,
            due,
            "billing_exhausted",
            walled_at,
        )
        .unwrap();
    let probe = leased(acquire(&store, &keys, "ses-1", due));
    assert_eq!(
        probe.credential_id, bound.credential_id,
        "the session's own key is due for a test"
    );

    let next = leased(acquire(&store, &keys, "ses-1", due + 1));
    assert_ne!(next.credential_id, probe.credential_id);
    assert_eq!(
        store.pool_key_states(PROVIDER, due + 2).unwrap()[&probe.credential_id].in_flight,
        1,
        "the run that tests the blocked key keeps its lease"
    );
}
