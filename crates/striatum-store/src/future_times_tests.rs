use super::*;
use crate::{PoolWallKind, SqliteRouteStateStore};
use rusqlite::params;

const NOW: i64 = 1_800_000_000_000;
const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;

fn store(label: &str) -> (cortexkit_test_support::ScratchDir, SqliteRouteStateStore) {
    let scratch = cortexkit_test_support::ScratchDir::new(label);
    let store = SqliteRouteStateStore::open(&crate::dev_descriptor(
        label,
        scratch.path().join("store.db").to_string_lossy(),
    ))
    .unwrap();
    (scratch, store)
}

fn correct(store: &SqliteRouteStateStore, now: i64) -> Option<FutureTimes> {
    store
        .account_transaction(|tx| tx.pull_back_future_times(now))
        .unwrap()
}

/// A pause of an API key, stored a day ahead, is due at once, and a report
/// that comes after the correction counts as newer.
#[test]
fn a_key_paused_by_a_clock_a_day_ahead_is_due_at_once() {
    for kind in [PoolWallKind::RateLimited, PoolWallKind::Billing] {
        let (_scratch, store) = store("future-key-pause");
        let ahead = NOW + DAY;
        let wall = |until, at| {
            store
                .pool_wall("p", "key", kind, until, "refused", at)
                .unwrap()
        };
        wall(ahead + 30_000, ahead);
        assert!(store.fence_rechecks().unwrap()[0].due_at() > NOW + DAY);
        assert_eq!(
            correct(&store, NOW),
            Some(FutureTimes {
                rows: 2,
                ahead_ms: DAY
            }),
            "the block and the key's own row"
        );
        assert_eq!(store.fence_rechecks().unwrap()[0].due_at(), NOW);
        wall(NOW + 60_000, NOW + 1_000);
        assert_eq!(store.fence_rechecks().unwrap()[0].due_at(), NOW + 60_000);
        assert_eq!(correct(&store, NOW), None, "right times stay as they are");
    }
}

/// The refusal of an account, before and after the maintenance pass that gives
/// it a test clock. The provider's reset is a time of its own and stays.
#[test]
fn a_refused_account_is_due_and_keeps_the_providers_reset() {
    use striatum_core::accounts::{
        ConfirmationSource, Fence, FenceScope, GeneralWindow, ResetTime,
    };
    for registered in [false, true] {
        let (_scratch, store) = store("future-account");
        let ahead = NOW + DAY;
        let reset = NOW + 3 * DAY;
        let scope = FenceScope::General(GeneralWindow::SevenDay);
        let fence = Fence {
            account_id: "account".into(),
            pool: Some(scope.into()),
            recovery_set: Vec::new(),
            observed_at_ms: ahead,
            reset: ResetTime::At(reset),
            retry_hint_ms: None,
            source: ConfirmationSource::BrocaAccountLimit,
        };
        store
            .account_transaction(|tx| {
                tx.insert_fence(&crate::AccountFenceRow {
                    fence_id: "refusal".into(),
                    provider: "p".into(),
                    account_id: "account".into(),
                    scope_json: serde_json::to_string(&scope).unwrap(),
                    fence_json: serde_json::to_string(&fence).unwrap(),
                    source: "test".into(),
                    principal: "test".into(),
                    admission_id: None,
                    observation_id: None,
                    observed_at: ahead,
                    created_at: ahead,
                    cleared_at: None,
                    cleared_reason: None,
                })?;
                if registered {
                    tx.sync_fence_rechecks(ahead)?;
                }
                Ok(())
            })
            .unwrap();
        assert!(correct(&store, NOW).is_some());
        let row = &store.fence_rechecks().unwrap()[0];
        assert_eq!((row.due_at(), row.evidence_at), (NOW, NOW), "{registered}");
        assert_eq!(row.reset_check_at, Some(reset));
        let stored = store
            .account_transaction(|tx| tx.active_pool_fences("p"))
            .unwrap();
        let stored: Fence = serde_json::from_str(&stored[0].evidence.fence_json).unwrap();
        assert_eq!(stored.observed_at_ms, NOW, "a newer reading can heal it");
        assert_eq!(stored.reset, ResetTime::At(reset));
        assert_eq!(correct(&store, NOW), None);
    }
}

/// Other programs' clocks differ a little. Only what no right clock can have
/// stored is changed.
#[test]
fn times_that_a_right_clock_can_store_stay() {
    let (_scratch, store) = store("future-within-skew");
    store
        .pool_wall(
            "p",
            "key",
            PoolWallKind::Billing,
            NOW + CLOCK_SKEW_MS + HOUR,
            "refused",
            NOW + CLOCK_SKEW_MS,
        )
        .unwrap();
    let before = store.fence_rechecks().unwrap();
    assert_eq!(correct(&store, NOW), None);
    assert_eq!(store.fence_rechecks().unwrap(), before);
}

/// Each table has rows from both sides of the correction. Only the times
/// ahead of now change, and a missing time stays missing.
#[test]
fn every_ordering_time_ahead_of_now_becomes_now() {
    let (_scratch, store) = store("future-tables");
    let ahead = NOW + DAY;
    store
        .with_writer_for_test(|conn| {
            for (key, at) in [("past", NOW - HOUR), ("future", ahead)] {
                conn.execute(
                    "INSERT INTO account_eligibility VALUES ('p',?1,'m','listing','code',?2)",
                    params![key, at],
                )?;
                conn.execute(
                    "INSERT INTO model_route_state(route_key,capacity_key,provider_id,model_id,
                       updated_at,wall_observed_at) VALUES ('p/'||?1,'p/'||?1,'p',?1,?2,?2)",
                    params![key, at],
                )?;
                conn.execute(
                    "INSERT INTO pool_key_state(provider,credential_id,last_used_at,updated_at)
                     VALUES ('p',?1,?2,?2)",
                    params![key, at],
                )?;
                conn.execute(
                    "INSERT INTO provider_cooldown_state(provider_key,updated_at,wall_observed_at)
                     VALUES (?1,?2,?2)",
                    params![key, at],
                )?;
                conn.execute(
                    "INSERT INTO quota_reading_moved VALUES (?1,'five_hour',?2)",
                    params![key, at],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let found = correct(&store, NOW).unwrap();
    assert_eq!((found.rows, found.ahead_ms), (5, DAY));
    let times = |sql: &str| -> Vec<Option<i64>> {
        store
            .with_reader_for_test(|conn| {
                conn.prepare(sql)?
                    .query_map([], |row| row.get(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
    };
    let both = [Some(NOW - HOUR), Some(NOW)];
    for sql in [
        "SELECT observed_at FROM account_eligibility ORDER BY 1",
        "SELECT wall_observed_at FROM model_route_state ORDER BY 1",
        "SELECT updated_at FROM model_route_state ORDER BY 1",
        "SELECT last_used_at FROM pool_key_state ORDER BY 1",
        "SELECT wall_observed_at FROM provider_cooldown_state ORDER BY 1",
        "SELECT moved_through_observed_at FROM quota_reading_moved ORDER BY 1",
    ] {
        assert_eq!(times(sql), both, "{sql}");
    }
    assert_eq!(
        times("SELECT failure_observed_at FROM model_route_state"),
        [None, None]
    );
}
