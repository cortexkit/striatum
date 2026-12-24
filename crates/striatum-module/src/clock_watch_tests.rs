use std::path::PathBuf;

use super::*;
use striatum_core::route_state_store::{DecisionInput, QuotaReadingLogRow};
use striatum_core::RouteStateStore;

const NOW: i64 = 1_800_000_000_000;
const MINUTE: i64 = 60_000;

/// The wall clock of the test's thread. The monotonic clock is tokio's, which
/// the paused runtime moves.
struct Wall {
    ms: i64,
    _previous: crate::InjectedClock,
}

impl Wall {
    fn at(ms: i64) -> Self {
        Self {
            ms,
            _previous: crate::InjectedClock::set(ms as u64),
        }
    }

    fn set(&mut self, ms: i64) {
        self.ms = ms;
        crate::routing_clock::INJECTED_NOW_MS.with(|clock| clock.set(Some(ms as u64)));
    }

    /// Both clocks run.
    async fn run(&mut self, minutes: i64) {
        for _ in 0..minutes {
            tokio::time::sleep(Duration::from_secs(60)).await;
            self.set(self.ms + MINUTE);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn nothing_is_deleted_until_a_moved_clock_has_been_steady_for_an_hour() {
    for days in [40, -40] {
        let mut wall = Wall::at(NOW);
        let clock = ClockWatch::new(Some(NOW - DAY_MS / 2), NOW);
        assert_eq!(clock.deletion_time(), Some(NOW));
        wall.run(5).await;
        wall.set(wall.ms + days * DAY_MS);
        assert_eq!(clock.deletion_time(), None);
        wall.run(59).await;
        assert_eq!(clock.deletion_time(), None, "{days}");
        wall.set(wall.ms - days * DAY_MS);
        assert_eq!(clock.deletion_time(), None, "the correction is a jump too");
        wall.run(59).await;
        assert_eq!(clock.deletion_time(), None, "{days}");
        wall.run(2).await;
        assert_eq!(clock.deletion_time(), Some(wall.ms), "{days}");
    }
}

#[tokio::test(start_paused = true)]
async fn small_corrections_and_a_short_time_off_delay_nothing() {
    let mut wall = Wall::at(NOW);
    for newest in [None, Some(NOW - DAY_MS + 1), Some(NOW + 90 * DAY_MS)] {
        let clock = ClockWatch::new(newest, NOW);
        assert_eq!(clock.deletion_time(), Some(NOW), "{newest:?}");
    }
    let clock = ClockWatch::new(None, NOW);
    wall.set(NOW + 2 * 60 * MINUTE);
    assert_eq!(clock.deletion_time(), Some(wall.ms));
    assert_eq!(clock.times_set_back(), 0);
    wall.set(NOW + 118 * MINUTE);
    assert_eq!(clock.times_set_back(), 0, "a small difference is normal");
    wall.set(NOW);
    assert_eq!(clock.deletion_time(), Some(NOW));
    assert_eq!(clock.times_set_back(), 1);
    assert_eq!(clock.times_set_back(), 1);
}

struct Kept {
    scratch: cortexkit_test_support::ScratchDir,
    store: Arc<SqliteRouteStateStore>,
}

impl Kept {
    fn new(label: &str) -> Self {
        let scratch = cortexkit_test_support::ScratchDir::new(label);
        let path = scratch.path().join("store.db");
        let store = Arc::new(
            SqliteRouteStateStore::open(&striatum_store::dev_descriptor(
                label,
                path.to_string_lossy(),
            ))
            .unwrap(),
        );
        Self { scratch, store }
    }

    fn sql(&self) -> rusqlite::Connection {
        rusqlite::Connection::open(self.scratch.path().join("store.db")).unwrap()
    }

    fn decision(&self, id: &str, at: i64) {
        self.store
            .record_decision(&DecisionInput {
                decision_id: Some(id.into()),
                decision_kind: "single".into(),
                target_agent: "mason".into(),
                requirements_json: "{}".into(),
                score_json: "{}".into(),
                rejected_json: "[]".into(),
                ..Default::default()
            })
            .unwrap();
        self.sql()
            .execute(
                "UPDATE model_route_decisions SET created_at=?1 WHERE id=?2",
                rusqlite::params![at, id],
            )
            .unwrap();
    }

    fn decisions(&self) -> Vec<String> {
        let sql = self.sql();
        let mut statement = sql
            .prepare("SELECT id FROM model_route_decisions ORDER BY id")
            .unwrap();
        let rows = statement.query_map([], |row| row.get(0)).unwrap();
        rows.map(Result::unwrap).collect()
    }

    fn delete_old_data(&self, clock: ClockWatch) -> tokio::task::JoinHandle<()> {
        tokio::spawn(crate::retention::retention_loop(
            Arc::clone(&self.store),
            PathBuf::from("/no/routing/file"),
            Default::default(),
            clock,
        ))
    }
}

/// The clock is two months ahead for a while. All history is old by that
/// clock, and all of it is still there afterwards.
#[tokio::test(start_paused = true)]
async fn history_survives_a_clock_that_ran_ahead() {
    let mut wall = Wall::at(NOW);
    let kept = Kept::new("clock-ahead-retention");
    kept.decision("old", NOW - 100 * DAY_MS);
    kept.decision("recent", NOW - 10 * DAY_MS);
    let pass = kept.delete_old_data(ClockWatch::new(Some(NOW), NOW));
    wall.run(3).await;
    assert_eq!(kept.decisions(), ["recent"], "a right clock deletes");
    wall.set(NOW + 60 * DAY_MS);
    wall.run(50).await;
    assert_eq!(kept.decisions(), ["recent"]);
    wall.set(NOW + 53 * MINUTE);
    wall.run(70).await;
    assert_eq!(kept.decisions(), ["recent"]);
    pass.abort();
}

/// After a long time off, a start can't tell a wrong clock from a right one.
/// It waits, and then deletes as usual.
#[tokio::test(start_paused = true)]
async fn a_start_long_after_the_last_record_waits_an_hour() {
    let mut wall = Wall::at(NOW);
    let kept = Kept::new("clock-start-retention");
    kept.decision("old", NOW - 100 * DAY_MS);
    kept.decision("last", NOW - 40 * DAY_MS);
    // Stored by a clock that was ahead, so it says nothing about today.
    kept.decision("wrong", NOW + 400 * DAY_MS);
    let pass = kept.delete_old_data(ClockWatch::start(&kept.store, NOW));
    wall.run(58).await;
    assert_eq!(kept.decisions(), ["last", "old", "wrong"]);
    wall.run(5).await;
    assert_eq!(kept.decisions(), ["wrong"]);
    pass.abort();
}

/// Who sees routing misbehave under a wrong clock restarts it. What the wrong
/// clock recorded until then must not make it look right.
#[tokio::test(start_paused = true)]
async fn a_restart_under_a_wrong_clock_waits_again() {
    let mut wall = Wall::at(NOW + 60 * DAY_MS);
    let kept = Kept::new("clock-restart-retention");
    kept.decision("history", NOW - 10 * DAY_MS);
    let first = kept.delete_old_data(ClockWatch::start(&kept.store, wall.ms));
    wall.run(20).await;
    kept.decision("under the wrong clock", wall.ms);
    first.abort();
    let second = kept.delete_old_data(ClockWatch::start(&kept.store, wall.ms));
    wall.run(50).await;
    assert_eq!(kept.decisions(), ["history", "under the wrong clock"]);
    second.abort();
}

/// Without the newest recorded time nobody knows how far the clock moved.
#[tokio::test(start_paused = true)]
async fn an_unreadable_store_makes_deletion_wait() {
    let mut wall = Wall::at(NOW);
    let kept = Kept::new("clock-unreadable");
    kept.sql()
        .execute_batch("DROP TABLE account_vault_roster")
        .unwrap();
    let clock = ClockWatch::start(&kept.store, NOW);
    wall.run(59).await;
    assert_eq!(clock.deletion_time(), None);
    wall.run(2).await;
    assert_eq!(clock.deletion_time(), Some(wall.ms));
}

#[tokio::test(start_paused = true)]
async fn the_history_mover_waits_for_a_steady_clock() {
    let mut wall = Wall::at(NOW);
    let kept = Kept::new("clock-history-mover");
    kept.store
        .append_quota_readings(&[QuotaReadingLogRow {
            account_key: "provider/account".into(),
            window_key: "w".into(),
            observed_at: NOW - 120 * MINUTE,
            used_percent: 5.0,
            raw_used_percent: None,
            resets_at: None,
            window_minutes: None,
            banked_credit_count: None,
            fetched_at: None,
            stale: None,
        }])
        .unwrap();
    let pending = || -> i64 {
        kept.sql()
            .query_row(
                "SELECT count(*) FROM pending_quota_reading_log",
                [],
                |row| row.get(0),
            )
            .unwrap()
    };
    let clock = ClockWatch::new(Some(NOW - 3 * DAY_MS), NOW);
    let mover = tokio::spawn(crate::background::history_mover_loop(
        Arc::clone(&kept.store),
        clock,
    ));
    wall.run(58).await;
    assert_eq!(pending(), 1);
    wall.run(5).await;
    assert_eq!(pending(), 0);
    mover.abort();
}
