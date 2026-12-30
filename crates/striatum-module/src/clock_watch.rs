//! Whether the clock may decide what is old enough to delete.
//!
//! Age is the difference between now and a stored time, so a clock that is
//! wrongly a month ahead makes the whole history old at once, and the first
//! pass would delete it for good. After a jump of more than a day, nothing is
//! deleted until the clock has been steady for an hour. By then a wrong clock
//! has usually been noticed and corrected, which is a jump again.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use striatum_store::SqliteRouteStateStore;
use tokio::time::Instant;

const DAY_MS: i64 = 24 * 60 * 60 * 1_000;
const STEADY: Duration = Duration::from_secs(60 * 60);

/// Shared by everything that deletes by age. Clones watch the same clock.
#[derive(Clone)]
pub(crate) struct ClockWatch(Arc<Mutex<Watched>>);

struct Watched {
    /// The two clocks when they were last compared. The second one can't be set.
    wall_ms: i64,
    at: Instant,
    /// Deletion waits until then.
    waits_until: Option<Instant>,
    /// How often the clock was set back.
    set_back: u64,
}

impl ClockWatch {
    /// `newest_ms` is when something was last recorded by a trusted clock. A clock far
    /// behind it deletes less than it could, and does no harm.
    pub(crate) fn new(newest_ms: Option<i64>, now_ms: i64) -> Self {
        let mut watched = Watched {
            wall_ms: now_ms,
            at: Instant::now(),
            waits_until: None,
            set_back: 0,
        };
        if let Some(newest) = newest_ms {
            watched.judge(now_ms.saturating_sub(newest).max(0));
        }
        Self(Arc::new(Mutex::new(watched)))
    }

    #[cfg(test)]
    pub(crate) fn start(store: &SqliteRouteStateStore, now_ms: i64) -> Self {
        Self::restore(Self::read_at_start(store, now_ms), now_ms)
    }

    /// What was recorded in the last hour doesn't count. The clock may have been
    /// wrong for that long already, and routing was only restarted since.
    pub(crate) fn read_at_start(
        store: &SqliteRouteStateStore,
        now_ms: i64,
    ) -> striatum_core::RouteStateResult<Option<i64>> {
        store.newest_recorded_at(now_ms.saturating_sub(STEADY.as_millis() as i64))
    }

    pub(crate) fn restore(read: striatum_core::RouteStateResult<Option<i64>>, now_ms: i64) -> Self {
        match read {
            Ok(newest) => Self::new(newest, now_ms),
            Err(error) => {
                tracing::warn!(%error, "the newest recorded time could not be read; old data is deleted after an hour");
                let clock = Self::new(None, now_ms);
                clock.look().wait();
                clock
            }
        }
    }

    /// The time to judge age by, or `None` while nothing may be deleted.
    pub(crate) fn deletion_time(&self) -> Option<i64> {
        let mut watched = self.look();
        if watched.waits_until.is_some_and(|until| watched.at < until) {
            return None;
        }
        watched.waits_until = None;
        Some(watched.wall_ms)
    }

    /// A number that changes when the clock is set back by more than other
    /// programs' clocks may differ. What was stored before then can lie in the
    /// future.
    pub(crate) fn times_set_back(&self) -> u64 {
        self.look().set_back
    }

    /// Compare the two clocks now.
    fn look(&self) -> std::sync::MutexGuard<'_, Watched> {
        let mut watched = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (now_ms, at) = (crate::now_ms() as i64, Instant::now());
        let passed = i64::try_from(at.duration_since(watched.at).as_millis()).unwrap_or(i64::MAX);
        let jump = now_ms
            .saturating_sub(watched.wall_ms)
            .saturating_sub(passed);
        (watched.wall_ms, watched.at) = (now_ms, at);
        if jump < -striatum_store::CLOCK_SKEW_MS {
            watched.set_back += 1;
        }
        watched.judge(jump);
        watched
    }
}

impl Watched {
    fn judge(&mut self, jump_ms: i64) {
        if jump_ms.saturating_abs() <= DAY_MS {
            return;
        }
        tracing::info!(
            jump_h = jump_ms / 3_600_000,
            "the clock moved by more than a day; old data is deleted once it has been steady for an hour"
        );
        self.wait();
    }

    fn wait(&mut self) {
        self.waits_until = Some(self.at + STEADY);
    }
}

#[cfg(test)]
#[path = "clock_watch_tests.rs"]
mod tests;
