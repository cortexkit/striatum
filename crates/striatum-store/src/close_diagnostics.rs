use std::{
    fmt,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use crate::SqliteRouteStateStore;

/// Progress shared with a watchdog that runs outside the SQLite close thread.
#[derive(Clone, Default)]
pub struct StoreCloseProgress(Arc<Mutex<Progress>>);

#[derive(Default)]
struct Progress {
    current: Option<(&'static str, Instant, Option<Checkpoint>)>,
    finished: Vec<Step>,
}

#[derive(Clone, Copy)]
struct Step {
    name: &'static str,
    elapsed: Duration,
    checkpoint: Option<Checkpoint>,
}

#[derive(Clone, Copy)]
pub(super) struct Checkpoint {
    pub busy: i64,
    pub wal_frames: i64,
    pub backfilled_frames: i64,
}

impl fmt::Display for Step {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({:?})", self.name, self.elapsed)?;
        if let Some(result) = self.checkpoint {
            write!(
                f,
                " [busy={}, WAL frames={}, backfilled={}]",
                result.busy, result.wal_frames, result.backfilled_frames
            )?;
        }
        Ok(())
    }
}

impl StoreCloseProgress {
    pub(super) fn step(&self, name: &'static str) {
        self.advance(Some(name));
    }

    fn advance(&self, next: Option<&'static str>) {
        let now = Instant::now();
        let finished = {
            let mut progress = self.0.lock().unwrap();
            let current = next.map(|name| (name, now, None));
            std::mem::replace(&mut progress.current, current).map(|(name, started, checkpoint)| {
                let step = Step {
                    name,
                    elapsed: now - started,
                    checkpoint,
                };
                progress.finished.push(step);
                step
            })
        };
        if let Some(step) = finished {
            tracing::debug!(target: "striatum::shutdown", "SQLite close step completed: {step}");
        }
    }

    pub(super) fn checkpoint(&self, result: Checkpoint) {
        if let Some((_, _, checkpoint)) = self.0.lock().unwrap().current.as_mut() {
            *checkpoint = Some(result);
        }
    }

    /// Do not wait for the progress lock from the thread enforcing the deadline.
    pub fn snapshot(&self) -> Option<String> {
        use fmt::Write as _;

        let (current, finished) = {
            let progress = self.0.try_lock().ok()?;
            (progress.current, progress.finished.clone())
        };
        let mut line = match current {
            Some((name, started, checkpoint)) => format!(
                "running: {}",
                Step {
                    name,
                    elapsed: started.elapsed(),
                    checkpoint
                },
            ),
            None => "no step running".into(),
        };
        for step in finished {
            let _ = write!(line, "; finished: {step}");
        }
        Some(line)
    }
}

#[derive(Default)]
pub(super) struct NextCloseStep(Option<(StoreCloseProgress, &'static str)>);

impl Drop for NextCloseStep {
    fn drop(&mut self) {
        if let Some((progress, next)) = &self.0 {
            progress.step(next);
        }
    }
}

impl SqliteRouteStateStore {
    /// Run the usual destructor while recording which close step is in progress.
    pub fn close_with_progress(mut self, progress: &StoreCloseProgress) {
        self.close_progress = Some(progress.clone());
        self.after_state_writer.0 = Some((progress.clone(), "release account state"));
        self.before_maintenance.0 = Some((progress.clone(), "close maintenance connection"));
        self.after_maintenance.0 = Some((progress.clone(), "close history writer and reader pool"));
        self.after_history.0 = Some((progress.clone(), "release remaining store fields"));
        drop(self);
        progress.advance(None);
    }
}

#[cfg(test)]
#[path = "close_diagnostics_tests.rs"]
mod tests;
