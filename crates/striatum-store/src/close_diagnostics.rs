use std::{
    ffi::OsString,
    fmt, fs,
    io::ErrorKind,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use crate::SqliteRouteStateStore;

/// Progress shared with a watchdog that runs outside the SQLite close thread.
#[derive(Clone, Default)]
pub struct StoreCloseProgress(Arc<Mutex<Progress>>);

#[derive(Default)]
struct Progress {
    current: Option<(Instant, Step)>,
    finished: Vec<Step>,
}

#[derive(Clone, Copy)]
struct Step {
    name: &'static str,
    elapsed: Duration,
    wal_bytes: Option<u64>,
    checkpoint: Option<Checkpoint>,
    reader_close: Option<ReaderClose>,
}

#[derive(Clone, Copy)]
pub(super) enum ReaderClose {
    DetachingArchive,
    ClosingMain { archive: Duration },
    Closed { archive: Duration, main: Duration },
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
        if let Some(bytes) = self.wal_bytes {
            write!(f, " [WAL bytes before checkpoint={bytes}]")?;
        }
        if let Some(result) = self.checkpoint {
            write!(
                f,
                " [busy={}, WAL frames={}, backfilled={}]",
                result.busy, result.wal_frames, result.backfilled_frames
            )?;
        }
        match self.reader_close {
            Some(ReaderClose::DetachingArchive) => write!(f, " [detaching archive]")?,
            Some(ReaderClose::ClosingMain { archive }) => {
                write!(f, " [archive detach={archive:?}, closing main]")?;
            }
            Some(ReaderClose::Closed { archive, main }) => {
                write!(f, " [archive detach={archive:?}, main close={main:?}]")?;
            }
            None => {}
        }
        Ok(())
    }
}

impl StoreCloseProgress {
    pub(super) fn step(&self, name: &'static str) {
        self.advance(Some(name));
    }

    pub(super) fn state_checkpoint_step(&self, conn: &rusqlite::Connection) {
        self.step("checkpoint state through maintenance connection");
        // A successful TRUNCATE resets the frame counters. Capture the file size
        // before SQLite starts so it is also available if the checkpoint stalls.
        let wal_bytes = conn.path().and_then(|path| {
            let mut wal = OsString::from(path);
            wal.push("-wal");
            match fs::metadata(wal) {
                Ok(metadata) => Some(metadata.len()),
                Err(error) if error.kind() == ErrorKind::NotFound => Some(0),
                Err(_) => None,
            }
        });
        if let Some((_, step)) = self.0.lock().unwrap().current.as_mut() {
            step.wal_bytes = wal_bytes;
        }
    }

    fn advance(&self, next: Option<&'static str>) {
        let now = Instant::now();
        let finished = {
            let mut progress = self.0.lock().unwrap();
            let current = next.map(|name| {
                let step = Step {
                    name,
                    elapsed: Duration::ZERO,
                    wal_bytes: None,
                    checkpoint: None,
                    reader_close: None,
                };
                (now, step)
            });
            std::mem::replace(&mut progress.current, current).map(|(started, mut step)| {
                step.elapsed = now - started;
                progress.finished.push(step);
                step
            })
        };
        if let Some(step) = finished {
            tracing::debug!(target: "striatum::shutdown", "SQLite close step completed: {step}");
        }
    }

    pub(super) fn checkpoint(&self, result: Checkpoint) {
        if let Some((_, step)) = self.0.lock().unwrap().current.as_mut() {
            step.checkpoint = Some(result);
        }
    }

    pub(super) fn reader_close(&self, state: ReaderClose) {
        if let Some((_, step)) = self.0.lock().unwrap().current.as_mut() {
            step.reader_close = Some(state);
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
            Some((started, mut step)) => {
                step.elapsed = started.elapsed();
                format!("running: {step}")
            }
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
