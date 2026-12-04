use std::{
    fmt,
    panic::Location,
    sync::{mpsc, Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

use striatum_store::StoreCloseProgress;

use crate::{operator_commands::async_main, ModuleError};

const CLOSE_LIMIT: Duration = Duration::from_secs(5);
const STORE_CLOSE: &str = "SQLite store close";

pub(super) fn run_main() -> Result<(), ModuleError> {
    let shutdown = Shutdown::default();
    let mut store = None;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|error| ModuleError::Message(error.to_string()))?;
    let result = runtime.block_on(async_main(&shutdown, &mut store));
    // Aborting an async task does not stop its in-flight blocking job. Join
    // the runtime before closing SQLite, while main still owns the store.
    shutdown.waiting_for("Tokio runtime shutdown");
    drop(runtime);
    if let Some(store) = store {
        shutdown.waiting_for(STORE_CLOSE);
        Arc::try_unwrap(store)
            .map_err(|_| ModuleError::Message("routing shutdown left a live store owner".into()))?
            .close_with_progress(&shutdown.store_close);
    }
    shutdown.set_phase(None);
    result
}

/// Keep the deadline outside Tokio: a blocking job or the store's destructor
/// can stall runtime teardown itself, after async timers stop being polled.
#[derive(Default)]
pub(super) struct Shutdown {
    completed: OnceLock<mpsc::Sender<()>>,
    phase: Arc<Mutex<Option<(&'static str, Instant)>>>,
    store_close: StoreCloseProgress,
}

impl Shutdown {
    pub(super) fn begin(&self) {
        self.completed.get_or_init(|| {
            let deadline = Instant::now() + CLOSE_LIMIT;
            let (completed, wait) = mpsc::channel();
            let phase = Arc::clone(&self.phase);
            let store_close = self.store_close.clone();
            if let Err(error) = std::thread::Builder::new()
                .name("routing-shutdown".into())
                .spawn(move || {
                    if let Err(mpsc::RecvTimeoutError::Timeout) =
                        wait.recv_timeout(deadline.saturating_duration_since(Instant::now()))
                    {
                        let current = phase.try_lock().ok().and_then(|phase| *phase);
                        if let Some((name, started)) = current {
                            eprintln!(
                                "[striatum] shutdown phase: {name} ({:?})",
                                started.elapsed()
                            );
                            if name == STORE_CLOSE {
                                let steps = store_close
                                    .snapshot()
                                    .unwrap_or_else(|| "progress unavailable".into());
                                eprintln!("[striatum] SQLite store close steps: {steps}");
                            }
                        }
                        report_live_work();
                        eprintln!(
                            "[striatum] WARN: shutdown timed out after {CLOSE_LIMIT:?}; \
                             SQLite files may need recovery"
                        );
                        std::process::exit(1);
                    }
                })
            {
                eprintln!("[striatum] WARN: could not start shutdown watchdog: {error}");
                std::process::exit(1);
            }
            completed
        });
    }

    pub(super) fn waiting_for(&self, phase: &'static str) {
        self.set_phase(Some(phase));
    }

    fn set_phase(&self, next: Option<&'static str>) {
        let now = Instant::now();
        let next = next.map(|name| (name, now));
        let previous = std::mem::replace(&mut *self.phase.lock().unwrap(), next);
        if let Some((name, started)) = previous.filter(|_| self.completed.get().is_some()) {
            tracing::debug!(target: "striatum::shutdown", phase = name, elapsed = ?(now - started), "shutdown phase completed");
        }
    }
}

#[derive(Clone, Copy)]
enum WorkName {
    Task(&'static str),
    Blocking(&'static Location<'static>),
}

impl fmt::Display for WorkName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Task(name) => write!(f, "task {name}"),
            Self::Blocking(at) => write!(f, "blocking job at {at}"),
        }
    }
}

struct Work {
    next: u64,
    // Keep the storage for reuse, so tracking a job does not allocate unless
    // the number of simultaneous jobs exceeds the previous capacity.
    active: Vec<(u64, WorkName, Instant)>,
}

static WORK: Mutex<Work> = Mutex::new(Work {
    next: 0,
    active: Vec::new(),
});

fn report_live_work() {
    // Never wait on a lock from the watchdog whose job is to bound shutdown.
    if let Some(active) = live_work() {
        for (_, name, started) in active {
            eprintln!(
                "[striatum] shutdown active {name} ({:?})",
                started.elapsed()
            );
        }
    }
}

fn live_work() -> Option<Vec<(u64, WorkName, Instant)>> {
    WORK.try_lock().ok().map(|work| work.active.clone())
}

pub(super) struct ActiveWork(u64);

impl ActiveWork {
    pub(super) fn task(name: &'static str) -> Self {
        Self::start(WorkName::Task(name))
    }

    fn start(name: WorkName) -> Self {
        let mut work = WORK.lock().unwrap();
        let id = work.next;
        work.next += 1;
        work.active.push((id, name, Instant::now()));
        Self(id)
    }
}

impl Drop for ActiveWork {
    fn drop(&mut self) {
        let mut work = WORK.lock().unwrap();
        if let Some(index) = work.active.iter().position(|(id, _, _)| *id == self.0) {
            work.active.swap_remove(index);
        }
    }
}

#[track_caller]
pub(crate) fn spawn_blocking<F, T>(f: F) -> tokio::task::JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    spawn_blocking_at(Location::caller(), f)
}

pub(crate) fn spawn_blocking_at<F, T>(
    caller: &'static Location<'static>,
    f: F,
) -> tokio::task::JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(move || {
        // The guard belongs to the worker, not to the task awaiting the handle:
        // aborting the awaiting task cannot remove a job that is still running.
        let _active = ActiveWork::start(WorkName::Blocking(caller));
        f()
    })
}

#[cfg(test)]
#[path = "shutdown_tests.rs"]
mod tests;
