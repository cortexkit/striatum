use super::{OperatorWarnings, INJECTED_NOW_MS, OPERATOR_INFOS, OPERATOR_WARNINGS};
use std::cell::RefCell;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

#[derive(Default)]
pub(crate) struct LifecycleProbe {
    pub parses: std::sync::atomic::AtomicUsize,
    pub callers: std::sync::atomic::AtomicUsize,
    pub report_snapshots: std::sync::atomic::AtomicUsize,
    pub report_catalog_reads: std::sync::atomic::AtomicUsize,
    pub observation_rosters: std::sync::atomic::AtomicUsize,
    pub delay_select: bool,
    pub slow_select_lines: std::sync::Mutex<Vec<String>>,
    /// The logins whose lock is tried whenever the runners' reach is worked out.
    pub reach_logins: Option<crate::SharedBrocaCredentials>,
    /// Whether that lock was free, each time.
    pub reach_lock_free: std::sync::Mutex<Vec<bool>>,
    /// Requests, by correlation id, that stop at a point of their dispatch until
    /// something is sent or the sender is dropped.
    pub held_requests: std::sync::Mutex<Vec<(HeldAt, u64, std::sync::mpsc::Receiver<()>)>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HeldAt {
    /// Before the body is read.
    Unread,
    /// The body was read and the request may start, but did nothing yet.
    Read,
}

/// Block this thread while the test holds request `corr` at `at`.
pub(crate) fn hold_request(at: HeldAt, corr: u64) {
    lifecycle_probe(|probe| {
        let held = {
            let mut requests = probe.held_requests.lock().unwrap();
            requests
                .iter()
                .position(|held| (held.0, held.1) == (at, corr))
                .map(|index| requests.swap_remove(index).2)
        };
        if let Some(held) = held {
            let _ = held.recv();
        }
    });
}

thread_local! {
    pub(crate) static LIFECYCLE_PROBE: std::cell::RefCell<Option<Arc<LifecycleProbe>>> = const { std::cell::RefCell::new(None) };
    static REAL_VERDICT_DEADLINES: RefCell<Arc<AtomicUsize>> = RefCell::new(Arc::new(AtomicUsize::new(0)));
}

pub(crate) fn lifecycle_probe(f: impl FnOnce(&LifecycleProbe)) {
    LIFECYCLE_PROBE.with(|probe| {
        if let Some(probe) = probe.borrow().as_deref() {
            f(probe);
        }
    });
}

/// Keeps the production deadline for tests that exercise spending timeouts.
/// A handler shares the test's guard count even if it starts before the first
/// guard is installed: the verdict and a later withdrawal can need different
/// waits within the same request.
#[must_use]
pub(crate) struct RealVerdictDeadline(Arc<AtomicUsize>);

impl RealVerdictDeadline {
    pub(crate) fn keep() -> Self {
        REAL_VERDICT_DEADLINES.with(|state| {
            let count = Arc::clone(&state.borrow());
            count.fetch_add(1, Ordering::Relaxed);
            Self(count)
        })
    }
}

impl Drop for RealVerdictDeadline {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

pub(crate) fn keeping_real_verdict_deadline() -> bool {
    REAL_VERDICT_DEADLINES.with(|state| state.borrow().load(Ordering::Relaxed) != 0)
}

/// A route handler's test state: the injected clocks, ID sequence, diagnostics
/// buffer, and verdict deadline scope. The handler runs on a blocking thread (see
/// [`super::run_route_handler_off_async_workers`]), so it inherits the state
/// of the thread that dispatched it.
#[derive(Clone)]
pub(super) struct TestThreadState {
    now_ms: Option<u64>,
    warnings: OperatorWarnings,
    infos: OperatorWarnings,
    replay: Option<striatum_store::replay::Inputs>,
    writer_trace: Option<striatum_store::writer_entry_trace::Trace>,
    lifecycle: Option<Arc<LifecycleProbe>>,
    real_verdict_deadlines: Arc<AtomicUsize>,
}

impl TestThreadState {
    pub(super) fn capture() -> Self {
        Self {
            now_ms: INJECTED_NOW_MS.with(std::cell::Cell::get),
            warnings: OPERATOR_WARNINGS.with(|sink| Arc::clone(&sink.borrow())),
            infos: OPERATOR_INFOS.with(|sink| Arc::clone(&sink.borrow())),
            replay: striatum_store::replay::current(),
            writer_trace: striatum_store::writer_entry_trace::current(),
            lifecycle: LIFECYCLE_PROBE.with(|probe| probe.borrow().clone()),
            real_verdict_deadlines: REAL_VERDICT_DEADLINES
                .with(|state| Arc::clone(&state.borrow())),
        }
    }

    /// Make this the current thread's state until the returned guard drops,
    /// which puts back what the thread had before. Blocking threads are reused,
    /// so a handler's state must not outlive it.
    pub(super) fn install(self) -> InstalledTestThreadState {
        let replay = self.replay.as_ref().map(|inputs| inputs.install());
        let writer_trace = self.writer_trace.as_ref().map(|trace| trace.install());
        InstalledTestThreadState {
            previous: Some(TestThreadState {
                now_ms: INJECTED_NOW_MS.with(|clock| clock.replace(self.now_ms)),
                warnings: OPERATOR_WARNINGS.with(|sink| sink.replace(self.warnings)),
                infos: OPERATOR_INFOS.with(|sink| sink.replace(self.infos)),
                replay: None,
                writer_trace: None,
                lifecycle: LIFECYCLE_PROBE.with(|probe| probe.replace(self.lifecycle)),
                real_verdict_deadlines: REAL_VERDICT_DEADLINES
                    .with(|state| state.replace(self.real_verdict_deadlines)),
            }),
            _replay: replay,
            _writer_trace: writer_trace,
        }
    }
}

/// Holds the state a thread had before [`TestThreadState::install`].
pub(super) struct InstalledTestThreadState {
    previous: Option<TestThreadState>,
    _replay: Option<striatum_store::replay::Guard>,
    _writer_trace: Option<striatum_store::writer_entry_trace::Installed>,
}

impl Drop for InstalledTestThreadState {
    fn drop(&mut self) {
        if let Some(previous) = self.previous.take() {
            INJECTED_NOW_MS.with(|clock| clock.set(previous.now_ms));
            OPERATOR_WARNINGS.with(|sink| *sink.borrow_mut() = previous.warnings);
            OPERATOR_INFOS.with(|sink| *sink.borrow_mut() = previous.infos);
            LIFECYCLE_PROBE.with(|probe| probe.replace(previous.lifecycle));
            REAL_VERDICT_DEADLINES.with(|state| state.replace(previous.real_verdict_deadlines));
        }
    }
}
