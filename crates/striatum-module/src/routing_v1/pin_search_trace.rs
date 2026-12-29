//! Request-local work census used by the search integration tests.

use std::cell::Cell;

#[derive(Clone, Copy, Debug)]
pub(crate) enum Event {
    Inputs,
    Sweep,
    PoolView,
    Preparation,
    SnapshotClone,
    FactListCopy,
    ClassClone,
    RecoveryView,
    FullFactPass,
    CandidateIndex,
    Sort,
    BaseTrial,
    EffortTrial,
    TierTrial,
    PinPricing,
    AccountCheck,
    MultiCandidateScore,
    ProbeReservation,
    ProbeBinding,
    PoolLease,
    SavedReset,
    ConcurrencyRecord,
    SpendingCall,
    BaseUsable,
}

const EVENTS: usize = Event::BaseUsable as usize + 1;

thread_local! {
    static ACTIVE: Cell<Option<[usize; EVENTS]>> = const { Cell::new(None) };
}

pub(crate) fn count(event: Event) {
    ACTIVE.with(|active| {
        if let Some(mut counts) = active.get() {
            counts[event as usize] += 1;
            active.set(Some(counts));
        }
    });
}

pub(super) struct Trace;

impl Trace {
    pub(super) fn start() -> Self {
        ACTIVE.with(|active| assert!(active.replace(Some([0; EVENTS])).is_none()));
        Self
    }

    pub(super) fn counts(&self) -> [usize; EVENTS] {
        ACTIVE.with(|active| active.get().unwrap())
    }
}

impl Drop for Trace {
    fn drop(&mut self) {
        ACTIVE.with(|active| active.set(None));
    }
}
