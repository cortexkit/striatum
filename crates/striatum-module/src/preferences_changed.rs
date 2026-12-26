//! A live hint for callers whose request was refused: asking again may work now,
//! because new routing preferences apply or something new can serve (a login, a
//! replaced key, a plan, a runner entry, a model or a first usage reading; see
//! `supply_changed`).

use std::{future::Future, sync::Arc, time::Duration};

use cortexkit_bus_client::{BusClient, ConnectionState};
use tokio::{sync::watch, time::Instant};

const KIND: &str = "preferences_changed";
const VERSION: u32 = 1;
const QUIET: Duration = Duration::from_millis(150);
const CAP: Duration = Duration::from_secs(1);

#[derive(Clone, Default)]
pub(crate) struct Wake(Option<watch::Sender<()>>);

impl Wake {
    #[cfg(test)]
    pub(crate) fn for_test() -> (Self, watch::Receiver<()>) {
        let (wake, changes) = watch::channel(());
        (Self(Some(wake)), changes)
    }

    pub(crate) fn changed(&self) {
        if let Some(tx) = &self.0 {
            let _ = tx.send(());
        }
    }
}

#[derive(Clone)]
pub(super) struct BusSlot(watch::Sender<Option<Arc<BusClient>>>);

pub(super) struct Binding {
    slot: BusSlot,
}

impl BusSlot {
    pub(super) fn bind(&self, bus: Arc<BusClient>) -> Binding {
        self.0.send_replace(Some(bus));
        Binding { slot: self.clone() }
    }
}

impl Drop for Binding {
    fn drop(&mut self) {
        self.slot.0.send_replace(None);
    }
}

pub(super) struct Publisher {
    changes: watch::Receiver<()>,
    bus: watch::Receiver<Option<Arc<BusClient>>>,
}

pub(super) fn channel() -> (Wake, Publisher, BusSlot) {
    let (wake, changes) = watch::channel(());
    let (slot, bus) = watch::channel(None);
    (Wake(Some(wake)), Publisher { changes, bus }, BusSlot(slot))
}

impl Publisher {
    pub(super) async fn run(mut self) {
        loop {
            let bus = self.bus.borrow_and_update().clone();
            if let Some(bus) = bus {
                tokio::select! {
                    biased;
                    result = self.bus.changed() => if result.is_err() { return; },
                    () = publish_connected(
                        &mut self.changes, bus.connection_state(), bus.connection_changes(),
                        || publish(&bus),
                    ) => if self.bus.changed().await.is_err() { return; },
                }
            } else if self.bus.changed().await.is_err() {
                return;
            }
        }
    }
}

async fn publish_connected<F: Future<Output = ()>>(
    changes: &mut watch::Receiver<()>,
    mut state: watch::Receiver<ConnectionState>,
    mut replacement: watch::Receiver<u64>,
    mut emit: impl FnMut() -> F,
) {
    loop {
        let connected = *state.borrow_and_update() == ConnectionState::Connected;
        if replacement.has_changed().is_err() {
            return;
        }
        replacement.borrow_and_update();
        // A newly connected client starts from the next change, never from a
        // change queued before it connected or during an observed outage.
        changes.borrow_and_update();
        let publish = async {
            while next_burst(changes).await {
                emit().await;
            }
        };
        tokio::select! {
            biased;
            result = state.changed() => if result.is_err() { return; },
            result = replacement.changed() => if result.is_err() { return; },
            () = publish, if connected => return,
        }
    }
}

async fn next_burst(changes: &mut watch::Receiver<()>) -> bool {
    if changes.changed().await.is_err() {
        return false;
    }
    let start = Instant::now();
    let mut due = start + QUIET;
    loop {
        tokio::select! {
            biased;
            () = tokio::time::sleep_until(due) => return true,
            result = changes.changed() => {
                if result.is_err() { return false; }
                due = (Instant::now() + QUIET).min(start + CAP);
            }
        }
    }
}

async fn publish(bus: &BusClient) {
    let mut random = [0; 16];
    if getrandom::fill(&mut random).is_err() {
        return;
    }
    let revision = format!("{:032x}", u128::from_be_bytes(random));
    // Nobody confirms a live hint, so this line is the only trace of it here.
    match tokio::time::timeout(CAP, bus.live_hint(KIND, VERSION, body(&revision))).await {
        Ok(Ok(())) => crate::info_operator(format!(
            "[striatum] told waiting callers that they may ask again: revision={revision}"
        )),
        Ok(Err(error)) => {
            tracing::warn!(%error, "could not tell waiting callers that they may ask again");
        }
        Err(_) => {
            tracing::warn!("telling waiting callers that they may ask again took too long");
        }
    }
}

fn body(revision: &str) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({"revision": revision})).expect("revision string")
}

#[cfg(test)]
#[path = "preferences_changed_tests.rs"]
pub(crate) mod tests;
