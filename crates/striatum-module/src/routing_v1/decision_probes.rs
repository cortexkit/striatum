use std::sync::Mutex;

use striatum_core::route_state_store::RouteStateResult;
use striatum_store::SqliteRouteStateStore;

/// A claim belongs to the reply only once the decision or panel can be returned.
/// Dropping an unpublished reply gives back any of its unconsumed probes.
pub(super) struct Unpublished<'a> {
    store: &'a SqliteRouteStateStore,
    claims: Mutex<Vec<String>>,
}

impl<'a> Unpublished<'a> {
    pub(super) fn new(store: &'a SqliteRouteStateStore) -> Self {
        Self {
            store,
            claims: Mutex::new(Vec::new()),
        }
    }

    pub(super) fn earned(&self, decision: String) {
        self.claims
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(decision);
    }

    pub(super) fn publish(mut self, panel: Option<&Unpublished<'_>>) {
        let claims = self
            .claims
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(panel) = panel {
            panel
                .claims
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .append(claims);
        } else {
            claims.clear();
        }
    }
}

impl Drop for Unpublished<'_> {
    fn drop(&mut self) {
        let claims = std::mem::take(
            self.claims
                .get_mut()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        if !claims.is_empty() {
            let now = super::now_ms() as i64;
            // A second storage failure must not mask why the reply failed.
            let _ = crate::account_writer::repair(self.store, move |tx| {
                for decision in &claims {
                    tx.release_unused_decision_probe(decision, now)?;
                }
                Ok(())
            });
        }
    }
}

pub(super) fn replace_panel(
    store: &SqliteRouteStateStore,
    id: &str,
    state: String,
    previous: Option<&str>,
) -> RouteStateResult<()> {
    let now = super::now_ms() as i64;
    if let Some(previous) = previous {
        let published = crate::account_state::published(store, now)?;
        if published
            .block_state()
            .is_none_or(|blocks| !blocks.authorizations_of(previous).is_empty())
        {
            // Consumption and panel replacement are serialized with each other.
            let id = id.to_owned();
            let previous = previous.to_owned();
            return crate::account_writer::repair(store, move |tx| {
                tx.v1_replace_panel_with_probe(&id, &state, &previous, now)
            });
        }
    }
    store.v1_update_panel(id, &state)
}
