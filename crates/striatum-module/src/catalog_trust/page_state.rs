//! What the settings page may show of the catalog.
//!
//! The page keeps serving settings while the catalog can't be used, so it is
//! not among the operations [`super::check`] refuses. It asks for the state
//! instead and leaves out whatever would come from the catalog.

use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PageState {
    Ready,
    /// Nothing is loaded yet, or a new catalog is being read.
    NotLoaded,
    /// Routing may not choose from the catalog it holds.
    Withdrawn,
}

/// The state every other operation would be answered under right now.
pub(crate) async fn page_state(credentials: &SharedBrocaCredentials) -> PageState {
    let trust = Arc::clone(&lock(credentials).catalog_trust);
    let finding = trust.current(credentials).await;
    let guard = lock(credentials);
    match verdict(&finding, &guard.loaded_trust()) {
        Err(Refused::Withdrawn | Refused::Unknown) => PageState::Withdrawn,
        Err(refused) => {
            if refused == Refused::Changed && trust.should_wake() {
                guard.catalog_rebind_wake.notify_one();
            }
            PageState::NotLoaded
        }
        Ok(()) if guard.awaiting_first_catalog() || !guard.billing_catalog.is_loaded() => {
            PageState::NotLoaded
        }
        Ok(()) => PageState::Ready,
    }
}
