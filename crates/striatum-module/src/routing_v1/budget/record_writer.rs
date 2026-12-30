use std::sync::Arc;

use striatum_core::route_state_store::{RouteStateResult, RouteStateStoreError};
use striatum_store::{AccountCommandKind, SqliteRouteStateStore};
use tokio::{sync::OwnedMutexGuard, task::JoinHandle};

use crate::account_state::AccountCommand;

#[cfg(test)]
mod tests;

/// Enqueue on an already initialized writer. Sending to its unbounded channel
/// does not wait for the writer, which may need the Budget state lock held by
/// the caller. Drop that lock before awaiting the returned handle. The job
/// retains the per-admission guard until settlement even if its caller drops it.
#[allow(dead_code)]
pub(super) fn queue<T: Send + 'static>(
    store: &SqliteRouteStateStore,
    kind: AccountCommandKind,
    flight: &Arc<OwnedMutexGuard<()>>,
    mut command: impl FnMut(&mut AccountCommand<'_>) -> RouteStateResult<T> + Send + 'static,
    settled: impl FnOnce(&RouteStateResult<T>) + Send + 'static,
) -> RouteStateResult<JoinHandle<RouteStateResult<T>>> {
    if store.account_state_bridge().is_none() {
        return Err(RouteStateStoreError::other(
            "account writer is not initialized",
        ));
    }
    #[cfg(test)]
    let inputs = crate::TestThreadState::capture();
    let reply = store.enqueue_account_state_command(kind, move |tx, state| {
        #[cfg(test)]
        let _inputs = inputs.clone().install();
        command(&mut AccountCommand::new(tx, state))
    })?;
    let flight = Arc::clone(flight);
    Ok(crate::shutdown::spawn_blocking(move || {
        let _flight = flight;
        let result = reply.wait();
        settled(&result);
        result
    }))
}
