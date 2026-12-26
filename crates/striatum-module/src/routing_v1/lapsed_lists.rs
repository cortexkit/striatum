//! Reading a list again that ran out while the computer slept.
//!
//! What each runner can run and the vault's logins are read again by timers, and
//! their age counts by the wall clock. The timers stand still while the computer
//! sleeps, and the connections to the other programs survive it. So after a sleep
//! both can be too old, and nobody has asked yet. The first requests then wake the
//! loops that read these lists and wait a moment for them, because without a list
//! they would be told for good that nothing can run their work.

use std::time::Duration;

use cortexkit_role_routing::ops;
use serde_json::Value;
use tokio::sync::watch;
use tokio::time::Instant;

use crate::broca_credentials::CredentialData;
use crate::SharedBrocaCredentials;

const WAIT: Duration = Duration::from_secs(2);

/// Whether the call chooses from the lists. A renewal doesn't: it extends what a
/// run already has, and must not wait.
fn chooses(method: &str, params: &Value) -> bool {
    match method {
        ops::ROUTE_SELECT
        | ops::ROUTE_SELECT_PANEL
        | ops::ROUTE_HEAD_CHOICES
        | ops::ROUTE_MEDIA_CHOICES => true,
        ops::ROUTE_ACCOUNT_FOR => params["mode"] != "renew",
        _ => false,
    }
}

/// Whether the call asks for a media model by name of its kind. Media keys need a
/// newer list than other logins.
fn needs_media_keys(method: &str, params: &Value) -> bool {
    method == ops::ROUTE_MEDIA_CHOICES
        || method == ops::ROUTE_SELECT
            && params["kind"]
                .as_str()
                .is_some_and(|kind| super::engines::MEDIA_KINDS.contains(&kind))
}

/// [`read_again`] for a call that chooses from the lists. Every other call goes on
/// at once.
pub(crate) async fn read_again_for(
    method: &str,
    params: &Value,
    credentials: &SharedBrocaCredentials,
) {
    if chooses(method, params) {
        wait_for_reads(credentials, needs_media_keys(method, params)).await;
    }
}

/// Wait until every lapsed list was read again or couldn't be read, but no longer
/// than [`WAIT`]. Returns at once when none lapsed.
pub(super) async fn read_again(credentials: &SharedBrocaCredentials) {
    wait_for_reads(credentials, false).await;
}

async fn wait_for_reads(credentials: &SharedBrocaCredentials, media: bool) {
    let deadline = Instant::now() + WAIT;
    let Some(mut reads) = wake_readers(credentials, media) else {
        return;
    };
    let read = async { while reads.changed().await.is_ok() && any_lapsed(credentials, media) {} };
    // A request that waited in vain goes on: its answer then says that routing
    // isn't ready, see `CredentialData::unread_for_selection`.
    let _ = tokio::time::timeout_at(deadline, read).await;
}

/// Have the lapsed lists read. `None` when no list lapsed.
fn wake_readers(credentials: &SharedBrocaCredentials, media: bool) -> Option<watch::Receiver<()>> {
    let credentials = credentials.lock().ok()?;
    let now = crate::now_ms();
    let vault = vault_lapsed(&credentials, media, now);
    let runners = credentials.runner_list_lapsed(now);
    if !vault && !runners {
        return None;
    }
    // Every waiting request holds a receiver, so requests that arrive together
    // share the read that the first of them asked for.
    if credentials.list_reads.receiver_count() == 0 {
        if vault {
            credentials.vault_list_wake.notify_one();
        }
        if runners {
            credentials.runner_catalog_wake.notify_one();
        }
    }
    Some(credentials.list_reads.subscribe())
}

fn vault_lapsed(credentials: &CredentialData, media: bool, now: u64) -> bool {
    credentials.vault_list_lapsed(now) || media && credentials.media_list_lapsed(now)
}

fn any_lapsed(credentials: &SharedBrocaCredentials, media: bool) -> bool {
    credentials.lock().is_ok_and(|credentials| {
        let now = crate::now_ms();
        vault_lapsed(&credentials, media, now) || credentials.runner_list_lapsed(now)
    })
}

#[cfg(test)]
mod tests;
