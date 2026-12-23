//! Schedules the memory trim after a background job that read a lot.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// Give the memory a finished job freed back to the system shortly, on the
/// thread of the heavy jobs. Only background jobs call this, never a request.
///
/// The store runs at most one trim in five seconds and skips the others. At
/// startup the account state and the first model list finish within that time,
/// and the second frees far more, so a skipped trim is tried again.
pub(crate) fn schedule() {
    static PENDING: AtomicBool = AtomicBool::new(false);
    // Tests drive these jobs on a paused clock, where a sleeping task would
    // move the clock.
    if !striatum_store::TRIMS_MEMORY || cfg!(test) || PENDING.swap(true, Ordering::AcqRel) {
        return;
    }
    tokio::spawn(async {
        loop {
            // Also lets the job drop what its last step still held.
            tokio::time::sleep(Duration::from_secs(1)).await;
            // Cleared first: a job finishing during the trim needs another.
            PENDING.store(false, Ordering::Release);
            let trimmed = crate::stage_timing::spawn_heavy_job(striatum_store::trim_memory).await;
            if !matches!(trimmed, Ok(false)) || PENDING.swap(true, Ordering::AcqRel) {
                return;
            }
        }
    });
}
