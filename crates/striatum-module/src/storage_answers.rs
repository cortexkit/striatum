//! What routing answers while the disk or its database can't be used.
//!
//! Callers give up on work after a code they don't know, and a runner drops the
//! report it wanted to deliver. A full disk or a lock ends without anybody
//! touching routing, so those answers must say that the same request can work
//! later. Damage and faults in routing itself keep `store_error`.

use serde_json::{json, Map, Value};
use striatum_store::StorageFault;

use crate::ErrorBody;

pub(crate) const RETRY_AFTER_S: u64 = 5;
pub(crate) const CAUSE: &str = "store_unavailable";

/// For an answer that no longer knows which fault it was.
pub(crate) const UNNAMED: &str = "Routing can't use its database right now.";

pub(crate) const fn sentence(fault: StorageFault) -> &'static str {
    match fault {
        StorageFault::DiskFull => "The disk is full, so routing can't save its decision.",
        StorageFault::Locked => {
            "Routing's database is locked or busy, so routing can't read or save its data."
        }
        StorageFault::OtherProcess => {
            "Another routing process still uses the database, so routing can't read or save its data."
        }
        StorageFault::NoAccess => {
            "Routing's database files can't be opened or changed, so routing can't read or save its data."
        }
        StorageFault::Disk => "The disk reports errors, so routing can't read or save its data.",
        StorageFault::Damaged => {
            "Routing's database is damaged. Restore AI Model Routing from Backup & Restore in Alfonso Desktop."
        }
    }
}

/// For health while routing works but its last write failed.
pub(crate) fn while_serving(fault: StorageFault) -> String {
    let advice = if fault.can_pass() {
        ""
    } else {
        ". Restore AI Model Routing from Backup & Restore in Alfonso Desktop"
    };
    format!(
        "routing can't save its data, because {}{advice}",
        fault.reason()
    )
}

/// For health while the start waits for the fault to pass.
pub(crate) fn while_starting(fault: StorageFault) -> String {
    format!(
        "routing can't start yet, because {}. It tries again by itself until it can",
        fault.reason()
    )
}

/// For a request that comes while the start waits for the fault to pass.
pub(crate) fn before_start(fault: StorageFault) -> String {
    format!(
        "Routing can't start yet, because {}. It tries again by itself until it can.",
        fault.reason()
    )
}

/// The sentence for a fault that can pass, if `error` is about one. An answer
/// may pass through here twice, so the sentences are recognized as well.
pub(crate) fn passing(error: &str) -> Option<&'static str> {
    use StorageFault::{Disk, DiskFull, Locked, NoAccess, OtherProcess};
    StorageFault::in_text(error)
        .filter(|fault| fault.can_pass())
        .map(sentence)
        .or_else(|| {
            [DiskFull, Locked, OtherProcess, NoAccess, Disk]
                .map(sentence)
                .into_iter()
                .chain([UNNAMED])
                .find(|sentence| error.contains(sentence))
        })
}

pub(crate) fn detail() -> Map<String, Value> {
    let Value::Object(detail) = json!({
        "retryable": true,
        "retry_after_ms": RETRY_AFTER_S * 1000,
        "cause": CAUSE,
    }) else {
        unreachable!("the literal is an object")
    };
    detail
}

/// The answer for `error`, if it is about a fault that can pass.
pub(crate) fn body(error: &str) -> Option<ErrorBody> {
    passing(error).map(|sentence| ErrorBody {
        code: "routing_not_ready".into(),
        message: sentence.into(),
        detail: Some(Value::Object(detail())),
    })
}

#[cfg(test)]
#[path = "storage_answers_tests.rs"]
mod tests;
