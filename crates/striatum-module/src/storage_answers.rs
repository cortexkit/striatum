//! What routing answers while the disk or its database can't be used.
//!
//! Callers give up on work after a code they don't know, and a runner drops the
//! report it wanted to deliver. A full disk or a lock ends without anybody
//! touching routing, so those answers must say that the same request can work
//! later. Damage and faults in routing itself keep `store_error`.

use std::sync::PoisonError;

use cortexkit_role_routing::errors::{Refusal, RefusalCode};
use serde_json::{json, Map, Value};
use striatum_core::{RouteStateStoreError, StoreErrorKind};
use striatum_store::StorageFault;

use crate::{ErrorBody, ModuleError};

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

/// The sentence for an error of this kind, if the same request can work later.
pub(crate) fn passing(kind: StoreErrorKind) -> Option<&'static str> {
    StorageFault::of(kind)
        .filter(|fault| fault.can_pass())
        .map(sentence)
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

/// Why something that routing keeps couldn't be read or saved: the error on its
/// way to an answer. The kind decides the answer's code and pause, so the text
/// can be worded and wrapped freely.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoreFailure {
    pub(crate) kind: StoreErrorKind,
    text: String,
}

impl StoreFailure {
    /// A fault in routing itself, such as state that can't be decoded.
    fn other(text: impl Into<String>) -> Self {
        Self {
            kind: StoreErrorKind::Other,
            text: text.into(),
        }
    }

    /// The same failure with the step it came up in before its text.
    pub(crate) fn within(self, step: impl std::fmt::Display) -> Self {
        Self {
            text: format!("{step}: {}", self.text),
            ..self
        }
    }

    /// The answer to a request outside the routing contract.
    pub(crate) fn body(self) -> ErrorBody {
        match passing(self.kind) {
            Some(sentence) => ErrorBody {
                code: "routing_not_ready".into(),
                message: sentence.into(),
                detail: Some(Value::Object(detail())),
            },
            None => ErrorBody::new("store_error", self.text),
        }
    }

    /// The answer to an account request. The contract gives those one code for
    /// everything that keeps routing from choosing an account right now.
    /// `fault` words the message for a failure that doesn't pass by itself.
    pub(crate) fn account_refusal(self, fault: impl FnOnce(&Self) -> String) -> Refusal {
        let (message, detail) = match passing(self.kind) {
            Some(sentence) => (sentence.to_owned(), detail()),
            None => (fault(&self), Map::new()),
        };
        Refusal {
            code: RefusalCode::AccountSelectionUnavailable,
            message,
            detail,
        }
    }
}

impl std::fmt::Display for StoreFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.text)
    }
}

impl From<RouteStateStoreError> for StoreFailure {
    fn from(error: RouteStateStoreError) -> Self {
        Self {
            kind: error.kind,
            text: error.to_string(),
        }
    }
}

impl From<ModuleError> for StoreFailure {
    fn from(error: ModuleError) -> Self {
        match error {
            ModuleError::Store(failure) => failure,
            error => Self::other(error.to_string()),
        }
    }
}

impl From<serde_json::Error> for StoreFailure {
    fn from(error: serde_json::Error) -> Self {
        Self::other(error.to_string())
    }
}

impl<T> From<PoisonError<T>> for StoreFailure {
    fn from(error: PoisonError<T>) -> Self {
        Self::from(&error)
    }
}

impl<T> From<&PoisonError<T>> for StoreFailure {
    fn from(error: &PoisonError<T>) -> Self {
        Self::other(error.to_string())
    }
}

impl From<&'static str> for StoreFailure {
    fn from(text: &'static str) -> Self {
        Self::other(text)
    }
}

#[cfg(test)]
#[path = "storage_answers_tests.rs"]
mod tests;
