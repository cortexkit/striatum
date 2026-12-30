//! Faults of the disk and the database files, told apart from faults in
//! routing itself, and the kind of every error that comes up in the store.
//!
//! An error's type says its kind while it is at hand. The shared store library
//! hands on most of SQLite's errors as text, so for those the text is all there
//! is. SQLite's messages are fixed, which makes them enough to recognize a
//! fault. No other place reads a store error's text.

use std::error::Error;
use std::io::ErrorKind;

use cortexkit_store::{LeaseError, StoreError};
use striatum_core::{RouteStateStoreError, StoreErrorKind};

use crate::connection_store::ConnectionError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageFault {
    DiskFull,
    /// Another connection held a lock, or every reader was busy, for longer
    /// than routing waits.
    Locked,
    /// Another routing process holds the store's lease. One that is closing
    /// keeps it for a few seconds.
    OtherProcess,
    /// The files can't be opened or changed.
    NoAccess,
    /// The disk reported an error.
    Disk,
    Damaged,
}

const MESSAGES: [(&str, StorageFault); 12] = [
    ("database disk image is malformed", StorageFault::Damaged),
    ("file is not a database", StorageFault::Damaged),
    ("disk is full", StorageFault::DiskFull),
    ("database is locked", StorageFault::Locked),
    ("database table is locked", StorageFault::Locked),
    ("read pool exhausted", StorageFault::Locked),
    ("is held by a live writer", StorageFault::OtherProcess),
    ("unable to open database file", StorageFault::NoAccess),
    (
        "attempt to write a readonly database",
        StorageFault::NoAccess,
    ),
    ("access permission denied", StorageFault::NoAccess),
    ("disk I/O error", StorageFault::Disk),
    ("lease path", StorageFault::OtherProcess),
];

impl StorageFault {
    /// Only typed SQLite evidence can keep routing down at startup. The usual
    /// storage-fault classification also covers older errors kept only as text.
    pub fn sqlite_reported_damage(
        kind: StoreErrorKind,
        cause: Option<&cortexkit_causes::Cause>,
    ) -> bool {
        kind == StoreErrorKind::Damaged
            && cause.is_some_and(|cause| cause.code == "database_damaged")
    }

    /// The storage fault that an error of this kind is about, if it is about
    /// one.
    pub fn of(kind: StoreErrorKind) -> Option<Self> {
        Some(match kind {
            StoreErrorKind::Full => Self::DiskFull,
            StoreErrorKind::Busy => Self::Locked,
            StoreErrorKind::OtherProcess => Self::OtherProcess,
            StoreErrorKind::ReadOnly => Self::NoAccess,
            StoreErrorKind::Disk => Self::Disk,
            StoreErrorKind::Damaged => Self::Damaged,
            StoreErrorKind::Diverged
            | StoreErrorKind::Loading
            | StoreErrorKind::NewerSchema
            | StoreErrorKind::RefusedInput
            | StoreErrorKind::Other => return None,
        })
    }

    /// The storage fault that `error` is about, if it is about one. Only for an
    /// error that is nothing but text.
    fn in_text(error: &str) -> Option<Self> {
        MESSAGES
            .iter()
            .find(|(message, _)| error.contains(message))
            .map(|(_, fault)| *fault)
    }

    /// The same for a text of the store library. Opening a store also creates
    /// and protects files without SQLite, so the text can be about an error of
    /// the operating system, which the standard library ends with its number.
    fn in_library_text(error: &str) -> Option<Self> {
        Self::in_text(error).or_else(|| {
            let (_, number) = error.rsplit_once("(os error ")?;
            let number = number.split_once(')')?.0.parse().ok()?;
            Some(Self::of_system(&std::io::Error::from_raw_os_error(number)))
        })
    }

    /// For an error that the operating system reported about one of the files.
    fn of_system(error: &std::io::Error) -> Self {
        match error.kind() {
            ErrorKind::StorageFull | ErrorKind::QuotaExceeded => Self::DiskFull,
            ErrorKind::ResourceBusy | ErrorKind::WouldBlock => Self::Locked,
            ErrorKind::PermissionDenied | ErrorKind::ReadOnlyFilesystem => Self::NoAccess,
            _ => Self::Disk,
        }
    }

    /// Whether the same work can succeed later although nobody repaired
    /// routing's files.
    pub fn can_pass(self) -> bool {
        self != Self::Damaged
    }

    /// What is wrong, as a part of a sentence for a person.
    pub fn reason(self) -> &'static str {
        match self {
            Self::DiskFull => "the disk is full",
            Self::Locked => "its database is locked or busy",
            Self::OtherProcess => "another routing process still uses its database",
            Self::NoAccess => "its database files can't be opened or changed",
            Self::Disk => "the disk reports errors",
            Self::Damaged => "its database is damaged",
        }
    }
}

impl From<StorageFault> for StoreErrorKind {
    fn from(fault: StorageFault) -> Self {
        match fault {
            StorageFault::DiskFull => Self::Full,
            StorageFault::Locked => Self::Busy,
            StorageFault::OtherProcess => Self::OtherProcess,
            StorageFault::NoAccess => Self::ReadOnly,
            StorageFault::Disk => Self::Disk,
            StorageFault::Damaged => Self::Damaged,
        }
    }
}

/// A store error on its way through code that returns SQLite's errors. It shows
/// the bare text, because whoever takes it out again puts a prefix before it.
#[derive(Debug)]
struct Carried(RouteStateStoreError);

impl std::fmt::Display for Carried {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0.text)
    }
}

impl Error for Carried {}

/// `error` for code that returns SQLite's errors. [`kind_of`] finds its kind
/// again.
pub(crate) fn carried(error: RouteStateStoreError) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(Carried(error)))
}

/// The kind that the type of `error` tells, or its text where the store library
/// kept nothing else.
pub(crate) fn kind_of(error: &(dyn Error + 'static)) -> StoreErrorKind {
    if let Some(error) = error.downcast_ref::<RouteStateStoreError>() {
        error.kind
    } else if let Some(error) = error.downcast_ref::<Carried>() {
        error.0.kind
    } else if let Some(error) = error.downcast_ref::<ConnectionError>() {
        error.kind
    } else if let Some(error) = error.downcast_ref::<rusqlite::Error>() {
        kind_of_sqlite(error)
    } else if let Some(error) = error.downcast_ref::<StoreError>() {
        kind_of_library(error)
    } else if let Some(error) = error.downcast_ref::<std::io::Error>() {
        kind_of_system(error)
    } else {
        StoreErrorKind::Other
    }
}

fn kind_of_sqlite(error: &rusqlite::Error) -> StoreErrorKind {
    use rusqlite::ErrorCode;
    if let rusqlite::Error::ToSqlConversionFailure(error) = error {
        return kind_of(&**error);
    }
    match error.sqlite_error_code() {
        Some(ErrorCode::DiskFull) => StoreErrorKind::Full,
        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked) => StoreErrorKind::Busy,
        Some(ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase) => StoreErrorKind::Damaged,
        Some(ErrorCode::CannotOpen | ErrorCode::ReadOnly | ErrorCode::PermissionDenied) => {
            StoreErrorKind::ReadOnly
        }
        Some(ErrorCode::SystemIoFailure) => StoreErrorKind::Disk,
        _ => StoreErrorKind::Other,
    }
}

fn kind_of_library(error: &StoreError) -> StoreErrorKind {
    match error {
        StoreError::StorageFull(_) => StoreErrorKind::Full,
        StoreError::Damaged(_) => StoreErrorKind::Damaged,
        StoreError::Lease(LeaseError::Held { .. }) => StoreErrorKind::OtherProcess,
        StoreError::Lease(LeaseError::Io(error)) | StoreError::Io(error) => kind_of_system(error),
        error => StorageFault::in_library_text(&error.to_string())
            .map_or(StoreErrorKind::Other, StoreErrorKind::from),
    }
}

/// An error without a number of the operating system was made by a library,
/// which put into its text what is wrong.
fn kind_of_system(error: &std::io::Error) -> StoreErrorKind {
    match error.raw_os_error() {
        Some(_) => Some(StorageFault::of_system(error)),
        None => StorageFault::in_text(&error.to_string()),
    }
    .map_or(StoreErrorKind::Other, StoreErrorKind::from)
}

#[cfg(test)]
#[path = "storage_fault_tests.rs"]
mod tests;
