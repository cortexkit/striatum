//! Faults of the disk and the database files, told apart from faults in
//! routing itself.
//!
//! The shared store library says by itself whether the disk is full or the file
//! is damaged. That only helps where its error is still at hand: the store's
//! interface hands on every error as text, and so do routing's answers. SQLite's
//! messages are fixed, so the text is enough to recognize a fault there.

use std::io::ErrorKind;

use cortexkit_store::StoreError;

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

/// Part of the message about a link into a folder that isn't mounted.
pub(crate) const LINK_TARGET_MISSING: &str = "the file this link points to is not there";

const MESSAGES: [(&str, StorageFault); 13] = [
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
    (LINK_TARGET_MISSING, StorageFault::NoAccess),
    ("disk I/O error", StorageFault::Disk),
    ("lease path", StorageFault::OtherProcess),
];

impl StorageFault {
    /// The storage fault behind an error of the store library. SQLite has more
    /// than one message for damage, such as the one that names a broken table
    /// definition, but the library goes by SQLite's code.
    pub(crate) fn behind(error: &StoreError) -> Option<Self> {
        if error.is_damaged() {
            Some(Self::Damaged)
        } else if error.is_storage_full() {
            Some(Self::DiskFull)
        } else {
            Self::in_text(&error.to_string())
        }
    }

    /// The storage fault that `error` is about, if it is about one.
    pub fn in_text(error: &str) -> Option<Self> {
        MESSAGES
            .iter()
            .find(|(message, _)| error.contains(message))
            .map(|(_, fault)| *fault)
    }

    /// The same for an error from opening the store. Opening also creates and
    /// renames files without SQLite, so it can fail with an error of the
    /// operating system, which the standard library ends with its number.
    pub fn at_open(error: &str) -> Option<Self> {
        Self::in_text(error).or_else(|| Self::in_os_error(error))
    }

    fn in_os_error(error: &str) -> Option<Self> {
        let (_, number) = error.rsplit_once("(os error ")?;
        let number = number.split_once(')')?.0.parse().ok()?;
        Some(match std::io::Error::from_raw_os_error(number).kind() {
            ErrorKind::StorageFull | ErrorKind::QuotaExceeded => Self::DiskFull,
            ErrorKind::ResourceBusy | ErrorKind::WouldBlock => Self::Locked,
            ErrorKind::PermissionDenied | ErrorKind::ReadOnlyFilesystem => Self::NoAccess,
            _ => Self::Disk,
        })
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

#[cfg(test)]
#[path = "storage_fault_tests.rs"]
mod tests;
