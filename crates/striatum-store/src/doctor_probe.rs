//! Judge routing's databases for `ck doctor`, without changing a file.
//!
//! The caller has found out that nobody uses a database, and gives a SQLite URI
//! for it that writes nothing, with the pragmas to set before the first read.

use std::io;
use std::path::{Path, PathBuf};

use cortexkit_causes::Cause;
use cortexkit_store::{sqlite_error_cause, StoreError};
use rusqlite::{config::DbConfig, Connection, OpenFlags};
use striatum_core::StoreErrorKind;

use crate::{history, route_state_migrations, ROUTE_STATE_NAMESPACE};

#[derive(Clone, Copy)]
pub enum DatabaseKind {
    State,
    History,
}

pub struct DatabaseProbe {
    /// Recorded and supported versions, with the cause owned by cortexkit-store.
    pub newer_version: Option<(u32, u32, Cause)>,
    pub integrity_error: Option<IntegrityError>,
}

pub struct IntegrityError {
    pub code: &'static str,
    pub cause: Option<Cause>,
}

fn open_read_only(uri: &str, pragmas: &str) -> rusqlite::Result<Connection> {
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI;
    let conn = Connection::open_with_flags(uri, flags)?;
    // Otherwise SQLite tries to take an exclusive lock when it closes.
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
    conn.execute_batch(pragmas)?;
    Ok(conn)
}

/// Inspect the schema version and optionally run SQLite's quick integrity check.
pub fn probe_database(
    uri: &str,
    pragmas: &str,
    kind: DatabaseKind,
    full: bool,
    module_id: &str,
) -> DatabaseProbe {
    let mut newer_version = None;
    let mut integrity_error = None;
    match open_read_only(uri, pragmas) {
        Ok(conn) => {
            let (namespace, supported) = match kind {
                DatabaseKind::State => (
                    ROUTE_STATE_NAMESPACE,
                    route_state_migrations().last().unwrap().version,
                ),
                DatabaseKind::History => (history::NAMESPACE, history::latest_migration_version()),
            };
            // Routing's migration runner tracks versions by namespace, not in
            // SQLite's user_version header. Failure to read it is not evidence
            // of a newer schema; the full check tests for damage separately.
            if let Ok(recorded) = history::version(&conn, namespace) {
                if recorded > supported {
                    newer_version = Some((
                        recorded,
                        supported,
                        cortexkit_store::causes::database_newer(module_id),
                    ));
                }
            }
            if full {
                let result = conn.query_row("PRAGMA quick_check", [], |row| {
                    Ok(row.get_ref(0)? == rusqlite::types::ValueRef::Text(b"ok"))
                });
                integrity_error = match result {
                    Ok(true) => None,
                    Ok(false) => Some(IntegrityError {
                        code: "integrity_errors",
                        cause: Some(damage_cause(module_id)),
                    }),
                    Err(error) => Some(IntegrityError {
                        code: "quick_check_failed",
                        cause: driver_cause(&error, module_id),
                    }),
                };
            }
        }
        Err(error) if full => {
            integrity_error = Some(IntegrityError {
                code: "sqlite_open_failed",
                cause: driver_cause(&error, module_id),
            });
        }
        Err(_) => {}
    }
    DatabaseProbe {
        newer_version,
        integrity_error,
    }
}

fn driver_cause(error: &rusqlite::Error, module_id: &str) -> Option<Cause> {
    // A read failure is only damage if SQLite actually classifies it that way.
    error.sqlite_error_code()?;
    Some(sqlite_error_cause(error, module_id))
}

fn damage_cause(module_id: &str) -> Cause {
    // An integrity result or a check of the history file can prove damage without a driver error.
    StoreError::Damaged("database damage confirmed".into()).cause(module_id)
}

/// What the next start will make of the store and its history file.
pub enum PairProbe {
    Fits,
    /// Routing can't start with the store as it is.
    StoreRefused(Option<Box<Cause>>),
    /// The start sets the history file aside, or creates a missing one. The
    /// code says why.
    HistoryReplaced {
        code: &'static str,
        cause: Option<Cause>,
    },
    /// The history file can't be judged, so routing refuses to start.
    HistoryRefused {
        kind: StoreErrorKind,
        cause: Option<Box<Cause>>,
    },
}

/// Open the store's file and judge it the way a start does. An error means that
/// routing can't start with it.
fn inspect_store(
    state: &Path,
    uri: Option<&str>,
    pragmas: &str,
) -> striatum_core::RouteStateResult<Option<history::pair::Binding>> {
    history::pair::inspect_state(&state.to_string_lossy(), |file| {
        open_found(file, uri, pragmas)
    })
}

fn open_found(file: &Path, uri: Option<&str>, pragmas: &str) -> rusqlite::Result<Connection> {
    match uri {
        Some(uri) => open_read_only(uri, pragmas),
        // The file appeared after the caller looked for it.
        None => Err(rusqlite::Error::InvalidPath(file.into())),
    }
}

/// A refusal of the store before considering the history file, if any.
/// `state` is the store's path, and `uri` is `None` if it doesn't exist.
pub fn store_is_refused(state: &Path, uri: Option<&str>, pragmas: &str) -> Option<PairProbe> {
    inspect_store(state, uri, pragmas)
        .err()
        .map(|error| PairProbe::StoreRefused(error.cause))
}

/// Look at both files the way a start does. `state` is the store's path, and
/// each URI is `None` if its file doesn't exist.
pub fn probe_pair(
    state: &Path,
    state_uri: Option<&str>,
    history_uri: Option<&str>,
    pragmas: &str,
    module_id: &str,
) -> PairProbe {
    use history::pair::{Found, Problem};
    let binding = match inspect_store(state, state_uri, pragmas) {
        Ok(binding) => binding,
        Err(error) => return PairProbe::StoreRefused(error.cause),
    };
    let path = state.to_string_lossy();
    let archive = history::path_for(state);
    let owner = history::History::descriptor(&path, false, "").0.module_id;
    match history::set_aside::look_at(&archive, &owner, binding.as_ref(), false, |file| {
        open_found(file, history_uri, pragmas)
    }) {
        Ok(Found::Unusable(Problem::Missing)) if binding.is_none() => PairProbe::Fits,
        Ok(Found::Unusable(problem)) => PairProbe::HistoryReplaced {
            code: problem.code(),
            cause: matches!(problem, Problem::Damaged(_) | Problem::NotADatabase)
                .then(|| damage_cause(module_id)),
        },
        Ok(Found::Paired | Found::Unused | Found::RepairIndexes(_) | Found::Newer) => {
            PairProbe::Fits
        }
        Err(error) => PairProbe::HistoryRefused {
            kind: error.kind,
            cause: error.cause,
        },
    }
}

/// Whether the next start moves the journal beside this database aside instead of
/// letting SQLite undo a write with it.
pub fn has_stray_journal(database: &Path) -> bool {
    history::stray_journal::is_beside(database).unwrap_or(false)
}

/// What routing left beside a history file it couldn't use.
pub struct HistoryLeftovers {
    /// The history file that was set aside last.
    pub set_aside: Option<PathBuf>,
    /// The running process found damage, and the next start checks the file.
    pub check_due: bool,
}

pub fn history_leftovers(state: &Path) -> io::Result<HistoryLeftovers> {
    let archive = history::path_for(state);
    let set_aside = match history::set_aside::copies(&archive) {
        Ok(copies) => copies.into_iter().next_back(),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error),
    };
    Ok(HistoryLeftovers {
        set_aside,
        check_due: history::set_aside::check_is_due(&archive),
    })
}
