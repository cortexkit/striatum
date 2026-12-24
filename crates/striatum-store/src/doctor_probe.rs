//! Inspect a routing database in immutable mode if it has no WAL/SHM sidecars.

use std::io;
use std::path::{Path, PathBuf};

use crate::{history, route_state_migrations, ROUTE_STATE_NAMESPACE};

#[derive(Clone, Copy)]
pub enum DatabaseKind {
    State,
    History,
}

pub enum DatabaseProbe {
    InUse,
    Offline {
        newer_version: Option<(u32, u32)>,
        integrity_error: Option<&'static str>,
    },
}

/// Inspect the schema version and optionally run SQLite's quick integrity check.
/// The caller supplies the path of an existing regular file.
pub fn probe_database(path: &Path, kind: DatabaseKind, full: bool) -> io::Result<DatabaseProbe> {
    if sidecar_exists(path)? {
        return Ok(DatabaseProbe::InUse);
    }
    if start_undoes_a_write(path) {
        return Ok(DatabaseProbe::Offline {
            newer_version: None,
            integrity_error: None,
        });
    }

    let mut newer_version = None;
    let mut integrity_error = None;
    match history::open_offline(path).and_then(|conn| {
        // Even a read-only database can spill temporary data to disk.
        conn.pragma_update(None, "temp_store", "MEMORY")?;
        Ok(conn)
    }) {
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
                    newer_version = Some((recorded, supported));
                }
            }
            if full {
                let result = conn.query_row("PRAGMA quick_check", [], |row| {
                    Ok(row.get_ref(0)? == rusqlite::types::ValueRef::Text(b"ok"))
                });
                integrity_error = match result {
                    Ok(true) => None,
                    Ok(false) => Some("integrity_errors"),
                    Err(_) => Some("quick_check_failed"),
                };
            }
        }
        Err(_) if full => integrity_error = Some("sqlite_open_failed"),
        Err(_) => {}
    }

    // A writer may have started during inspection. Immutable mode never takes
    // its locks, but any findings from that snapshot would be unreliable.
    if sidecar_exists(path)? {
        return Ok(DatabaseProbe::InUse);
    }
    Ok(DatabaseProbe::Offline {
        newer_version,
        integrity_error,
    })
}

/// What the next start will make of the store and its history file.
pub enum PairProbe {
    /// Either file is in use, or was when the check ended.
    InUse,
    Fits,
    /// Routing can't start with the store as it is.
    StoreRefused,
    /// The start sets the history file aside, or creates a missing one. The
    /// code says why.
    HistoryReplaced(&'static str),
    /// The history file can't be judged, so routing refuses to start.
    HistoryRefused,
}

/// Look at both files the way a start does, without locks or writes. `state`
/// needn't exist.
pub fn probe_pair(state: &Path) -> io::Result<PairProbe> {
    use history::pair::Found;
    let archive = history::path_for(state);
    let in_use = || Ok::<_, io::Error>(sidecar_exists(state)? || sidecar_exists(&archive)?);
    if in_use()? {
        return Ok(PairProbe::InUse);
    }
    if start_undoes_a_write(state) {
        return Ok(PairProbe::Fits);
    }
    let path = state.to_string_lossy();
    let probe = match history::inspect_state(&path) {
        Err(_) => PairProbe::StoreRefused,
        Ok(_) if start_undoes_a_write(&archive) => PairProbe::Fits,
        Ok(binding) => {
            let owner = history::History::descriptor(&path, false, "").0.module_id;
            match history::set_aside::look_at(&archive, &owner, binding.as_ref(), false) {
                Ok(Found::Unusable(history::pair::Problem::Missing)) if binding.is_none() => {
                    PairProbe::Fits
                }
                Ok(Found::Unusable(problem)) => PairProbe::HistoryReplaced(problem.code()),
                Ok(Found::Paired | Found::Unused | Found::Newer) => PairProbe::Fits,
                Err(_) => PairProbe::HistoryRefused,
            }
        }
    };
    Ok(if in_use()? { PairProbe::InUse } else { probe })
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

/// Whether routing died while SQLite was creating the file. The next start undoes
/// the unfinished part, and until then the half-written file only looks damaged.
/// Undoing it means writing, so a check has nothing to judge here.
fn start_undoes_a_write(path: &Path) -> bool {
    history::set_aside::beside(path, "-journal").exists()
}

fn sidecar_exists(path: &Path) -> io::Result<bool> {
    for suffix in ["-wal", "-shm"] {
        let mut name = path.as_os_str().to_os_string();
        name.push(suffix);
        match std::fs::symlink_metadata(PathBuf::from(name)) {
            Ok(_) => return Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(false)
}
