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
