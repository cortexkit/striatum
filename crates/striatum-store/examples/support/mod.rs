use cortexkit_store_types::StorageDescriptor;
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use std::path::{Path, PathBuf};

/// Reuse the recorded owner of a disposable snapshot, if it has one. A legacy
/// snapshot can be claimed under a tool identity because it is never published.
pub fn descriptor(path: &Path, fallback: &str) -> rusqlite::Result<StorageDescriptor> {
    let mut descriptor = striatum_store::dev_descriptor(fallback, path.to_string_lossy());
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let owned: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'cortexkit_owner')",
        [],
        |row| row.get(0),
    )?;
    if owned {
        let owner = conn
            .query_row(
                "SELECT module_id, storage_namespace FROM cortexkit_owner WHERE id = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if let Some(owner) = owner {
            (descriptor.module_id, descriptor.storage_namespace) = owner;
        }
    }
    Ok(descriptor)
}

#[allow(dead_code)] // Each example uses only the helpers for its own kind of snapshot.
pub fn history_path(state: &Path) -> PathBuf {
    let name = state.file_name().unwrap_or_default();
    if name == "state.db" || name == "store.db" {
        state.with_file_name("history.db")
    } else {
        let mut name = name.to_os_string();
        name.push(".history.db");
        state.with_file_name(name)
    }
}

#[allow(dead_code)]
pub fn clone_clean_pair(source: &Path, dir: &Path) -> std::io::Result<PathBuf> {
    let local = dir.join(
        source
            .file_name()
            .expect("snapshot path must have a basename"),
    );
    for (input, output) in [
        (source.to_path_buf(), local.clone()),
        (history_path(source), history_path(&local)),
    ] {
        for suffix in ["-wal", "-shm", "-journal"] {
            let mut sidecar = input.as_os_str().to_os_string();
            sidecar.push(suffix);
            if Path::new(&sidecar).try_exists()? {
                return Err(std::io::Error::other(format!(
                    "snapshot must be cleanly closed: {}",
                    input.display()
                )));
            }
        }
        if input == source || input.try_exists()? {
            std::fs::copy(input, output)?;
        }
    }
    Ok(local)
}
