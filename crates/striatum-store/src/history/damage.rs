//! Damage that shows only while routing runs.
//!
//! Opening the archive reads little of it. A bad page inside a large table shows
//! when the mover or a clean-up step gets there, and then every pass fails at
//! the same place: rows wait in the store for an archive that can't take them,
//! and the clean-up steps that ask the archive which rows a hold still names
//! delete nothing any more. From the first such error on, this process uses an
//! empty archive in memory instead. Holds that haven't been moved yet are in the
//! store and keep protecting what they name. The file isn't touched again. The
//! next start checks all of it and replaces it if it is damaged.

use std::sync::OnceLock;

use super::*;

/// Where the archive is attached from.
pub(crate) struct Archive {
    file: PathBuf,
    uri: String,
    empty: OnceLock<EmptyArchive>,
}

/// SQLite drops a shared in-memory database when its last connection closes.
struct EmptyArchive {
    uri: String,
    _keep: Mutex<Connection>,
}

impl EmptyArchive {
    fn new() -> rusqlite::Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let next = NEXT.fetch_add(1, Ordering::Relaxed);
        let uri = format!("file:striatum-empty-history-{next}?mode=memory&cache=shared");
        let conn = Connection::open(&uri)?;
        conn.execute_batch(CHAIN[0].statements)?;
        Ok(Self {
            uri,
            _keep: Mutex::new(conn),
        })
    }
}

impl Archive {
    pub(super) fn new(file: PathBuf, uri: String) -> Self {
        Self {
            file,
            uri,
            empty: OnceLock::new(),
        }
    }

    pub(super) fn uri(&self) -> &str {
        self.empty.get().map_or(&self.uri, |empty| &empty.uri)
    }

    /// Whether the empty archive stands in for the file.
    pub(super) fn is_damaged(&self) -> bool {
        self.empty.get().is_some()
    }

    /// Pass on the result of a statement that read or wrote the archive, and
    /// stop using the file if the result says that it is damaged. A read that
    /// joins both files can also report damage in the store. Then this costs one
    /// check of the archive at the next start, and the error keeps coming.
    pub(super) fn watch<T>(&self, result: rusqlite::Result<T>) -> rusqlite::Result<T> {
        if let Err(error) = &result {
            if matches!(
                error.sqlite_error_code(),
                Some(rusqlite::ErrorCode::DatabaseCorrupt | rusqlite::ErrorCode::NotADatabase)
            ) && !self.is_damaged()
            {
                self.stop_using_file(error);
            }
        }
        result
    }

    fn stop_using_file(&self, error: &rusqlite::Error) {
        let empty = match EmptyArchive::new() {
            Ok(empty) => empty,
            Err(error) => {
                tracing::warn!(%error, "could not replace routing's damaged history file in memory");
                return;
            }
        };
        if self.empty.set(empty).is_err() {
            return;
        }
        if let Err(error) = set_aside::mark_for_check(&self.file) {
            tracing::warn!(%error, file = %self.file.display(), "could not leave a mark for the next start to check routing's history file");
        }
        tracing::warn!(
            %error,
            file = %self.file.display(),
            "routing's history file is damaged; routing goes on without it and checks it at its next start"
        );
    }
}

#[cfg(test)]
#[path = "damage_tests.rs"]
mod tests;
