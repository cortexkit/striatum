use std::{fs, io, path::Path};

/// Copy the closed files together: SQLite records which history belongs to this state.
pub(crate) fn copy_store_pair(state: &Path, directory: &Path) -> io::Result<()> {
    fs::copy(state, directory.join("store.db"))?;
    fs::copy(
        state.with_file_name("history.db"),
        directory.join("history.db"),
    )?;
    Ok(())
}
