//! A journal that would empty the database it lies beside.
//!
//! SQLite keeps a `-journal` file while it writes to a database that has no
//! write-ahead log yet. After a crash it uses that file to undo the write. The
//! journal starts with the number of pages the database had before. Zero means
//! that the write was creating the database, and undoing it cuts the file to
//! nothing.
//!
//! That is right for routing's own first start when it was cut short. It isn't
//! when somebody has since put another database in that place, for example from
//! a backup, and left the journal there: SQLite can't tell, and would empty the
//! restored file.
//!
//! The file itself tells the two apart. The first transaction of the store
//! library creates the table `cortexkit_owner` and nothing else. The switch to a
//! write-ahead log and the migrations come in transactions of their own, after
//! that one is complete. A file that shows any of them isn't routing's own
//! unfinished creation. The journal holds no data, because there was nothing
//! before the creation to keep, so moving it away loses nothing.
//!
//! A restore that writes the file with SQLite and is cut short leaves such a
//! pair too. That file is kept as well, although it may be incomplete: a person
//! wanted it there, and routing must not silently start with an empty one.

use std::io::{self, Read};

use super::pair::problem_in;
use super::set_aside::{beside, flush_folder};
use super::*;

/// The first bytes of a journal that SQLite would act on.
const MAGIC: [u8; 8] = [0xd9, 0xd5, 0x05, 0xf9, 0x20, 0xa1, 0x63, 0xd7];
/// Where the journal has the page count from before the write.
const PAGES_BEFORE: std::ops::Range<usize> = 16..20;
/// The byte of a database's header that is 2 once it uses a write-ahead log.
const LOG_FORMAT: usize = 18;
/// SQLite looks for no file with this ending. A later journal replaces the one
/// already kept.
const MOVED: &str = ".set-aside-journal";

/// The first `count` bytes of a file, fewer if it is shorter, none if it
/// doesn't exist.
fn first_bytes(file: &Path, count: u64) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    match std::fs::File::open(file) {
        Ok(file) => file.take(count).read_to_end(&mut bytes).map(|_| bytes),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(bytes),
        Err(error) => Err(error),
    }
}

/// Whether the journal beside `database` undoes the creation of a database.
fn undoes_a_creation(database: &Path) -> io::Result<bool> {
    let start = first_bytes(&beside(database, "-journal"), PAGES_BEFORE.end as u64)?;
    Ok(start.starts_with(&MAGIC) && start.get(PAGES_BEFORE) == Some(&[0; 4]))
}

pub(super) fn has_rollback_header(database: &Path) -> io::Result<bool> {
    let start = first_bytes(&beside(database, "-journal"), MAGIC.len() as u64)?;
    Ok(start.starts_with(&MAGIC))
}

fn has_more_than_the_owner(database: &Path) -> rusqlite::Result<bool> {
    // This connection doesn't look at the journal or the log.
    open_offline(database)?.query_row(
        "SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE name <> 'cortexkit_owner')",
        [],
        |row| row.get(0),
    )
}

/// Whether a journal beside `database` would empty it although it isn't an
/// unfinished creation. Changes nothing. An error means that this can't be found
/// out now.
pub(crate) fn is_beside(database: &Path) -> RouteStateResult<bool> {
    let refuse = |error: RouteStateStoreError| error.within(database.display());
    if !database.exists() || !undoes_a_creation(database).map_err(|error| refuse(err(error)))? {
        return Ok(false);
    }
    match has_more_than_the_owner(database) {
        Ok(true) => Ok(true),
        // Everything after the owner may still be in the write-ahead log alone.
        Ok(false) => {
            let header =
                first_bytes(database, LOG_FORMAT as u64 + 1).map_err(|error| refuse(err(error)))?;
            Ok(header.get(LOG_FORMAT) == Some(&2))
        }
        // A file that isn't a readable database is an unfinished creation. A
        // failure that can pass, such as a disk error, says nothing about it, and
        // opening the file for writing then could empty a good one.
        Err(error) => {
            problem_in(error).map_err(|error| refuse(err(error)))?;
            Ok(false)
        }
    }
}

/// Keep SQLite from emptying `database` because of a journal that `is_beside`
/// recognizes: give that journal another name. `hold_lease` takes the
/// database's writer lease, so the journal of another routing process that is
/// still writing is never moved.
pub(crate) fn move_aside<L>(
    database: &Path,
    hold_lease: impl FnOnce() -> RouteStateResult<L>,
) -> RouteStateResult<()> {
    if !is_beside(database)? {
        return Ok(());
    }
    let _lease = hold_lease()?;
    // The files may have changed before the lease was taken.
    if !is_beside(database)? {
        return Ok(());
    }
    let moved = beside(database, MOVED);
    std::fs::rename(beside(database, "-journal"), &moved)
        .and_then(|()| flush_folder(database))
        .map_err(|error| err(error).within(database.display()))?;
    tracing::warn!(
        file = %database.display(),
        set_aside = %moved.display(),
        "found an old journal of an unfinished database beside this one, which would have emptied it; moved the journal aside and kept the database"
    );
    Ok(())
}

#[cfg(test)]
#[path = "stray_journal_tests.rs"]
mod tests;
