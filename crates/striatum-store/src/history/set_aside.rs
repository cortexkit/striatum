//! Replace an archive that routing can't use.
//!
//! Nothing routing needs to work is in the archive: it holds past account holds
//! and the quota reading log. So a lost, damaged or mismatched archive must not
//! stop routing. Its file is kept under another name, for whoever wants to look
//! at it, and an empty archive takes its place.
//!
//! Everything here runs while the caller holds the store's writer lease, and
//! takes the archive's own lease as well, so no running process can still be
//! using a file that is renamed.
//!
//! The process can die between any two steps, and the next start continues from
//! the files it finds:
//! - `<archive>.set-aside-<time>.part`: the renames were cut short. The archive's
//!   side files may still be under their old names, and they belong to this one.
//!   They follow it before a new archive is created, because SQLite deletes a
//!   write-ahead log that it finds beside a new database.
//! - no archive: the copy is complete, or somebody deleted the file. An empty
//!   archive is created.
//! - an archive without rows that isn't bound: its creation was cut short. It is
//!   used as it is. Setting it aside would push out the copy that holds history.

use std::io;

use super::pair::{judge, problem_in, quick_check, Binding, Found, Problem};
use super::*;

/// SQLite's side files. They belong to one database file and move with it.
const SIDE_FILES: [&str; 3] = ["-journal", "-wal", "-shm"];
const SET_ASIDE: &str = ".set-aside-";
const UNFINISHED: &str = ".part";
const CHECK_MARK: &str = ".check-at-start";
const SECOND_LOOK: std::time::Duration = std::time::Duration::from_millis(200);

/// `path` with `suffix` added to its file name.
pub(crate) fn beside(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(suffix);
    PathBuf::from(name)
}

fn copy_name(archive: &Path, stamp: u64) -> PathBuf {
    beside(archive, &format!("{SET_ASIDE}{stamp}"))
}

/// One file that belongs to a set-aside copy: the time in its name, and what
/// follows it.
struct CopyFile {
    stamp: u64,
    rest: String,
    path: PathBuf,
}

fn copy_files(archive: &Path) -> io::Result<Vec<CopyFile>> {
    let (Some(folder), Some(name)) = (archive.parent(), archive.file_name()) else {
        return Ok(Vec::new());
    };
    let folder = if folder.as_os_str().is_empty() {
        Path::new(".")
    } else {
        folder
    };
    let prefix = format!("{}{SET_ASIDE}", name.to_string_lossy());
    let mut files = Vec::new();
    for entry in std::fs::read_dir(folder)? {
        let entry = entry?;
        let file = entry.file_name();
        let Some(rest) = file.to_str().and_then(|file| file.strip_prefix(&prefix)) else {
            continue;
        };
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        let (stamp, rest) = rest.split_at(digits);
        // Leave alone any file that only resembles one of ours.
        if !(rest.is_empty() || rest == UNFINISHED || SIDE_FILES.contains(&rest)) {
            continue;
        }
        if let Ok(stamp) = stamp.parse() {
            files.push(CopyFile {
                stamp,
                rest: rest.to_owned(),
                path: entry.path(),
            });
        }
    }
    Ok(files)
}

/// The archives set aside beside `archive`, oldest first.
pub(crate) fn copies(archive: &Path) -> io::Result<Vec<PathBuf>> {
    let mut mains = copy_files(archive)?;
    mains.retain(|file| file.rest.is_empty());
    mains.sort_by_key(|file| file.stamp);
    Ok(mains.into_iter().map(|file| file.path).collect())
}

/// Whether the running process found damage that the next start must look for.
pub(crate) fn check_is_due(archive: &Path) -> bool {
    beside(archive, CHECK_MARK).exists()
}

pub(super) fn mark_for_check(archive: &Path) -> io::Result<()> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(beside(archive, CHECK_MARK)).map(drop)
}

/// Make the renames before this call survive a power loss before the ones after
/// it. Windows has no way to flush a folder.
pub(super) fn flush_folder(archive: &Path) -> io::Result<()> {
    #[cfg(unix)]
    if let Some(folder) = archive.parent().filter(|dir| !dir.as_os_str().is_empty()) {
        std::fs::File::open(folder)?.sync_all()?;
    }
    #[cfg(not(unix))]
    let _ = archive;
    Ok(())
}

fn rename_if_there(from: &Path, to: &Path) -> io::Result<bool> {
    match std::fs::rename(from, to) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

/// Move the side files after the main file, then give the copy its final name.
fn finish_copy(archive: &Path, copy: &Path) -> io::Result<()> {
    for suffix in SIDE_FILES {
        rename_if_there(&beside(archive, suffix), &beside(copy, suffix))?;
    }
    rename_if_there(&beside(copy, UNFINISHED), copy)?;
    flush_folder(archive)
}

/// Move the archive and its side files out of the way. Returns the copy's name.
fn move_out(archive: &Path) -> io::Result<PathBuf> {
    let taken = copy_files(archive)?
        .into_iter()
        .map(|file| file.stamp)
        .max();
    // The newest copy is the one that is kept, so a clock that was set back
    // must not make this one look older.
    let stamp = u64::try_from(crate::now_ms())
        .unwrap_or(0)
        .max(taken.map_or(0, |taken: u64| taken.saturating_add(1)));
    let copy = copy_name(archive, stamp);
    std::fs::rename(archive, beside(&copy, UNFINISHED))?;
    finish_copy(archive, &copy)?;
    Ok(copy)
}

/// Continue a move that an earlier start began. Returns the copy's name.
fn finish_interrupted(archive: &Path) -> io::Result<Option<PathBuf>> {
    let mut finished = None;
    for file in copy_files(archive)? {
        if file.rest != UNFINISHED {
            continue;
        }
        let copy = copy_name(archive, file.stamp);
        if archive.exists() {
            // Somebody put an archive back. Its side files aren't the copy's.
            std::fs::rename(&file.path, &copy)?;
        } else {
            finish_copy(archive, &copy)?;
        }
        finished = Some(copy);
    }
    Ok(finished)
}

/// Keep only the newest copy, so that repeated damage can't fill the disk.
fn drop_older_copies(archive: &Path) {
    let files = match copy_files(archive) {
        Ok(files) => files,
        Err(error) => {
            tracing::warn!(%error, "could not look for older set-aside history files");
            return;
        }
    };
    let newest = files.iter().map(|file| file.stamp).max();
    for file in files.iter().filter(|file| Some(file.stamp) != newest) {
        if let Err(error) = std::fs::remove_file(&file.path) {
            tracing::warn!(%error, file = %file.path.display(), "could not delete an older set-aside history file");
        }
    }
}

/// Open the store's file or its archive at a start, without changing what it
/// holds. SQLite may still write to the file, to undo an unfinished creation.
pub(super) fn open_to_judge(file: &Path) -> rusqlite::Result<Connection> {
    let conn = if beside(file, "-journal").exists() {
        // The process died while SQLite was still creating the file, before it
        // switched to a write-ahead log. Only a connection that may write lets
        // SQLite undo the unfinished part, and refusing such a file would keep
        // routing off for good. `stray_journal` has already moved away a journal
        // that doesn't belong to the file.
        Connection::open_with_flags(file, OpenFlags::SQLITE_OPEN_READ_WRITE)?
    } else if beside(file, "-wal").exists() {
        Connection::open_with_flags(file, OpenFlags::SQLITE_OPEN_READ_ONLY)?
    } else {
        open_offline(file)?
    };
    conn.busy_timeout(cortexkit_store::SqliteOpenOptions::default().busy_timeout)?;
    // A file that is about to be set aside keeps the bytes it has.
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
    Ok(conn)
}

/// Judge the archive's file. An error means that it can't be judged now, and
/// names the file. `open` opens it: a start may let SQLite undo an unfinished
/// write in it, `ck doctor` must not.
pub(crate) fn look_at(
    archive: &Path,
    owner: &str,
    state: Option<&Binding>,
    whole_file: bool,
    open: impl Fn(&Path) -> rusqlite::Result<Connection>,
) -> RouteStateResult<Found> {
    let refuse = |reason: RouteStateStoreError| reason.within(archive.display());
    let length = match std::fs::metadata(archive) {
        Ok(file) if file.is_file() => file.len(),
        Ok(_) => return Err(refuse(err("this is not a regular file"))),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            // A link into a folder that isn't mounted right now.
            return if std::fs::symlink_metadata(archive).is_ok() {
                Err(refuse(RouteStateStoreError::new(
                    StoreErrorKind::ReadOnly,
                    "the file this link points to is not there",
                )))
            } else {
                Ok(Found::Unusable(Problem::Missing))
            };
        }
        Err(error) => return Err(refuse(err(error))),
    };
    // SQLite deletes the log of a database that has no pages. Here that log
    // may be all that is left, so don't let SQLite open the pair.
    if length == 0 && std::fs::metadata(beside(archive, "-wal")).is_ok_and(|log| log.len() > 0) {
        return Ok(Found::Unusable(Problem::Damaged(
            "the file is empty, but its write-ahead log is not".into(),
        )));
    }
    let read = || {
        let judged = open(archive).and_then(|conn| {
            let found = judge(&conn, owner, state)?;
            if whole_file
                && matches!(
                    found,
                    Found::Paired | Found::Unused | Found::RepairIndexes(_)
                )
            {
                if let Some(problem) = quick_check(&conn)? {
                    return Ok(Found::Unusable(problem));
                }
            }
            Ok(found)
        });
        judged.or_else(|error| {
            problem_in(error)
                .map(Found::Unusable)
                .map_err(|error| refuse(err(error)))
        })
    };
    let first = read()?;
    if matches!(
        first,
        Found::Unusable(Problem::Damaged(_) | Problem::NotADatabase)
    ) {
        // SQLite calls a file damaged, too, when the disk failed to read it for a
        // moment. A sound file must not lose its place for that.
        std::thread::sleep(SECOND_LOOK);
        return read();
    }
    Ok(first)
}

struct Replaced {
    reason: String,
    copy: Option<PathBuf>,
}

/// Leave either a usable archive or none at the archive's path.
fn make_room(
    archive: &Path,
    descriptor: &StorageDescriptor,
    state: Option<&Binding>,
    whole_file: bool,
) -> RouteStateResult<Option<Replaced>> {
    let named = |error: RouteStateStoreError| error.within(archive.display());
    let _lease =
        cortexkit_store::acquire_store_lease(descriptor).map_err(|error| named(err(error)))?;
    let interrupted = finish_interrupted(archive).map_err(|error| named(err(error)))?;
    // The archive's lease is held already.
    super::stray_journal::move_aside(archive, || Ok(()))?;
    let marked = check_is_due(archive);
    let found = look_at(
        archive,
        &descriptor.module_id,
        state,
        whole_file || marked,
        open_to_judge,
    )?;
    let replaced = match found {
        Found::Paired | Found::Unused | Found::RepairIndexes(_) | Found::Newer => None,
        Found::Unusable(Problem::Missing) => {
            // Side files without their database can't be read. SQLite clears
            // them away when it creates the new one.
            drop_older_copies(archive);
            match interrupted {
                Some(copy) => Some(Replaced {
                    reason: "an earlier start began to replace it".into(),
                    copy: Some(copy),
                }),
                // The first start of a new store has no archive yet.
                None if state.is_none() => None,
                None => Some(Replaced {
                    reason: Problem::Missing.to_string(),
                    copy: None,
                }),
            }
        }
        Found::Unusable(problem) => {
            let copy = move_out(archive).map_err(|error| named(err(error)))?;
            drop_older_copies(archive);
            Some(Replaced {
                reason: problem.to_string(),
                copy: Some(copy),
            })
        }
    };
    if marked {
        // The file was checked or replaced just now. If the mark stays, the
        // next start only checks once more.
        if let Err(error) = std::fs::remove_file(beside(archive, CHECK_MARK)) {
            tracing::warn!(%error, "could not remove the mark that asks for a history file check");
        }
    }
    Ok(replaced)
}

/// Open the archive that belongs to the store at `path`, replacing one that
/// can't be used. Returns it with the identity both files share. The caller
/// holds the store's writer lease.
pub(crate) fn open_paired(
    path: &str,
    module_id: &str,
    state: Option<&Binding>,
) -> RouteStateResult<(History, String)> {
    let archive = path_for(Path::new(path));
    let descriptor = History::descriptor(path, false, module_id).0;
    let mut replaced = make_room(&archive, &descriptor, state, false)?;
    let history = match History::open(path, false, module_id) {
        Ok(history) => history,
        Err(error) => {
            // Opening reads and writes more of the file than judging it does.
            // Only a full check tells damage from a failure that may pass.
            replaced = make_room(&archive, &descriptor, state, true)?;
            if replaced.is_none() {
                return Err(error);
            }
            History::open(path, false, module_id)?
        }
    };
    let bound = history
        .repair_indexes(&archive, state)
        .and_then(|()| history.bind(&archive, state));
    let (history, identity) = match bound {
        Ok(identity) => (history, identity),
        Err(error) => {
            // The full check takes the archive's lease, which `history` holds.
            drop(history);
            let second = make_room(&archive, &descriptor, state, true)?;
            let history = History::open(path, false, module_id)?;
            let identity = history.bind(&archive, state)?;
            if second.is_some() {
                replaced = second;
            } else {
                // The file is sound, so the fault may pass. A full disk is one.
                tracing::warn!(
                    file = %archive.display(),
                    %error,
                    "could not create a missing index in routing's history file; \
                     going on without it until the next start tries again"
                );
            }
            (history, identity)
        }
    };
    if let Some(Replaced { reason, copy }) = replaced {
        tracing::warn!(
            file = %archive.display(),
            %reason,
            set_aside = %copy.as_deref().map_or("nothing".into(), Path::to_string_lossy),
            "routing's history file can't be used; started an empty one"
        );
    }
    Ok((history, identity))
}

#[cfg(test)]
#[path = "set_aside_tests.rs"]
pub(super) mod tests;
