//! Which archive belongs to which store: judging a found file and binding a new one.
use super::*;

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Binding {
    pub(crate) id: String,
    pub(crate) generation: i64,
}

fn has_table(conn: &Connection, table: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE type='table' AND name=?1)",
        [table],
        |r| r.get(0),
    )
}

pub(crate) fn version(conn: &Connection, namespace: &str) -> rusqlite::Result<u32> {
    if !has_table(conn, "cortexkit_schema_version")? {
        return Ok(0);
    }
    conn.query_row(
        "SELECT coalesce(max(version),0) FROM main.cortexkit_schema_version WHERE namespace=?1",
        [namespace],
        |r| r.get(0),
    )
}

fn binding(conn: &Connection, table: &str) -> rusqlite::Result<Option<Binding>> {
    if !has_table(conn, table)? {
        return Ok(None);
    }
    conn.query_row(
        &format!("SELECT split_identity, move_generation FROM main.{table} WHERE singleton=1"),
        [],
        |r| {
            Ok(Binding {
                id: r.get(0)?,
                generation: r.get(1)?,
            })
        },
    )
    .optional()
    .and_then(|row| {
        if row
            .as_ref()
            .is_some_and(|value| value.id.len() != 32 || value.generation < 0)
        {
            Err(rusqlite::Error::InvalidQuery)
        } else {
            Ok(row)
        }
    })
}

pub(crate) fn state_binding(
    conn: &Connection,
    path: &str,
    recorded: u32,
) -> RouteStateResult<Option<Binding>> {
    let incomplete = || {
        err(format!("{path}: route_state version {recorded} has incomplete history_layout; restore a matching, supported split pair"))
    };
    let value = binding(conn, "history_layout").map_err(|_| incomplete())?;
    if value.is_none() && recorded >= STATE_MIGRATION.version {
        return Err(incomplete());
    }
    Ok(value)
}

pub(crate) fn moved_table_with_rows(conn: &Connection) -> rusqlite::Result<Option<&'static str>> {
    for table in TABLES.lines() {
        if has_table(conn, table)?
            && conn.query_row(
                &format!("SELECT EXISTS(SELECT 1 FROM main.{table})"),
                [],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Ok(Some(table));
        }
    }
    Ok(None)
}

pub(crate) fn refuse_moved_rows(conn: &Connection) -> RouteStateResult<()> {
    if let Some(table) = moved_table_with_rows(conn).map_err(err)? {
        return Err(err(format!("unsplit state database has rows in {table}; this build cannot open pre-split single-file stores (from before 18 Nov 2026); restore a matching split pair from backup")));
    }
    Ok(())
}

/// Why routing can't use the history file it finds. The text continues a
/// sentence about that file.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Problem {
    Missing,
    NotADatabase,
    Damaged(String),
    /// Readable, but without the tables or the binding every archive has.
    Incomplete,
    OtherStore,
    Older {
        state: i64,
        history: i64,
    },
}

impl Problem {
    pub(crate) fn code(&self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::NotADatabase => "not_a_database",
            Self::Damaged(_) => "damaged",
            Self::Incomplete => "incomplete",
            Self::OtherStore => "other_store",
            Self::Older { .. } => "older_than_store",
        }
    }
}

impl std::fmt::Display for Problem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Missing => f.write_str("it is missing"),
            Self::NotADatabase => f.write_str("it is not a database"),
            Self::Damaged(detail) => write!(f, "it is damaged ({detail})"),
            Self::Incomplete => f.write_str("it is not laid out as a routing history file"),
            Self::OtherStore => f.write_str("it belongs to another routing store"),
            Self::Older { state, history } => write!(
                f,
                "it is an older copy than the store (move {history}, store at {state})"
            ),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Found {
    Paired,
    /// Holds nothing and may be bound to this store. An archive whose creation
    /// was cut short looks like this too.
    Unused,
    /// Written by a newer build, so its layout can't be judged here.
    Newer,
    Unusable(Problem),
}

/// What an error from the archive says about the file. Damage and a wrong
/// layout stay until the file is replaced. Everything else, such as a lock, a
/// missing permission, a full disk or a failed read, can pass, so it comes back
/// as the error it was.
pub(crate) fn problem_in(error: rusqlite::Error) -> Result<Problem, rusqlite::Error> {
    use rusqlite::{ffi::SQLITE_ERROR, ErrorCode};
    match error.sqlite_error() {
        Some(failure) => match failure.code {
            ErrorCode::DatabaseCorrupt => Ok(Problem::Damaged(error.to_string())),
            ErrorCode::NotADatabase => Ok(Problem::NotADatabase),
            // A table or column that isn't there.
            _ if failure.extended_code & 0xff == SQLITE_ERROR => Ok(Problem::Incomplete),
            _ => Err(error),
        },
        // A value of a type or range that routing never writes.
        None => Ok(Problem::Incomplete),
    }
}

/// The first fault SQLite's quick check finds. Reads the whole file.
pub(crate) fn quick_check(conn: &Connection) -> rusqlite::Result<Option<Problem>> {
    let answer: String = conn.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
    Ok((answer != "ok").then_some(Problem::Damaged(answer)))
}

/// Decide whether the archive on `conn` can serve the store bound as `state`.
/// `owner` is the module id routing claims its archive under.
pub(crate) fn judge(
    conn: &Connection,
    owner: &str,
    state: Option<&Binding>,
) -> rusqlite::Result<Found> {
    let recorded = version(conn, NAMESPACE)?;
    if recorded > latest_migration_version() {
        return Ok(Found::Newer);
    }
    if has_table(conn, "cortexkit_owner")? {
        let claimed = conn
            .query_row(
                "SELECT module_id, storage_namespace FROM main.cortexkit_owner WHERE id=1",
                [],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            )
            .optional()?;
        if claimed.is_some_and(|claimed| claimed != (owner.to_owned(), NAMESPACE.to_owned())) {
            return Ok(Found::Unusable(Problem::OtherStore));
        }
    }
    if recorded >= 1 && !has_table(conn, "history_binding")? {
        return Ok(Found::Unusable(Problem::Incomplete));
    }
    let Some(archive) = binding(conn, "history_binding")? else {
        // Creating an archive and binding it are separate commits. An unbound
        // one without rows is a creation that was cut short, never a loss.
        return Ok(if archive_has_no_rows(conn)? {
            Found::Unused
        } else {
            Found::Unusable(Problem::Incomplete)
        });
    };
    match state {
        Some(state) if state.id == archive.id && archive.generation < state.generation => {
            Ok(Found::Unusable(Problem::Older {
                state: state.generation,
                history: archive.generation,
            }))
        }
        Some(state) if state.id == archive.id => Ok(Found::Paired),
        // A failed first open can leave a bound but empty archive. Reusing it
        // is safe only when the store has never been bound and no history was
        // committed.
        None if archive.generation == 0 && archive_has_no_rows(conn)? => Ok(Found::Unused),
        _ => Ok(Found::Unusable(Problem::OtherStore)),
    }
}

fn archive_has_no_rows(conn: &Connection) -> rusqlite::Result<bool> {
    let mut statement = conn.prepare("SELECT name FROM main.sqlite_schema WHERE type='table'
        AND name NOT GLOB 'sqlite_*' AND name NOT IN ('history_binding','cortexkit_schema_version','cortexkit_owner')")?;
    for name in statement.query_map([], |r| r.get::<_, String>(0))? {
        let table = name?.replace('"', "\"\"");
        if conn.query_row(
            &format!("SELECT EXISTS(SELECT 1 FROM main.\"{table}\")"),
            [],
            |r| r.get::<_, bool>(0),
        )? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Look at the store's file before taking its lease, so a store this build
/// can't open is refused without writing anything. The archive is judged later,
/// under the lease, because an unusable one is replaced.
pub(crate) fn inspect_state(path: &str) -> RouteStateResult<Option<Binding>> {
    let state = Path::new(path);
    if !state.exists() {
        return Ok(None);
    }
    let named = |error: rusqlite::Error| err(format!("{path}: {error}"));
    let connection = open_before_write(state)?;
    let recorded = version(&connection, ROUTE_STATE_NAMESPACE).map_err(named)?;
    let binding = state_binding(&connection, path, recorded)?;
    refuse_moved_rows(&connection)?;
    Ok(binding)
}

fn open_before_write(path: &Path) -> RouteStateResult<Connection> {
    let rollback = set_aside::beside(path, "-journal");
    if rollback.exists() {
        return Err(err(format!(
            "refusing rollback journal {}; recover the store before opening it",
            rollback.display()
        )));
    }
    if set_aside::beside(path, "-wal").exists() {
        Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
    } else {
        open_offline(path)
    }
    .map_err(|error| err(format!("{}: {error}", path.display())))
}

impl History {
    /// Return the identity the archive shares with the store, binding an unused
    /// archive first. A replaced archive takes over the store's move generation:
    /// starting again at zero would make it look like an older copy.
    pub(crate) fn bind(&self, path: &Path, state: Option<&Binding>) -> RouteStateResult<String> {
        self.writer
            .with_conn(|conn| {
                match judge(conn, &self.owner, state)? {
                    Found::Unused => {}
                    Found::Paired => return Ok(state.expect("a pair has two sides").id.clone()),
                    found => {
                        return Err(rusqlite::Error::ToSqlConversionFailure(
                            format!("can't bind it: {found:?}").into(),
                        ))
                    }
                }
                conn.query_row(
                    "INSERT INTO history_binding
                     VALUES (1, coalesce(?1, lower(hex(randomblob(16)))), ?2)
                 ON CONFLICT(singleton) DO UPDATE SET split_identity=excluded.split_identity,
                   move_generation=excluded.move_generation
                 RETURNING split_identity",
                    params![
                        state.map(|state| state.id.as_str()),
                        state.map_or(0, |state| state.generation)
                    ],
                    |r| r.get(0),
                )
            })
            .map_err(|error| err(format!("{}: {error}", path.display())))
    }
}

pub(crate) fn migrate_split(
    store: &SqliteStore,
    migrations: &[Migration],
    identity: String,
) -> RouteStateResult<()> {
    store
        .with_conn_mut(|conn| {
            conn.create_scalar_function(
                "history_split_identity",
                0,
                rusqlite::functions::FunctionFlags::SQLITE_DETERMINISTIC,
                move |_| Ok(identity.clone()),
            )
        })
        .map_err(err)?;
    let outcome = migrate_route_state(store, migrations);
    let cleanup = store.with_conn_mut(|conn| conn.remove_function("history_split_identity", 0));
    outcome?;
    cleanup.map_err(err)
}
