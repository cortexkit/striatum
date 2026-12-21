//! Reads Model Catalog's trust record and compares it with the id a consumer
//! holds. Nothing here knows about routing: the rest of the module uses only
//! these functions, so another reader of the same record can replace them.

use std::{io::Read, path::Path};

use serde::Deserialize;

const FORMAT: &str = "cortexkit-catalog-trust/v1";
const MAX_BYTES: u64 = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum State {
    Verified,
    Withdrawn,
    FirstReleasePending,
    /// The record exists but can't be read or understood.
    #[serde(skip)]
    Unknown,
}

/// What a consumer may do with data it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Permit {
    Current,
    /// The data belongs to another catalog than the current one.
    Refresh,
    Withdrawn,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Trust {
    state: State,
    id: String,
    since_ms: i64,
}

impl Trust {
    pub(crate) fn decode(bytes: &[u8]) -> Self {
        #[derive(Deserialize)]
        struct Wire {
            format: String,
            state: State,
            id: String,
            since_ms: i64,
        }
        match serde_json::from_slice::<Wire>(bytes) {
            Ok(wire) if wire.format == FORMAT && !wire.id.trim().is_empty() => Self {
                state: wire.state,
                id: wire.id,
                since_ms: wire.since_ms,
            },
            _ => Self::unknown(),
        }
    }

    fn unknown() -> Self {
        Self {
            state: State::Unknown,
            id: String::new(),
            since_ms: -1,
        }
    }

    pub(crate) fn state(&self) -> State {
        self.state
    }

    pub(crate) fn id(&self) -> Option<&str> {
        (self.state != State::Unknown).then_some(self.id.as_str())
    }

    /// Whether data served under `held_id` may be used while this record
    /// stands. `None` is data stored before ids were served.
    pub(crate) fn permits(&self, held_id: Option<&str>) -> Permit {
        match self.state {
            State::Withdrawn | State::Unknown => Permit::Withdrawn,
            State::FirstReleasePending => Permit::Refresh,
            State::Verified => {
                let current = match held_id {
                    Some(id) => id == self.id,
                    // `since_ms` 0 marks a catalog that was already in use when
                    // its producer began recording trust. Data without an id
                    // belongs to that catalog, and to no later one.
                    None => self.since_ms == 0,
                };
                if current {
                    Permit::Current
                } else {
                    Permit::Refresh
                }
            }
        }
    }
}

/// Read the record at `path`; `None` when there is no file.
pub(crate) fn read_catalog_trust(path: &Path) -> Option<Trust> {
    match read(path) {
        Ok(bytes) => Some(Trust::decode(&bytes)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(_) => Some(Trust::unknown()),
    }
}

fn read(path: &Path) -> std::io::Result<Vec<u8>> {
    let read = || -> std::io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        std::fs::File::open(path)?
            .take(MAX_BYTES + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() as u64 > MAX_BYTES {
            return Err(std::io::ErrorKind::InvalidData.into());
        }
        Ok(bytes)
    };
    #[cfg(not(windows))]
    return read();
    // Windows refuses to open a file while its writer is replacing it.
    #[cfg(windows)]
    {
        const ACCESS_DENIED: i32 = 5;
        const SHARING_VIOLATION: i32 = 32;
        const LOCK_VIOLATION: i32 = 33;
        for _ in 0..10 {
            match read() {
                Err(error)
                    if matches!(
                        error.raw_os_error(),
                        Some(ACCESS_DENIED | SHARING_VIOLATION | LOCK_VIOLATION)
                    ) => {}
                result => return result,
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        read()
    }
}
