//! Routing's account key for each vault sign-in.
//!
//! The vault names some sign-ins by a shared workspace id: several people
//! signed in to one team workspace all list the same `account_id`, yet each
//! person has their own allowance. Routing treats each person's sign-in as its
//! own account once the vault names a person for every sign-in of the
//! workspace and those name at least two people. Until then the workspace stays
//! one account, exactly as the vault lists it, so an unknown person never
//! splits a workspace on a guess.
//!
//! A split sign-in's key is `<account_id>:<person_id>`. The workspace stays the
//! part before `:`, which is what the vault login carry treats as "the same
//! account, now more specific", so a split and a later re-merge move routing
//! state through that carry in both directions.
//!
//! The derived key never leaves routing. Sign-in plugins accept routing's pick
//! only when the (`account_id`, `credential_id`) pair equals the vault's own
//! values, so every account id routing sends is mapped back to the vault
//! `account_id` with [`SeatAccounts::vault_account`], and every account id
//! routing receives is mapped in with [`SeatAccounts::incoming`].

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};

/// The person a listed vault sign-in belongs to, when the vault knows it.
///
/// Every routing reader of `person_id` goes through this accessor.
pub(crate) fn listed_person_id(row: &ListedCredential) -> Option<&str> {
    // TODO(claustrum-client person_id): the published client does not decode
    // the vault row's `person_id` yet. Return `row.person_id.as_deref()` (empty
    // strings filtered out) once the pinned client carries the field.
    #[cfg(test)]
    if let Some(person) = test_persons::person(&row.id) {
        return Some(person);
    }
    let _ = row;
    None
}

/// Persons for listed sign-ins in tests, until the client decodes the vault's
/// `person_id`. Keyed by credential id, so a test must use credential ids no
/// other test lists.
#[cfg(test)]
pub(crate) mod test_persons {
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    static PERSONS: Mutex<BTreeMap<String, &'static str>> = Mutex::new(BTreeMap::new());

    pub(crate) fn set(credential: &str, person: Option<&str>) {
        let mut persons = PERSONS.lock().unwrap();
        match person {
            Some(person) => {
                persons.insert(credential.to_owned(), Box::leak(person.to_owned().into()));
            }
            None => {
                persons.remove(credential);
            }
        }
    }

    pub(super) fn person(credential: &str) -> Option<&'static str> {
        PERSONS.lock().unwrap().get(credential).copied()
    }
}

/// One sign-in of a split workspace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Seat {
    /// The vault `account_id` the sign-in lists, shared by every seat.
    pub workspace: String,
    /// Routing's account key for this sign-in, `<workspace>:<person>`.
    pub key: String,
}

/// How routing's account keys relate to the vault's account ids, derived from
/// one listing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SeatAccounts {
    /// Split sign-ins by credential id.
    seats: BTreeMap<String, Seat>,
    /// The seat keys of each split workspace.
    workspaces: BTreeMap<String, BTreeSet<String>>,
    /// The vault account id behind each seat key.
    workspace_of_key: BTreeMap<String, String>,
    /// Routing's key for every listed sign-in with an account id. A credential
    /// listed twice with different keys is left out: it names no one account.
    keys: BTreeMap<String, String>,
    /// The vault account id each listed sign-in lists.
    vault_accounts: BTreeMap<String, String>,
    /// The known person of each listed sign-in. `None` when repeated rows of
    /// one credential disagree, which makes the person unknown.
    persons: BTreeMap<String, Option<String>>,
}

/// Where one Usage Limits reading belongs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReadingAccount {
    /// The reading's own account (or its credential resolution) is already
    /// routing's key.
    Keep,
    /// Store the reading under this routing key.
    Rekey(String),
    /// The reading names a person other than the one the vault lists for its
    /// sign-in. It describes some other allowance and is not used.
    Conflict,
    /// The reading names a split workspace but no seat in it. It is not used.
    NoSeat { workspace: String },
}

/// Rewrite each split sign-in's `account_id` to its seat key and index the
/// result. Every other row is returned unchanged.
pub(crate) fn derive(listing: &ScopedCredentialListing) -> (ScopedCredentialListing, SeatAccounts) {
    derive_with(listing, |row| listed_person_id(row).map(str::to_owned))
}

/// Apply [`derive`] with `person_of` naming each row's person. Tests use this
/// to supply persons the published client cannot decode yet.
pub(crate) fn derive_with(
    listing: &ScopedCredentialListing,
    person_of: impl Fn(&ListedCredential) -> Option<String>,
) -> (ScopedCredentialListing, SeatAccounts) {
    let persons: Vec<Option<String>> = listing
        .credentials
        .iter()
        .map(|row| person_of(row).filter(|id| !id.is_empty()))
        .collect();
    // The group rule: rows sharing (`refresh_adapter`, `account_id`) split only
    // when every row names a person and they name at least two. One person
    // signed in twice shares one key, and so one allowance.
    let mut groups: BTreeMap<(&str, &str), Vec<usize>> = BTreeMap::new();
    for (index, row) in listing.credentials.iter().enumerate() {
        if let (Some(adapter), Some(account)) =
            (row.refresh_adapter.as_deref(), row.account_id.as_deref())
        {
            groups.entry((adapter, account)).or_default().push(index);
        }
    }
    let mut derived = listing.clone();
    let mut seats = SeatAccounts::default();
    for ((_, workspace), rows) in groups {
        let named: Option<BTreeSet<&str>> = rows
            .iter()
            .map(|&index| persons[index].as_deref())
            .collect();
        if named.is_none_or(|named| named.len() < 2) {
            continue;
        }
        for index in rows {
            let row = &listing.credentials[index];
            let person = persons[index]
                .as_deref()
                .expect("every row of a split group names a person");
            let key = format!("{workspace}:{person}");
            derived.credentials[index].account_id = Some(key.clone());
            seats.seats.insert(
                row.id.clone(),
                Seat {
                    workspace: workspace.to_owned(),
                    key: key.clone(),
                },
            );
            seats
                .workspaces
                .entry(workspace.to_owned())
                .or_default()
                .insert(key.clone());
            seats.workspace_of_key.insert(key, workspace.to_owned());
        }
    }
    let mut ambiguous = BTreeSet::new();
    for ((raw, row), person) in listing
        .credentials
        .iter()
        .zip(&derived.credentials)
        .zip(persons)
    {
        if let (Some(vault), Some(key)) = (&raw.account_id, &row.account_id) {
            for (map, value) in [(&mut seats.vault_accounts, vault), (&mut seats.keys, key)] {
                if map.get(&row.id).is_some_and(|known| known != value) {
                    ambiguous.insert(row.id.clone());
                }
                map.insert(row.id.clone(), value.clone());
            }
        }
        seats
            .persons
            .entry(row.id.clone())
            .and_modify(|known| {
                if *known != person {
                    *known = None;
                }
            })
            .or_insert(person);
    }
    for credential in &ambiguous {
        seats.keys.remove(credential);
        seats.vault_accounts.remove(credential);
    }
    (derived, seats)
}

impl SeatAccounts {
    /// Whether any workspace in the listing is split.
    pub(crate) fn is_empty(&self) -> bool {
        self.seats.is_empty()
    }

    /// The person the vault lists for `credential`, when it names one.
    pub(crate) fn person(&self, credential: &str) -> Option<&str> {
        self.persons.get(credential)?.as_deref()
    }

    /// The account id to send for routing's `key`: the vault `account_id` of a
    /// seat, and every other key unchanged.
    pub(crate) fn vault_account<'a>(&'a self, key: &'a str) -> &'a str {
        self.workspace_of_key.get(key).map_or(key, String::as_str)
    }

    /// The seat keys of a split workspace, or `None` when `account` is not one.
    pub(crate) fn workspace_seats(&self, account: &str) -> Option<&BTreeSet<String>> {
        self.workspaces.get(account)
    }

    /// Routing's keys for an account id received on the wire. A seat key or an
    /// unsplit account id names itself. A split workspace id names the seat of
    /// `credential` when that sign-in is one of its seats, and every seat of the
    /// workspace otherwise.
    pub(crate) fn incoming(&self, account: &str, credential: Option<&str>) -> Vec<String> {
        let Some(keys) = self.workspaces.get(account) else {
            return vec![account.to_owned()];
        };
        if let Some(seat) = credential
            .and_then(|credential| self.seats.get(credential))
            .filter(|seat| seat.workspace == account)
        {
            return vec![seat.key.clone()];
        }
        keys.iter().cloned().collect()
    }

    /// The one routing key an account id received alongside `credential`
    /// names: the seat of that sign-in for a split workspace id, the id itself
    /// otherwise. A split workspace id without one of its seats' credentials
    /// names no single account and returns the id unchanged, which matches no
    /// routing account.
    pub(crate) fn incoming_one(&self, account: &str, credential: Option<&str>) -> String {
        match self.incoming(account, credential).as_slice() {
            [one] => one.clone(),
            _ => account.to_owned(),
        }
    }

    /// Whether `received` (an account id from the wire) names routing's `key`.
    pub(crate) fn names(&self, received: &str, credential: Option<&str>, key: &str) -> bool {
        received == key
            || self
                .incoming(received, credential)
                .iter()
                .any(|id| id == key)
    }

    /// Where a Usage Limits reading belongs. `account`, `credential_ref` and
    /// `person` are the reading's `account`, `credentialRef` and `personId`.
    ///
    /// A reading's sign-in decides first: it carries that sign-in's key unless
    /// it names a person the vault does not list for it. Without a listed
    /// sign-in, a reading naming a split workspace needs the person of one of
    /// its seats.
    pub(crate) fn reading_account(
        &self,
        account: Option<&str>,
        credential_ref: Option<&str>,
        person: Option<&str>,
    ) -> ReadingAccount {
        let account = account.filter(|id| !id.is_empty());
        let person = person.filter(|id| !id.is_empty());
        if let Some(credential) = credential_ref.filter(|id| !id.is_empty()) {
            if let Some(known) = self.persons.get(credential) {
                if let (Some(known), Some(person)) = (known.as_deref(), person) {
                    if known != person {
                        return ReadingAccount::Conflict;
                    }
                }
                if let (Some(key), Some(vault)) = (
                    self.keys.get(credential),
                    self.vault_accounts.get(credential),
                ) {
                    // A reading whose account names neither the sign-in's vault
                    // account nor its key is left as it arrived: the stable
                    // reading checks report that disagreement.
                    return match account {
                        Some(id) if id == key => ReadingAccount::Keep,
                        Some(id) if id == vault => ReadingAccount::Rekey(key.clone()),
                        Some(_) | None => ReadingAccount::Keep,
                    };
                }
                return ReadingAccount::Keep;
            }
        }
        let Some(account) = account else {
            return ReadingAccount::Keep;
        };
        let Some(seats) = self.workspaces.get(account) else {
            return ReadingAccount::Keep;
        };
        // A person who is not one of the workspace's listed seats names no
        // account routing has.
        match person.map(|person| format!("{account}:{person}")) {
            Some(key) if seats.contains(&key) => ReadingAccount::Rekey(key),
            _ => ReadingAccount::NoSeat {
                workspace: account.to_owned(),
            },
        }
    }
}

/// How long one split workspace's unattributed-reading warning stays quiet.
const NO_SEAT_WARNING_INTERVAL_MS: u64 = 60 * 60_000;

/// The answer members that name an account. Routing sends the vault's own
/// account id in each of them.
const WIRE_ACCOUNT_FIELDS: &[&str] = &[
    "account_id",
    "account",
    "served_account_id",
    "selected_account_id",
];

impl SeatAccounts {
    /// Rewrite an answer routing is about to send so it names vault account
    /// ids only. Each seat key in an account member becomes its workspace id.
    /// A refusal's `exclusions` name a split workspace once, and only when
    /// every one of its seats is excluded: a workspace with a seat still open
    /// is not limited as a whole. The one entry kept is that of the seat that
    /// becomes usable first, so the workspace reports its earliest retry.
    pub(crate) fn to_wire(&self, value: &mut serde_json::Value) {
        use serde_json::Value;
        if self.is_empty() {
            return;
        }
        match value {
            Value::Object(members) => {
                if let Some(Value::Array(entries)) = members.get_mut("exclusions") {
                    self.merge_exclusions(entries);
                }
                // An observation answer carries each effect as encoded JSON text.
                if let Some(Value::Array(effects)) = members.get_mut("effects") {
                    for effect in effects.iter_mut() {
                        let Value::String(text) = effect else {
                            continue;
                        };
                        if let Ok(mut decoded) = serde_json::from_str::<Value>(text) {
                            self.to_wire(&mut decoded);
                            *text = decoded.to_string();
                        }
                    }
                }
                for (name, member) in members.iter_mut() {
                    if let (true, Value::String(id)) =
                        (WIRE_ACCOUNT_FIELDS.contains(&name.as_str()), &mut *member)
                    {
                        if let Some(workspace) = self.workspace_of_key.get(id.as_str()) {
                            id.clone_from(workspace);
                        }
                        continue;
                    }
                    self.to_wire(member);
                }
            }
            Value::Array(items) => items.iter_mut().for_each(|item| self.to_wire(item)),
            _ => {}
        }
    }

    fn merge_exclusions(&self, entries: &mut Vec<serde_json::Value>) {
        // The excluding entries of each split workspace, by seat key.
        let mut excluded: BTreeMap<String, BTreeMap<String, Vec<usize>>> = BTreeMap::new();
        for (index, entry) in entries.iter().enumerate() {
            let Some(key) = entry.get("account_id").and_then(serde_json::Value::as_str) else {
                continue;
            };
            if let Some(workspace) = self.workspace_of_key.get(key) {
                excluded
                    .entry(workspace.clone())
                    .or_default()
                    .entry(key.to_owned())
                    .or_default()
                    .push(index);
            }
        }
        // An entry without a stated time sorts after every dated one.
        let retry = |index: usize| exclusion_retry(&entries[index]).unwrap_or(u64::MAX);
        let mut kept = BTreeMap::new();
        for (workspace, seats) in excluded {
            if self.workspaces.get(&workspace).is_none_or(|all| {
                all.len() != seats.len() || !all.iter().all(|key| seats.contains_key(key))
            }) {
                continue;
            }
            // A seat is usable again once its last exclusion ends, so its
            // binding entry is its latest. The workspace is usable again when
            // its first seat is, so it reports the seat that recovers first.
            let binding = seats.values().filter_map(|indices| {
                indices.iter().copied().reduce(|best, index| {
                    if retry(index) > retry(best) {
                        index
                    } else {
                        best
                    }
                })
            });
            if let Some(first) = binding.reduce(|best, index| {
                if retry(index) < retry(best) {
                    index
                } else {
                    best
                }
            }) {
                kept.insert(first, workspace);
            }
        }
        let mut index = 0;
        entries.retain_mut(|entry| {
            let position = index;
            index += 1;
            let is_seat = entry
                .get("account_id")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|key| self.workspace_of_key.contains_key(key));
            if !is_seat {
                return true;
            }
            match kept.remove(&position) {
                Some(workspace) => {
                    entry["account_id"] = serde_json::Value::String(workspace);
                    true
                }
                None => false,
            }
        });
    }
}

/// When an exclusion entry stops applying, when it says.
fn exclusion_retry(entry: &serde_json::Value) -> Option<u64> {
    ["reset_at_ms", "retry_at_ms"]
        .iter()
        .find_map(|field| entry.get(*field).and_then(serde_json::Value::as_u64))
}

impl SeatAccounts {
    /// Point one raw Usage Limits row at routing's account key for it, by
    /// rewriting its `account`. Returns false for a row routing must not use:
    /// one naming a person its sign-in does not belong to, or one naming a
    /// split workspace without saying which seat it measured.
    ///
    /// Mapping a row that is already mapped leaves it unchanged, so each
    /// intake path can apply this without tracking whether another did.
    pub(crate) fn place_reading(&self, row: &mut serde_json::Value, now_ms: u64) -> bool {
        let text = |field: &str| row.get(field).and_then(serde_json::Value::as_str);
        let (account, credential, person) =
            (text("account"), text("credentialRef"), text("personId"));
        match self.reading_account(account, credential, person) {
            ReadingAccount::Keep => true,
            ReadingAccount::Rekey(key) => {
                row["account"] = serde_json::Value::String(key);
                true
            }
            ReadingAccount::Conflict => {
                let credential = credential.unwrap_or_default();
                if claim_no_seat_warning(&format!("person-conflict\u{0}{credential}"), now_ms) {
                    tracing::warn!(
                        credential_ref = credential,
                        "account quota: reading names a different person than its vault sign-in; reading not used"
                    );
                }
                false
            }
            ReadingAccount::NoSeat { workspace } => {
                if claim_no_seat_warning(&workspace, now_ms) {
                    tracing::warn!(
                        account = %workspace,
                        "account quota: reading names a workspace routing splits into seats, without a person or sign-in; reading not used"
                    );
                }
                false
            }
        }
    }
}

/// Claim the right to warn about a reading that names split `workspace` but no
/// seat in it: at most once per workspace per hour.
pub(crate) fn claim_no_seat_warning(workspace: &str, now_ms: u64) -> bool {
    static WARNED: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());
    let Ok(mut warned) = WARNED.lock() else {
        return false;
    };
    match warned.get(workspace) {
        Some(&at) if now_ms.saturating_sub(at) < NO_SEAT_WARNING_INTERVAL_MS => false,
        _ => {
            warned.insert(workspace.to_owned(), now_ms);
            true
        }
    }
}

#[cfg(test)]
#[path = "seat_accounts_tests.rs"]
mod tests;
