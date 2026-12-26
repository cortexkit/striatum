//! Last good, complete lists are retained independently for each harness.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use cortexkit_role_llm_runner::serves::{
    decode_serves, ServesEntry, ServesError, ServesLogin, ServesModels,
};
use serde_json::Value;

use super::describe_cache::LAST_GOOD_MS;

const PENDING_MS: i64 = 3 * 60_000;

/// A list's first missing instant, or its expiry if it is still current.
/// Repeated polls must not make a missing harness look like it is still starting.
#[derive(Clone, Debug, Default)]
pub(crate) struct ListAbsences(BTreeMap<Option<String>, i64>);

impl ListAbsences {
    pub(super) fn observe(
        &mut self,
        declared: Option<&[String]>,
        serves: Option<&RunnerServes>,
        now: i64,
    ) {
        let absent_since = |harness: Option<String>| {
            let since = serves
                .and_then(|serves| serves.lists.get(&harness))
                .map(|list| list.at_ms.saturating_add(LAST_GOOD_MS))
                .unwrap_or_else(|| self.0.get(&harness).copied().unwrap_or(now).min(now));
            (harness, since)
        };
        self.0 = match declared {
            Some(names) => names.iter().cloned().map(Some).map(absent_since).collect(),
            None => BTreeMap::from([absent_since(None)]),
        };
    }

    pub(super) fn pending(&self, harness: &Option<String>, now: i64) -> bool {
        self.0
            .get(harness)
            .is_some_and(|since| now.saturating_sub(*since) < PENDING_MS)
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct RunnerServes {
    last_answer: Option<Arc<Value>>,
    lists: BTreeMap<Option<String>, List>,
    /// Whether the last question to the runner brought no usable lists.
    read_failed: bool,
}

#[derive(Clone, Debug)]
struct List {
    at_ms: i64,
    entries: Arc<[IndexedEntry]>,
    absent_reason: Option<String>,
    in_last_answer: bool,
}

#[derive(Clone, Debug)]
pub(super) struct IndexedEntry {
    pub(super) provider: String,
    pub(super) keyless: bool,
    all: bool,
    ids: HashSet<String>,
}

impl From<ServesEntry> for IndexedEntry {
    fn from(entry: ServesEntry) -> Self {
        let (all, ids) = match entry.models {
            ServesModels::All => (true, entry.except.unwrap_or_default()),
            ServesModels::List(ids) => (false, ids),
        };
        Self {
            provider: entry.provider,
            keyless: entry.login == Some(ServesLogin::None),
            all,
            ids: ids.into_iter().collect(),
        }
    }
}

impl IndexedEntry {
    /// The caller has already resolved this model against the catalog. For an
    /// all-models entry the indexed IDs are exclusions, not inclusions.
    pub(super) fn placement(&self, catalog_model: &str) -> Option<bool> {
        (self.all != self.ids.contains(catalog_model)).then_some(self.keyless)
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) enum ListStatus {
    Missing,
    Expired,
    Ready,
}

impl RunnerServes {
    pub(crate) fn has_fresh_list(&self, now: i64) -> bool {
        self.lists(now).next().is_some()
    }

    /// Whether lists of the last answer ran out although asking the runner didn't
    /// fail since. A list that the last answer left out isn't meant: the runner
    /// was asked for it and hasn't read it yet.
    pub(crate) fn lapsed(&self, now: i64) -> bool {
        !self.read_failed
            && self
                .lists
                .values()
                .any(|list| list.in_last_answer && !fresh(list, now))
    }

    pub(super) fn note_failed_read(&mut self) {
        self.read_failed = true;
    }

    pub(crate) fn adds_supply(&self, previous: Option<&Self>, now: i64) -> bool {
        self.lists.iter().any(|(harness, list)| {
            let old = previous
                .and_then(|previous| previous.lists.get(harness))
                .filter(|old| fresh(old, now));
            fresh(list, now)
                && !old.is_some_and(|old| Arc::ptr_eq(&old.entries, &list.entries))
                && list.entries.iter().any(|entry| {
                    let same_kind = |old: &&IndexedEntry| {
                        old.provider == entry.provider && old.keyless == entry.keyless
                    };
                    let old_entries = old.into_iter().flat_map(|old| old.entries.iter());
                    let was_served = |model: &str| {
                        old_entries
                            .clone()
                            .filter(same_kind)
                            .any(|old| old.placement(model).is_some())
                    };
                    if entry.all {
                        // Only an earlier wildcard can cover a new wildcard.
                        // Then only its exclusions could have become available.
                        old_entries
                            .clone()
                            .filter(same_kind)
                            .find(|old| old.all)
                            .is_none_or(|old| {
                                old.ids
                                    .iter()
                                    .any(|id| !entry.ids.contains(id) && !was_served(id))
                            })
                    } else {
                        entry.ids.iter().any(|id| !was_served(id))
                    }
                })
        })
    }

    /// Report whether publishing or renewing the lists may add a keyless provider.
    pub(super) fn apply(
        &mut self,
        raw: &Value,
        declared: Option<&[String]>,
        now: i64,
    ) -> Result<bool, ServesError> {
        if self.last_answer.as_deref() == Some(raw) {
            // The same answer renews only the lists it actually carried.
            let mut revived_keyless = false;
            for list in self.lists.values_mut().filter(|list| list.in_last_answer) {
                revived_keyless |=
                    !fresh(list, now) && list.entries.iter().any(|entry| entry.keyless);
                list.at_ms = now;
            }
            self.read_failed = false;
            Ok(revived_keyless)
        } else {
            // Validate the entire answer before publishing any part of it.
            let serves = decode_serves(raw, declared)?;
            let previous: HashSet<_> = self.keyless_providers(now).collect();
            let grew = serves
                .harnesses
                .iter()
                .flat_map(|lists| lists.values())
                .chain(serves.entries.iter())
                .flatten()
                .any(|entry| {
                    entry.login == Some(ServesLogin::None)
                        && !previous.contains(entry.provider.as_str())
                });
            for list in self.lists.values_mut() {
                list.in_last_answer = false;
            }
            let mut absent = serves.absent.unwrap_or_default();
            let lists = serves
                .harnesses
                .into_iter()
                .flatten()
                .map(|(name, entries)| (Some(name), entries))
                .chain(serves.entries.map(|entries| (None, entries)));
            for (harness, entries) in lists {
                // Absence shares the list's deadline. A new complete list
                // replaces the reason; an omitted list renews neither.
                let absent_reason = harness.as_deref().and_then(|name| absent.remove(name));
                self.lists.insert(
                    harness,
                    List {
                        at_ms: now,
                        entries: entries.into_iter().map(IndexedEntry::from).collect(),
                        absent_reason,
                        in_last_answer: true,
                    },
                );
            }
            self.last_answer = Some(Arc::new(raw.clone()));
            self.read_failed = false;
            Ok(grew)
        }
    }

    pub(crate) fn keyless_providers(&self, now: i64) -> impl Iterator<Item = &str> {
        self.lists(now)
            .flat_map(|(_, entries)| entries)
            .filter(|entry| entry.keyless)
            .map(|entry| entry.provider.as_str())
    }

    pub(super) fn lists(&self, now: i64) -> impl Iterator<Item = (Option<&str>, &[IndexedEntry])> {
        self.lists.iter().filter_map(move |(harness, list)| {
            fresh(list, now).then_some((harness.as_deref(), list.entries.as_ref()))
        })
    }

    /// Whether the last answer left out a list, because the runner hasn't read
    /// it yet: that of a declared harness, or its only one if it declares none.
    pub(super) fn awaits_list(&self, declared: Option<&[String]>) -> bool {
        let answered = |harness: Option<&str>| {
            self.lists
                .iter()
                .any(|(name, list)| list.in_last_answer && name.as_deref() == harness)
        };
        match declared {
            Some(harnesses) => harnesses.iter().any(|name| !answered(Some(name))),
            None => !answered(None),
        }
    }

    /// Whether the harness's last list names a provider.
    pub(super) fn lists_any(&self, harness: Option<&str>) -> bool {
        self.lists
            .iter()
            .any(|(name, list)| name.as_deref() == harness && !list.entries.is_empty())
    }

    pub(super) fn status(&self, harness: Option<&str>, now: i64) -> ListStatus {
        match self
            .lists
            .iter()
            .find(|(name, _)| name.as_deref() == harness)
        {
            Some((_, list)) if fresh(list, now) => ListStatus::Ready,
            Some(_) => ListStatus::Expired,
            None => ListStatus::Missing,
        }
    }

    pub(super) fn absent_reason(&self, harness: &str, now: i64) -> Option<&str> {
        self.lists
            .iter()
            .find(|(name, list)| name.as_deref() == Some(harness) && fresh(list, now))
            .and_then(|(_, list)| list.absent_reason.as_deref())
    }

    pub(super) fn includes(
        &self,
        harness: Option<&str>,
        provider: &str,
        model: &str,
        now: i64,
    ) -> bool {
        self.lists(now)
            .find(|(name, _)| *name == harness)
            .is_some_and(|(_, entries)| {
                entries
                    .iter()
                    .any(|entry| entry.provider == provider && entry.placement(model).is_some())
            })
    }
}

fn fresh(list: &List, now: i64) -> bool {
    now.saturating_sub(list.at_ms) < LAST_GOOD_MS
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod thalamus_antigravity_tests;
#[cfg(test)]
mod thalamus_antigravity_v2_tests;
#[cfg(test)]
mod thalamus_claustrum_auth_tests;
#[cfg(test)]
mod thalamus_equal_harnesses_tests;
#[cfg(test)]
mod thalamus_exact_serves_tests;
#[cfg(test)]
mod thalamus_google_platform_tests;
#[cfg(test)]
mod thalamus_platform_providers_tests;
