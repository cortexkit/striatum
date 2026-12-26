use std::collections::{BTreeMap, HashMap};

use super::{Estimate, Key, MAX_REFUSED};

/// A remembered placement's estimate, never its verdict. An unpriced first
/// question still fixes the scope to a step, but has no amount to remember.
#[derive(Clone, Copy, Debug)]
pub(super) struct Reserve {
    pub(super) priced: Option<Estimate>,
    pub(super) whole_run: bool,
}

/// A reply can be lost even when the owner has read the question. Keep enough
/// to repeat its estimate, without keeping an unbounded history of run ids.
#[derive(Debug, Default)]
pub(super) struct Placements {
    by_id: HashMap<Key, (Reserve, u64)>,
    oldest_first: BTreeMap<u64, Key>,
    sequence: u64,
}

impl Placements {
    pub(super) fn get(&self, id: &Key) -> Option<Reserve> {
        self.by_id.get(id).map(|(reserve, _)| *reserve)
    }

    pub(super) fn remember(&mut self, id: Key, reserve: Reserve) {
        if self.by_id.contains_key(&id) {
            return;
        }
        self.sequence += 1;
        self.oldest_first.insert(self.sequence, id.clone());
        self.by_id.insert(id, (reserve, self.sequence));
        if self.by_id.len() > MAX_REFUSED {
            if let Some((_, id)) = self.oldest_first.pop_first() {
                self.by_id.remove(&id);
            }
        }
    }

    pub(super) fn forget(&mut self, id: &Key) {
        if let Some((_, sequence)) = self.by_id.remove(id) {
            self.oldest_first.remove(&sequence);
        }
    }
}
