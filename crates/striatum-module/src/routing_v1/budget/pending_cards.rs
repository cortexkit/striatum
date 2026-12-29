use std::collections::{BTreeSet, HashMap, HashSet};

use super::Key;

#[derive(Debug)]
pub(super) struct PendingCard {
    pub(super) card_id: String,
    pub(super) owner: String,
    pub(super) hold_id: Option<String>,
    /// The run that a renewal or reassignment asked for. The card has no use
    /// once that run ends, even if its own admission is never released.
    pub(super) run: Option<Key>,
    pub(super) expires_at_ms: Option<u64>,
}

#[derive(Debug, Default)]
pub(super) struct PendingCards {
    by_admission: HashMap<Key, HashMap<String, PendingCard>>,
    by_deadline: BTreeSet<(u64, Key, String)>,
    by_run: HashMap<Key, HashSet<(Key, String)>>,
}

impl PendingCards {
    pub(super) fn remove_resolved(&mut self, resolved: &super::CardIdentity) {
        let matches = self
            .by_admission
            .iter()
            .filter(|(admission, _)| admission.0 == resolved.principal)
            .flat_map(|(admission, cards)| {
                cards.iter().filter_map(|(request, card)| {
                    (card.owner == resolved.issuer && card.card_id == resolved.card)
                        .then(|| (admission.clone(), request.clone()))
                })
            })
            .collect::<Vec<_>>();
        for (admission, request) in matches {
            self.remove(&admission, &request);
        }
    }

    pub(super) fn deadline(
        &self,
        admission: &Key,
        request: &str,
        owner: &str,
        card_id: &str,
    ) -> Option<u64> {
        let prior = self.by_admission.get(admission)?.get(request)?;
        (prior.owner == owner && prior.card_id == card_id)
            .then_some(prior.expires_at_ms)
            .flatten()
    }

    pub(super) fn insert(&mut self, admission: Key, request: String, card: PendingCard) {
        self.remove(&admission, &request);
        if let Some(deadline) = card.expires_at_ms {
            self.by_deadline
                .insert((deadline, admission.clone(), request.clone()));
        }
        if let Some(run) = &card.run {
            self.by_run
                .entry(run.clone())
                .or_default()
                .insert((admission.clone(), request.clone()));
        }
        self.by_admission
            .entry(admission)
            .or_default()
            .insert(request, card);
    }

    pub(super) fn remove(&mut self, admission: &Key, request: &str) {
        let Some(cards) = self.by_admission.get_mut(admission) else {
            return;
        };
        let removed = cards.remove_entry(request);
        if cards.is_empty() {
            self.by_admission.remove(admission);
        }
        if let Some((request, card)) = removed {
            self.unindex(admission, &request, &card);
        }
    }

    pub(super) fn take(&mut self, admission: &Key) -> HashMap<String, PendingCard> {
        let cards = self.by_admission.remove(admission).unwrap_or_default();
        for (request, card) in &cards {
            self.unindex(admission, request, card);
        }
        cards
    }

    fn unindex(&mut self, admission: &Key, request: &str, card: &PendingCard) {
        if let Some(deadline) = card.expires_at_ms {
            self.by_deadline
                .remove(&(deadline, admission.clone(), request.to_owned()));
        }
        if let Some(run) = &card.run {
            if let Some(cards) = self.by_run.get_mut(run) {
                cards.remove(&(admission.clone(), request.to_owned()));
                if cards.is_empty() {
                    self.by_run.remove(run);
                }
            }
        }
    }

    pub(super) fn admissions_asking_for(&self, run: &Key) -> HashSet<Key> {
        self.by_run
            .get(run)
            .into_iter()
            .flatten()
            .map(|(admission, _)| admission.clone())
            .collect()
    }

    pub(super) fn has_other_owner(
        &self,
        admission: &Key,
        mut differs: impl FnMut(&str) -> bool,
    ) -> bool {
        let own = self
            .by_admission
            .get(admission)
            .into_iter()
            .flat_map(|cards| cards.values());
        let shared = self
            .by_run
            .get(admission)
            .into_iter()
            .flatten()
            .filter_map(|(admission, request)| self.by_admission.get(admission)?.get(request));
        own.chain(shared).any(|card| differs(&card.owner))
    }

    /// The principal, spending request id and issuer of every card.
    pub(super) fn placements(&self) -> impl Iterator<Item = (Key, String)> + '_ {
        self.by_admission.iter().flat_map(|(admission, cards)| {
            cards
                .iter()
                .map(|(request, card)| ((admission.0.clone(), request.clone()), card.owner.clone()))
        })
    }

    /// Expiry ends the usefulness of a withdrawal, not the owner's authority
    /// to answer a repeat. The original question and last limit live separately.
    pub(super) fn forget_expired(&mut self, now: u64) {
        while let Some((_, admission, request)) = self
            .by_deadline
            .first()
            .filter(|(at, ..)| *at <= now)
            .cloned()
        {
            self.remove(&admission, &request);
        }
    }
}
