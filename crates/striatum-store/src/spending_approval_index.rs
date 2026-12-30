use std::collections::{BTreeMap, BTreeSet};

use super::{ApprovalIssuer, ApprovalIssuerKey, SpendingRunKey};

type IssuerIdentity = (String, String, String);
type IssuerKeys = BTreeSet<ApprovalIssuerKey>;
static EMPTY: IssuerKeys = BTreeSet::new();

/// A card can bind both the admission that requested approval and the run it
/// moved. Its issuer can also return the same card for several admissions.
#[derive(Debug, Default, PartialEq, Eq, Clone)]
pub struct ApprovalIndex {
    by_work: BTreeMap<SpendingRunKey, IssuerKeys>,
    by_card: BTreeMap<IssuerIdentity, IssuerKeys>,
    by_request: BTreeMap<IssuerIdentity, IssuerKeys>,
}

impl ApprovalIndex {
    pub fn insert(&mut self, row: &ApprovalIssuer) {
        for work in work_keys(row) {
            self.by_work
                .entry(work)
                .or_default()
                .insert(row.key.clone());
        }
        self.by_card
            .entry(identity(&row.key, &row.key.card_id))
            .or_default()
            .insert(row.key.clone());
        if let Some(request) = &row.spending_request_id {
            self.attach_request(&row.key, request);
        }
    }

    pub fn attach_request(&mut self, key: &ApprovalIssuerKey, request: &str) {
        self.by_request
            .entry(identity(key, request))
            .or_default()
            .insert(key.clone());
    }

    pub fn remove(&mut self, row: &ApprovalIssuer) {
        for work in work_keys(row) {
            remove(&mut self.by_work, &work, &row.key);
        }
        remove(
            &mut self.by_card,
            &identity(&row.key, &row.key.card_id),
            &row.key,
        );
        if let Some(request) = &row.spending_request_id {
            remove(&mut self.by_request, &identity(&row.key, request), &row.key);
        }
    }

    pub fn work<'a>(
        &'a self,
        work: &SpendingRunKey,
        run: Option<&SpendingRunKey>,
    ) -> impl Iterator<Item = &'a ApprovalIssuerKey> + use<'a> {
        let asking = self.by_work.get(work).unwrap_or(&EMPTY);
        let moving = run
            .filter(|run| run.0 == work.0)
            .and_then(|run| self.by_work.get(run))
            .unwrap_or(&EMPTY);
        asking.union(moving)
    }

    pub fn card<'a>(
        &'a self,
        issuer: &str,
        principal: &str,
        card: &str,
    ) -> impl Iterator<Item = &'a ApprovalIssuerKey> + use<'a> {
        self.by_card
            .get(&(issuer.into(), principal.into(), card.into()))
            .into_iter()
            .flatten()
    }

    pub fn request<'a>(
        &'a self,
        issuer: &str,
        principal: &str,
        request: &str,
    ) -> impl Iterator<Item = &'a ApprovalIssuerKey> + use<'a> {
        self.by_request
            .get(&(issuer.into(), principal.into(), request.into()))
            .into_iter()
            .flatten()
    }
}

fn work_keys(row: &ApprovalIssuer) -> impl Iterator<Item = SpendingRunKey> + '_ {
    std::iter::once(&row.key.admission_id)
        .chain(
            row.run_admission_id
                .as_ref()
                .filter(|run| *run != &row.key.admission_id),
        )
        .map(|id| (row.key.principal.clone(), id.clone()))
}

fn identity(key: &ApprovalIssuerKey, value: &str) -> IssuerIdentity {
    (key.issuer.clone(), key.principal.clone(), value.into())
}

fn remove<K: Ord>(map: &mut BTreeMap<K, IssuerKeys>, key: &K, approval: &ApprovalIssuerKey) {
    if let Some(keys) = map.get_mut(key) {
        keys.remove(approval);
        if keys.is_empty() {
            map.remove(key);
        }
    }
}
