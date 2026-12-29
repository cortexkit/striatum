use super::{insert, key, remove, ById, RowKey, ShardedMap};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Observed {
    signed_out: ById<String>,
    run_only: ById<String>,
    bound: ById<String>,
    bound_sources: ShardedMap<RowKey, Arc<BTreeSet<String>>>,
    source: ShardedMap<RowKey, (String, bool)>,
    ids: ShardedMap<String, ObservationKey>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ObservationKey {
    SignedOut(RowKey),
    RunOnly(RowKey),
    Bound(RowKey),
}

impl Observed {
    pub(super) fn signed_out(&self, run: &RowKey) -> impl Iterator<Item = &String> {
        self.signed_out
            .get(run)
            .into_iter()
            .flat_map(|rows| rows.values())
    }

    pub(super) fn run_only(&self, run: &RowKey) -> impl Iterator<Item = (&String, &String)> {
        self.run_only
            .get(run)
            .into_iter()
            .flat_map(|rows| rows.iter())
    }

    pub(super) fn bound(&self, source: &RowKey) -> impl Iterator<Item = (&String, &String)> {
        self.bound
            .get(source)
            .into_iter()
            .flat_map(|rows| rows.iter())
    }

    pub(super) fn source_is_closed(&self, source: &RowKey) -> bool {
        self.source.get(source).is_some_and(|(_, closed)| *closed)
    }

    pub(super) fn source_run(&self, source: &RowKey) -> Option<&str> {
        self.source.get(source).map(|(run, _)| run.as_str())
    }

    pub(super) fn close_source(&mut self, source: &RowKey) {
        if let Some((_, closed)) = self.source.get_mut(source) {
            *closed = true;
        }
    }

    pub(super) fn record_signed_out(&mut self, run: RowKey, id: String, credential: String) {
        self.ids
            .insert(id.clone(), ObservationKey::SignedOut(run.clone()));
        insert(&mut self.signed_out, run, id, credential);
    }

    pub(super) fn record_run_only(&mut self, run: RowKey, id: String, credential: String) {
        self.ids
            .insert(id.clone(), ObservationKey::RunOnly(run.clone()));
        insert(&mut self.run_only, run, id, credential);
    }

    pub(super) fn record_bound(
        &mut self,
        source: RowKey,
        run: String,
        id: String,
        credential: String,
        closed: bool,
    ) {
        self.ids
            .insert(id.clone(), ObservationKey::Bound(source.clone()));
        if !self.source.contains_key(&source) {
            self.source.insert(source.clone(), (run.clone(), closed));
            let run = (source.0.clone(), run);
            if let Some(sources) = self.bound_sources.get_mut(&run) {
                Arc::make_mut(sources).insert(source.1.clone());
            } else {
                self.bound_sources
                    .insert(run, Arc::new([source.1.clone()].into()));
            }
        }
        insert(&mut self.bound, source, id, credential);
    }

    pub(super) fn remove(&mut self, id: &String) {
        match self.ids.remove(id) {
            Some(ObservationKey::SignedOut(run)) => {
                remove(&mut self.signed_out, &run, id);
            }
            Some(ObservationKey::RunOnly(run)) => {
                remove(&mut self.run_only, &run, id);
            }
            Some(ObservationKey::Bound(source)) => {
                remove(&mut self.bound, &source, id);
                if !self.bound.contains_key(&source) {
                    self.remove_source(&source);
                }
            }
            None => (),
        }
    }

    pub(super) fn remove_credential(&mut self, scope: &RowKey, credential: &str, bound: bool) {
        let index = if bound { &self.bound } else { &self.run_only };
        let ids: Vec<_> = index
            .get(scope)
            .into_iter()
            .flat_map(|rows| rows.iter())
            .filter(|(_, key)| key.as_str() == credential)
            .map(|(id, _)| id.clone())
            .collect();
        for id in ids {
            self.remove(&id);
        }
    }

    pub(super) fn remove_source(&mut self, source: &RowKey) {
        if let Some((run, _)) = self.source.remove(source) {
            let run = (source.0.clone(), run);
            if let Some(sources) = self.bound_sources.get_mut(&run) {
                let sources = Arc::make_mut(sources);
                sources.remove(&source.1);
                if sources.is_empty() {
                    self.bound_sources.remove(&run);
                }
            }
        }
        if let Some(rows) = self.bound.remove(source) {
            for id in rows.keys() {
                self.ids.remove(id);
            }
        }
    }

    /// Move only the affected run's buckets, sharing their immutable report
    /// rows with any existing snapshot until its readers let go.
    pub(super) fn move_run(&mut self, target: &mut Self, principal: &str, run: &str) {
        let run = key(principal, run);
        for (source, destination) in [
            (&mut self.signed_out, &mut target.signed_out),
            (&mut self.run_only, &mut target.run_only),
        ] {
            if let Some(rows) = source.remove(&run) {
                Self::move_ids(&mut self.ids, &mut target.ids, &rows);
                destination.insert(run.clone(), rows);
            }
        }
        if let Some(sources) = self.bound_sources.remove(&run) {
            for id in sources.iter() {
                let source = (run.0.clone(), id.clone());
                if let Some(meta) = self.source.remove(&source) {
                    target.source.insert(source.clone(), meta);
                }
                if let Some(rows) = self.bound.remove(&source) {
                    Self::move_ids(&mut self.ids, &mut target.ids, &rows);
                    target.bound.insert(source, rows);
                }
            }
            target.bound_sources.insert(run, sources);
        }
    }

    fn move_ids(
        source: &mut ShardedMap<String, ObservationKey>,
        target: &mut ShardedMap<String, ObservationKey>,
        rows: &BTreeMap<String, String>,
    ) {
        for id in rows.keys() {
            if let Some(kind) = source.remove(id) {
                target.insert(id.clone(), kind);
            }
        }
    }
}
