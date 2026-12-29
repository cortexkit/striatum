use super::admissions::{AdmissionState, RowKey, ShardedMap};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use striatum_store::{
    AccountAdmissionRow, AccountObservationRow, AdmissionRunEvidenceRows,
    BillingContinuationMarker, PreStartBillingRefusalRow, PrunedAdmission, PrunedContinuation,
};

mod observed;
use observed::Observed;

type Bucket<T> = Arc<BTreeMap<String, T>>;
type ById<T> = ShardedMap<RowKey, Bucket<T>>;
type MarkerKey = (String, String, String);
type PreStart = (Option<String>, Option<String>);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct MarkerCount {
    excludes: usize,
    blocks: usize,
    accounts: BTreeMap<String, usize>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct BillingMarkerEntry {
    admission: String,
    account: String,
    marker: BillingContinuationMarker,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct RunEvidence {
    // Keep individual answers, including holds and refusals. Two selections can
    // establish the same exclusion, but only one may have written the block.
    billing: ById<BillingMarkerEntry>,
    marker_runs: ShardedMap<MarkerKey, Arc<BTreeMap<String, MarkerCount>>>,
    observed: Observed,
}

/// Retained reports that cannot affect routing until an admission starts.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Dormant {
    observed: Observed,
    pre_start: ById<PreStart>,
    pre_start_ids: ShardedMap<String, RowKey>,
}

fn key(principal: &str, id: &str) -> RowKey {
    (principal.into(), id.into())
}

fn marker_key(principal: &str, admission: &str, credential: &str) -> MarkerKey {
    (principal.into(), admission.into(), credential.into())
}

fn insert<T: Clone>(index: &mut ById<T>, key: RowKey, id: String, entry: T) -> Option<T> {
    if let Some(rows) = index.get_mut(&key) {
        Arc::make_mut(rows).insert(id, entry)
    } else {
        index.insert(key, Arc::new(BTreeMap::from([(id, entry)])));
        None
    }
}

fn remove<T: Clone>(index: &mut ById<T>, key: &RowKey, id: &str) -> Option<T> {
    let rows = Arc::make_mut(index.get_mut(key)?);
    let removed = rows.remove(id);
    if rows.is_empty() {
        index.remove(key);
    }
    removed
}

impl RunEvidence {
    pub(super) fn from_rows(
        rows: AdmissionRunEvidenceRows,
        admissions: &AdmissionState,
    ) -> (Self, Dormant) {
        let mut evidence = Self::default();
        let mut dormant = Dormant::default();
        for row in rows.billing_continuations {
            evidence.record_billing(
                &row.principal,
                &row.run_id,
                &row.admission_id,
                &row.selection_id,
                &row.exhausted_account,
                &row.marker,
            );
        }
        for row in rows.trusted_signed_out {
            evidence
                .select_observed(&mut dormant, admissions, &row.principal, &row.run_id)
                .record_signed_out(
                    key(&row.principal, &row.run_id),
                    row.observation_id,
                    row.credential_id,
                );
        }
        for row in rows.billing_refusals {
            let closed = admissions
                .open_admission(&row.principal, &row.admission_id)
                .is_none();
            evidence
                .select_observed(&mut dormant, admissions, &row.principal, &row.run_id)
                .record_bound(
                    key(&row.principal, &row.admission_id),
                    row.run_id,
                    row.observation_id,
                    row.credential_id,
                    closed,
                );
        }
        for row in rows.run_only_billing_refusals {
            evidence
                .select_observed(&mut dormant, admissions, &row.principal, &row.run_id)
                .record_run_only(
                    key(&row.principal, &row.run_id),
                    row.observation_id,
                    row.credential_id,
                );
        }
        for row in rows.pre_start_billing_refusals {
            dormant.record_pre_start_refusal(row);
        }
        (evidence, dormant)
    }

    fn select_observed<'a>(
        &'a mut self,
        dormant: &'a mut Dormant,
        admissions: &AdmissionState,
        principal: &str,
        run: &str,
    ) -> &'a mut Observed {
        if admissions.run_has_started(principal, run) {
            &mut self.observed
        } else {
            &mut dormant.observed
        }
    }

    pub(super) fn record_bound_observation(
        &mut self,
        dormant: &mut Dormant,
        admissions: &AdmissionState,
        row: &AccountObservationRow,
        admission: &str,
        effects: &str,
        original: Option<&AccountAdmissionRow>,
    ) {
        let Ok(body) = serde_json::from_str::<Value>(&row.observation_json) else {
            return;
        };
        match row.kind.as_str() {
            "signed_out" => {
                let (Some(run), Some(credential)) = (
                    body["run_id"].as_str(),
                    body["exhausted"]["credential_id"].as_str(),
                ) else {
                    return;
                };
                // Only the router can write a sign-in fence effect; the runner's
                // observation body can name the same run without creating one.
                let trusted = serde_json::from_str::<Vec<Value>>(effects)
                    .is_ok_and(|effects| effects.iter().any(|e| e["effect"] == "signed_out_fence"));
                if trusted {
                    self.select_observed(dormant, admissions, &row.principal, run)
                        .record_signed_out(
                            key(&row.principal, run),
                            row.observation_id.clone(),
                            credential.into(),
                        );
                }
            }
            "credential_refused" if body["provider_code"] == "billing_exhausted" => {
                let (run, default_credential, closed) =
                    if let Some(open) = admissions.open_admission(&row.principal, admission) {
                        if matches!(open.row.state.as_str(), "reserved" | "expired") {
                            let run = &body["run_id"];
                            let credential = &body["credential_id"];
                            if (run.is_null() || run.is_string())
                                && (credential.is_null() || credential.is_string())
                            {
                                dormant.record_pre_start_refusal(PreStartBillingRefusalRow {
                                    observation_id: row.observation_id.clone(),
                                    principal: row.principal.clone(),
                                    admission_id: admission.into(),
                                    reported_run: run.as_str().map(str::to_owned),
                                    credential_id: credential.as_str().map(str::to_owned),
                                });
                            }
                            return;
                        }
                        (open.row.run_id.as_deref(), &*open.row.credential_id, false)
                    } else if let Some(original) = original.filter(|original| {
                        original.principal == row.principal
                            && original.admission_id == admission
                            && original.started_at.is_some()
                            && matches!(original.state.as_str(), "finished" | "released")
                    }) {
                        (
                            original.run_id.as_deref(),
                            original.credential_id.as_str(),
                            true,
                        )
                    } else {
                        return;
                    };
                let Some(run) = run else {
                    return;
                };
                if !body["run_id"].is_null() && body["run_id"].as_str() != Some(run) {
                    return;
                }
                let credential = match &body["credential_id"] {
                    Value::Null => default_credential,
                    Value::String(id) => id,
                    _ => return,
                };
                if closed
                    && !self.has_exclusion_only_marker(&row.principal, run, admission, credential)
                {
                    return;
                }
                if !self.billing_block_written(&row.principal, run, Some(admission), credential) {
                    self.select_observed(dormant, admissions, &row.principal, run)
                        .record_bound(
                            key(&row.principal, admission),
                            run.into(),
                            row.observation_id.clone(),
                            credential.into(),
                            closed,
                        );
                }
            }
            _ => (),
        }
    }

    pub(super) fn record_run_only_observation(
        &mut self,
        dormant: &mut Dormant,
        admissions: &AdmissionState,
        row: &AccountObservationRow,
    ) {
        if row.kind != "credential_refused" || row.bound || row.admission_id.is_some() {
            return;
        }
        let Ok(body) = serde_json::from_str::<Value>(&row.observation_json) else {
            return;
        };
        if body["provider_code"] != "billing_exhausted" || !body["admission_id"].is_null() {
            return;
        }
        let (Some(run), Some(credential)) =
            (body["run_id"].as_str(), body["credential_id"].as_str())
        else {
            return;
        };
        let principal = &row.principal;
        // The insertion flag proves the writer recognized this report against
        // a running admission. Keep it only while a continuation excludes its
        // key without having written a global block for that key.
        if !run.is_empty()
            && !credential.is_empty()
            && self.has_run_billing_marker(principal, run, credential)
            && !self.billing_block_written(principal, run, None, credential)
        {
            self.select_observed(dormant, admissions, principal, run)
                .record_run_only(
                    key(principal, run),
                    row.observation_id.clone(),
                    credential.into(),
                );
        }
    }

    pub(super) fn record_billing(
        &mut self,
        principal: &str,
        run: &str,
        admission: &str,
        selection: &str,
        account: &str,
        marker: &BillingContinuationMarker,
    ) {
        let previous = insert(
            &mut self.billing,
            key(principal, run),
            selection.into(),
            BillingMarkerEntry {
                admission: admission.into(),
                account: account.into(),
                marker: marker.clone(),
            },
        );
        if let Some(previous) = previous {
            self.remove_marker_run(principal, run, &previous);
        }
        let lookup_key = marker_key(principal, admission, &marker.credential_id);
        if !self.marker_runs.contains_key(&lookup_key) {
            self.marker_runs.insert(lookup_key.clone(), Arc::default());
        }
        let runs = Arc::make_mut(
            self.marker_runs
                .get_mut(&lookup_key)
                .expect("inserted above"),
        );
        let count = runs.entry(run.into()).or_default();
        *count.accounts.entry(account.into()).or_default() += 1;
        if marker.block_written {
            count.blocks += 1;
        } else {
            count.excludes += 1;
        }
        supersede(&mut self.observed, principal, run, admission, marker);
    }

    fn remove_marker_run(&mut self, principal: &str, run: &str, entry: &BillingMarkerEntry) {
        let lookup_key = marker_key(principal, &entry.admission, &entry.marker.credential_id);
        let runs = Arc::make_mut(
            self.marker_runs
                .get_mut(&lookup_key)
                .expect("indexed marker"),
        );
        let count = runs.get_mut(run).expect("indexed marker run");
        let account_count = count
            .accounts
            .get_mut(&entry.account)
            .expect("indexed account");
        *account_count -= 1;
        if *account_count == 0 {
            count.accounts.remove(&entry.account);
        }
        if entry.marker.block_written {
            count.blocks -= 1;
        } else {
            count.excludes -= 1;
        }
        if *count == MarkerCount::default() {
            runs.remove(run);
        }
        if runs.is_empty() {
            self.marker_runs.remove(&lookup_key);
        }
    }

    pub(super) fn start_admission(
        &mut self,
        dormant: &mut Dormant,
        principal: &str,
        admission: &str,
        run: Option<&str>,
        credential: &str,
    ) {
        if let Some(run) = run {
            dormant
                .observed
                .move_run(&mut self.observed, principal, run);
        }
        let source = key(principal, admission);
        let Some(reports) = dormant.take_pre_start(&source) else {
            return;
        };
        for (id, (reported_run, reported_credential)) in reports.iter() {
            if let Some(run) = run.filter(|run| reported_run.as_deref().is_none_or(|r| r == *run)) {
                let credential = reported_credential.as_deref().unwrap_or(credential);
                if !self.billing_block_written(principal, run, Some(admission), credential) {
                    self.observed.record_bound(
                        source.clone(),
                        run.into(),
                        id.clone(),
                        credential.into(),
                        false,
                    );
                }
            }
        }
    }

    #[cfg(test)]
    pub(super) fn prune_continuations(&mut self, rows: &[PrunedContinuation]) {
        self.prune_continuations_with_dormant(&mut Dormant::default(), rows);
    }

    pub(super) fn prune_continuations_with_dormant(
        &mut self,
        dormant: &mut Dormant,
        rows: &[PrunedContinuation],
    ) {
        for row in rows {
            if let Some(entry) = remove(
                &mut self.billing,
                &key(&row.principal, &row.run_id),
                &row.selection_id,
            ) {
                self.remove_marker_run(&row.principal, &row.run_id, &entry);
                let BillingMarkerEntry {
                    admission, marker, ..
                } = entry;
                let source = key(&row.principal, &admission);
                if !self.has_exclusion_only_marker(
                    &row.principal,
                    &row.run_id,
                    &admission,
                    &marker.credential_id,
                ) {
                    for observed in [&mut self.observed, &mut dormant.observed] {
                        if observed.source_is_closed(&source)
                            && observed.source_run(&source) == Some(row.run_id.as_str())
                        {
                            observed.remove_credential(&source, &marker.credential_id, true);
                        }
                    }
                }
                if !self.has_run_billing_marker(&row.principal, &row.run_id, &marker.credential_id)
                {
                    let run = key(&row.principal, &row.run_id);
                    for observed in [&mut self.observed, &mut dormant.observed] {
                        observed.remove_credential(&run, &marker.credential_id, false);
                    }
                }
            }
        }
    }

    pub(super) fn prune_admissions(&mut self, dormant: &mut Dormant, rows: &[PrunedAdmission]) {
        for row in rows {
            let admission = key(&row.principal, &row.admission_id);
            self.observed.remove_source(&admission);
            dormant.observed.remove_source(&admission);
            dormant.take_pre_start(&admission);
        }
    }

    pub(super) fn remove_observation(&mut self, id: &String) {
        self.observed.remove(id);
    }

    pub(super) fn close_admission(
        &mut self,
        dormant: &mut Dormant,
        principal: &str,
        admission: &str,
        run_id: Option<&str>,
    ) {
        let source = key(principal, admission);
        dormant.take_pre_start(&source);
        // A closed admission's report can still prevent a duplicate global
        // block if its continuation excluded the key without writing a block.
        let ids: Vec<_> = self
            .observed
            .bound(&source)
            .filter(|(_, credential)| {
                !run_id.is_some_and(|run| {
                    self.has_exclusion_only_marker(principal, run, admission, credential)
                })
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in ids {
            self.remove_observation(&id);
        }
        self.observed.close_source(&source);
    }

    pub(super) fn close_run(&mut self, dormant: &mut Dormant, principal: &str, run: &str) {
        self.observed
            .move_run(&mut dormant.observed, principal, run);
    }

    pub(crate) fn billing_exclusions(&self, principal: &str, run: &str) -> BTreeSet<String> {
        self.markers(principal, run)
            .map(|(_, marker)| marker.credential_id.clone())
            .collect()
    }

    pub(crate) fn trusted_signed_out_exclusions(
        &self,
        principal: &str,
        run: &str,
    ) -> BTreeSet<String> {
        self.observed
            .signed_out(&key(principal, run))
            .cloned()
            .collect()
    }

    pub(crate) fn has_billing_marker(
        &self,
        principal: &str,
        run: &str,
        admission: &str,
        credential: &str,
    ) -> bool {
        self.marker_count(principal, run, admission, credential)
            .is_some()
    }

    /// A committed billing question named a started account, not the account offered next.
    pub(crate) fn billing_marker_matches_account(
        &self,
        principal: &str,
        run: &str,
        admission: &str,
        credential: &str,
        account: &str,
    ) -> bool {
        self.marker_count(principal, run, admission, credential)
            .is_some_and(|count| count.accounts.contains_key(account))
    }

    /// Recover a run only if all markers for this exact admission and key agree.
    pub(crate) fn billing_marker_run(
        &self,
        principal: &str,
        admission: &str,
        credential: &str,
    ) -> Option<&str> {
        let runs = self
            .marker_runs
            .get(&marker_key(principal, admission, credential))?;
        match runs.first_key_value() {
            Some((run, _)) if runs.len() == 1 => Some(run),
            _ => None,
        }
    }

    fn marker_count(
        &self,
        principal: &str,
        run: &str,
        admission: &str,
        credential: &str,
    ) -> Option<&MarkerCount> {
        self.marker_runs
            .get(&marker_key(principal, admission, credential))?
            .get(run)
    }

    fn has_exclusion_only_marker(
        &self,
        principal: &str,
        run: &str,
        admission: &str,
        credential: &str,
    ) -> bool {
        self.marker_count(principal, run, admission, credential)
            .is_some_and(|count| count.excludes != 0 && count.blocks == 0)
    }

    /// Both block-writing markers and markers that only exclude a key from the run count.
    pub(crate) fn has_run_billing_marker(
        &self,
        principal: &str,
        run: &str,
        credential: &str,
    ) -> bool {
        self.markers(principal, run)
            .any(|(_, marker)| marker.credential_id == credential)
    }

    pub(crate) fn billing_block_written(
        &self,
        principal: &str,
        run: &str,
        admission: Option<&str>,
        credential: &str,
    ) -> bool {
        if let Some(admission) = admission {
            return self
                .marker_count(principal, run, admission, credential)
                .is_some_and(|count| count.blocks != 0);
        }
        self.markers(principal, run)
            .any(|(_, marker)| marker.credential_id == credential && marker.block_written)
    }

    pub(crate) fn has_billing_refusal(
        &self,
        principal: &str,
        run: &str,
        admission: &str,
        credential: &str,
    ) -> bool {
        let source = key(principal, admission);
        self.observed.source_run(&source) == Some(run)
            && self.observed.bound(&source).any(|(_, id)| id == credential)
    }

    /// Whether a report without an admission already established the refusal for the run and key.
    pub(crate) fn has_run_only_billing_refusal(
        &self,
        principal: &str,
        run: &str,
        credential: &str,
    ) -> bool {
        self.observed
            .run_only(&key(principal, run))
            .any(|(_, id)| id == credential)
    }

    fn markers(
        &self,
        principal: &str,
        run: &str,
    ) -> impl Iterator<Item = (&String, &BillingContinuationMarker)> {
        self.billing
            .get(&key(principal, run))
            .into_iter()
            .flat_map(|rows| rows.values())
            .map(|entry| (&entry.admission, &entry.marker))
    }
}

impl Dormant {
    fn record_pre_start_refusal(&mut self, row: PreStartBillingRefusalRow) {
        let source = key(&row.principal, &row.admission_id);
        self.pre_start_ids
            .insert(row.observation_id.clone(), source.clone());
        insert(
            &mut self.pre_start,
            source,
            row.observation_id,
            (row.reported_run, row.credential_id),
        );
    }

    fn take_pre_start(&mut self, source: &RowKey) -> Option<Bucket<PreStart>> {
        let reports = self.pre_start.remove(source)?;
        for id in reports.keys() {
            self.pre_start_ids.remove(id);
        }
        Some(reports)
    }

    pub(super) fn remove_observation(&mut self, id: &String) {
        if let Some(source) = self.pre_start_ids.remove(id) {
            remove(&mut self.pre_start, &source, id);
        }
        self.observed.remove(id);
    }

    pub(super) fn supersede(
        &mut self,
        principal: &str,
        run: &str,
        admission: &str,
        marker: &BillingContinuationMarker,
    ) {
        supersede(&mut self.observed, principal, run, admission, marker);
    }
}

fn supersede(
    observed: &mut Observed,
    principal: &str,
    run: &str,
    admission: &str,
    marker: &BillingContinuationMarker,
) {
    // Only a marker that wrote a global block can replace an independent refusal report.
    if marker.block_written {
        let source = key(principal, admission);
        if observed.source_run(&source) == Some(run) {
            observed.remove_credential(&source, &marker.credential_id, true);
        }
        observed.remove_credential(&key(principal, run), &marker.credential_id, false);
    }
}
