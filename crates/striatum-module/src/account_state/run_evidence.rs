use super::admissions::{AdmissionState, RowKey, ShardedMap};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use striatum_store::{
    AccountAdmissionRow, AccountObservationRow, AdmissionRunEvidenceRows,
    BillingContinuationMarker, BillingRefusalObservationRow, PrunedContinuation,
    RunOnlyBillingRefusalObservationRow, TrustedSignedOutObservationRow,
};

type ById<T> = ShardedMap<RowKey, Arc<BTreeMap<String, T>>>;
type MarkerKey = (String, String, String);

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
    signed_out: ById<String>,
    refusals: ById<(String, String)>,
    refusals_by_run: ById<()>,
    run_only_refusals: ById<String>,
    observations: ShardedMap<String, ObservationKey>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ObservationKey {
    SignedOut(RowKey),
    Refusal { admission: RowKey, run: RowKey },
    RunOnlyRefusal(RowKey),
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
    pub(super) fn from_rows(rows: AdmissionRunEvidenceRows) -> Self {
        let mut evidence = Self::default();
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
            evidence.record_signed_out(row);
        }
        for row in rows.billing_refusals {
            evidence.record_refusal(row);
        }
        for row in rows.run_only_billing_refusals {
            evidence.record_run_only_refusal(row);
        }
        evidence
    }

    pub(super) fn record_bound_observation(
        &mut self,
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
                if trusted && admissions.run_has_started(&row.principal, run) {
                    self.record_signed_out(TrustedSignedOutObservationRow {
                        observation_id: row.observation_id.clone(),
                        principal: row.principal.clone(),
                        admission_id: admission.into(),
                        run_id: run.into(),
                        credential_id: credential.into(),
                    });
                }
            }
            "credential_refused" if body["provider_code"] == "billing_exhausted" => {
                let (run, default_credential, closed) = if let Some(open) = admissions
                    .open_admission(&row.principal, admission)
                    .filter(|open| open.row.state == "started")
                {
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
                    && !(admissions.run_has_started(&row.principal, run)
                        && self.has_exclusion_only_marker(
                            &row.principal,
                            run,
                            admission,
                            credential,
                        ))
                {
                    return;
                }
                self.record_refusal(BillingRefusalObservationRow {
                    observation_id: row.observation_id.clone(),
                    principal: row.principal.clone(),
                    admission_id: admission.into(),
                    run_id: run.into(),
                    credential_id: credential.into(),
                });
            }
            _ => (),
        }
    }

    pub(super) fn record_run_only_observation(
        &mut self,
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
        // The report counts only while a matching admission is started
        // and a marker excluded the key for the run without writing a global block.
        if !run.is_empty()
            && !credential.is_empty()
            && admissions.run_has_started(principal, run)
            && self.has_run_billing_marker(principal, run, credential)
            && !self.billing_block_written(principal, run, None, credential)
        {
            self.record_run_only_refusal(RunOnlyBillingRefusalObservationRow {
                observation_id: row.observation_id.clone(),
                principal: principal.clone(),
                run_id: run.into(),
                credential_id: credential.into(),
            });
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
        // A marker that did not write the block must not hide an independent
        // report. Only a block-writing marker replaces it as evidence.
        if marker.block_written {
            let ids: Vec<_> = self
                .refusals
                .get(&key(principal, admission))
                .into_iter()
                .flat_map(|rows| rows.iter())
                .filter(|(_, (observed_run, credential))| {
                    observed_run == run && credential == &marker.credential_id
                })
                .map(|(id, _)| id.clone())
                .collect();
            for id in ids {
                self.remove_observation(&id);
            }
            // An admission-less report is superseded by a block on any step of the run.
            let ids: Vec<_> = self
                .run_only_refusals
                .get(&key(principal, run))
                .into_iter()
                .flat_map(|rows| rows.iter())
                .filter(|(_, credential)| *credential == &marker.credential_id)
                .map(|(id, _)| id.clone())
                .collect();
            for id in ids {
                self.remove_observation(&id);
            }
        }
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

    pub(super) fn record_signed_out(&mut self, row: TrustedSignedOutObservationRow) {
        let key = key(&row.principal, &row.run_id);
        self.observations.insert(
            row.observation_id.clone(),
            ObservationKey::SignedOut(key.clone()),
        );
        insert(
            &mut self.signed_out,
            key,
            row.observation_id,
            row.credential_id,
        );
    }

    pub(super) fn record_refusal(&mut self, row: BillingRefusalObservationRow) {
        if self.billing_block_written(
            &row.principal,
            &row.run_id,
            Some(&row.admission_id),
            &row.credential_id,
        ) {
            return;
        }
        let admission = key(&row.principal, &row.admission_id);
        let run = key(&row.principal, &row.run_id);
        self.observations.insert(
            row.observation_id.clone(),
            ObservationKey::Refusal {
                admission: admission.clone(),
                run: run.clone(),
            },
        );
        insert(
            &mut self.refusals_by_run,
            run,
            row.observation_id.clone(),
            (),
        );
        insert(
            &mut self.refusals,
            admission,
            row.observation_id,
            (row.run_id, row.credential_id),
        );
    }

    fn record_run_only_refusal(&mut self, row: RunOnlyBillingRefusalObservationRow) {
        let key = key(&row.principal, &row.run_id);
        self.observations.insert(
            row.observation_id.clone(),
            ObservationKey::RunOnlyRefusal(key.clone()),
        );
        insert(
            &mut self.run_only_refusals,
            key,
            row.observation_id,
            row.credential_id,
        );
    }

    pub(super) fn prune_continuations(&mut self, rows: &[PrunedContinuation]) {
        for row in rows {
            if let Some(entry) = remove(
                &mut self.billing,
                &key(&row.principal, &row.run_id),
                &row.selection_id,
            ) {
                self.remove_marker_run(&row.principal, &row.run_id, &entry);
            }
        }
    }

    pub(super) fn remove_observation(&mut self, id: &String) {
        match self.observations.remove(id) {
            Some(ObservationKey::SignedOut(key)) => {
                remove(&mut self.signed_out, &key, id);
            }
            Some(ObservationKey::Refusal { admission, run }) => {
                remove(&mut self.refusals, &admission, id);
                remove(&mut self.refusals_by_run, &run, id);
            }
            Some(ObservationKey::RunOnlyRefusal(key)) => {
                remove(&mut self.run_only_refusals, &key, id);
            }
            None => (),
        }
    }

    pub(super) fn close_admission(
        &mut self,
        principal: &str,
        admission: &str,
        live_run: Option<&str>,
    ) {
        // Keep a closed admission's report only if its run is still open and
        // the admission has an exclusion-only marker for the reported credential.
        let ids: Vec<_> = self
            .refusals
            .get(&key(principal, admission))
            .into_iter()
            .flat_map(|rows| rows.iter())
            .filter(|(_, (run, credential))| {
                live_run != Some(run.as_str())
                    || !self.has_exclusion_only_marker(principal, run, admission, credential)
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in ids {
            self.remove_observation(&id);
        }
    }

    pub(super) fn close_run(&mut self, principal: &str, run: &str) {
        let run = key(principal, run);
        for rows in [
            self.signed_out.remove(&run),
            self.run_only_refusals.remove(&run),
        ]
        .into_iter()
        .flatten()
        {
            for id in rows.keys() {
                self.observations.remove(id);
            }
        }
        if let Some(rows) = self.refusals_by_run.remove(&run) {
            for id in rows.keys() {
                self.remove_observation(id);
            }
        }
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
        self.signed_out
            .get(&key(principal, run))
            .into_iter()
            .flat_map(|rows| rows.values().cloned())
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
        self.refusals
            .get(&key(principal, admission))
            .is_some_and(|rows| rows.values().any(|(r, c)| r == run && c == credential))
    }

    /// Whether a report without an admission already established the refusal for the run and key.
    pub(crate) fn has_run_only_billing_refusal(
        &self,
        principal: &str,
        run: &str,
        credential: &str,
    ) -> bool {
        self.run_only_refusals
            .get(&key(principal, run))
            .is_some_and(|rows| rows.values().any(|c| c == credential))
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
