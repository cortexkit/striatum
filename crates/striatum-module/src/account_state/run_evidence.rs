use super::admissions::{AdmissionState, RowKey, ShardedMap};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use striatum_store::{
    AccountObservationRow, AdmissionRunEvidenceRows, BillingContinuationMarker,
    BillingRefusalObservationRow, PrunedContinuation, RunOnlyBillingRefusalObservationRow,
    TrustedSignedOutObservationRow,
};

type ById<T> = ShardedMap<RowKey, Arc<BTreeMap<String, T>>>;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct RunEvidence {
    // Keep individual answers, including holds and refusals. Two selections can
    // establish the same exclusion, but only one may have written the block.
    billing: ById<(String, BillingContinuationMarker)>,
    signed_out: ById<String>,
    refusals: ById<(String, String)>,
    run_only_refusals: ById<String>,
    observations: ShardedMap<String, ObservationKey>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ObservationKey {
    SignedOut(RowKey),
    Refusal(RowKey),
    RunOnlyRefusal(RowKey),
}

fn key(principal: &str, id: &str) -> RowKey {
    (principal.into(), id.into())
}

fn insert<T: Clone>(index: &mut ById<T>, key: RowKey, id: String, entry: T) {
    if let Some(rows) = index.get_mut(&key) {
        Arc::make_mut(rows).insert(id, entry);
    } else {
        index.insert(key, Arc::new(BTreeMap::from([(id, entry)])));
    }
}

fn remove<T: Clone>(index: &mut ById<T>, key: &RowKey, id: &str) {
    if let Some(rows) = index.get_mut(key) {
        let rows = Arc::make_mut(rows);
        rows.remove(id);
        if rows.is_empty() {
            index.remove(key);
        }
    }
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
                let Some(open) = admissions.open_admission(&row.principal, admission) else {
                    return;
                };
                let Some(run) = open
                    .row
                    .run_id
                    .as_deref()
                    .filter(|_| open.row.state == "started")
                else {
                    return;
                };
                if !body["run_id"].is_null() && body["run_id"].as_str() != Some(run) {
                    return;
                }
                let credential = match &body["credential_id"] {
                    Value::Null => &*open.row.credential_id,
                    Value::String(id) => id,
                    _ => return,
                };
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
        marker: &BillingContinuationMarker,
    ) {
        insert(
            &mut self.billing,
            key(principal, run),
            selection.into(),
            (admission.into(), marker.clone()),
        );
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
        let key = key(&row.principal, &row.admission_id);
        self.observations.insert(
            row.observation_id.clone(),
            ObservationKey::Refusal(key.clone()),
        );
        insert(
            &mut self.refusals,
            key,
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
            remove(
                &mut self.billing,
                &key(&row.principal, &row.run_id),
                &row.selection_id,
            );
        }
    }

    pub(super) fn remove_observation(&mut self, id: &String) {
        match self.observations.remove(id) {
            Some(ObservationKey::SignedOut(key)) => remove(&mut self.signed_out, &key, id),
            Some(ObservationKey::Refusal(key)) => remove(&mut self.refusals, &key, id),
            Some(ObservationKey::RunOnlyRefusal(key)) => {
                remove(&mut self.run_only_refusals, &key, id)
            }
            None => (),
        }
    }

    pub(super) fn close_admission(&mut self, principal: &str, admission: &str) {
        if let Some(rows) = self.refusals.remove(&key(principal, admission)) {
            for id in rows.keys() {
                self.observations.remove(id);
            }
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
        self.markers(principal, run)
            .any(|(id, marker)| id == admission && marker.credential_id == credential)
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
        self.markers(principal, run).any(|(id, marker)| {
            admission.is_none_or(|admission| id == admission)
                && marker.credential_id == credential
                && marker.block_written
        })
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
    ) -> impl Iterator<Item = &(String, BillingContinuationMarker)> {
        self.billing
            .get(&key(principal, run))
            .into_iter()
            .flat_map(|rows| rows.values())
    }
}
