use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use striatum_core::route_state_store::{RouteStateResult, RouteStateStoreError};
use striatum_store::{
    AccountRekey, AccountRekeyKeys, AccountRekeyRows, PersistedAccountReading, PersistedVaultRoster,
};

use super::admissions::OpenAdmission;
use super::AccountCommand;

pub(super) type RekeyedAdmissions = BTreeMap<(String, String), (String, Arc<OpenAdmission>)>;

impl AccountCommand<'_> {
    pub(crate) fn uses_rekeyed_account(
        &self,
        credential: &str,
        account: &str,
        prepared: impl FnOnce(&str, u64) -> bool,
    ) -> bool {
        self.state
            .as_ref()
            .and_then(|state| state.recent_rekeys.get(credential))
            .is_some_and(|change| {
                change.old == account && prepared(&change.incarnation, change.old_record_version)
            })
    }

    pub(crate) fn reconcile_vault_accounts(
        &mut self,
        roster: &PersistedVaultRoster,
        changes: &[AccountRekey],
        retained: &BTreeSet<String>,
        readings: &[PersistedAccountReading],
    ) -> RouteStateResult<Vec<AccountRekeyRows>> {
        #[cfg(test)]
        let _entry =
            striatum_store::writer_entry_trace::enter("account_command::reconcile_vault_accounts");
        let Some(state) = self.state.as_deref_mut() else {
            return Err(RouteStateStoreError(
                "vault reconciliation requires the live account writer state".into(),
            ));
        };
        let rows = rekey_keys(&state.admissions, changes);
        let results = self
            .sql
            .reconcile_vault_accounts(roster, &rows, retained, readings)?;
        let mut moved = BTreeMap::new();
        let mut waiters = BTreeMap::<(String, String), BTreeSet<String>>::new();
        for (change, keys) in rows {
            Arc::make_mut(&mut state.recent_rekeys)
                .insert(change.credential.clone(), change.clone());
            for (principal, hash, provider) in &keys.affinities {
                state
                    .admissions
                    .rekey_affinity(principal, hash, provider, change)?;
            }
            for (principal, admission) in &keys.admissions {
                let row = state
                    .admissions
                    .rekey_admission(principal, admission, change)?;
                moved.insert(
                    (principal.clone(), admission.clone()),
                    (change.old.clone(), row),
                );
            }
            for provider in keys.providers {
                waiters
                    .entry((provider, change.old.clone()))
                    .or_default()
                    .insert(change.new.clone());
            }
        }
        state.admissions.rekey_reservations(&moved);
        state.inflight.rekey(&moved, self.now_ms);
        state.waiters.rekey(&waiters, retained);
        Ok(results)
    }
}

fn rekey_keys<'a>(
    state: &super::AdmissionState,
    changes: &'a [AccountRekey],
) -> Vec<(&'a AccountRekey, AccountRekeyKeys)> {
    // Visit only the writer's live rows, once per listing that changes an
    // account's spelling. Historical admissions and pins never enter SQL's search.
    let mut rows: Vec<_> = changes
        .iter()
        .map(|change| {
            (
                change,
                AccountRekeyKeys {
                    providers: change.providers.clone(),
                    ..Default::default()
                },
            )
        })
        .collect();
    let keys: BTreeMap<_, _> = changes
        .iter()
        .enumerate()
        .map(|(i, change)| ((change.credential.as_str(), change.old.as_str()), i))
        .collect();
    let targets: BTreeMap<_, _> = changes
        .iter()
        .enumerate()
        .map(|(i, change)| ((change.credential.as_str(), change.new.as_str()), i))
        .collect();
    for ((principal, hash, provider), affinity) in state.affinity.iter() {
        let pair = (
            affinity.credential_id.as_str(),
            affinity.account_id.as_str(),
        );
        if let Some(&i) = keys.get(&pair) {
            rows[i].1.affinities.push((
                principal.to_string(),
                hash.to_string(),
                provider.to_string(),
            ));
            rows[i].1.pins.insert(affinity.pin_id.clone());
        }
        if let Some(&i) = keys.get(&pair).or_else(|| targets.get(&pair)) {
            rows[i].1.providers.insert(provider.to_string());
        }
    }
    for ((principal, id), open) in state.open.iter() {
        let row = &open.row;
        let pair = (row.credential_id.as_str(), row.account_id.as_str());
        if let Some(&i) = keys.get(&pair) {
            rows[i]
                .1
                .admissions
                .push((principal.to_string(), id.clone()));
            rows[i].1.pins.insert(row.pin_id.clone());
        }
        if let Some(&i) = keys.get(&pair).or_else(|| targets.get(&pair)) {
            rows[i].1.providers.insert(row.provider.to_string());
        }
    }
    rows
}
