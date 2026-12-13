use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use striatum_core::route_state_store::RouteStateResult;
use striatum_store::{
    AccountRekey, AccountRekeyRows, PersistedAccountReading, PersistedVaultRoster,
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
        let results = self
            .sql
            .reconcile_vault_accounts(roster, changes, retained, readings)?;
        let Some(state) = self.state.as_deref_mut() else {
            return Ok(results);
        };
        let mut moved = BTreeMap::new();
        let mut waiters = BTreeMap::<(String, String), BTreeSet<String>>::new();
        for (change, result) in changes.iter().zip(&results) {
            Arc::make_mut(&mut state.recent_rekeys)
                .insert(change.credential.clone(), change.clone());
            let mut providers = change.providers.clone();
            for (principal, hash, provider) in &result.affinities {
                state
                    .admissions
                    .rekey_affinity(principal, hash, provider, change)?;
                providers.insert(provider.clone());
            }
            for (principal, admission) in &result.admissions {
                let row = state
                    .admissions
                    .rekey_admission(principal, admission, change)?;
                providers.insert(row.row.provider.to_string());
                moved.insert(
                    (principal.clone(), admission.clone()),
                    (change.old.clone(), row),
                );
            }
            for provider in providers {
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
