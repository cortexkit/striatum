//! Rejections that depend on the published reading and vault, not on a route.

use super::*;

type ReadingKey = (String, String);

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct StableVerdict {
    pub(crate) tombstoned: bool,
    pub(crate) binding_conflict: bool,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct StableReadings {
    verdicts: Arc<BTreeMap<ReadingKey, StableVerdict>>,
    vault: Option<Arc<VaultInputs>>,
}

#[derive(Debug, Default)]
struct VaultInputs {
    bound_accounts: BTreeMap<String, BTreeSet<String>>,
    account_credentials: BTreeMap<String, BTreeSet<String>>,
}

impl VaultInputs {
    fn read(state: &AccountQuotaState) -> Self {
        let mut inputs = Self::default();
        for row in state
            .binding_listing
            .iter()
            .flat_map(|listing| &listing.credentials)
        {
            let account = row
                .account_id
                .as_deref()
                .or_else(|| bindings::bound_account(state.roster.as_ref(), &row.id));
            if let Some(account) = account {
                inputs
                    .bound_accounts
                    .entry(row.id.clone())
                    .or_default()
                    .insert(account.into());
            }
        }
        // A credential can be its own account without a roster identity, and
        // an ambiguous account can have logins in multiple roster identities.
        for (credential, identity) in &state.credential_identities {
            inputs
                .account_credentials
                .entry(identity.account_id.clone())
                .or_default()
                .insert(credential.clone());
        }
        for identity in state.roster.iter().flat_map(|roster| &roster.identities) {
            inputs
                .account_credentials
                .entry(identity.account_id.clone())
                .or_default()
                .extend(identity.credential_ids.iter().cloned());
        }
        inputs
    }

    fn bindings(&self, reading: &StoredReading) -> Option<&BTreeSet<String>> {
        self.bound_accounts
            .get(reading.entry.get("credentialRef")?.as_str()?)
    }

    fn classify(&self, reading: &StoredReading) -> StableVerdict {
        #[cfg(test)]
        count_classification(reading);
        StableVerdict {
            tombstoned: reading.tombstoned_at_ms.is_some(),
            binding_conflict: self.bindings(reading).is_some_and(|accounts| {
                accounts
                    .iter()
                    .any(|account| *account != reading.account_id)
            }),
        }
    }
}

impl AccountQuotaState {
    /// Publish after the store has accepted the quota or vault change. When
    /// only readings changed, the persisted delta bounds the work to those rows.
    pub(crate) fn publish_stable_readings(
        &mut self,
        previous: Option<&AccountReadings>,
        delta: Option<&[PersistedAccountReading]>,
        vault_changed: bool,
        now_ms: i64,
    ) {
        let next_vault = (vault_changed || self.stable_readings.vault.is_none())
            .then(|| Arc::new(VaultInputs::read(self)));
        let old_vault = self.stable_readings.vault.as_deref();
        let vault = next_vault.as_deref().or(old_vault).unwrap();
        let verdicts = &mut self.stable_readings.verdicts;
        let mut update = |key: &ReadingKey, reading: &StoredReading| {
            let same_reading = previous.is_none_or(|old| {
                old.readings.get(key).is_some_and(|old| {
                    // A replay at a later receipt time is not a new reading.
                    old.entry == reading.entry && old.tombstoned_at_ms == reading.tombstoned_at_ms
                })
            });
            if verdicts.contains_key(key)
                && same_reading
                && next_vault.as_ref().is_none_or(|next| {
                    old_vault.is_some_and(|old| {
                        old.bindings(reading) == next.bindings(reading)
                            && old.account_credentials.get(&reading.account_id)
                                == next.account_credentials.get(&reading.account_id)
                    })
                })
            {
                return;
            }
            let verdict = vault.classify(reading);
            Arc::make_mut(verdicts).insert(key.clone(), verdict);
            let conflicting = verdict
                .binding_conflict
                .then(|| reading.entry["credentialRef"].as_str())
                .flatten();
            if let Some(credential) = conflicting {
                warn_rejected_quota(credential, reading, "conflicting_account", now_ms);
            }
            // A live conflict is reported once against the credential the producer
            // named. The reading account's own credentials get the tombstone
            // reason when there is one, so no credential is warned twice.
            if let Some(reason) = if verdict.tombstoned {
                Some("tombstoned")
            } else {
                conflicting.map(|_| "conflicting_account")
            } {
                for credential in vault
                    .account_credentials
                    .get(&reading.account_id)
                    .into_iter()
                    .flatten()
                {
                    if verdict.tombstoned || conflicting != Some(credential.as_str()) {
                        warn_rejected_quota(credential, reading, reason, now_ms);
                    }
                }
            }
        };
        if let Some(delta) = delta.filter(|_| next_vault.is_none()) {
            for row in delta {
                let key = (row.provider.clone(), row.account_id.clone());
                if let Some(reading) = self.readings.readings.get(&key) {
                    update(&key, reading);
                }
            }
        } else {
            for (key, reading) in &self.readings.readings {
                update(key, reading);
            }
            if verdicts
                .keys()
                .any(|key| !self.readings.readings.contains_key(key))
            {
                Arc::make_mut(verdicts).retain(|key, _| self.readings.readings.contains_key(key));
            }
        }
        if let Some(vault) = next_vault {
            self.stable_readings.vault = Some(vault);
        }
    }

    pub(crate) fn stable_verdict(
        &self,
        key: &ReadingKey,
        reading: &StoredReading,
    ) -> StableVerdict {
        self.stable_readings
            .verdicts
            .get(key)
            .copied()
            .unwrap_or_else(|| StableVerdict {
                // Some callers build a standalone quota snapshot without publishing it.
                tombstoned: reading.tombstoned_at_ms.is_some(),
                binding_conflict: self.binding_conflict(reading),
            })
    }
}

pub(crate) fn warn_rejected_quota(
    credential_id: &str,
    reading: &StoredReading,
    reason: &'static str,
    now_ms: i64,
) {
    use std::sync::OnceLock;

    // A withdrawn reading, or one received longer ago than even last-good quota
    // can remain usable, is not evidence that the producer still uses the old binding.
    if reason == "conflicting_account"
        && (reading.tombstoned_at_ms.is_some()
            || now_ms.saturating_sub(reading.received_at_ms) > LAST_GOOD_MAX_AGE_MS)
    {
        return;
    }

    #[cfg(test)]
    note_rejected_quota(reading, reason);
    static WARNINGS: OnceLock<Mutex<crate::account_refusal_log::LogLimiter>> = OnceLock::new();
    if !tracing::enabled!(tracing::Level::WARN) {
        return;
    }
    let suppressed = WARNINGS
        .get_or_init(Default::default)
        .lock()
        .ok()
        .and_then(|mut limiter| limiter.admit(credential_id, "rejected_quota", now_ms));
    if let Some(suppressed) = suppressed {
        tracing::warn!(
            credential_id,
            provider = %reading.provider,
            account_id = %reading.account_id,
            api_provider = reading.routing_provider().unwrap_or("none"),
            reason,
            suppressed,
            "account quota row rejected for a vault login"
        );
    }
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct RejectionCounts {
    pub(crate) classified: usize,
    pub(crate) tombstone_warnings: usize,
    pub(crate) conflict_warnings: usize,
}

#[cfg(test)]
thread_local! {
    static COUNTS: std::cell::RefCell<Option<(String, RejectionCounts)>> = const {std::cell::RefCell::new(None)};
}

#[cfg(test)]
pub(crate) fn measure_rejections(account_id: &str, run: impl FnOnce()) -> RejectionCounts {
    COUNTS.with(|counts| {
        *counts.borrow_mut() = Some((account_id.into(), RejectionCounts::default()))
    });
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            COUNTS.with(|counts| counts.take());
        }
    }
    let _reset = Reset;
    run();
    COUNTS.with(|counts| counts.take().unwrap().1)
}

#[cfg(test)]
fn count_classification(reading: &StoredReading) {
    count_for_account(reading, |counts| counts.classified += 1);
}

#[cfg(test)]
pub(crate) fn note_rejected_quota(reading: &StoredReading, reason: &str) {
    match reason {
        "tombstoned" => count_for_account(reading, |counts| counts.tombstone_warnings += 1),
        "conflicting_account" => count_for_account(reading, |counts| counts.conflict_warnings += 1),
        _ => {}
    }
}

#[cfg(test)]
fn count_for_account(reading: &StoredReading, increment: impl FnOnce(&mut RejectionCounts)) {
    COUNTS.with(|counts| {
        if let Some((account, counts)) = counts.borrow_mut().as_mut() {
            if *account == reading.account_id {
                increment(counts);
            }
        }
    });
}
