//! Give an account learned from a quota entry the same lifetime as its listed credential.

use super::*;
use cortexkit_claustrum_client::ListedCredential;

fn learns_account(row: &ListedCredential) -> bool {
    // A bare API key already uses its credential id as a stable key. Its
    // producer may report a separate account alongside that key.
    row.auth_method.as_deref().unwrap_or(&row.credential_type) == "oauth"
}

fn same_vault_record(previous: &ListedCredential, current: &ListedCredential) -> bool {
    // A token refresh changes the record version; incarnation changes only
    // when the vault recreates a credential under the same ID.
    match (&previous.incarnation, &current.incarnation) {
        (Some(old), Some(new)) => old == new,
        // An older vault or roster may omit incarnation. A matching version
        // also lets the first live listing supply the missing incarnation.
        (None, _) => previous.record_version == current.record_version,
        (Some(_), None) => false,
    }
}

impl AccountQuotaState {
    /// An outer `None` is an old snapshot without a listing. A current listing
    /// with no binding must not infer a different account on every request.
    pub(crate) fn inferred_account(&self, row: &ListedCredential) -> Option<Option<&str>> {
        if !learns_account(row) {
            return None;
        }
        let listed = self.binding_listing.as_ref()?;
        let old = listed
            .credentials
            .iter()
            .find(|old| old.id == row.id && same_vault_record(old, row));
        Some(old.and_then(|old| {
            old.account_id
                .as_deref()
                .or_else(|| bound_account(self.roster.as_ref(), &row.id))
        }))
    }

    pub(crate) fn binding_conflict(&self, reading: &StoredReading) -> bool {
        let Some(credential) = reading.entry.get("credentialRef").and_then(Value::as_str) else {
            return false;
        };
        self.binding_listing.as_ref().is_some_and(|listing| {
            listing
                .credentials
                .iter()
                .filter(|row| row.id == credential)
                .any(|row| {
                    row.account_id
                        .as_deref()
                        .or_else(|| bound_account(self.roster.as_ref(), credential))
                        .is_some_and(|account| account != reading.account_id)
                })
        })
    }
}

pub(super) fn bound_account<'a>(
    roster: Option<&'a VaultRoster>,
    credential: &str,
) -> Option<&'a str> {
    let mut identities = roster?
        .identities
        .iter()
        .filter(|identity| identity.credential_ids.iter().any(|id| id == credential));
    let account = identities.next()?.account_id.as_str();
    identities
        .all(|identity| identity.account_id == account)
        .then_some(account)
}

fn effective_listing(
    listing: &ScopedCredentialListing,
    mut account_for: impl FnMut(&ListedCredential) -> Option<String>,
) -> ScopedCredentialListing {
    let mut effective = listing.clone();
    for row in &mut effective.credentials {
        if row.account_id.is_none() && learns_account(row) {
            if let Some(account) = account_for(row) {
                row.account_id = Some(account);
                row.refresh_adapter.get_or_insert_with(String::new);
            }
        }
    }
    effective
}

pub(super) fn carry_bindings(
    state: &AccountQuotaState,
    listing: &ScopedCredentialListing,
) -> ScopedCredentialListing {
    effective_listing(listing, |row| {
        state.inferred_account(row).flatten().map(str::to_owned)
    })
}

pub(crate) fn stage_new_bindings(
    state: &mut AccountQuotaState,
    envelope: &DecodedEnvelope,
) -> Option<PersistedVaultRoster> {
    let listing = Arc::clone(state.binding_listing.as_ref()?);
    let previous = state.roster.as_ref()?;
    let mut learned: BTreeMap<&str, Option<&str>> = BTreeMap::new();
    for DecodedEntry { entry, .. } in &envelope.entries {
        let (Some(credential), Some(account), Some(vendor)) = (
            entry.credential_ref(),
            entry.account_id(),
            entry.api_provider.as_deref(),
        ) else {
            continue;
        };
        // An error-only reply is not evidence of which login Insula read.
        if entry.has_error() || !(entry.has_usable_windows() || entry.has_unmetered_pools()) {
            continue;
        }
        let mut rows = listing
            .credentials
            .iter()
            .filter(|row| row.id == credential);
        let Some(row) = rows.next() else { continue };
        if !learns_account(row)
            || rows.next().is_some()
            || row.account_id.is_some()
            || !crate::broca_credentials::resolve_provider_mapping(
                &row.provider_ids,
                &row.serves,
                &state.catalog_providers,
            )
            .iter()
            .any(|provider| provider == vendor)
        {
            continue;
        }
        // Stale usage can preserve quota, but cannot prove that the credential
        // now reads a different account. Legacy rows have no incarnation to
        // establish continuity beyond their exact vault version.
        if bound_account(Some(previous), credential).is_some()
            && (entry.stale.is_some() || row.incarnation.is_none())
        {
            continue;
        }
        if previous.identities.iter().any(|identity| {
            identity.account_id == account
                && identity.refresh_adapter != row.refresh_adapter.as_deref().unwrap_or_default()
        }) {
            continue;
        }
        learned
            .entry(credential)
            .and_modify(|known| {
                if *known != Some(account) {
                    *known = None;
                }
            })
            .or_insert(Some(account));
    }
    learned.retain(|credential, account| {
        account.is_some_and(|id| bound_account(Some(previous), credential) != Some(id))
    });
    if learned.is_empty() {
        return None;
    }
    let effective = effective_listing(&listing, |row| {
        learned
            .get(row.id.as_str())
            .copied()
            .flatten()
            .or_else(|| bound_account(Some(previous), &row.id))
            .map(str::to_owned)
    });
    let roster = build_roster(&effective, Some(previous), previous.fetched_at_ms);
    let row = roster_with_listing(
        &roster,
        &listing,
        &state.credential_orgs,
        &state.seat_accounts,
        &state.identity_aliases,
    )?;
    state.credential_identities = credential_identities(&effective);
    state.provider_mappings = provider_mappings(&effective);
    state.roster = Some(roster);
    Some(row)
}

pub(super) fn restore_bindings(state: &mut AccountQuotaState, listing: ScopedCredentialListing) {
    // The boot listing keeps the vault's own ids and persons; derive the same
    // seat keys the live listing produced before this restart.
    let (listing, seats) = crate::seat_accounts::derive(&listing);
    state.seat_accounts = seats;
    let effective = effective_listing(&listing, |row| {
        bound_account(state.roster.as_ref(), &row.id).map(str::to_owned)
    });
    state.credential_identities = credential_identities(&effective);
    state.provider_mappings = provider_mappings(&effective);
    state.binding_listing = Some(Arc::new(listing));
}

pub(crate) fn log_inferred_accounts(state: &mut AccountQuotaState) {
    let Some(listing) = state.binding_listing.as_ref() else {
        return;
    };
    for row in &listing.credentials {
        if row.account_id.is_none() && learns_account(row) {
            if let Some(account_id) = bound_account(state.roster.as_ref(), &row.id) {
                if state
                    .logged_inferred
                    .insert((row.id.clone(), account_id.to_owned()))
                {
                    tracing::info!(credential_id = %row.id, account_id, "vault login uses an inferred account id");
                }
            }
        }
    }
}
