//! Give an account learned from a quota entry the same lifetime as its listed credential.

use super::*;
use cortexkit_claustrum_client::ListedCredential;

fn learns_account(row: &ListedCredential) -> bool {
    // A bare API key already uses its credential id as a stable key. Its
    // producer may report a separate account alongside that key.
    row.auth_method.as_deref().unwrap_or(&row.credential_type) == "oauth"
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
            .find(|old| old.id == row.id && old.record_version == row.record_version);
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

fn bound_account<'a>(roster: Option<&'a VaultRoster>, credential: &str) -> Option<&'a str> {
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
    for (entry, _) in &envelope.entries {
        let (Some(credential), Some(account), Some(vendor)) = (
            entry.credential_ref(),
            entry.account_id(),
            entry.api_provider.as_deref(),
        ) else {
            continue;
        };
        // An error-only reply is not evidence of which login Insula read.
        if entry.has_error() || !entry.has_usable_windows() {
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
            || bound_account(Some(previous), credential).is_some()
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
    if !learned.values().any(Option::is_some) {
        return None;
    }
    let effective = effective_listing(&listing, |row| {
        bound_account(Some(previous), &row.id)
            .or_else(|| learned.get(row.id.as_str()).copied().flatten())
            .map(str::to_owned)
    });
    let roster = build_roster(&effective, Some(previous), previous.fetched_at_ms);
    let row = roster_with_listing(&roster, &listing, &state.credential_orgs)?;
    state.credential_identities = credential_identities(&effective);
    state.provider_mappings = provider_mappings(&effective);
    state.roster = Some(roster);
    Some(row)
}

pub(super) fn restore_bindings(state: &mut AccountQuotaState, listing: ScopedCredentialListing) {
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
