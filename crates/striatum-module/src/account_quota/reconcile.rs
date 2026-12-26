use super::*;
use cortexkit_claustrum_client::ListedCredential;
use striatum_core::route_state_store::{RouteStateResult, RouteStateStoreError};
use striatum_store::AccountRekey;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct IdentityAlias {
    old: String,
    new: String,
    incarnation: String,
}

impl AccountQuotaState {
    pub(crate) fn carried_account(&self, credential: &str, old: &str) -> Option<&str> {
        self.identity_aliases
            .get(credential)
            .filter(|alias| alias.old == old)
            .map(|alias| alias.new.as_str())
    }

    pub(crate) fn matches_account_report(
        &self,
        credential: &str,
        admitted: &str,
        served: &str,
    ) -> bool {
        admitted == served
            || self
                .identity_aliases
                .get(credential)
                .is_some_and(|alias| alias.old == served && alias.new == admitted)
    }
}

fn equivalent(left: &str, right: &str) -> bool {
    let (a, a_org) = left.split_once(':').unwrap_or((left, ""));
    let (b, b_org) = right.split_once(':').unwrap_or((right, ""));
    a == b && (a_org == b_org || a_org.is_empty() || b_org.is_empty())
}

pub(super) fn restore_aliases(row: &PersistedVaultRoster) -> BTreeMap<String, IdentityAlias> {
    serde_json::from_str::<Value>(&row.roster_json)
        .ok()
        .and_then(|mut value| serde_json::from_value(value["account_identity_aliases"].take()).ok())
        .unwrap_or_default()
}

/// A listed account is scoped to its exact login and incarnation. A roster
/// without that evidence is not permission to move a previous login's state.
fn changes(state: &AccountQuotaState, listing: &ScopedCredentialListing) -> Vec<AccountRekey> {
    let Some(previous) = &state.binding_listing else {
        return Vec::new();
    };
    let previous = unique_credentials(previous);
    unique_credentials(listing)
        .into_values()
        .flatten()
        .filter_map(|row| {
            let new = row.account_id.as_deref()?;
            let prior = previous.get(row.id.as_str()).copied().flatten()?;
            if row.incarnation.is_none() || prior.incarnation != row.incarnation {
                return None;
            }
            let old = prior
                .account_id
                .as_deref()
                .or_else(|| state.inferred_account(row).flatten())?;
            (old != new && equivalent(old, new)).then(|| AccountRekey {
                credential: row.id.clone(),
                old: old.into(),
                new: new.into(),
                incarnation: row.incarnation.clone().expect("verified incarnation"),
                old_record_version: prior.record_version,
                providers: [prior, row]
                    .into_iter()
                    .flat_map(|row| {
                        if row.provider_ids.is_empty() {
                            &row.serves
                        } else {
                            &row.provider_ids
                        }
                    })
                    .cloned()
                    .collect(),
            })
        })
        .collect()
}

fn unique_credentials(
    listing: &ScopedCredentialListing,
) -> BTreeMap<&str, Option<&ListedCredential>> {
    let mut credentials = BTreeMap::new();
    for row in &listing.credentials {
        credentials
            .entry(row.id.as_str())
            .and_modify(|previous| *previous = None)
            .or_insert(Some(row));
    }
    credentials
}

#[cfg(test)]
pub(crate) fn apply_listing(
    store: &SqliteRouteStateStore,
    state: &SharedAccountQuota,
    listing: &ScopedCredentialListing,
    at: i64,
    persisted_view: &mut Option<String>,
) -> RouteStateResult<()> {
    apply_listing_before_publish(store, state, listing, at, persisted_view, || Ok(()), || {})
}

pub(super) fn apply_listing_before_publish(
    store: &SqliteRouteStateStore,
    state: &SharedAccountQuota,
    listing: &ScopedCredentialListing,
    at: i64,
    persisted_view: &mut Option<String>,
    before_publish: impl FnOnce() -> RouteStateResult<()>,
    #[cfg(test)] after_publish: impl FnOnce(),
) -> RouteStateResult<()> {
    let gate = state
        .lock()
        .map_err(|_| RouteStateStoreError("account cache poisoned".into()))?
        .roster_write_gate
        .clone();
    let _writer = gate
        .lock()
        .map_err(|_| RouteStateStoreError("vault roster writer poisoned".into()))?;
    // The previous listing already carries seat keys. Compare it with this
    // listing's seat keys, so a workspace that splits into seats, or merges
    // back, moves each sign-in's state like any other account change.
    let (seated, _) = crate::seat_accounts::derive(listing);
    let (changes, mut staged) = {
        let live = state
            .lock()
            .map_err(|_| RouteStateStoreError("account cache poisoned".into()))?;
        let changes = changes(&live, &seated);
        let mut staged = AccountQuotaState {
            roster: live.roster.clone(),
            binding_listing: live.binding_listing.clone(),
            logged_inferred: live.logged_inferred.clone(),
            identity_aliases: live.identity_aliases.clone(),
            ..Default::default()
        };
        if !changes.is_empty() {
            staged.readings = live.readings.clone();
            staged.recent_pace = live.recent_pace.clone();
        }
        (changes, staged)
    };
    staged.identity_aliases.retain(|credential, alias| {
        seated.credentials.iter().any(|row| {
            row.id == *credential
                && row.incarnation.as_ref() == Some(&alias.incarnation)
                && row.account_id.as_ref() == Some(&alias.new)
        })
    });
    for change in &changes {
        staged.identity_aliases.insert(
            change.credential.clone(),
            IdentityAlias {
                old: change.old.clone(),
                new: change.new.clone(),
                incarnation: change.incarnation.clone(),
            },
        );
    }
    let old_roster = staged.roster.clone();
    apply_roster_listing(&mut staged, listing, at);
    let roster = staged.roster.as_mut().expect("listing built a roster");
    let retained = roster
        .identities
        .iter()
        .map(|row| row.account_id.clone())
        .collect();
    let (readings, counts) = if changes.is_empty() {
        (Vec::new(), Vec::new())
    } else {
        inherit_first_seen(old_roster.as_ref(), roster, &changes);
        (carry_readings(&mut staged, &changes), changes.clone())
    };
    let row = roster_with_listing(
        staged.roster.as_ref().unwrap(),
        &seated,
        &staged.credential_orgs,
        &staged.seat_accounts,
        &staged.identity_aliases,
    )
    .ok_or_else(|| RouteStateStoreError("vault roster cannot be serialized".into()))?;
    if counts.is_empty() {
        persist_roster(store, row, persisted_view).map_err(RouteStateStoreError)?;
    } else {
        let view = row.view.clone();
        let carried = crate::account_writer::execute(
            store,
            striatum_store::AccountCommandKind::Maintenance,
            move |tx| tx.reconcile_vault_accounts(&row, &counts, &retained, &readings),
        )?;
        for (change, result) in changes.iter().zip(carried) {
            tracing::info!(credential_id=%change.credential, old_account_id=%change.old, new_account_id=%change.new,
                affinities=result.affinities, pins=result.pins, admissions=result.admissions, blocks=result.blocks,
                "carried vault login account state");
        }
        *persisted_view = Some(view);
    }
    // Let the serving cache advance only after the store accepts the roster,
    // but do not hold the live quota lock while publishing credentials.
    before_publish()?;
    let mut live = state
        .lock()
        .map_err(|_| RouteStateStoreError("account cache poisoned".into()))?;
    let previous = if changes.is_empty() {
        None
    } else {
        live.recent_pace = staged.recent_pace;
        Some(std::mem::replace(&mut live.readings, staged.readings))
    };
    live.roster = staged.roster;
    live.binding_listing = staged.binding_listing;
    live.seat_accounts = staged.seat_accounts;
    live.credential_identities = staged.credential_identities;
    live.credential_orgs = staged.credential_orgs;
    live.provider_mappings = staged.provider_mappings;
    live.logged_inferred = staged.logged_inferred;
    live.identity_aliases = staged.identity_aliases;
    live.roster_poll = staged.roster_poll;
    live.publish_stable_readings(previous.as_ref(), None, true, at);
    #[cfg(test)]
    {
        drop(live);
        after_publish();
    }
    Ok(())
}

fn inherit_first_seen(
    old_roster: Option<&VaultRoster>,
    roster: &mut VaultRoster,
    changes: &[AccountRekey],
) {
    let Some(old_roster) = old_roster else { return };
    for change in changes {
        for new in roster.identities.iter_mut().filter(|row| {
            row.account_id == change.new && row.credential_ids.contains(&change.credential)
        }) {
            if let Some(old) = old_roster.identities.iter().find(|old| {
                old.account_id == change.old
                    && old.refresh_adapter == new.refresh_adapter
                    && old.credential_ids.contains(&change.credential)
            }) {
                new.first_seen_ms = new.first_seen_ms.min(old.first_seen_ms);
            }
        }
    }
}

fn carry_readings(
    state: &mut AccountQuotaState,
    changes: &[AccountRekey],
) -> Vec<PersistedAccountReading> {
    let mut candidates = BTreeMap::new();
    for reading in state
        .readings
        .readings
        .values()
        .filter(|reading| reading.tombstoned_at_ms.is_none())
    {
        for change in changes.iter().filter(|change| {
            reading.account_id == change.old && reading.entry["credentialRef"] == change.credential
        }) {
            if reading.entry["account"]
                .as_str()
                .is_some_and(|id| !equivalent(id, &change.new))
            {
                continue;
            }
            let key = (reading.provider.clone(), change.new.clone());
            if state.readings.readings.contains_key(&key) {
                continue;
            }
            let mut carried = reading.clone();
            carried.account_id = change.new.clone();
            candidates
                .entry(key)
                .and_modify(
                    |(previous, source): &mut (StoredReading, (String, String))| {
                        if carried.fetched_at() > previous.fetched_at() {
                            *previous = carried.clone();
                            *source = (reading.provider.clone(), change.old.clone());
                        }
                    },
                )
                .or_insert_with(|| (carried, (reading.provider.clone(), change.old.clone())));
        }
    }
    let mut rows = Vec::new();
    for (key, (reading, source)) in candidates {
        rows.push(persisted_reading(&reading));
        state.recent_pace.carry(&source, &key);
        state.readings.readings.insert(key, reading);
    }
    rows
}

pub(super) struct AliasInput {
    source: (String, String),
    target: (String, String),
    exact: Option<StoredReading>,
}

pub(super) fn quota_alias_inputs(
    state: &AccountQuotaState,
    provider: &str,
    envelope: &DecodedEnvelope,
) -> Vec<AliasInput> {
    if state.identity_aliases.is_empty() {
        return Vec::new();
    }
    let present: BTreeSet<_> = envelope
        .entries
        .iter()
        .filter(|row| row.entry.provider == provider)
        .filter_map(|row| row.entry.reading_account_id())
        .collect();
    envelope
        .entries
        .iter()
        .filter_map(|DecodedEntry { entry: row, .. }| {
            if row.provider != provider {
                return None;
            }
            let credential = row.credential_ref()?;
            let alias = state.identity_aliases.get(credential)?;
            if row.account_id()? != alias.old || present.contains(alias.new.as_str()) {
                return None;
            }
            let target = (provider.to_owned(), alias.new.clone());
            let exact = state
                .readings
                .readings
                .get(&target)
                .filter(|reading| {
                    reading.entry["account"]
                        .as_str()
                        .is_none_or(|id| id == alias.new)
                })
                .cloned();
            Some(AliasInput {
                source: (provider.to_owned(), alias.old.clone()),
                target,
                exact,
            })
        })
        .collect()
}

pub(super) fn keep_alias_readings(
    readings: &mut AccountReadings,
    aliases: Vec<AliasInput>,
    outcome: &mut MergeOutcome,
) {
    for AliasInput {
        source,
        target,
        exact,
    } in aliases
    {
        if let Some(exact) = exact {
            // A complete quota inventory whose readings still name the old
            // account id would mark the new id absent. Keep the exact reading
            // under the new id, with its age, rather than tombstoning it.
            if outcome.tombstoned.contains(&target) {
                readings.readings.insert(target.clone(), exact);
                outcome.tombstoned.retain(|key| key != &target);
            }
        } else if let Some(old) = readings.readings.get(&source).cloned() {
            let mut carried = old;
            carried.account_id.clone_from(&target.1);
            readings.readings.insert(target.clone(), carried);
            outcome.tombstoned.retain(|key| key != &target);
            if !outcome.updated.contains(&target) {
                outcome.updated.push(target);
            }
        }
    }
}
