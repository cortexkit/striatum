use super::*;

/// A billing continuation remembers refused keys for its run even if a newer
/// balance keeps them usable for everyone else. A reassignment of that run
/// and an explicitly linked alternate-key search must not offer them again.
/// An unrelated admission on the same conversation inherits nothing.
pub(super) fn for_placement(
    tx: &crate::account_state::AccountCommand<'_>,
    params: &AccountForParams,
    principal: &str,
    conversation: &str,
    provider: &str,
    pin: Option<&AccountAffinityRow>,
) -> RouteStateResult<BTreeSet<String>> {
    if let Some(source) = params.search_source() {
        return for_admission(tx, principal, &source.admission_id);
    }
    let Some(pin) = pin.filter(|_| params.mode == RequestMode::Reassign) else {
        return Ok(BTreeSet::new());
    };
    let Some(owner) = grant::serving_run(tx, params, principal, conversation, provider, pin, None)?
    else {
        return Ok(BTreeSet::new());
    };
    for_admission(tx, principal, owner.key())
}

fn for_admission(
    tx: &crate::account_state::AccountCommand<'_>,
    principal: &str,
    admission: &str,
) -> RouteStateResult<BTreeSet<String>> {
    let Some(run) = tx
        .open_admission(principal, admission)?
        .and_then(|row| row.run_id)
    else {
        return Ok(BTreeSet::new());
    };
    Ok(tx.run_evidence()?.billing_exclusions(principal, &run))
}

pub(super) fn filter(roster: &RosterBuild, excluded: &BTreeSet<String>) -> Option<RosterBuild> {
    if excluded.is_empty() {
        return None;
    }
    let mut filtered = roster.clone();
    let accounts = &mut filtered.roster.as_mut()?.accounts;
    for account in accounts.iter_mut() {
        account
            .credentials
            .retain(|credential| !excluded.contains(&credential.credential_id));
    }
    accounts.retain(|account| !account.credentials.is_empty());
    Some(filtered)
}
