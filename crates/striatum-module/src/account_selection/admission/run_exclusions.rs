use super::*;

/// A billing continuation remembers refused keys for its run even if a newer
/// balance keeps them usable for everyone else. A reassignment of that run
/// must not offer them again. A new admission, even on the same conversation,
/// is not bound by another run's billing history.
pub(super) fn for_reassignment(
    tx: &crate::account_state::AccountCommand<'_>,
    params: &AccountForParams,
    principal: &str,
    conversation: &str,
    provider: &str,
    pin: Option<&AccountAffinityRow>,
) -> RouteStateResult<BTreeSet<String>> {
    let Some(pin) = pin.filter(|_| params.mode == RequestMode::Reassign) else {
        return Ok(BTreeSet::new());
    };
    // Use the same live run as reassignment spending, including one that
    // now runs on a reservation created by a continuation.
    let Some(admission) = tx.live_run_on_pin(principal, conversation, provider, &pin.account_id)
    else {
        return Ok(BTreeSet::new());
    };
    let Some(run) = tx
        .open_admission(principal, &admission)?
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
