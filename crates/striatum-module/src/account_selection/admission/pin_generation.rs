use super::*;
use striatum_core::accounts::PreviousPin;

pub(super) fn wait(
    tx: &crate::account_state::AccountCommand<'_>,
    changed_rule_pin: Option<&AccountAffinityRow>,
    decision: &Decision,
) -> RouteStateResult<Option<OpReply>> {
    let Some((pin, grant)) = changed_rule_pin.zip(decision.admission()) else {
        return Ok(None);
    };
    // A replacement login can be granted without disturbing the old grant.
    // Contention only matters when the allocator would keep the same binding.
    if grant.account_id != pin.account_id || grant.credential_id != pin.credential_id {
        return Ok(None);
    }
    Ok(tx
        .active_pin_grant_retry_after_s(pin)?
        .map(|retry_after_s| {
            OpReply::typed(
                "account_selection_unavailable",
                "the previous pin still has an active admission under a different cost rule",
                json!({
                    "code": "account_selection_unavailable",
                    "retry_after_s": retry_after_s,
                    "decision_id": null,
                    "exclusions": [],
                }),
            )
        }))
}

/// A pin identifies one cost rule for its entire life. Keep the allocator's
/// binding, but give it a new pin so reports on the old one cannot affect it.
pub(super) fn roll(
    changed_rule_pin: Option<&AccountAffinityRow>,
    decision: &mut Decision,
) -> RouteStateResult<()> {
    let (Some(pin), Outcome::Admit(grant)) = (changed_rule_pin, &mut decision.outcome) else {
        return Ok(());
    };
    let AffinityOutcome::Retained {
        pin_id,
        pin_generation,
    } = &grant.affinity
    else {
        return Ok(());
    };
    if *pin_id != pin.pin_id || *pin_generation != pin.pin_generation {
        return Err(RouteStateStoreError::other(
            "allocator retained a different pin than the conversation's current pin",
        ));
    }
    grant.affinity = AffinityOutcome::New {
        previous: Some(PreviousPin {
            pin_id: pin.pin_id.clone(),
            pin_generation: pin.pin_generation,
            account_id: pin.account_id.clone(),
            credential_id: pin.credential_id.clone(),
        }),
        pin_generation: pin.pin_generation + 1,
    };
    Ok(())
}
