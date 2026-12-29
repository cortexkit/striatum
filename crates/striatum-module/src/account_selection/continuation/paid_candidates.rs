use super::{AccountCommand, Inputs, RosterBuild, RouteStateResult};
use crate::account_selection::class_context::ContinuationBalance;
use crate::account_selection::ClassContext;
use std::collections::{BTreeMap, BTreeSet};
use striatum_core::accounts::{
    decide_with_context, AccountRequest, AllocationContext, AllocatorState, CreditExpiry, Decision,
    Roster,
};

#[derive(Default)]
pub(in crate::account_selection) struct PaidCandidates {
    allowed: BTreeSet<String>,
    funded: BTreeSet<String>,
    expiries: BTreeMap<String, CreditExpiry>,
}

impl PaidCandidates {
    pub(super) fn for_command(
        tx: &AccountCommand<'_>,
        inputs: &Inputs,
        classes: &ClassContext,
        built: &RosterBuild,
        mut excluded: BTreeSet<String>,
    ) -> RouteStateResult<Self> {
        let Some((roster, fact)) = built.roster.as_ref().zip(inputs.route_fact(classes)) else {
            return Ok(Self::default());
        };
        // The prepared roster may predate a refusal written by another command
        // in this batch. Read the current credential fences and pool-billing
        // rechecks before choosing.
        excluded.extend(
            tx.admission_fence_rechecks(&fact.provider_id)?
                .into_iter()
                .filter(|origin| origin.kind == "pool_billing")
                .filter_map(|origin| origin.credential_id),
        );
        for id in roster
            .accounts
            .iter()
            .flat_map(|account| &account.credentials)
        {
            if tx
                .credential_entitlement_fence(&fact.provider_id, &id.credential_id)?
                .is_some()
            {
                excluded.insert(id.credential_id.clone());
            }
        }
        Ok(Self::for_roster(inputs, classes, roster, &excluded))
    }

    pub(in crate::account_selection) fn for_roster(
        inputs: &Inputs,
        classes: &ClassContext,
        roster: &Roster,
        excluded: &BTreeSet<String>,
    ) -> Self {
        let mut candidates = Self::default();
        let Some(fact) = inputs.route_fact(classes) else {
            return candidates;
        };
        let listed: BTreeMap<_, _> = classes
            .credentials
            .listed_credentials()
            .iter()
            .map(|row| (row.id.as_str(), row))
            .collect();
        let blocked: BTreeSet<_> = classes
            .refusals
            .iter()
            .filter(|fence| fence.provider_id == fact.provider_id)
            .map(|fence| fence.credential_id.as_str())
            .chain(
                classes
                    .rechecks
                    .iter()
                    .filter(|origin| {
                        origin.provider == fact.provider_id && origin.kind == "pool_billing"
                    })
                    .filter_map(|origin| origin.credential_id.as_deref()),
            )
            .collect();
        for id in roster
            .accounts
            .iter()
            .filter(|account| account.routing_provider == fact.provider_id)
            .flat_map(|account| account.credentials.iter().map(|row| &row.credential_id))
        {
            if excluded.contains(id)
                || blocked.contains(id.as_str())
                || !inputs.known_pay_per_use(classes, id)
                || !inputs.compatible(classes, id, false)
            {
                continue;
            }
            let Some(row) = listed.get(id.as_str()) else {
                continue;
            };
            match classes.continuation_balance(row, fact, &roster.view_digest) {
                ContinuationBalance::Empty => continue,
                ContinuationBalance::Missing => {}
                ContinuationBalance::Funded(expiry) => {
                    candidates.funded.insert(id.clone());
                    if let Some(expiry) = expiry {
                        candidates.expiries.insert(id.clone(), expiry);
                    }
                }
            }
            candidates.allowed.insert(id.clone());
        }
        candidates
    }

    pub(in crate::account_selection) fn allows(&self, credential: &str) -> bool {
        self.allowed.contains(credential)
    }

    pub(in crate::account_selection) fn retain(&self, built: &mut RosterBuild) {
        if let Some(roster) = &mut built.roster {
            retain_credentials(roster, |id| self.allows(id));
        }
    }

    pub(in crate::account_selection) fn expiries(&self) -> &BTreeMap<String, CreditExpiry> {
        &self.expiries
    }

    pub(in crate::account_selection) fn decide(
        &self,
        request: &AccountRequest,
        state: &AllocatorState,
        now: i64,
        inputs: &AllocationContext,
    ) -> Decision {
        let normal = || decide_with_context(request, state, now, inputs);
        let Some(roster) = &state.roster else {
            return normal();
        };
        if request.requested_account.is_some()
            || state.operator_override.is_some()
            || inputs.fork_parent.is_some()
            || inputs.renewal
            || inputs.renewal_without_run
        {
            return normal();
        }
        let mut funded = false;
        let mut missing = false;
        for id in roster
            .accounts
            .iter()
            .flat_map(|account| &account.credentials)
        {
            if self.funded.contains(&id.credential_id) {
                funded = true;
            } else {
                missing = true;
            }
        }
        if !funded || !missing {
            return normal();
        }
        // The same pure allocator tests actual eligibility on the funded keys.
        // A preference imported at admission or a stale conversational affinity
        // is not a restriction on which paid replacement may serve the run.
        // A later allocation attempt builds the subset again from whichever
        // credentials remain after the capacity and recovery checks.
        let mut trial = state.clone();
        if let Some(roster) = &mut trial.roster {
            retain_credentials(roster, |id| self.funded.contains(id));
        }
        let chosen = decide_with_context(request, &trial, now, inputs);
        if chosen
            .admission()
            .is_some_and(|admission| self.funded.contains(&admission.credential_id))
        {
            chosen
        } else {
            normal()
        }
    }
}

fn retain_credentials(roster: &mut Roster, mut keep: impl FnMut(&str) -> bool) {
    for account in &mut roster.accounts {
        account.credentials.retain(|row| keep(&row.credential_id));
    }
    roster
        .accounts
        .retain(|account| !account.credentials.is_empty());
}

#[cfg(test)]
#[path = "paid_candidates_tests.rs"]
mod tests;
