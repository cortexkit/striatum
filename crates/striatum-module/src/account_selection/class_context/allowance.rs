use cortexkit_claustrum_client::ListedCredential;
use serde_json::Value;
use striatum_core::accounts::allowance::{AllowanceEvidence, AllowanceState};
use striatum_core::accounts::AllocationContext;
use striatum_core::{quota_extract, ModelFact};

use super::{add_credit_reading, quota_reading_from_entry, read_credit_pools, ClassContext, Fence};
use striatum_store::FenceRecheck;

pub(in crate::account_selection) struct AllowanceBlocks<'a> {
    pub fences: &'a [Fence],
    pub rechecks: &'a [FenceRecheck],
    pub principal: Option<&'a str>,
    pub admission_id: Option<&'a str>,
    pub size_class: Option<i64>,
    pub at_limit_opened_at: Option<i64>,
    /// Quota exhaustion reported by the authenticated runner for its account,
    /// with a provider reset only if known.
    pub continuation_wall: Option<(&'a str, Option<i64>)>,
}

#[derive(Clone, Copy)]
pub(in crate::account_selection) struct LoginAllowance {
    pub state: AllowanceState,
    pub reading_retry_at_ms: Option<i64>,
    /// Kept separate from quota evidence: a pause can be rechecked without a provider reset.
    pub transient_pause: Option<TransientPause>,
    pub needs_probe: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::account_selection) struct TransientPause {
    pub retry_at_ms: i64,
    pub scoped: bool,
}

pub(in crate::account_selection) fn covered_recovery_probe(origin: &FenceRecheck) -> bool {
    !origin.quota && origin.kind == "transient_route"
}

impl ClassContext {
    /// Ask about the allowance of one already-covered serving login before
    /// merging account views. Ordinary eligibility and the allocator's final
    /// paid-credit flag still have to be checked.
    #[cfg(test)]
    pub(crate) fn nothing_extra_allowance(
        &self,
        row: &ListedCredential,
        fact: &ModelFact,
        pool: Option<&str>,
        allocation: &AllocationContext,
    ) -> AllowanceState {
        self.nothing_extra_allowance_with(
            row,
            fact,
            pool,
            allocation,
            &AllowanceBlocks {
                fences: self
                    .fences
                    .get(&fact.provider_id)
                    .map_or(&[], Vec::as_slice),
                rechecks: &self.rechecks,
                principal: None,
                admission_id: None,
                size_class: None,
                at_limit_opened_at: self.opened.at_limit_opened_at,
                continuation_wall: None,
            },
        )
        .state
    }

    pub(in crate::account_selection) fn nothing_extra_allowance_with(
        &self,
        row: &ListedCredential,
        fact: &ModelFact,
        pool: Option<&str>,
        allocation: &AllocationContext,
        standing: &AllowanceBlocks<'_>,
    ) -> LoginAllowance {
        let provider = &fact.provider_id;
        let model = &fact.model_id;
        let account = self.account_id(row);
        let capacity = fact.route_id().capacity().legacy_capacity_key();
        let policy = self.config.allocator_policy_ref(provider);
        let model_pools = self.config.quota_model_pools_ref();
        // An explicitly credential-bound reading cannot speak for its sibling.
        // A catalog alias also cannot borrow a different provider's reading.
        // Keep old readings here: a full window can outlive its reading's age.
        let source = self.latest_route_reading(row, fact, &capacity, |reading| {
            let entry = &reading.reading.entry;
            entry
                .get("credentialRef")
                .is_none_or(|value| value.is_null() || value.as_str() == Some(row.id.as_str()))
                && reading
                    .reading
                    .routing_provider()
                    .is_none_or(|vendor| vendor == provider)
        });
        let entry = source.and_then(|source| source.decoded.as_ref());
        let reading = entry.and_then(|entry| {
            quota_reading_from_entry(entry, account, Some(&capacity), model_pools)
        });
        let topology_complete = entry
            .and_then(|entry| entry.usage.as_ref())
            .is_some_and(|usage| {
                quota_extract::account_pool_windows_complete(usage, &capacity, model_pools)
            });
        let credit = allowance_credit(account, source.map(|source| &source.reading.entry));
        let allowance = AllowanceEvidence {
            account_id: account,
            model,
            pool: pool.or_else(|| quota_extract::antigravity_pool_for_capacity(&capacity)),
            reading: reading.as_ref(),
            topology_complete,
            credit: &credit,
            // These are the original fences, not the allocator's list after
            // due probes have been let through.
            fences: standing.fences,
            other_blocks: &[],
        };
        let mut blocks = Vec::new();
        if allocation.project_nonpayable {
            if let Some(credit) = self.payable_bought_credit(row, fact) {
                // The plan still covers the route, but its next request would
                // pay. Keep the known plan reset instead of reporting no coverage.
                blocks.push(credit.plan_pays_again_at);
            }
        }
        if let Some((_, reset)) = standing.continuation_wall.filter(|(id, _)| *id == account) {
            blocks.push(reset);
        }
        let login = (provider.clone(), row.id.clone());
        let index = self.block_index();
        if row.condition.is_some()
            || index.refusals.contains(&login)
            || index
                .eligibility
                .get(&login)
                .into_iter()
                .flatten()
                .any(|&i| {
                    let entry = &self.eligibility[i];
                    entry.model.is_empty() || entry.model == *model
                })
        {
            blocks.push(None);
        }
        let current_room = allowance.has_current_room(self.now_ms, policy);
        let observed = reading.as_ref().and_then(|reading| reading.observed_at_ms);
        let newer_room = |block| current_room && observed.is_some_and(|at| at > block);
        let mut cleared_quota = standing.fences.iter().any(|fence| {
            fence.account_id == account
                && fence.applies_to(
                    model,
                    policy.family_for_model(model),
                    allowance.pool,
                    &policy.model_pools,
                )
                && newer_room(fence.observed_at_ms)
                && striatum_core::accounts::block_end(fence, reading.as_ref(), self.now_ms, policy)
                    .is_some()
        });
        let mut transient_pause = None;
        let mut needs_probe = false;
        for origin in standing.rechecks {
            // Account quota blocks are represented by the fences above.
            if origin.kind == "account"
                || !origin.applies_to_probe_route(Some(fact.route_id()))
                || !self.origin_applies_with(standing.fences, origin, provider, account, &row.id, model)
                || origin.principal.as_deref().is_some_and(|principal| Some(principal) != standing.principal)
                || origin.admission_id.as_deref().is_some_and(|id| Some(id) != standing.admission_id)
                || origin.size_class.is_some_and(|size| Some(size) != standing.size_class)
                // Principal exclusions are checked by the allocator with both
                // the runner and Vault roster digests, unlike a probe clock.
                || origin.kind == "principal"
            {
                continue;
            }
            // Passing the probe deadline does not recover the login. For a
            // quota origin, require both the existing clearing rule and a
            // current reading of this login that is newer than the block.
            if origin.quota
                && newer_room(origin.evidence_at)
                && self.origin_recovered(origin, account)
            {
                cleared_quota = true;
                continue;
            }
            if covered_recovery_probe(origin) || (!origin.quota && origin.kind == "observation") {
                let retry_at = origin.due_at();
                if retry_at > self.now_ms {
                    transient_pause = transient_pause.max(Some(TransientPause {
                        retry_at_ms: retry_at,
                        scoped: origin.kind == "transient_route",
                    }));
                } else {
                    needs_probe |= covered_recovery_probe(origin);
                }
                continue;
            }
            blocks.push(origin.reset_check_at.filter(|_| origin.quota));
        }
        // A saved-reset opening carries no evidence of recovery on its own.
        if allocation.at_limit.contains(account)
            && !cleared_quota
            && !standing.at_limit_opened_at.is_some_and(newer_room)
        {
            blocks.push(None);
        }
        let mut state = AllowanceEvidence {
            other_blocks: &blocks,
            ..allowance
        }
        .evaluate(self.now_ms, policy);
        let pause_with_room = transient_pause.filter(|_| state == AllowanceState::Eligible);
        if let Some(pause) = transient_pause {
            state = match state {
                AllowanceState::Eligible => AllowanceState::Blocked { reset_at_ms: None },
                AllowanceState::Blocked {
                    reset_at_ms: Some(reset),
                } => AllowanceState::Blocked {
                    reset_at_ms: Some(reset.max(pause.retry_at_ms)),
                },
                other => other,
            };
        }
        let reading_retry_at_ms = (state == AllowanceState::Unknown && !self.quota_module_absent)
            .then(|| {
                let interval = crate::account_quota::ACCOUNT_REFRESH_INTERVAL.as_millis() as i64;
                // A completely empty reply with no provider declarations
                // leaves the same account snapshot as before the first poll.
                let unseen_poll = self.quota.readings.completeness.is_empty()
                    && self.quota.readings.readings.is_empty();
                // A healthy reading may need replacing when it ages out or
                // when a window it measured has just reset.
                let recent = self.now_ms.saturating_sub(interval);
                let just_aged = entry.is_some_and(|entry| {
                    entry.error.is_none() && entry.error_class.is_none() && entry.stale.is_none()
                }) && match (AllowanceEvidence {
                    fences: &[],
                    ..allowance
                })
                .evaluate(recent, policy)
                {
                    AllowanceState::Eligible => true,
                    AllowanceState::Blocked {
                        reset_at_ms: Some(at),
                    } => {
                        at <= self.now_ms
                            && observed
                                .is_some_and(|at| recent.saturating_sub(at) < policy.full_band_ms)
                    }
                    _ => false,
                };
                let delay = if self.quota.last_insula_error.is_none() && (unseen_poll || just_aged)
                {
                    3_000
                } else {
                    60_000
                };
                self.now_ms.saturating_add(delay)
            });
        LoginAllowance {
            state,
            reading_retry_at_ms,
            transient_pause: pause_with_room,
            needs_probe,
        }
    }
}

fn allowance_credit(account: &str, entry: Option<&Value>) -> AllocationContext {
    let mut context = AllocationContext::default();
    if let Some(entry) = entry {
        let (credit, unreadable_pool) = read_credit_pools(entry);
        // A known-off pool cannot prove that another unreadable pool is off.
        if let Some(credit) = credit.filter(|credit| credit.spendable || !unreadable_pool) {
            add_credit_reading(&mut context, account, entry, credit);
        }
    }
    context
}

#[cfg(test)]
#[path = "allowance_tests.rs"]
mod tests;
