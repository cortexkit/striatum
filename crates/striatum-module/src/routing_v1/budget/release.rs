use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use std::sync::atomic::{AtomicBool, Ordering};
use striatum_core::route_state_store::{RouteStateResult, RouteStateStoreError};
use striatum_store::{AccountCommandKind, ReleaseExclusion, SqliteRouteStateStore};
use tokio::sync::{oneshot, OwnedMutexGuard};

use crate::account_state::ReleaseWrite;

use super::{
    record_writer, same_hold, transport, Budget, BudgetHold, Caller, Key, Proposal, Refusal, State,
    VerdictRequest,
};

// An unused Tracker reservation expires after 30 minutes. A retained question
// or a reservation with a later reported expiry can keep the exclusion longer.
const RELEASE_EXCLUSION_GRACE_MS: i64 = 30 * 60_000;

#[derive(Debug, Default)]
pub(super) struct Releases {
    queued: HashSet<Key>,
    extending: HashMap<Key, usize>,
    // A hold returned on the old terms is not proof of permission for new
    // ones, even if cleanup couldn't commit its exclusion.
    approved: HashMap<Key, ApprovedTerms>,
}

/// A managed verdict can open a channel or resend before returning. Without
/// this pin, an extension could send a hold that cleanup marked while the SDK
/// was waiting, particularly if its cached expiry passed meanwhile.
pub(super) struct ExtensionPin {
    budget: Budget,
    identity: Key,
}

impl Drop for ExtensionPin {
    fn drop(&mut self) {
        let mut state = self.budget.0.lock().unwrap();
        let extending = &mut state.releases.extending;
        let count = extending
            .get_mut(&self.identity)
            .expect("an extension is pinned until it returns");
        *count -= 1;
        if *count == 0 {
            extending.remove(&self.identity);
        }
    }
}

struct RunReturn {
    budget: Budget,
    identity: Key,
}

impl Drop for RunReturn {
    fn drop(&mut self) {
        self.budget
            .0
            .lock()
            .unwrap()
            .releases
            .queued
            .remove(&self.identity);
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct ApprovedTerms {
    account: String,
    tier: Option<String>,
    on_credit: bool,
    uses_paid_credits: bool,
    paid_extra: bool,
    asked: VerdictRequest,
    omitted: bool,
}

impl ApprovedTerms {
    pub(super) fn new(proposal: &Proposal, request: &VerdictRequest, omitted: bool) -> Self {
        let mut asked = request.clone();
        asked.request_id.clear();
        asked.decision_id = None;
        asked.card = None;
        asked.hold_id = None;
        asked.strict_placement = None;
        Self {
            account: proposal.account_id.clone(),
            tier: proposal.chosen_tier.clone(),
            on_credit: proposal.on_credit,
            uses_paid_credits: proposal.uses_paid_credits,
            paid_extra: proposal.paid_extra,
            asked,
            omitted,
        }
    }
}

fn key(issuer: &str, hold_id: &str) -> Key {
    (issuer.to_owned(), hold_id.to_owned())
}

/// A grant may be ahead of an exclusion whose mark is already visible in
/// Budget. Only the writer's working copy orders the grant against that write.
#[derive(Clone, Debug)]
pub(super) struct CommitHoldCheck {
    issuer: String,
    returned: Option<String>,
    extended: Option<String>,
    spend_check_wait: bool,
    rejected: Arc<AtomicBool>,
}

impl CommitHoldCheck {
    pub(super) fn new(
        issuer: &str,
        returned: Option<&str>,
        extended: Option<&str>,
        spend_check_wait: bool,
    ) -> Option<Self> {
        (returned.is_some() || extended.is_some()).then(|| Self {
            issuer: issuer.to_owned(),
            returned: returned.map(str::to_owned),
            extended: extended.map(str::to_owned),
            spend_check_wait,
            rejected: Arc::default(),
        })
    }

    pub(super) fn rejected(&self) -> bool {
        self.rejected.load(Ordering::Relaxed)
    }

    pub(super) fn reset(&self) {
        self.rejected.store(false, Ordering::Relaxed);
    }

    pub(super) fn run(
        &self,
        tx: &crate::account_state::AccountCommand<'_>,
    ) -> Result<(), super::AdmissionError> {
        if self.excluded(tx)? {
            self.rejected.store(true, Ordering::Relaxed);
            return Err(super::AdmissionError::Refusal(
                super::spending_owner_changed(self.spend_check_wait),
            ));
        }
        Ok(())
    }

    pub(super) fn excluded(
        &self,
        tx: &crate::account_state::AccountCommand<'_>,
    ) -> striatum_core::route_state_store::RouteStateResult<bool> {
        for id in self.returned.iter().chain(&self.extended) {
            if tx.release_is_excluded(&self.issuer, id)? {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

impl State {
    pub(super) fn release_excluded(
        &self,
        store: &SqliteRouteStateStore,
        issuer: &str,
        hold_id: &str,
    ) -> bool {
        let key = key(issuer, hold_id);
        self.releases.queued.contains(&key)
            || crate::account_state::published_spending_records(store)
                .is_some_and(|records| records.release_is_excluded(issuer, hold_id))
    }

    pub(super) fn obsolete_terms(
        &self,
        issuer: &str,
        hold_id: &str,
        terms: Option<&ApprovedTerms>,
    ) -> bool {
        self.releases
            .approved
            .get(&key(issuer, hold_id))
            .is_some_and(|approved| Some(approved) != terms)
    }

    fn hold_known(&self, hold: &BudgetHold) -> bool {
        self.holds
            .values()
            .any(|known| same_hold(&known.hold, hold))
            || self
                .unsaved_holds
                .values()
                .any(|known| same_hold(known, hold))
            || self.provisional_hold(hold)
            || self.superseded_holds.contains(hold)
    }
}

impl Budget {
    pub(super) fn pin_extension(
        &self,
        store: &SqliteRouteStateStore,
        issuer: &str,
        hold: &str,
    ) -> Option<ExtensionPin> {
        let mut state = self.0.lock().unwrap();
        if state.release_excluded(store, issuer, hold) {
            return None;
        }
        let identity = key(issuer, hold);
        *state
            .releases
            .extending
            .entry(identity.clone())
            .or_default() += 1;
        Some(ExtensionPin {
            budget: self.clone(),
            identity,
        })
    }

    pub(super) fn release_refusal(
        &self,
        original: &Key,
        caller: &Caller,
        error: Option<RouteStateStoreError>,
    ) -> Refusal {
        match error {
            Some(error) => self.approval_save_failed(original, caller, error),
            None => self.approval_owner_changed(original, caller),
        }
    }

    pub(super) async fn refuse_released_allow(
        &self,
        store: &SqliteRouteStateStore,
        turn: &Arc<OwnedMutexGuard<()>>,
        original: &Key,
        caller: &Caller,
        endpoint: &transport::Endpoint,
        request: &VerdictRequest,
        hold: &BudgetHold,
        terms: &ApprovedTerms,
        unused: bool,
    ) -> Option<Refusal> {
        let (excluded, obsolete) = {
            let state = self.0.lock().unwrap();
            (
                state.release_excluded(store, hold.owner(), &hold.hold_id),
                state.obsolete_terms(hold.owner(), &hold.hold_id, Some(terms)),
            )
        };
        if excluded {
            // A committed exclusion is not proof of delivery. The same issuer
            // reoffering the unused hold for the same request can be answered
            // with another return, but the hold still cannot authorize a grant.
            if unused
                && request.hold_id.is_none()
                && (hold.expires_at_ms == 0 || hold.expires_at_ms > crate::now_ms())
                && crate::account_state::published_spending_records(store).is_some_and(|records| {
                    records
                        .exclusions()
                        .get(&key(hold.owner(), &hold.hold_id))
                        .is_some_and(|row| {
                            row.principal == original.0 && row.request_id == request.request_id
                        })
                })
            {
                self.give_back(Some(endpoint.clone()), hold).await;
            }
            return Some(self.release_refusal(original, caller, None));
        }
        if obsolete {
            // Retry saving the exclusion, keeping the terms of the first allow.
            if !unused {
                return Some(self.release_refusal(original, caller, None));
            }
            let error = self
                .exclude_unused(
                    store,
                    turn,
                    original,
                    &request.request_id,
                    Some(endpoint.clone()),
                    hold.clone(),
                    None,
                )
                .await
                .err();
            return Some(self.release_refusal(original, caller, error));
        }
        None
    }

    pub(super) async fn exclude_unused(
        &self,
        store: &SqliteRouteStateStore,
        turn: &Arc<OwnedMutexGuard<()>>,
        original: &Key,
        request_id: &str,
        endpoint: Option<transport::Endpoint>,
        hold: BudgetHold,
        terms: Option<ApprovedTerms>,
    ) -> RouteStateResult<Option<oneshot::Receiver<bool>>> {
        let identity = key(hold.owner(), &hold.hold_id);
        let initialized = crate::account_state::initialize(store);
        let hold_expiry = i64::try_from(hold.expires_at_ms).unwrap_or(i64::MAX);
        let mut row = ReleaseExclusion {
            issuer: identity.0.clone(),
            hold_id: identity.1.clone(),
            principal: original.0.clone(),
            request_id: request_id.to_owned(),
            admission_id: original.1.clone(),
            written_at_ms: 0,
            retain_until_ms: hold_expiry,
        };
        let (receipt, released) = oneshot::channel();
        let runtime = tokio::runtime::Handle::current();
        let budget = self.clone();
        let settled_identity = identity.clone();
        let job = {
            let mut state = self.0.lock().unwrap();
            if state.release_excluded(store, &identity.0, &identity.1) {
                return Ok(None);
            }
            if state.hold_known(&hold)
                || state.releases.extending.contains_key(&identity)
                || state.disputes.covers_hold(&identity.0, &identity.1)
            {
                return Ok(None);
            }
            // Remember the terms only when cleanup will try to exclude the
            // hold. A failed write must not permit reuse at a different price.
            if let Some(terms) = terms {
                state
                    .releases
                    .approved
                    .entry(identity.clone())
                    .or_insert(terms);
            }
            initialized?;
            state.releases.queued.insert(identity.clone());
            let job = record_writer::queue(
                store,
                AccountCommandKind::Release,
                turn,
                move |cmd| {
                    row.written_at_ms = cmd.now_ms();
                    row.retain_until_ms = hold_expiry
                        .max(row.written_at_ms.saturating_add(RELEASE_EXCLUSION_GRACE_MS));
                    cmd.exclude_unused_hold(&row)
                },
                move |result| {
                    let mut state = budget.0.lock().unwrap();
                    state.releases.queued.remove(&settled_identity);
                    // The writer can also find a grant that took the hold
                    // ahead of cleanup. In that case the hold isn't unused.
                    if result.is_ok() {
                        state.releases.approved.remove(&settled_identity);
                    }
                    drop(state);
                    if matches!(result, Ok(ReleaseWrite::Saved)) {
                        runtime.spawn(async move {
                            let _ = receipt.send(budget.give_back(endpoint, &hold).await);
                        });
                    }
                },
            );
            if job.is_err() {
                state.releases.queued.remove(&identity);
            }
            job?
        };
        let saved = job
            .await
            .map_err(|_| RouteStateStoreError::other("spending release writer did not settle"))??;
        Ok((saved == ReleaseWrite::Saved).then_some(released))
    }

    pub(super) async fn release_run_hold(
        &self,
        store: &SqliteRouteStateStore,
        turn: &Arc<OwnedMutexGuard<()>>,
        principal: &str,
        endpoint: Option<transport::Endpoint>,
        hold: &BudgetHold,
    ) -> bool {
        if crate::account_state::initialize(store).is_err() {
            return false;
        }
        let principal = principal.to_owned();
        let identity = key(hold.owner(), &hold.hold_id);
        let checked = identity.clone();
        let job = {
            let mut state = self.0.lock().unwrap();
            if state.hold_known(hold)
                || state.releases.extending.contains_key(&identity)
                || state.release_excluded(store, &identity.0, &identity.1)
            {
                return false;
            }
            // Another caller can ask the Tracker under the same wire request
            // ID. Block reoffers and extensions until the return settles.
            state.releases.queued.insert(identity.clone());
            record_writer::queue(
                store,
                AccountCommandKind::Release,
                turn,
                move |cmd| {
                    Ok(!cmd.hold_in_use(&principal, &checked.0, &checked.1)
                        && !cmd.release_is_excluded(&checked.0, &checked.1)?)
                },
                |_| {},
            )
        };
        let _returning = RunReturn {
            budget: self.clone(),
            identity,
        };
        if let Ok(job) = job {
            if matches!(job.await, Ok(Ok(true))) {
                #[cfg(test)]
                crate::account_selection::admission::run_after_roster_hook(&format!(
                    "return-run-hold:{}",
                    hold.hold_id,
                ));
                return self.give_back(endpoint, hold).await;
            }
        }
        false
    }
}
