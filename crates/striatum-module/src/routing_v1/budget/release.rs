use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use std::sync::atomic::{AtomicBool, Ordering};
use striatum_core::route_state_store::{RouteStateResult, RouteStateStoreError};
use striatum_store::{
    AccountCommandKind, KeySearchChange, ReleaseExclusion, SearchRevision, SqliteRouteStateStore,
};
use tokio::sync::{oneshot, OwnedMutexGuard};

use crate::account_state::ReleaseWrite;

use super::{
    key_search,
    pending_cards::PendingCard,
    record_writer,
    return_hold::{Exposure, ReturnHold},
    same_hold, transport, Allowed, Budget, BudgetHold, Caller, End, Key, Proposal, Reached,
    Refusal, State, VerdictRequest,
};

// An unused Tracker reservation expires after 30 minutes. A retained question
// or a reservation with a later reported expiry can keep the exclusion longer.
const RELEASE_EXCLUSION_GRACE_MS: i64 = 30 * 60_000;

pub(crate) struct LapsedGrant {
    pub(crate) key: Key,
    pub(crate) hold: BudgetHold,
}

#[derive(Debug, Default)]
pub(super) struct Releases {
    queued: HashSet<Key>,
    extending: HashMap<Key, usize>,
    // A hold returned on the old terms is not proof of permission for new
    // ones, even if cleanup couldn't commit its exclusion.
    approved: HashMap<Key, ApprovedTerms>,
    never_sent: HashMap<Key, u64>,
    prune_proofs_at_ms: u64,
}

impl Releases {
    fn remember_proof(&mut self, identity: &Key, hold: &ReturnHold) {
        if hold.exposure != Exposure::NeverSent {
            return;
        }
        let now = crate::now_ms();
        if now >= self.prune_proofs_at_ms {
            self.never_sent.retain(|_, expiry| *expiry > now);
            self.prune_proofs_at_ms = now.saturating_add(60_000);
        }
        // Exclusion records don't store this proof. Keep it for retries in
        // this process, for at least as long as an undated hold can be open.
        let expiry = hold
            .hold
            .expires_at_ms
            .saturating_add(key_search::RETURN_EXPIRY_GRACE_MS)
            .max(now.saturating_add(key_search::UNKNOWN_HOLD_LIFETIME_MS));
        self.never_sent.insert(identity.clone(), expiry);
    }

    fn retry(&self, hold: BudgetHold) -> ReturnHold {
        let exposure = if self
            .never_sent
            .get(&key(hold.owner(), &hold.hold_id))
            .is_some_and(|expiry| *expiry > crate::now_ms())
        {
            Exposure::NeverSent
        } else {
            Exposure::MayHaveBeenSent
        };
        ReturnHold::new(hold, exposure)
    }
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
    #[cfg(test)]
    pub(in crate::routing_v1) fn knows_hold_for_test(&self, hold: &BudgetHold) -> bool {
        self.0.lock().unwrap().hold_known(hold)
    }

    pub(crate) async fn return_lapsed(&self, store: &SqliteRouteStateStore, lapsed: LapsedGrant) {
        self.end_run(
            store,
            lapsed.key,
            End::Unused {
                named: Some(lapsed.hold.clone()),
                placed: Some(lapsed.hold),
            },
        )
        .await;
    }
    /// Give back the unused holds that can be attributed to an ending run.
    ///
    /// A recovered hold known only from the spending records expires unused
    /// without a charge. Its record cannot prove that a renewal or later step
    /// has not taken it over, so returning it could close a live reservation.
    ///
    /// Whether anything was withdrawn or given back.
    pub(crate) async fn end_run(
        &self,
        store: &striatum_store::SqliteRouteStateStore,
        original: Key,
        end: End,
    ) -> bool {
        if !matches!(end, End::Unknown) {
            self.0.lock().unwrap().note_end(&original, end.named());
        }
        // An unknown admission may be granted while cancellation waits here.
        // In that case the grant owns the hold until its own end.
        let turn = Arc::new(self.flight(&original).lock_owned().await);
        let runner_released = matches!(end, End::RunnerReleased)
            || (matches!(end, End::Unknown)
                && crate::account_state::open_preflight_admission(
                    store,
                    &original.0,
                    &original.1,
                    crate::now_ms() as i64,
                )
                .ok()
                .flatten()
                .is_some_and(|row| {
                    row.started_at.is_none()
                        && crate::account_selection::other_key::is_runner_grant(&row.reply_json)
                }));
        let (cards, hold, recovered_from, superseded) = {
            let mut state = self.0.lock().unwrap();
            let superseded = if matches!(end, End::Unknown) {
                Vec::new()
            } else {
                state.note_end(&original, end.named());
                state.unsaved_holds.remove(&original);
                state.paid_recoveries.remove(&original);
                if state
                    .holds
                    .get(&original)
                    .is_some_and(|known| known.hold.expires_at_ms <= crate::now_ms())
                {
                    state.holds.remove(&original);
                }
                state.superseded_holds.take(&original, &end)
            };
            let recovered_from = state
                .holds
                .get(&original)
                .and_then(|run| Some((run.recovered_from.clone()?, run.hold.clone())));
            // A pending extension identifies the owner of the run's hold even
            // after its card is no longer useful for withdrawal.
            let pending_extension = state
                .holds
                .get(&original)
                .filter(|_| matches!(end, End::Used { .. }))
                .and_then(|run| {
                    state
                        .continuation_pending
                        .get(&original)
                        .into_iter()
                        .chain(state.standing.get(&original))
                        .chain(
                            state
                                .standing_by_run
                                .get(&original)
                                .into_iter()
                                .flatten()
                                .filter_map(|admission| state.standing.get(admission)),
                        )
                        .find(|pending| {
                            pending.owner == run.hold.owner()
                                && pending.terms.request.hold_id.as_ref() == Some(&run.hold.hold_id)
                        })
                        .map(|_| run.hold.clone())
                });
            state.forget_standing(&original);
            if let Some(admissions) = state.standing_by_run.remove(&original) {
                for admission in admissions {
                    state.standing.remove(&admission);
                }
            }
            state.continuation_pending.remove(&original);
            state.kept_questions.end(&original);
            state.refused.retain(|admission, refused| {
                *admission != original && refused.run.as_ref() != Some(&original)
            });
            state.pending_cards.forget_expired(crate::now_ms());
            state.disputes.run_ended(&original);
            let asked_for_run = state.pending_cards.admissions_asking_for(&original);
            let mut cards: Vec<_> = state.pending_cards.take(&original).into_iter().collect();
            for admission in asked_for_run {
                state.forget_standing(&admission);
                cards.extend(state.pending_cards.take(&admission));
            }
            let hold = if runner_released {
                state.holds.remove(&original);
                None
            } else if matches!(end, End::Unknown) {
                None
            } else if matches!(end, End::Unused { .. }) {
                let ended = state.holds.remove(&original);
                match (ended, end) {
                    (Some(ended), _) => {
                        // A renewal or reassignment may have been admitted on
                        // this hold already, and its run can go on. Then giving
                        // the hold back becomes the task of that one's end.
                        let heir = state
                            .holds
                            .values_mut()
                            .find(|run| same_hold(&run.hold, &ended.hold));
                        match heir {
                            Some(heir) => {
                                heir.placed_by = heir.placed_by.take().or(ended.placed_by);
                                heir.run_owned = true;
                                None
                            }
                            None => ended.placed_by.map(|_| (ended.hold, ended.run_owned)),
                        }
                    }
                    // Routing was restarted since the grant. Only its issuing
                    // module can give back the hold named in the stored answer.
                    (
                        None,
                        End::Unused {
                            placed: Some(hold), ..
                        },
                    ) if hold.expires_at_ms > crate::now_ms()
                        && !superseded.iter().any(|old| same_hold(&old.hold, &hold))
                        && !state.holds.values().any(|run| same_hold(&run.hold, &hold)) =>
                    {
                        Some((hold, false))
                    }
                    _ => None,
                }
            } else {
                let hold = state
                    .holds
                    .get(&original)
                    .and_then(|run| {
                        cards
                            .iter()
                            .find(|(_, card)| {
                                card.owner == run.hold.owner()
                                    && card.hold_id.as_ref() == Some(&run.hold.hold_id)
                            })
                            .map(|_| run.hold.clone())
                    })
                    .or(pending_extension);
                if hold.is_some() {
                    state.holds.remove(&original);
                }
                // Keep a known hold that the runner was told about. A later
                // unused end may name the same hold, which the runner owns.
                hold.or_else(|| {
                    state
                        .take_unannounced(&original, end.named())
                        .map(|ended| ended.hold)
                })
                .map(|hold| (hold, true))
            };
            let superseded = superseded
                .into_iter()
                .filter(|old| {
                    !state.disputes.contains(&original, old.hold.owner())
                        && hold
                            .as_ref()
                            .is_none_or(|(hold, _)| !same_hold(hold, &old.hold))
                        && state
                            .holds
                            .values()
                            .all(|run| !same_hold(&run.hold, &old.hold))
                })
                .collect::<Vec<_>>();
            (
                cards,
                hold.filter(|(hold, _)| !state.disputes.contains(&original, hold.owner())),
                recovered_from,
                superseded,
            )
        };
        let mut returned = false;
        if let Some((hold, run_owned)) = hold {
            let endpoint = recovered_from
                .filter(|(_, recovered)| same_hold(recovered, &hold))
                .map(|(endpoint, _)| endpoint);
            returned = if run_owned {
                self.release_run_hold(store, &turn, &original.0, endpoint, &hold)
                    .await
            } else {
                match self
                    .exclude_unused(
                        store,
                        &turn,
                        &original,
                        &original.1,
                        endpoint,
                        ReturnHold::new(hold, Exposure::MayHaveBeenSent),
                        None,
                    )
                    .await
                {
                    Ok(Some(receipt)) => receipt.await.unwrap_or(false),
                    _ => false,
                }
            };
        }
        for old in superseded.into_iter().filter(|_| !runner_released) {
            returned |= self
                .release_run_hold(store, &turn, &original.0, Some(old.endpoint), &old.hold)
                .await;
        }
        let withdrawn = self.withdraw_cards(store, &turn, &original, cards).await;
        self.cancel_key_search(store, &turn, &original).await;
        withdrawn || returned
    }

    /// Give a hold back, unless the Spending Tracker said that it was placed for
    /// other terms than routing asked for.
    async fn give_back(&self, previous: Option<transport::Endpoint>, hold: &ReturnHold) -> bool {
        let owner = hold.hold.owner();
        if self
            .0
            .lock()
            .unwrap()
            .disputes
            .covers_hold(owner, &hold.hold.hold_id)
        {
            return false;
        }
        let endpoint = self
            .1
            .endpoint_for(owner)
            .or_else(|| previous.filter(|endpoint| endpoint.module() == owner));
        match endpoint {
            Some(endpoint) => self.1.release(endpoint, hold).await,
            None => false,
        }
    }

    pub(super) async fn close_search(
        &self,
        store: &SqliteRouteStateStore,
        turn: &Arc<OwnedMutexGuard<()>>,
        original: &Key,
        expected: SearchRevision,
        unused: Option<(&ReturnHold, Option<ApprovedTerms>)>,
    ) -> RouteStateResult<()> {
        let returning = unused.and_then(|(return_hold, terms)| {
            let return_hold = return_hold.clone().checked(store, original);
            let hold = &return_hold.hold;
            let identity = key(hold.owner(), &hold.hold_id);
            let mut state = self.0.lock().unwrap();
            if state.hold_known(hold)
                || state.releases.extending.contains_key(&identity)
                || state.release_excluded(store, &identity.0, &identity.1)
                || state.disputes.covers_hold(&identity.0, &identity.1)
            {
                return None;
            }
            if let Some(terms) = terms {
                state
                    .releases
                    .approved
                    .entry(identity.clone())
                    .or_insert(terms);
            }
            state.releases.queued.insert(identity.clone());
            Some((
                RunReturn {
                    budget: self.clone(),
                    identity,
                },
                return_hold,
            ))
        });
        // Close the question and exclude its unused hold in one writer command.
        let change = KeySearchChange::Close {
            expected,
            hold_id: returning
                .as_ref()
                .map(|(_, hold)| hold.hold.hold_id.clone()),
            hold_expires_at_ms: returning.as_ref().map(|(_, hold)| hold.hold.expires_at_ms),
        };
        key_search::write(
            store,
            turn,
            original.clone(),
            change,
            crate::now_ms() as i64,
        )
        .await?;
        if let Some((guard, hold)) = &returning {
            let saved = crate::account_state::published_spending_records(store)
                .and_then(|records| {
                    records.key_search_return(original).map(|row| {
                        row.issuer == guard.identity.0 && row.hold_id == guard.identity.1
                    })
                })
                .unwrap_or(false);
            let mut state = self.0.lock().unwrap();
            state.releases.approved.remove(&guard.identity);
            if saved {
                state.releases.remember_proof(&guard.identity, hold);
            }
        }
        Ok(())
    }

    pub(super) async fn return_excluded_search_hold(
        &self,
        issuer: &str,
        id: &str,
        previous: Option<transport::Endpoint>,
    ) -> bool {
        let identity = key(issuer, id);
        if !self
            .0
            .lock()
            .unwrap()
            .releases
            .queued
            .insert(identity.clone())
        {
            return false;
        }
        let _returning = RunReturn {
            budget: self.clone(),
            identity,
        };
        let hold = self
            .0
            .lock()
            .unwrap()
            .releases
            .retry(BudgetHold::new(id.to_owned(), 0).with_owner(issuer));
        self.give_back(previous, &hold).await
    }

    /// Whether the Spending Tracker took any of the cards back. One that was
    /// answered already stays as it is.
    async fn withdraw_cards(
        &self,
        store: &striatum_store::SqliteRouteStateStore,
        turn: &Arc<tokio::sync::OwnedMutexGuard<()>>,
        original: &Key,
        cards: Vec<(String, PendingCard)>,
    ) -> bool {
        let mut any = false;
        let mut withdrawn = HashSet::new();
        let durable = self.0.lock().unwrap().approvals.take_cleanup(original);
        let cards = cards
            .into_iter()
            .map(|(request, card)| (card.owner, request, card.expires_at_ms))
            .chain(durable);
        for (owner, request_id, expires_at_ms) in cards {
            let placement = (original.0.clone(), request_id.clone());
            if self.0.lock().unwrap().disputes.contains(&placement, &owner)
                || !withdrawn.insert((owner.clone(), request_id.clone()))
            {
                continue;
            }
            if self
                .withdraw_approval(store, turn, &original.0, &owner, &request_id, expires_at_ms)
                .await
            {
                crate::logging::info_operator(format!(
                    "[striatum] withdrew spending card for request {request_id:?}"
                ));
                any = true;
            }
        }
        any
    }

    /// Forget the question of `original` and withdraw its cards.
    pub(super) async fn withdraw_question(
        &self,
        store: &striatum_store::SqliteRouteStateStore,
        turn: &Arc<tokio::sync::OwnedMutexGuard<()>>,
        original: &Key,
    ) {
        let cards = {
            let mut state = self.0.lock().unwrap();
            state.forget_standing(original);
            if let Some(refused) = state.refused.get_mut(original) {
                refused.limit.card_id = None;
            }
            state.pending_cards.forget_expired(crate::now_ms());
            state.pending_cards.take(original)
        };
        self.withdraw_cards(store, turn, original, cards.into_iter().collect())
            .await;
    }

    /// Give back the hold of a request that starts again and doesn't ask.
    pub(crate) async fn abandon(
        &self,
        store: &striatum_store::SqliteRouteStateStore,
        reached: Reached,
        caller: &Caller,
    ) -> Result<(), Refusal> {
        self.release_unused(store, &reached.turn, &reached.original, reached.allowed)
            .await
            .map_err(|error| self.release_refusal(&reached.original, caller, Some(error)))
    }

    pub(super) async fn release_unused(
        &self,
        store: &striatum_store::SqliteRouteStateStore,
        turn: &Arc<tokio::sync::OwnedMutexGuard<()>>,
        original: &Key,
        allowed: Option<Box<Allowed>>,
    ) -> striatum_core::route_state_store::RouteStateResult<()> {
        if let Some(mut allowed) = allowed {
            let resolved = match allowed.resolution.take() {
                Some(resolution) => self.save_resolution(store, turn, resolution).await,
                None => Ok(()),
            };
            if !allowed.releasable {
                if let Some(run) = &allowed.recovery_run {
                    self.save_run_hold(
                        store,
                        turn,
                        run,
                        original,
                        &allowed.hold.hold,
                        allowed.watch.as_ref(),
                    )
                    .await?;
                }
                return resolved;
            }
            let terms = ApprovedTerms::new(&allowed.proposal, &allowed.asked, allowed.unpriced);
            self.exclude_unused(
                store,
                turn,
                original,
                &allowed.asked.request_id,
                Some(allowed.endpoint),
                allowed.hold,
                Some(terms),
            )
            .await?;
            resolved?;
        }
        Ok(())
    }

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
                let retry = self.0.lock().unwrap().releases.retry(hold.clone());
                self.give_back(Some(endpoint.clone()), &retry).await;
            }
            return Some(self.release_refusal(original, caller, None));
        }
        if obsolete {
            // Retry saving the exclusion, keeping the terms of the first allow.
            if !unused {
                return Some(self.release_refusal(original, caller, None));
            }
            let retry = self.0.lock().unwrap().releases.retry(hold.clone());
            let error = self
                .exclude_unused(
                    store,
                    turn,
                    original,
                    &request.request_id,
                    Some(endpoint.clone()),
                    retry,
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
        hold: ReturnHold,
        terms: Option<ApprovedTerms>,
    ) -> RouteStateResult<Option<oneshot::Receiver<bool>>> {
        let identity = key(hold.hold.owner(), &hold.hold.hold_id);
        let initialized = crate::account_state::initialize(store);
        let hold = hold.checked(store, original);
        let hold_expiry = i64::try_from(hold.hold.expires_at_ms).unwrap_or(i64::MAX);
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
            if state.hold_known(&hold.hold)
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
            state.releases.remember_proof(&identity, &hold);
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
                    if matches!(result, Ok(ReleaseWrite::InUse)) {
                        state.releases.never_sent.remove(&settled_identity);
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
                return self
                    .give_back(
                        endpoint,
                        &ReturnHold::new(hold.clone(), Exposure::MayHaveBeenSent),
                    )
                    .await;
            }
        }
        false
    }
}
