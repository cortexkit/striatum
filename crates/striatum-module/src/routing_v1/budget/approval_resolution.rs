use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use cortexkit_role_budget::{Verdict, VerdictReply};
use serde_json::Value;
use striatum_core::route_state_store::{RouteStateResult, RouteStateStoreError};
use striatum_store::{
    AccountCommandKind, AccountTx, ApprovalIssuer, ApprovalIssuerKey, ContinuationCardRecord,
    SqliteRouteStateStore,
};
use tokio::sync::OwnedMutexGuard;

use super::{record_writer, Budget, State};
use crate::account_state::AccountCommand;
use crate::routing_v1::accounts::AdmissionError;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct CardIdentity {
    pub(crate) issuer: String,
    pub(crate) principal: String,
    pub(crate) card: String,
}

impl From<&ApprovalIssuerKey> for CardIdentity {
    fn from(key: &ApprovalIssuerKey) -> Self {
        Self {
            issuer: key.issuer.clone(),
            principal: key.principal.clone(),
            card: key.card_id.clone(),
        }
    }
}

pub(crate) fn recorded_card_replay(
    run: super::Key,
    saved: &striatum_store::V1Recorded,
) -> RouteStateResult<Option<ApprovalIssuerKey>> {
    let answer: Value = serde_json::from_str(&saved.answer_json)
        .map_err(|e| RouteStateStoreError::other(e.to_string()))?;
    let Some(card_id) = answer["detail"]["card_id"].as_str() else {
        return Ok(None);
    };
    if card_id.is_empty() {
        return Err(RouteStateStoreError::other("invalid saved approval card"));
    }
    let (principal, admission_id) = crate::routing_v1::accounts::recorded_admission_key(run)
        .ok_or_else(|| RouteStateStoreError::other("invalid saved approval admission key"))?;
    let question: Value = serde_json::from_str(&saved.body_json)
        .map_err(|e| RouteStateStoreError::other(e.to_string()))?;
    // Older answers predate the issuer field and could only come from astrocyte.
    let issuer = match question.get("routing_card_owner") {
        None => "astrocyte",
        Some(Value::String(owner)) if !owner.is_empty() => owner,
        _ => return Err(RouteStateStoreError::other("invalid saved approval issuer")),
    };
    Ok(Some(ApprovalIssuerKey {
        issuer: issuer.to_owned(),
        principal,
        admission_id,
        card_id: card_id.to_owned(),
    }))
}

fn replay_key(row: &ContinuationCardRecord) -> RouteStateResult<Option<ApprovalIssuerKey>> {
    recorded_card_replay(row.run.clone(), &row.recorded)
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ApprovalReplays {
    selections: BTreeMap<super::Key, ApprovalIssuerKey>,
    count: BTreeMap<ApprovalIssuerKey, usize>,
}

impl ApprovalReplays {
    pub(crate) fn contains(&self, key: &ApprovalIssuerKey) -> bool {
        self.count.contains_key(key)
    }

    pub(crate) fn insert(&mut self, principal: &str, selection: &str, key: ApprovalIssuerKey) {
        let selection = (principal.to_owned(), selection.to_owned());
        if let Some(old) = self.selections.insert(selection, key.clone()) {
            self.remove_card(&old);
        }
        *self.count.entry(key).or_default() += 1;
    }

    pub(crate) fn prune(
        &mut self,
        deleted: &[striatum_store::PrunedContinuation],
    ) -> Vec<ApprovalIssuerKey> {
        let mut last_replays = Vec::new();
        for row in deleted {
            if let Some(card) = self
                .selections
                .remove(&(row.principal.clone(), row.selection_id.clone()))
            {
                if self.remove_card(&card) {
                    last_replays.push(card);
                }
            }
        }
        last_replays
    }

    fn remove_card(&mut self, card: &ApprovalIssuerKey) -> bool {
        let count = self.count.get_mut(card).expect("each replay counts once");
        *count -= 1;
        if *count == 0 {
            self.count.remove(card);
            return true;
        }
        false
    }
}

pub(crate) fn load_card_replays(tx: &AccountTx<'_>) -> RouteStateResult<ApprovalReplays> {
    let mut replays = ApprovalReplays::default();
    for row in tx.continuation_card_history()? {
        match replay_key(&row) {
            Ok(Some(key)) => replays.insert(&row.run.0, &row.selection, key),
            Err(error) if row.started => return Err(error),
            Ok(None) | Err(_) => {}
        }
    }
    Ok(replays)
}

pub(super) fn backfill(
    store: &SqliteRouteStateStore,
    state: &mut State,
    spending_records: &striatum_store::SpendingRecords,
) -> RouteStateResult<()> {
    // Restore owns this state outright, before wrapping it in Budget's mutex.
    // It can wait for the account writer without holding the Budget lock.
    let mut missing = BTreeSet::new();
    for row in store.account_read(|tx| tx.continuation_card_history())? {
        if row.started {
            let Some(key) = replay_key(&row)? else {
                continue;
            };
            let records = spending_records.approvals();
            if !records.contains_key(&key)
                && !spending_records
                    .approvals_for_card(&key.issuer, &key.principal, &key.card_id)
                    .any(|row| row.resolved)
            {
                missing.insert(key);
            }
        }
    }
    if missing.is_empty() {
        return Ok(());
    }
    let rows = missing
        .into_iter()
        .map(|key| ApprovalIssuer {
            key,
            spending_request_id: None,
            run_admission_id: None,
            resolved: false,
        })
        .collect::<Vec<_>>();
    let writing = rows.clone();
    let saved = crate::account_writer::execute(store, AccountCommandKind::Repair, move |tx| {
        for row in &writing {
            tx.save_approval_issuer(row)?;
        }
        Ok(())
    })
    .is_ok();
    for row in rows {
        state.approvals.restore_missing(row, saved);
    }
    Ok(())
}

/// A cardless answer can only refer to the unchanged, unique card observed
/// at handoff. This records ownership evidence, not proof of delivery.
#[derive(Clone, Debug)]
pub(super) struct Stamp {
    principal: String,
    issuer: String,
    request: String,
    known: Option<(String, Arc<AtomicBool>)>,
}

impl Stamp {
    pub(super) fn same_card(&self, next: &Self) -> bool {
        match (&self.known, &next.known) {
            (None, None) => true,
            (Some((_, before)), Some((_, after))) => Arc::ptr_eq(before, after),
            _ => false,
        }
    }

    pub(super) fn new(
        principal: &str,
        issuer: &str,
        request: &str,
        known: Option<(String, Arc<AtomicBool>)>,
    ) -> Self {
        Self {
            principal: principal.into(),
            issuer: issuer.into(),
            request: request.into(),
            known,
        }
    }

    pub(super) fn resolution(
        self,
        budget: &Budget,
        explicit: Option<String>,
    ) -> Option<Resolution> {
        let card = explicit.clone().or_else(|| {
            let (card, stable) = self.known.as_ref()?;
            stable.load(Ordering::Relaxed).then(|| card.clone())
        })?;
        let identity = CardIdentity {
            principal: self.principal,
            issuer: self.issuer,
            card,
        };
        Some(Resolution {
            budget: budget.clone(),
            identity,
            request: self.request,
            unique: if explicit.is_none() {
                self.known.map(|(_, watch)| watch)
            } else {
                None
            },
            verdict: None,
            applied: Arc::default(),
        })
    }
}

#[derive(Clone, Debug)]
pub(super) struct Resolution {
    budget: Budget,
    identity: CardIdentity,
    request: String,
    unique: Option<Arc<AtomicBool>>,
    verdict: Option<VerdictSource>,
    applied: Arc<AtomicBool>,
}

#[derive(Clone, Debug)]
struct VerdictSource {
    endpoint: super::transport::Endpoint,
    generation: Option<u64>,
    hold: Option<String>,
}

impl Resolution {
    #[cfg(test)]
    pub(super) fn write(&self, tx: &mut AccountCommand<'_>) -> RouteStateResult<bool> {
        self.write_with_mode(tx, false)
    }

    pub(super) fn card(&self) -> &CardIdentity {
        &self.identity
    }
    pub(super) fn at_verdict(
        mut self,
        endpoint: &super::transport::Endpoint,
        generation: Option<u64>,
        hold: Option<String>,
    ) -> Self {
        self.verdict = Some(VerdictSource {
            endpoint: endpoint.clone(),
            generation,
            hold,
        });
        self
    }

    fn write_with_mode(
        &self,
        tx: &mut AccountCommand<'_>,
        nonblocking: bool,
    ) -> RouteStateResult<bool> {
        self.applied.store(false, Ordering::Relaxed);
        let state = self.budget.0.lock().unwrap();
        if let Some(source) = &self.verdict {
            let current = if nonblocking {
                self.budget
                    .1
                    .try_resolution_current(&source.endpoint, source.generation)
            } else {
                self.budget
                    .1
                    .resolution_current(&source.endpoint, source.generation)
            };
            if !current
                || match &source.hold {
                    Some(hold) => tx.release_is_excluded(&self.identity.issuer, hold)?,
                    None => false,
                }
            {
                return Ok(false);
            }
        }
        if self
            .unique
            .as_ref()
            .is_some_and(|watch| !watch.load(Ordering::Relaxed))
            || tx.card_resolved(&self.identity)?
        {
            return Ok(false);
        }
        let records = tx.spending_records()?;
        let cards = records
            .approvals_for_request(
                &self.identity.issuer,
                &self.identity.principal,
                &self.request,
            )
            .filter(|row| !row.resolved)
            .map(|row| row.key.card_id.as_str())
            .chain(state.approvals.request_cards(
                &self.identity.principal,
                &self.identity.issuer,
                &self.request,
            ));
        let mut known = false;
        for card in cards {
            if card == self.identity.card {
                known = true;
            } else if self.unique.is_some()
                && !tx.card_resolved(&CardIdentity {
                    card: card.to_owned(),
                    ..self.identity.clone()
                })?
            {
                return Ok(false);
            }
        }
        if !known {
            return Ok(false);
        }
        let keys: Vec<_> = records
            .approvals_for_card(
                &self.identity.issuer,
                &self.identity.principal,
                &self.identity.card,
            )
            .filter(|row| !row.resolved)
            .map(|row| row.key.clone())
            .collect();
        drop(records);
        for key in keys {
            let replay = tx.replays_card(&key)?;
            tx.resolve_approval_issuer(&key, replay)?;
        }
        tx.note_resolved_card(self.identity.clone());
        self.applied.store(true, Ordering::Relaxed);
        Ok(true)
    }

    pub(super) fn committed(&self) {
        if self.applied.load(Ordering::Relaxed) {
            let mut state = self.budget.0.lock().unwrap();
            state.approvals.resolved(&self.identity);
            state.pending_cards.remove_resolved(&self.identity);
            let cleared = state
                .refused
                .iter()
                .filter_map(|(work, refusal)| {
                    (work.0 == self.identity.principal
                        && refusal.card_issuer.as_deref() == Some(&self.identity.issuer)
                        && refusal.limit.card_id.as_deref() == Some(&self.identity.card))
                    .then(|| work.clone())
                })
                .collect::<Vec<_>>();
            for work in cleared {
                state.refused.remove(&work);
                state.forget_standing(&work);
                state.continuation_pending.remove(&work);
            }
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct GrantResolution {
    pub(super) resolution: Resolution,
    pub(super) veto: Arc<AtomicBool>,
    pub(super) failed: Arc<Mutex<Option<RouteStateStoreError>>>,
    pub(super) attempted: Arc<AtomicBool>,
    pub(super) nonblocking: bool,
}

impl GrantResolution {
    pub(super) fn write(
        &self,
        tx: &mut AccountCommand<'_>,
        hold_check: Option<&super::release::CommitHoldCheck>,
    ) -> RouteStateResult<()> {
        self.attempted.store(true, Ordering::Relaxed);
        self.veto.store(false, Ordering::Relaxed);
        if let Some(check) = hold_check {
            if check.excluded(tx)? {
                self.resolution.applied.store(false, Ordering::Relaxed);
                return Ok(());
            }
        }
        self.resolution
            .write_with_mode(tx, self.nonblocking)
            .map(|_| ())
    }

    pub(super) fn vetoed(&self) -> bool {
        self.resolution.applied.load(Ordering::Relaxed) && self.veto.load(Ordering::Relaxed)
    }

    pub(super) fn settled<T>(&self, result: &Result<T, AdmissionError>) {
        match result {
            Ok(_) => self.resolution.committed(),
            Err(AdmissionError::Store(error)) => *self.failed.lock().unwrap() = Some(error.clone()),
            _ => {}
        }
    }
}

impl Budget {
    pub(super) fn verdict_resolution(
        &self,
        endpoint: &Option<super::transport::Endpoint>,
        reply: &Option<VerdictReply>,
        observation: &mut super::transport::Observation,
    ) -> Option<Resolution> {
        let endpoint = endpoint.as_ref()?;
        let generation = observation.learning.accepted_generation;
        if observation.learning.superseded || !self.1.resolution_current(endpoint, generation) {
            return None;
        }
        let hold = match &reply.as_ref()?.verdict {
            Verdict::Allow { hold_id, .. } => hold_id.clone(),
            Verdict::Refuse { .. } => None,
            _ => return None,
        };
        let stamp = observation.approval_stamp.take()?;
        Some(
            stamp
                .resolution(self, observation.explicit_card.take())?
                .at_verdict(endpoint, generation, hold),
        )
    }

    pub(super) async fn save_resolution(
        &self,
        store: &SqliteRouteStateStore,
        flight: &Arc<OwnedMutexGuard<()>>,
        resolution: Resolution,
    ) -> RouteStateResult<()> {
        self.save_resolution_with_mode(store, flight, resolution, false)
            .await
    }

    pub(super) async fn try_save_resolution(
        &self,
        store: &SqliteRouteStateStore,
        flight: &Arc<OwnedMutexGuard<()>>,
        resolution: Resolution,
    ) -> RouteStateResult<()> {
        self.save_resolution_with_mode(store, flight, resolution, true)
            .await
    }

    async fn save_resolution_with_mode(
        &self,
        store: &SqliteRouteStateStore,
        flight: &Arc<OwnedMutexGuard<()>>,
        resolution: Resolution,
        nonblocking: bool,
    ) -> RouteStateResult<()> {
        let command = resolution.clone();
        let write = {
            let state = self.0.lock().unwrap();
            if resolution
                .verdict
                .as_ref()
                .and_then(|verdict| verdict.hold.as_ref())
                .is_some_and(|hold| {
                    state.release_excluded(store, &resolution.identity.issuer, hold)
                })
            {
                return Ok(());
            }
            record_writer::queue(
                store,
                AccountCommandKind::Repair,
                flight,
                move |tx| command.write_with_mode(tx, nonblocking).map(|_| ()),
                move |result| {
                    if result.is_ok() {
                        resolution.committed();
                    }
                },
            )?
        };
        write
            .await
            .map_err(|_| RouteStateStoreError::other("approval resolution did not settle"))?
    }
}
