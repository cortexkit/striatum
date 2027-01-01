use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use cortexkit_role_budget::{Verdict, VerdictReply};
use striatum_core::route_state_store::{RouteStateResult, RouteStateStoreError};
use striatum_store::{
    AccountCommandKind, ApprovalIndex, ApprovalIssuer, ApprovalIssuerKey, SqliteRouteStateStore,
};
use tokio::sync::OwnedMutexGuard;

use super::{
    record_writer, refusal, spending_owner_changed, transport, Budget, Key, Pass, Refusal,
};
use crate::account_state::AccountCommand;
use crate::routing_v1::accounts::AdmissionError;
use crate::routing_v1::Caller;

#[cfg(test)]
#[path = "approval_alias_tests.rs"]
mod approval_alias_tests;

#[derive(Debug, Default)]
pub(super) struct Approvals {
    by_principal: HashMap<String, BTreeMap<ApprovalIssuerKey, Binding>>,
    index: ApprovalIndex,
    watches: HashMap<(String, String, String), (String, Weak<AtomicBool>)>,
    #[cfg(test)]
    examined: std::cell::Cell<usize>,
}

#[derive(Debug)]
struct Binding {
    row: ApprovalIssuer,
    saved: bool,
    // The limit is a reply, not part of the durable issuer binding. Keep the
    // last one confirmed by a search save long enough to recognize its polls.
    saved_search_limit: Option<cortexkit_role_budget::SpendLimit>,
    expires_at_ms: Option<u64>,
    received: Weak<()>,
    cleanup_attempted: bool,
    verified: Option<super::Standing>,
    observed_request_ids: BTreeSet<String>,
}

// An issuer may return one card for many questions. Once the alias limit is
// reached, no question can be proved separate; do not evict observed IDs.
const MAX_OBSERVED_REQUEST_IDS: usize = 16;

impl Binding {
    fn observe_request(&mut self, request_id: &str) {
        if self.row.spending_request_id.as_deref() != Some(request_id)
            && self.observed_request_ids.len() < MAX_OBSERVED_REQUEST_IDS
        {
            // A reply can associate this question with the older card,
            // but cannot change which question may resolve that card.
            self.observed_request_ids.insert(request_id.to_owned());
        }
    }
}

impl Approvals {
    pub(super) fn any(&self) -> bool {
        self.by_principal.values().any(|rows| !rows.is_empty())
    }

    pub(super) fn restore(&mut self, row: ApprovalIssuer) {
        if !row.resolved {
            self.insert(row, true);
        }
    }

    pub(super) fn restore_missing(&mut self, row: ApprovalIssuer, saved: bool) {
        self.insert(row, saved);
    }

    fn insert(&mut self, row: ApprovalIssuer, saved: bool) -> &mut Binding {
        if let Some(request) = &row.spending_request_id {
            let key = (
                row.key.principal.clone(),
                row.key.issuer.clone(),
                request.clone(),
            );
            if self
                .watches
                .get(&key)
                .is_some_and(|(card, _)| card != &row.key.card_id)
            {
                self.invalidate(&key);
            }
        }
        let index = &mut self.index;
        let binding = self
            .by_principal
            .entry(row.key.principal.clone())
            .or_default()
            .entry(row.key.clone())
            .or_insert_with(|| {
                index.insert(&row);
                Binding {
                    row: row.clone(),
                    saved,
                    saved_search_limit: None,
                    expires_at_ms: None,
                    received: Weak::new(),
                    cleanup_attempted: false,
                    verified: None,
                    observed_request_ids: BTreeSet::new(),
                }
            });
        if binding.row.spending_request_id.is_none() {
            if let Some(request) = row.spending_request_id {
                index.attach_request(&row.key, &request);
                binding.row.spending_request_id = Some(request);
                binding.saved = saved;
            }
        }
        binding
    }

    fn for_work<'a>(
        &'a self,
        work: &'a Key,
        run: Option<&'a Key>,
    ) -> impl Iterator<Item = &'a Binding> {
        let rows = self.by_principal.get(&work.0);
        self.index.work(work, run).map(move |key| {
            #[cfg(test)]
            self.examined.set(self.examined.get() + 1);
            &rows.expect("indexed approvals belong to the asking principal")[key]
        })
    }

    pub(super) fn any_choice_question(
        &self,
        work: &Key,
        run: Option<&Key>,
        mut test: impl FnMut(&ApprovalIssuer, Option<&str>) -> bool,
    ) -> bool {
        self.for_work(work, run).any(|binding| {
            let row = &binding.row;
            if binding.observed_request_ids.len() == MAX_OBSERVED_REQUEST_IDS {
                // There may be further aliases. No question can be proved
                // separate from this card until its binding is gone.
                return test(row, None);
            }
            test(row, row.spending_request_id.as_deref())
                || binding
                    .observed_request_ids
                    .iter()
                    .any(|request| test(row, Some(request)))
        })
    }

    pub(super) fn verified_standing(
        &self,
        work: &Key,
        selection: Option<&str>,
        now: u64,
    ) -> Option<&super::Standing> {
        self.by_principal
            .get(&work.0)?
            .values()
            .filter(|binding| binding.row.key.admission_id == work.1)
            .filter_map(|binding| binding.verified.as_ref())
            .filter(|standing| {
                standing.selection.as_deref() == selection && standing.limit_resets_at_ms > now
            })
            .max_by_key(|standing| standing.limit_resets_at_ms)
    }

    pub(super) fn blocks(&self, work: &Key, run: Option<&Key>, issuer: Option<&str>) -> bool {
        self.for_work(work, run)
            .any(|binding| !binding.saved || issuer != Some(binding.row.key.issuer.as_str()))
    }

    pub(super) fn other_issuer(&self, work: &Key, run: Option<&Key>, issuer: &str) -> bool {
        self.for_work(work, run)
            .any(|binding| binding.row.key.issuer != issuer)
    }

    pub(super) fn take_cleanup(&mut self, work: &Key) -> Vec<(String, String, Option<u64>)> {
        self.by_principal
            .get_mut(&work.0)
            .into_iter()
            .flat_map(|rows| rows.values_mut())
            .filter_map(|binding| {
                let row = &binding.row;
                if binding.cleanup_attempted
                    || !(row.key.admission_id == work.1
                        || row.run_admission_id.as_deref() == Some(&work.1))
                {
                    return None;
                }
                let request = row.spending_request_id.clone()?;
                // Repeated reports that the same work has ended do not dispatch another cleanup.
                // A failed withdrawal leaves the issuer binding intact.
                binding.cleanup_attempted = true;
                Some((row.key.issuer.clone(), request, binding.expires_at_ms))
            })
            .collect()
    }

    pub(super) fn unique_card(
        &self,
        principal: &str,
        issuer: &str,
        request: &str,
    ) -> Option<String> {
        let mut cards = self.request_cards(principal, issuer, request);
        let first = cards.next()?;
        cards.all(|card| card == first).then(|| first.to_owned())
    }

    pub(super) fn request_cards<'a>(
        &'a self,
        principal: &str,
        issuer: &str,
        request: &str,
    ) -> impl Iterator<Item = &'a str> + use<'a> {
        self.index
            .request(issuer, principal, request)
            .map(|key| key.card_id.as_str())
    }

    pub(super) fn resolved(&mut self, card: &super::CardIdentity) {
        self.watches
            .retain(|(principal, issuer, _), (known, watch)| {
                if principal == &card.principal && issuer == &card.issuer && known == &card.card {
                    if let Some(stable) = watch.upgrade() {
                        stable.store(false, Ordering::Relaxed);
                    }
                    false
                } else {
                    watch.strong_count() != 0
                }
            });
        if let Some(rows) = self.by_principal.get_mut(&card.principal) {
            let keys: Vec<_> = self
                .index
                .card(&card.issuer, &card.principal, &card.card)
                .cloned()
                .collect();
            for key in keys {
                let binding = rows.remove(&key).expect("the indexed card is present");
                self.index.remove(&binding.row);
            }
        }
    }

    fn invalidate(&mut self, key: &(String, String, String)) {
        if let Some(stable) = self
            .watches
            .remove(key)
            .and_then(|(_, watch)| watch.upgrade())
        {
            stable.store(false, Ordering::Relaxed);
        }
    }

    pub(super) fn stamp(
        &mut self,
        principal: &str,
        issuer: &str,
        request: &str,
    ) -> super::approval_resolution::Stamp {
        let known = self.unique_card(principal, issuer, request).map(|card| {
            self.watches
                .retain(|_, (_, watch)| watch.strong_count() != 0);
            let watch = self
                .watches
                .entry((principal.into(), issuer.into(), request.into()))
                .or_insert_with(|| (card.clone(), Weak::new()));
            let stable = watch.1.upgrade().unwrap_or_else(|| {
                let stable = Arc::new(AtomicBool::new(true));
                watch.1 = Arc::downgrade(&stable);
                stable
            });
            (card, stable)
        });
        super::approval_resolution::Stamp::new(principal, issuer, request, known)
    }

    fn unsaved(&self, work: &Key, run: Option<&Key>) -> Vec<ApprovalIssuer> {
        self.for_work(work, run)
            .filter(|binding| !binding.saved)
            .map(|binding| binding.row.clone())
            .collect()
    }

    fn mark_saved(&mut self, row: &ApprovalIssuer) {
        if let Some(binding) = self
            .by_principal
            .get_mut(&row.key.principal)
            .and_then(|rows| rows.get_mut(&row.key))
        {
            if binding.row == *row {
                binding.saved = true;
            }
        }
    }

    pub(super) fn knows_search_limit(&self, row: &ApprovalIssuer) -> bool {
        self.by_principal
            .get(&row.key.principal)
            .and_then(|rows| rows.get(&row.key))
            .is_some_and(|binding| binding.row == *row && binding.saved_search_limit.is_some())
    }
}

/// A pending continuation and its issuer are written by the same command.
/// The caller checks completion after the writer has returned, not when the
/// command ran: the batch may still roll back or execute the command again.
#[derive(Clone, Debug)]
pub(crate) struct PendingSave {
    row: ApprovalIssuer,
    limit: Option<cortexkit_role_budget::SpendLimit>,
    repeated_limit: bool,
    budget: Budget,
    wait: bool,
    result: Arc<Mutex<Option<RouteStateResult<bool>>>>,
    stale: Arc<AtomicBool>,
    arrival: Arc<()>,
    new_card: bool,
}

impl PendingSave {
    pub(super) fn issuer_row(&self) -> ApprovalIssuer {
        self.row.clone()
    }

    pub(super) fn repeats_saved_limit(&self, records: &striatum_store::SpendingRecords) -> bool {
        self.repeated_limit && records.approvals().get(&self.row.key) == Some(&self.row)
    }

    pub(super) fn search_committed(&self) {
        let mut state = self.budget.0.lock().unwrap();
        if let Some(binding) = state
            .approvals
            .by_principal
            .get_mut(&self.row.key.principal)
            .and_then(|rows| rows.get_mut(&self.row.key))
            .filter(|binding| binding.row == self.row)
        {
            binding.saved = true;
            binding.saved_search_limit.clone_from(&self.limit);
        }
        state.search_questions.remove(&(
            self.row.key.principal.clone(),
            self.row.key.admission_id.clone(),
        ));
    }

    pub(super) fn verify_terms(&self, standing: super::Standing) {
        if self.new_card {
            if let Some(binding) = self
                .budget
                .0
                .lock()
                .unwrap()
                .approvals
                .by_principal
                .get_mut(&self.row.key.principal)
                .and_then(|rows| rows.get_mut(&self.row.key))
            {
                binding.verified = Some(standing);
            }
        }
    }
    fn write(&self, tx: &mut AccountCommand<'_>) -> RouteStateResult<()> {
        let stale = tx.card_resolved(&(&self.row.key).into())?;
        self.stale.store(stale, Ordering::Relaxed);
        if !stale {
            tx.save_approval_issuer(&self.row)?;
        }
        Ok(())
    }

    pub(crate) fn owner_refusal(&self) -> Option<Refusal> {
        if self.stale.load(Ordering::Relaxed) {
            return Some(spending_owner_changed(self.wait));
        }
        let issuer = &self.row.key.issuer;
        let work = (
            self.row.key.principal.clone(),
            self.row.key.admission_id.clone(),
        );
        let run = self
            .row
            .run_admission_id
            .as_ref()
            .map(|run| (work.0.clone(), run.clone()));
        (self
            .budget
            .1
            .endpoint()
            .is_ok_and(|owner| owner.module() != issuer)
            || self
                .budget
                .0
                .lock()
                .unwrap()
                .approvals
                .for_work(&work, run.as_ref())
                .any(|binding| {
                    binding.row.key.issuer != *issuer
                        || (!binding.saved && binding.row.key != self.row.key)
                }))
        .then(|| spending_owner_changed(self.wait))
    }
}

pub(crate) fn execute_continuation(
    store: &SqliteRouteStateStore,
    pending: Option<PendingSave>,
    budget: Option<Pass>,
    mut command: impl FnMut(&mut AccountCommand<'_>) -> Result<Result<serde_json::Value, Refusal>, AdmissionError>
        + Send
        + 'static,
) -> Result<Result<serde_json::Value, Refusal>, AdmissionError> {
    let writing = pending.clone();
    let writing_budget = budget.clone();
    let result =
        crate::account_writer::execute_with_error(store, AccountCommandKind::Repair, move |tx| {
            if let Some(pass) = &writing_budget {
                pass.reset_exclusion_check();
                if !pass.is_choice_commit() {
                    pass.resolve_before_allocation(tx)?;
                }
            }
            if let Some(pending) = &writing {
                pending.write(tx)?;
            }
            match command(tx) {
                Err(error)
                    if writing_budget
                        .as_ref()
                        .is_some_and(Pass::resolved_despite_veto) =>
                {
                    Ok(Err(crate::account_selection::continuation_spending_error(
                        error,
                    )))
                }
                result => result,
            }
        });
    if let Some(pass) = &budget {
        pass.settle_resolution(&result);
    }
    if let Some(pending) = pending {
        *pending.result.lock().unwrap() = match &result {
            Ok(_) => Some(Ok(pending.stale.load(Ordering::Relaxed))),
            Err(AdmissionError::Store(error)) => Some(Err(error.clone())),
            // A rolled back continuation refusal still needs an issuer save.
            Err(_) => None,
        };
    }
    result
}

#[derive(Clone, Debug)]
pub(super) struct Retry {
    pub(super) budget: Budget,
    pub(super) work: Key,
    pub(super) wait: bool,
    pub(super) requested: Arc<Mutex<Option<Key>>>,
    pub(super) offline: bool,
    pub(super) paid: Arc<AtomicBool>,
    pub(super) rejected: Arc<AtomicBool>,
    pub(super) inherited: Arc<Mutex<Vec<ApprovalIssuer>>>,
    pub(super) inherited_hold: Arc<Mutex<Option<super::RunHold>>>,
}

impl Retry {
    pub(super) fn check(&self, run: Option<&str>) -> Option<Refusal> {
        let run = run.map(|id| (self.work.0.clone(), id.to_owned()));
        let state = self.budget.0.lock().unwrap();
        if state.approvals.unsaved(&self.work, run.as_ref()).is_empty()
            && !state
                .unsaved_holds
                .contains_key(run.as_ref().unwrap_or(&self.work))
            && !state
                .paid_recoveries
                .get(run.as_ref().unwrap_or(&self.work))
                .is_some_and(|paid| !paid.belongs_to(&self.work))
        {
            return None;
        }
        *self.requested.lock().unwrap() = Some(run.unwrap_or_else(|| self.work.clone()));
        Some(spending_owner_changed(self.wait))
    }

    pub(super) fn grant_check(&self, run: Option<Key>) -> GrantCheck {
        GrantCheck {
            budget: self.budget.clone(),
            work: self.work.clone(),
            run,
            issuer: None,
            free: !self.paid.load(Ordering::Relaxed),
            wait: self.wait,
            inherited: self.inherited.clone(),
            inherited_hold: self.inherited_hold.clone(),
            rejected: self.rejected.clone(),
            paid_binding: None,
            choice: false,
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct GrantCheck {
    pub(super) budget: Budget,
    pub(super) work: Key,
    pub(super) run: Option<Key>,
    pub(super) issuer: Option<String>,
    pub(super) free: bool,
    pub(super) wait: bool,
    pub(super) inherited: Arc<Mutex<Vec<ApprovalIssuer>>>,
    pub(super) inherited_hold: Arc<Mutex<Option<super::RunHold>>>,
    pub(super) rejected: Arc<AtomicBool>,
    pub(super) paid_binding: Option<super::bound_hold::Paid>,
    pub(super) choice: bool,
}

impl GrantCheck {
    pub(super) fn apply(&self, tx: &mut AccountCommand<'_>) -> Result<(), AdmissionError> {
        let mut inherited = self.inherited.lock().unwrap();
        let mut inherited_memory = self.inherited_hold.lock().unwrap();
        inherited.clear();
        *inherited_memory = None;
        self.rejected.store(false, Ordering::Relaxed);
        let state = self.budget.0.lock().unwrap();
        let refusal = || {
            self.rejected.store(true, Ordering::Relaxed);
            AdmissionError::Refusal(spending_owner_changed(self.wait))
        };
        let issuer = self.issuer.as_deref();
        let mut binding_change = None;
        let mut inherited_hold = None;
        if let Some(run) = &self.run {
            // The choice's command has already proved its issuing endpoint
            // without taking a blocking transport lock.
            let endpoint = (!self.choice)
                .then(|| self.budget.1.endpoint().ok())
                .flatten();
            let current = if self.choice {
                issuer
            } else {
                endpoint.as_ref().map(transport::Endpoint::module)
            };
            let other = |issuer: &str| {
                state.recovered_owner_differs(run, |old| old != issuer)
                    || tx.run_has_other_hold_issuer(run, issuer)
                    || state
                        .holds
                        .get(run)
                        .is_some_and(|known| known.hold.owner() != issuer)
            };
            if state.unsaved_holds.contains_key(run)
                || state
                    .paid_recoveries
                    .get(run)
                    .is_some_and(|paid| !paid.belongs_to(&self.work))
                || issuer.is_some_and(other)
                || current.is_some_and(other)
            {
                return Err(refusal());
            }
            let recorded = tx.run_binding(run);
            let effective = state.effective_binding(run, recorded.clone());
            if !self.free
                && effective.as_ref().is_some_and(|binding| {
                    binding.row.hold_id.is_none()
                        && (issuer != Some(binding.row.issuer.as_str())
                            || current.is_none_or(|owner| owner != binding.row.issuer))
                })
            {
                return Err(refusal());
            }
            if let Some(paid) = &self.paid_binding {
                binding_change = paid
                    .check_on_writer(run, recorded.as_ref(), effective.as_ref())
                    .map_err(|()| refusal())?;
                if binding_change
                    .as_ref()
                    .is_some_and(|row| current.is_none_or(|owner| owner != row.issuer))
                {
                    return Err(refusal());
                }
            }
            if self.work != *run
                && self
                    .paid_binding
                    .as_ref()
                    .is_none_or(|paid| paid.hold.is_none())
            {
                inherited_hold = effective.map(|binding| {
                    *inherited_memory = state
                        .holds
                        .get(run)
                        .filter(|known| binding.matches(&known.hold))
                        .cloned()
                        .map(|known| super::RunHold {
                            placed_by: None,
                            run_owned: true,
                            unannounced: true,
                            ..known
                        });
                    let mut row = binding.row;
                    row.run = self.work.clone();
                    row.inherited = row.hold_id.is_some();
                    row
                });
            }
        }
        let mut known = false;
        if state
            .approvals
            .for_work(&self.work, self.run.as_ref())
            .any(|binding| {
                known = true;
                !binding.saved || (!self.free && issuer != Some(binding.row.key.issuer.as_str()))
            })
        {
            return Err(refusal());
        }
        if !self.free
            && known
            && !self.choice
            && self
                .budget
                .1
                .endpoint()
                .is_ok_and(|owner| Some(owner.module()) != issuer)
        {
            return Err(refusal());
        }
        let records = tx.spending_records()?;
        let mut rows = BTreeMap::new();
        for row in records.approvals_for_work(&self.work, self.run.as_ref()) {
            #[cfg(test)]
            state
                .approvals
                .examined
                .set(state.approvals.examined.get() + 1);
            if row.resolved {
                continue;
            }
            if !self.free && issuer != Some(row.key.issuer.as_str()) {
                return Err(refusal());
            }
            let binds_run = self.run.as_ref().is_some_and(|run| {
                row.key.admission_id == run.1 || row.run_admission_id.as_deref() == Some(&run.1)
            });
            if binds_run && row.key.admission_id != self.work.1 {
                let mut row = row.clone();
                row.key.admission_id.clone_from(&self.work.1);
                row.run_admission_id = None;
                let entry = rows.entry(row.key.clone()).or_insert_with(|| row.clone());
                if entry.spending_request_id.is_none() {
                    *entry = row;
                }
            }
        }
        drop(records);
        if let Some(row) = binding_change {
            tx.set_run_binding(&row)?;
        }
        if let Some(row) = inherited_hold {
            tx.insert_recovered_run_hold(&row)?;
        }
        for row in rows.into_values() {
            if tx.save_approval_issuer(&row)? {
                inherited.push(row);
            }
        }
        Ok(())
    }

    pub(super) fn committed(&self) {
        let rows = std::mem::take(&mut *self.inherited.lock().unwrap());
        let hold = self.inherited_hold.lock().unwrap().take();
        let mut state = self.budget.0.lock().unwrap();
        for row in rows {
            state.approvals.insert(row, true);
        }
        if let Some(hold) = hold {
            state.holds.entry(self.work.clone()).or_insert(hold);
        }
    }
}

impl Budget {
    #[cfg(test)]
    pub(crate) fn approval_rows_examined_for_test(&self) -> usize {
        self.0.lock().unwrap().approvals.examined.get()
    }

    pub(super) fn approval_owner_changed(&self, work: &Key, caller: &Caller) -> Refusal {
        self.remembered_limit_refusal(work, caller)
            .unwrap_or_else(|| spending_owner_changed(caller.spend_check_wait))
    }

    pub(super) fn approval_save_failed(
        &self,
        work: &Key,
        caller: &Caller,
        error: RouteStateStoreError,
    ) -> Refusal {
        self.remembered_limit_refusal(work, caller)
            .unwrap_or_else(|| {
                if caller.spend_check_wait {
                    spending_owner_changed(true)
                } else {
                    super::super::accounts::store_unavailable(error)
                }
            })
    }

    fn remembered_limit_refusal(&self, work: &Key, caller: &Caller) -> Option<Refusal> {
        // A limit refusal stands on its own. A pending card is shown again
        // only through its issuer, not as the replacement owner's answer.
        self.0
            .lock()
            .unwrap()
            .refused
            .get(work)
            .filter(|last| {
                last.limit.card_id.is_none()
                    && (!caller.spend_check_wait || last.limit.limit.resets_at_ms > crate::now_ms())
            })
            .map(|last| refusal(&last.limit, caller))
    }

    pub(super) fn approval_blocks(
        &self,
        store: &SqliteRouteStateStore,
        work: &Key,
        run: Option<&Key>,
        issuer: Option<&str>,
    ) -> bool {
        if self.0.lock().unwrap().approvals.blocks(work, run, issuer) {
            return true;
        }
        // A successor's grant can already be published even while its caller
        // is still returning from the writer and has not seen its inherited card.
        crate::account_state::published_spending_records(store).is_some_and(|records| {
            records
                .approvals_for_work(work, run)
                .any(|row| !row.resolved && issuer != Some(row.key.issuer.as_str()))
        })
    }

    pub(super) fn card_arrived(
        &self,
        store: &SqliteRouteStateStore,
        work: &Key,
        run: Option<&Key>,
        issuer: &str,
        request_id: &str,
        reply: &VerdictReply,
        wait: bool,
    ) -> Result<Option<PendingSave>, ()> {
        let (Verdict::Pending { card_id, .. } | Verdict::Ask { card_id, .. }) = &reply.verdict
        else {
            return Ok(None);
        };
        let row = ApprovalIssuer {
            key: ApprovalIssuerKey {
                issuer: issuer.to_owned(),
                principal: work.0.clone(),
                admission_id: work.1.clone(),
                card_id: card_id.clone(),
            },
            spending_request_id: Some(request_id.to_owned()),
            run_admission_id: run.filter(|run| *run != work).map(|run| run.1.clone()),
            resolved: false,
        };
        let arrival = Arc::new(());
        let limit = match &reply.verdict {
            Verdict::Pending { limit, .. } => Some(limit.clone()),
            _ => None,
        };
        let (row, new_card, repeated_limit) = {
            let mut state = self.0.lock().unwrap();
            let records = crate::account_state::published_spending_records(store);
            if crate::account_state::published_card_resolution(store, &(&row.key).into()) {
                return Err(());
            }
            let mut known = state
                .approvals
                .index
                .card(issuer, &row.key.principal, card_id)
                .next()
                .is_some();
            #[cfg(test)]
            if known {
                state
                    .approvals
                    .examined
                    .set(state.approvals.examined.get() + 1);
            }
            if let Some(records) = records {
                for old in records.approvals_for_card(issuer, &row.key.principal, card_id) {
                    #[cfg(test)]
                    state
                        .approvals
                        .examined
                        .set(state.approvals.examined.get() + 1);
                    if old.resolved {
                        return Err(());
                    }
                    known = true;
                }
            }
            let binding = state.approvals.insert(row, false);
            binding.observe_request(request_id);
            binding.expires_at_ms = binding.expires_at_ms.or(reply.card_expires_at_ms);
            binding.received = Arc::downgrade(&arrival);
            let repeated_limit = limit.is_some() && limit == binding.saved_search_limit;
            (binding.row.clone(), !known, repeated_limit)
        };
        Ok(Some(PendingSave {
            row,
            limit,
            repeated_limit,
            budget: self.clone(),
            wait,
            result: Arc::default(),
            stale: Arc::default(),
            arrival,
            new_card,
        }))
    }

    pub(super) async fn save_card(
        &self,
        store: &SqliteRouteStateStore,
        flight: &Arc<OwnedMutexGuard<()>>,
        pending: &PendingSave,
    ) -> RouteStateResult<bool> {
        let outcome = pending.result.lock().unwrap().take();
        if let Some(result) = outcome {
            let stale = result?;
            let mut state = self.0.lock().unwrap();
            if stale {
                state.approvals.resolved(&(&pending.row.key).into());
            } else {
                state.approvals.mark_saved(&pending.row);
            }
            return Ok(!stale);
        }
        self.save_approvals(
            store,
            flight,
            vec![pending.row.clone()],
            Some(pending.arrival.clone()),
        )
        .await?;
        Ok(!crate::account_state::published_card_resolution(
            store,
            &(&pending.row.key).into(),
        ))
    }

    pub(super) async fn retry_approvals(
        &self,
        store: &SqliteRouteStateStore,
        flight: &Arc<OwnedMutexGuard<()>>,
        work: &Key,
        run: Option<&Key>,
    ) -> RouteStateResult<bool> {
        let rows = {
            let state = self.0.lock().unwrap();
            if state
                .approvals
                .for_work(work, run)
                .any(|binding| !binding.saved && binding.received.strong_count() != 0)
            {
                // The receiving request may still store its continuation answer
                // with this row. A concurrent move must not save it separately.
                return Ok(false);
            }
            state.approvals.unsaved(work, run)
        };
        self.save_approvals(store, flight, rows, None).await?;
        Ok(true)
    }

    async fn save_approvals(
        &self,
        store: &SqliteRouteStateStore,
        flight: &Arc<OwnedMutexGuard<()>>,
        mut rows: Vec<ApprovalIssuer>,
        arrival: Option<Arc<()>>,
    ) -> RouteStateResult<()> {
        let write = {
            let state = self.0.lock().unwrap();
            rows.retain(|row| {
                state
                    .approvals
                    .by_principal
                    .get(&row.key.principal)
                    .and_then(|bindings| bindings.get(&row.key))
                    .is_some_and(|binding| !binding.saved && binding.row == *row)
            });
            if rows.is_empty() {
                return Ok(());
            }
            let budget = self.clone();
            let written = rows.clone();
            record_writer::queue(
                store,
                AccountCommandKind::Repair,
                flight,
                move |tx| {
                    let mut stale = Vec::new();
                    for row in &rows {
                        let card = (&row.key).into();
                        if tx.card_resolved(&card)? {
                            stale.push(card);
                        } else {
                            tx.save_approval_issuer(row)?;
                        }
                    }
                    Ok(stale)
                },
                move |result| {
                    let _arrival = arrival;
                    if let Ok(stale) = result {
                        let mut state = budget.0.lock().unwrap();
                        for row in &written {
                            if stale.contains(&(&row.key).into()) {
                                state.approvals.resolved(&(&row.key).into());
                            } else {
                                state.approvals.mark_saved(row);
                            }
                        }
                    }
                },
            )?
        };
        write
            .await
            .map_err(|_| RouteStateStoreError::other("approval issuer save did not settle"))?
            .map(|_| ())
    }

    pub(super) async fn withdraw_approval(
        &self,
        store: &SqliteRouteStateStore,
        flight: &Arc<OwnedMutexGuard<()>>,
        principal: &str,
        issuer: &str,
        request: &str,
        expires_at_ms: Option<u64>,
    ) -> bool {
        let Some((reply, stamp)) = self
            .1
            .withdraw(self, principal, issuer, request, expires_at_ms)
            .await
        else {
            return false;
        };
        if !reply.withdrawn {
            return false;
        }
        let Some(resolution) = stamp.resolution(self, None) else {
            return true;
        };
        self.save_resolution(store, flight, resolution)
            .await
            .is_ok()
    }
}
