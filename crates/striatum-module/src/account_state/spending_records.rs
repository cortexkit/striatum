use std::{
    borrow::Cow,
    collections::HashSet,
    sync::{Arc, Mutex},
};

use striatum_core::route_state_store::RouteStateResult;
use striatum_store::{
    AccountTx, ApprovalIssuer, ApprovalIssuerKey, RecoveredRunHold, ReleaseExclusion,
    SpendingRecords,
};

use super::AccountCommand;
use crate::routing_v1::{accounts, budget};

/// Diagnostic deduplication survives retries and reloads but is not part of
/// the writer's transactional state.
#[derive(Clone, Default)]
pub(super) struct UnreadableHolds(Arc<Mutex<HashSet<(String, String)>>>);

impl UnreadableHolds {
    fn warn_once(&self, principal: &str, admission_id: &str) {
        if self
            .0
            .lock()
            .unwrap()
            .insert((principal.to_owned(), admission_id.to_owned()))
        {
            tracing::warn!("routing cannot read an open admission's spending hold");
        }
    }
}

impl std::fmt::Debug for UnreadableHolds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnreadableHolds").finish_non_exhaustive()
    }
}

impl PartialEq for UnreadableHolds {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for UnreadableHolds {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReleaseWrite {
    Saved,
    AlreadyExcluded,
    InUse,
}

impl AccountCommand<'_> {
    pub(crate) fn card_resolved(
        &self,
        card: &crate::routing_v1::budget::CardIdentity,
    ) -> RouteStateResult<bool> {
        Ok(self
            .state
            .as_ref()
            .is_some_and(|s| s.resolved_cards.contains(card))
            || self
                .spending_records()?
                .approvals()
                .values()
                .any(|row| row.resolved && card == &(&row.key).into()))
    }

    pub(crate) fn note_resolved_card(&mut self, card: crate::routing_v1::budget::CardIdentity) {
        if let Some(state) = self.state.as_mut() {
            Arc::make_mut(&mut state.resolved_cards).insert(card);
        }
    }

    pub(crate) fn note_card_replay(
        &mut self,
        principal: &str,
        selection: &str,
        key: ApprovalIssuerKey,
    ) {
        if let Some(state) = self.state.as_mut() {
            Arc::make_mut(&mut state.approval_replays).insert(principal, selection, key);
        }
    }

    pub(crate) fn replays_card(&self, key: &ApprovalIssuerKey) -> RouteStateResult<bool> {
        match self.state.as_ref() {
            Some(state) => Ok(state.approval_replays.contains(key)),
            None => Ok(crate::routing_v1::budget::load_card_replays(self.sql)?.contains(key)),
        }
    }

    pub(crate) fn release_is_excluded(
        &self,
        issuer: &str,
        hold_id: &str,
    ) -> RouteStateResult<bool> {
        Ok(self
            .spending_records()?
            .release_is_excluded(issuer, hold_id))
    }

    /// Cleanup runs after the ending command has closed the run and its own
    /// continuation reservations. A different admission, even in a different
    /// conversation or principal, may still need this issuer's exact hold.
    pub(crate) fn hold_in_use(&self, principal: &str, issuer: &str, hold_id: &str) -> bool {
        let Some(state) = self.state.as_deref() else {
            return true;
        };
        let allocator_principal = accounts::allocator_principal(principal);
        let recovered = state.spending_records.recovered();
        state.admissions.open.iter().any(|(_, open)| {
            let row = &open.row;
            let saved = budget::stored_hold(&row.reply_json);
            if saved.is_err() {
                state
                    .unreadable_holds
                    .warn_once(row.principal.as_str(), &row.admission_id);
            }
            if saved.map_or(
                row.principal.as_str() == allocator_principal.as_ref(),
                |hold| hold.is_some_and(|hold| hold.owner() == issuer && hold.hold_id == hold_id),
            ) {
                return true;
            }
            !recovered.is_empty()
                && accounts::recorded_admission_key((
                    row.principal.to_string(),
                    row.admission_id.clone(),
                ))
                .and_then(|key| recovered.get(&key))
                .is_some_and(|row| row.issuer == issuer && row.hold_id.as_deref() == Some(hold_id))
        })
    }

    pub(crate) fn exclude_unused_hold(
        &mut self,
        row: &ReleaseExclusion,
    ) -> RouteStateResult<ReleaseWrite> {
        if self.release_is_excluded(&row.issuer, &row.hold_id)? {
            return Ok(ReleaseWrite::AlreadyExcluded);
        }
        if self.hold_in_use(&row.principal, &row.issuer, &row.hold_id) {
            return Ok(ReleaseWrite::InUse);
        }
        Ok(if self.exclude_release(row)? {
            ReleaseWrite::Saved
        } else {
            ReleaseWrite::AlreadyExcluded
        })
    }
}

// Verdict and cleanup commands use the batch's working rows rather than
// the published snapshot, so queue order decides what each command sees.
#[allow(dead_code)]
impl AccountCommand<'_> {
    pub(crate) fn spending_records(&self) -> RouteStateResult<Cow<'_, SpendingRecords>> {
        match self.state.as_ref() {
            Some(state) => Ok(Cow::Borrowed(&state.spending_records)),
            None => self.sql.load_spending_records().map(Cow::Owned),
        }
    }

    pub(crate) fn exclude_release(&mut self, row: &ReleaseExclusion) -> RouteStateResult<bool> {
        self.with_spending_records(|records, tx| records.exclude_release(tx, row))
    }

    pub(crate) fn save_approval_issuer(&mut self, row: &ApprovalIssuer) -> RouteStateResult<bool> {
        self.with_spending_records(|records, tx| records.save_approval_issuer(tx, row))
    }

    pub(crate) fn resolve_approval_issuer(
        &mut self,
        key: &ApprovalIssuerKey,
        retain_for_replay: bool,
    ) -> RouteStateResult<bool> {
        self.with_spending_records(|records, tx| {
            records.resolve_approval_issuer(tx, key, retain_for_replay)
        })
    }

    pub(crate) fn insert_recovered_run_hold(
        &mut self,
        row: &RecoveredRunHold,
    ) -> RouteStateResult<bool> {
        self.with_spending_records(|records, tx| records.insert_recovered_run_hold(tx, row))
    }

    pub(crate) fn replace_recovered_run_hold(
        &mut self,
        expected: &RecoveredRunHold,
        hold_id: Option<String>,
        inherited: bool,
    ) -> RouteStateResult<bool> {
        self.with_spending_records(|records, tx| {
            records.replace_recovered_run_hold(tx, expected, hold_id, inherited)
        })
    }

    fn with_spending_records<T>(
        &mut self,
        apply: impl FnOnce(&mut SpendingRecords, &AccountTx<'_>) -> RouteStateResult<T>,
    ) -> RouteStateResult<T> {
        match self.state.as_mut() {
            Some(state) => apply(&mut state.spending_records, self.sql),
            None => apply(&mut self.sql.load_spending_records()?, self.sql),
        }
    }
}
