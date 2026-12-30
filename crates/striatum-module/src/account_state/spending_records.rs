use std::{
    borrow::Cow,
    collections::HashSet,
    sync::{Arc, Mutex},
};

use cortexkit_role_routing::account::BudgetHold;
use striatum_core::route_state_store::RouteStateResult;
use striatum_store::{
    AccountTx, ApprovalIssuer, ApprovalIssuerKey, RecoveredRunHold, ReleaseExclusion,
    SpendingRecords,
};

use super::{admissions::OpenAdmission, AccountCommand, AccountState};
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RecoveryWrite {
    Saved,
    Recorded,
    RunEnded,
    Conflict,
}

#[derive(Clone, Debug)]
pub(crate) struct RunBinding {
    pub(crate) row: RecoveredRunHold,
    // A row carries no expiry. An expiry in the original answer describes
    // only the exact hold that answer named.
    pub(crate) saved: Option<BudgetHold>,
}

impl RunBinding {
    pub(crate) fn matches(&self, hold: &BudgetHold) -> bool {
        self.row.issuer == hold.owner() && self.row.hold_id.as_deref() == Some(&hold.hold_id)
    }

    pub(crate) fn same(left: Option<&Self>, right: Option<&Self>) -> bool {
        left.map(|binding| (&binding.row.issuer, &binding.row.hold_id))
            == right.map(|binding| (&binding.row.issuer, &binding.row.hold_id))
    }
}

fn is_move(row: &OpenAdmission) -> bool {
    matches!(row.row.request_mode.as_str(), "renew" | "reassign")
}

fn may_share_predecessor_hold(row: &OpenAdmission) -> bool {
    is_move(row) && budget::placed_hold(&row.row.request_mode, &row.row.reply_json).is_none()
}

fn precedes(older: &OpenAdmission, newer: &OpenAdmission) -> bool {
    older.rowid < newer.rowid
        && older.row.state.as_str() == "started"
        && older.row.principal == newer.row.principal
        && older.row.provider == newer.row.provider
        && older.row.conversation_hash == newer.row.conversation_hash
}

impl AccountState {
    fn spending_run(&self, run: &budget::Key) -> Option<&OpenAdmission> {
        let (principal, id) = accounts::allocator_admission_identity(&run.0, &run.1)?;
        self.admissions.open_admission(&principal, &id)
    }

    fn run_binding(&self, run: &budget::Key) -> Option<RunBinding> {
        let open = self.spending_run(run)?;
        let saved = budget::saved_hold(open.row.request_mode.as_str(), &open.row.reply_json)
            .ok()
            .flatten()
            .or_else(|| {
                let principal = open.row.principal.as_str();
                let reservation = self
                    .admissions
                    .latest_used_reservation(principal, &open.row.admission_id)?;
                let current = self.admissions.open_admission(principal, &reservation)?;
                budget::saved_hold(current.row.request_mode.as_str(), &current.row.reply_json)
                    .ok()
                    .flatten()
            });
        if let Some(row) = self.spending_records.recovered().get(run) {
            let mut binding = RunBinding {
                row: row.clone(),
                saved: None,
            };
            binding.saved = saved
                .map(|(hold, _)| hold)
                .filter(|hold| binding.matches(hold));
            return Some(binding);
        }
        saved.map(|(hold, inherited)| RunBinding {
            row: RecoveredRunHold {
                run: run.clone(),
                issuer: hold.owner().to_owned(),
                hold_id: Some(hold.hold_id.clone()),
                inherited,
                return_until_ms: None,
            },
            saved: Some(hold),
        })
    }

    fn run_has_other_hold_issuer(&self, run: &budget::Key, issuer: &str) -> bool {
        let Some(open) = self.spending_run(run) else {
            return false;
        };
        let differs = |row: &OpenAdmission| {
            budget::stored_hold(&row.row.reply_json)
                .map_or(true, |hold| hold.is_some_and(|hold| hold.owner() != issuer))
        };
        self.spending_records
            .recovered()
            .get(run)
            .map_or_else(|| differs(open) || self.run_binding(run).is_some_and(|binding| binding.row.issuer != issuer), |row| row.issuer != issuer)
            // A move's answer can be the only recorded hold for its previous
            // run. That answer does not identify which older step it moved.
            || self.admissions.open.iter().any(|(_, moved)| {
                may_share_predecessor_hold(moved) && precedes(open, moved) && {
                    let moved_key = accounts::recorded_admission_key((
                        moved.row.principal.to_string(), moved.row.admission_id.clone(),
                    ));
                    moved_key.as_ref().and_then(|key| self.spending_records.recovered().get(key))
                        .map_or_else(|| differs(moved), |row| row.issuer != issuer)
                }
            })
    }
}

pub(crate) fn published_run_binding(
    store: &striatum_store::SqliteRouteStateStore,
    run: &budget::Key,
) -> Option<RunBinding> {
    snapshot_run_binding(store.account_state_bridge()?.as_ref(), run)
}

pub(crate) fn snapshot_run_binding(
    bridge: &dyn striatum_store::AccountStateBridge,
    run: &budget::Key,
) -> Option<RunBinding> {
    bridge
        .snapshot()
        .ok()?
        .downcast::<AccountState>()
        .ok()?
        .run_binding(run)
}

pub(crate) fn published_run_has_other_hold_issuer(
    store: &striatum_store::SqliteRouteStateStore,
    run: &budget::Key,
    issuer: &str,
) -> bool {
    store
        .account_state_bridge()
        .and_then(|bridge| bridge.snapshot().ok())
        .and_then(|snapshot| snapshot.downcast::<AccountState>().ok())
        .is_some_and(|state| state.run_has_other_hold_issuer(run, issuer))
}

impl AccountCommand<'_> {
    pub(crate) fn run_binding(&self, run: &budget::Key) -> Option<RunBinding> {
        self.state.as_ref()?.run_binding(run)
    }

    pub(crate) fn clear_run_return_duty(
        &mut self,
        run: &budget::Key,
        hold: &BudgetHold,
    ) -> RouteStateResult<()> {
        let Some(row) = self
            .state
            .as_ref()
            .and_then(|state| state.spending_records.recovered().get(run))
            .filter(|row| {
                row.return_until_ms.is_some()
                    && row.issuer == hold.owner()
                    && row.hold_id.as_deref() == Some(&hold.hold_id)
            })
            .cloned()
        else {
            return Ok(());
        };
        self.replace_recovered_run_hold(&row, row.hold_id.clone(), false, None)?;
        Ok(())
    }

    /// The offer reply omits the hold, but its internal reservation names it.
    /// Consuming that reservation means routing must not return its hold unused.
    pub(super) fn continuation_spending_hold(
        &self,
        decision: &str,
        now: i64,
    ) -> Option<(budget::Key, BudgetHold)> {
        let state = self.state.as_ref()?;
        let selection = state
            .admissions
            .offer_by_decision
            .get(&decision.to_owned())?;
        let offer = state.admissions.offers.get(selection)?;
        if offer.valid_until_ms <= now {
            return None;
        }
        let run = accounts::recorded_admission_key((
            selection.0.to_string(),
            offer.admission_id.clone(),
        ))?;
        state
            .spending_records
            .recovered()
            .get(&run)?
            .return_until_ms?;
        let reservation = state
            .admissions
            .open_admission(&selection.0, &offer.reservation_id)?;
        Some((run, budget::stored_hold(&reservation.row.reply_json).ok()??))
    }

    pub(crate) fn set_run_binding(&mut self, row: &RecoveredRunHold) -> RouteStateResult<bool> {
        let previous = self.spending_records()?.recovered().get(&row.run).cloned();
        match previous {
            Some(previous) if previous.issuer != row.issuer => Ok(false),
            Some(previous) => self.replace_recovered_run_hold(
                &previous,
                row.hold_id.clone(),
                row.inherited,
                row.return_until_ms,
            ),
            None => self.insert_recovered_run_hold(row),
        }
    }

    pub(crate) fn save_lookup_binding(
        &mut self,
        run: &budget::Key,
        expected: Option<&RunBinding>,
        had_binding: bool,
        issuer: &str,
        found: Option<&BudgetHold>,
        return_until_ms: Option<i64>,
    ) -> RouteStateResult<RecoveryWrite> {
        let Some(state) = self.state.as_ref() else {
            return Ok(RecoveryWrite::RunEnded);
        };
        if state.spending_run(run).is_none() {
            return Ok(RecoveryWrite::RunEnded);
        }
        let current = state.run_binding(run);
        let current = current.as_ref();
        if !RunBinding::same(current, expected)
            || state.run_has_other_hold_issuer(run, issuer)
            || found.is_some_and(|hold| hold.owner() != issuer)
        {
            return Ok(RecoveryWrite::Conflict);
        }
        if let Some(hold) = found {
            if self.release_is_excluded(issuer, &hold.hold_id)? {
                return Ok(RecoveryWrite::Conflict);
            }
        }
        let id = found.map(|hold| hold.hold_id.clone());
        if current.map_or(id.is_none() && !had_binding, |binding| {
            binding.row.hold_id == id && !binding.row.inherited
        }) {
            return Ok(RecoveryWrite::Recorded);
        }
        let saved = self.set_run_binding(&RecoveredRunHold {
            run: run.clone(),
            issuer: issuer.to_owned(),
            hold_id: id,
            inherited: false,
            return_until_ms,
        })?;
        Ok(if saved {
            RecoveryWrite::Saved
        } else {
            RecoveryWrite::Conflict
        })
    }

    pub(crate) fn run_has_other_hold_issuer(&self, run: &budget::Key, issuer: &str) -> bool {
        self.state
            .as_ref()
            .is_some_and(|state| state.run_has_other_hold_issuer(run, issuer))
    }

    pub(crate) fn save_first_run_hold(
        &mut self,
        run: &budget::Key,
        hold: &cortexkit_role_routing::account::BudgetHold,
        return_until_ms: Option<i64>,
    ) -> RouteStateResult<RecoveryWrite> {
        let Some(state) = self.state.as_ref() else {
            return Ok(RecoveryWrite::RunEnded);
        };
        let Some(open) = state.spending_run(run) else {
            return Ok(RecoveryWrite::RunEnded);
        };
        if self.release_is_excluded(hold.owner(), &hold.hold_id)?
            || state.run_has_other_hold_issuer(run, hold.owner())
        {
            return Ok(RecoveryWrite::Conflict);
        }
        if let Some(record) = state.spending_records.recovered().get(run) {
            return Ok(if record.hold_id.as_deref() == Some(&hold.hold_id) {
                RecoveryWrite::Recorded
            } else {
                RecoveryWrite::Conflict
            });
        }
        match budget::stored_hold(&open.row.reply_json) {
            Ok(Some(old)) => {
                return Ok(if budget::same_hold(&old, hold) {
                    RecoveryWrite::Recorded
                } else {
                    RecoveryWrite::Conflict
                })
            }
            Ok(None) => {}
            _ => return Ok(RecoveryWrite::Conflict),
        }
        self.insert_recovered_run_hold(&RecoveredRunHold {
            run: run.clone(),
            issuer: hold.owner().to_owned(),
            hold_id: Some(hold.hold_id.clone()),
            inherited: false,
            return_until_ms,
        })?;
        Ok(RecoveryWrite::Saved)
    }

    pub(crate) fn save_paid_run_hold(
        &mut self,
        run: &budget::Key,
        expected: Option<&RunBinding>,
        hold: &BudgetHold,
    ) -> RouteStateResult<RecoveryWrite> {
        let current = self.run_binding(run);
        if current
            .as_ref()
            .is_some_and(|binding| binding.matches(hold))
        {
            return Ok(RecoveryWrite::Recorded);
        }
        if !RunBinding::same(current.as_ref(), expected) {
            return Ok(RecoveryWrite::Conflict);
        }
        // A paid placement under the run's ID made this hold before the grant
        // failed. Unlike a lookup, routing knows it never told the runner of it.
        let return_until_ms = Some(i64::try_from(hold.expires_at_ms).unwrap_or(i64::MAX));
        if current
            .as_ref()
            .is_some_and(|binding| binding.row.hold_id.is_none())
        {
            return self.save_lookup_binding(
                run,
                expected,
                true,
                hold.owner(),
                Some(hold),
                return_until_ms,
            );
        }
        self.save_first_run_hold(run, hold, return_until_ms)
    }

    pub(super) fn retain_closing_move_hold(
        &mut self,
        principal: &str,
        id: &str,
    ) -> RouteStateResult<()> {
        self.retain_move_hold(principal, id, |_, _| false)
    }

    pub(super) fn retain_move_hold(
        &mut self,
        principal: &str,
        id: &str,
        also_closing: impl Fn(&str, &str) -> bool,
    ) -> RouteStateResult<()> {
        let Some(state) = self.state.as_ref() else {
            return Ok(());
        };
        let Some(moved) = state
            .admissions
            .open_admission(principal, id)
            .filter(|row| may_share_predecessor_hold(row))
        else {
            return Ok(());
        };
        let Some(binding) = accounts::recorded_admission_key((principal.to_owned(), id.to_owned()))
            .and_then(|key| state.run_binding(&key))
        else {
            return Ok(());
        };
        // The move is about to drop the only record of this hold. Keep the
        // issuer for any possible predecessor, but do not infer permission
        // to use the hold from a different admission's grant.
        let records = state
            .admissions
            .open
            .iter()
            .filter_map(|(_, older)| {
                let row = &older.row;
                if !precedes(older, moved)
                    || also_closing(row.principal.as_str(), &row.admission_id)
                    || !matches!(budget::stored_hold(&row.reply_json), Ok(None))
                {
                    return None;
                }
                let key = accounts::recorded_admission_key((
                    row.principal.to_string(),
                    row.admission_id.clone(),
                ))?;
                (!state.spending_records.recovered().contains_key(&key)).then(|| RecoveredRunHold {
                    run: key,
                    issuer: binding.row.issuer.clone(),
                    hold_id: binding.row.hold_id.clone(),
                    inherited: binding.row.hold_id.is_some(),
                    return_until_ms: None,
                })
            })
            .collect::<Vec<_>>();
        for record in records {
            self.insert_recovered_run_hold(&record)?;
        }
        Ok(())
    }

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
                .approvals_for_card(&card.issuer, &card.principal, &card.card)
                .any(|row| row.resolved))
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
    pub(crate) fn prune_spending_holds(
        &mut self,
        table: striatum_store::SpendingRetention,
        now_ms: i64,
        keys: &[i64],
    ) -> RouteStateResult<usize> {
        self.with_spending_records(|records, tx| records.prune_holds(tx, table, now_ms, keys))
    }

    pub(super) fn prune_card_replays(
        &mut self,
        keys: Vec<ApprovalIssuerKey>,
    ) -> RouteStateResult<()> {
        if !keys.is_empty() {
            self.with_spending_records(|records, tx| {
                for key in keys {
                    if records
                        .approvals()
                        .get(&key)
                        .is_some_and(|row| row.resolved)
                    {
                        records.resolve_approval_issuer(tx, &key, false)?;
                    }
                }
                Ok(())
            })?;
        }
        Ok(())
    }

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
        return_until_ms: Option<i64>,
    ) -> RouteStateResult<bool> {
        self.with_spending_records(|records, tx| {
            records.replace_recovered_run_hold(tx, expected, hold_id, inherited, return_until_ms)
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
