use std::sync::{Arc, Weak};

use cortexkit_role_routing::account::BudgetHold;
use striatum_core::route_state_store::{RouteStateResult, RouteStateStoreError};
use striatum_store::{AccountCommandKind, SqliteRouteStateStore};
use tokio::sync::OwnedMutexGuard;

use crate::account_state::{self, RecoveryWrite};

use super::{
    moves::HoldRejected, record_writer, same_hold, transport, Budget, End, EndWatch, Key, State,
};

pub(super) fn return_due(
    store: &SqliteRouteStateStore,
    run: &Key,
    end: &End,
) -> Option<BudgetHold> {
    if matches!(end, End::Unknown) {
        return None;
    }
    let records = account_state::published_spending_records(store)?;
    let row = records.recovered().get(run)?;
    let expiry = row
        .return_until_ms
        .and_then(|expiry| u64::try_from(expiry).ok())
        .filter(|expiry| *expiry > crate::now_ms())?;
    let hold = BudgetHold::new(row.hold_id.as_ref()?, expiry).with_owner(&row.issuer);
    (!end.named().is_some_and(|named| same_hold(named, &hold))).then_some(hold)
}

/// A paid answer not yet recorded in either a grant or a recovered-hold row.
/// The attempt owns the strong reference through a settings restart. If that
/// reference drops before settlement, the next flight can save the hold but
/// cannot extend it before the save commits.
#[derive(Debug)]
pub(super) struct PaidRecovery {
    work: Key,
    hold: BudgetHold,
    endpoint: transport::Endpoint,
    flight: Weak<()>,
    binding: super::bound_hold::Stamp,
}

impl PaidRecovery {
    pub(super) fn belongs_to(&self, work: &Key) -> bool {
        self.work == *work && self.flight.strong_count() != 0
    }
}

impl State {
    pub(super) fn recovered_owner_differs(
        &self,
        run: &Key,
        mut differs: impl FnMut(&str) -> bool,
    ) -> bool {
        self.unsaved_holds
            .get(run)
            .is_some_and(|hold| differs(hold.owner()))
            || self
                .spending_records
                .recovered()
                .get(run)
                .is_some_and(|row| differs(&row.issuer))
            || self
                .paid_recoveries
                .get(run)
                .is_some_and(|paid| differs(paid.hold.owner()))
    }

    pub(super) fn provisional_hold(&self, hold: &BudgetHold) -> bool {
        self.paid_recoveries
            .values()
            .any(|paid| same_hold(&paid.hold, hold))
    }

    fn finish_recovery(&mut self, run: &Key, flight: &Weak<()>, retain_at_end: bool) {
        if self
            .paid_recoveries
            .get(run)
            .is_some_and(|paid| paid.flight.ptr_eq(flight))
        {
            let paid = self.paid_recoveries.remove(run).unwrap();
            if retain_at_end {
                self.superseded_holds
                    .remember(run, &paid.endpoint, paid.hold, true);
            }
        }
    }
}

impl Budget {
    pub(super) fn hold_owner_changed(
        &self,
        store: &SqliteRouteStateStore,
        run: &Key,
        work: &Key,
        issuer: &str,
    ) -> bool {
        let state = self.0.lock().unwrap();
        state.recovered_owner_differs(run, |owner| owner != issuer)
            || state.unsaved_holds.contains_key(run)
            || state
                .paid_recoveries
                .get(run)
                .is_some_and(|paid| !paid.belongs_to(work))
            || account_state::published_run_has_other_hold_issuer(store, run, issuer)
    }

    pub(super) fn accept_paid_recovery(
        &self,
        store: &SqliteRouteStateStore,
        run: &Key,
        work: &Key,
        hold: &BudgetHold,
        endpoint: &transport::Endpoint,
        watch: Option<&EndWatch>,
        expected: Option<&super::bound_hold::Stamp>,
    ) -> Result<Arc<()>, HoldRejected> {
        let mut state = self.0.lock().unwrap();
        state.check_arriving_hold(store, run, hold, watch)?;
        let binding = state.stamp_binding(store, run);
        if expected.is_some_and(|expected| !expected.agrees_with(&binding)) {
            return Err(HoldRejected::OtherOwner);
        }
        if state.paid_recoveries.contains_key(run) || state.unsaved_holds.contains_key(run) {
            return Err(HoldRejected::OtherOwner);
        }
        let flight = Arc::new(());
        state.paid_recoveries.insert(
            run.clone(),
            PaidRecovery {
                work: work.clone(),
                hold: hold.clone(),
                endpoint: endpoint.clone(),
                flight: Arc::downgrade(&flight),
                binding,
            },
        );
        Ok(flight)
    }

    /// Record the first hold for a run, both after a lookup and when a paid
    /// answer won't be recorded in a grant. Queue while holding the same lock
    /// that orders acceptance against a release mark, but settle off the lock.
    pub(super) async fn save_run_hold(
        &self,
        store: &SqliteRouteStateStore,
        flight: &Arc<OwnedMutexGuard<()>>,
        run: &Key,
        work: &Key,
        hold: &BudgetHold,
        watch: Option<&EndWatch>,
    ) -> RouteStateResult<RecoveryWrite> {
        let write = {
            let mut state = self.0.lock().unwrap();
            if watch.is_some_and(|watch| watch.get().is_some())
                || !account_state::spending_run_is_open(store, &run.0, &run.1)
            {
                return Ok(RecoveryWrite::RunEnded);
            }
            if state.release_excluded(hold.owner(), &hold.hold_id)
                || state.recovered_owner_differs(run, |issuer| issuer != hold.owner())
                || state
                    .holds
                    .get(run)
                    .is_some_and(|known| known.hold.owner() != hold.owner())
                || state
                    .unsaved_holds
                    .get(run)
                    .is_some_and(|old| !same_hold(old, hold))
                || state.paid_recoveries.get(run).is_some_and(|paid| {
                    !same_hold(&paid.hold, hold)
                        || (paid.flight.strong_count() != 0 && !paid.belongs_to(work))
                })
            {
                return Ok(RecoveryWrite::Conflict);
            }
            let paid = state
                .paid_recoveries
                .get(run)
                .filter(|paid| same_hold(&paid.hold, hold));
            let paid_flight = paid.map(|paid| paid.flight.clone());
            let paid_binding = paid.map(|paid| paid.binding.clone());
            if let Some(record) = account_state::published_spending_records(store)
                .as_ref()
                .and_then(|records| records.recovered().get(run))
            {
                if record.issuer != hold.owner()
                    || (record.hold_id.is_some()
                        && record.hold_id.as_deref() != Some(&hold.hold_id))
                    || (record.hold_id.is_none()
                        && !paid_binding.as_ref().is_some_and(|binding| {
                            binding
                                .effective
                                .as_ref()
                                .is_some_and(|old| old.row.hold_id.is_none())
                        }))
                {
                    return Ok(RecoveryWrite::Conflict);
                }
                if record.issuer == hold.owner() && record.hold_id.as_deref() == Some(&hold.hold_id)
                {
                    state.unsaved_holds.remove(run);
                    if let Some(flight) = &paid_flight {
                        state.finish_recovery(run, flight, true);
                    }
                    return Ok(RecoveryWrite::Recorded);
                }
            }
            state.unsaved_holds.insert(run.clone(), hold.clone());
            let budget = self.clone();
            let key = run.clone();
            let accepted = hold.clone();
            let command_key = key.clone();
            let command_hold = accepted.clone();
            record_writer::queue(
                store,
                AccountCommandKind::Repair,
                flight,
                move |tx| {
                    if let Some(binding) = &paid_binding {
                        return tx.save_paid_run_hold(
                            &command_key,
                            binding.recorded(),
                            &command_hold,
                        );
                    }
                    tx.save_first_run_hold(&command_key, &command_hold, None)
                },
                move |result| {
                    if let Ok(outcome) = result {
                        let mut state = budget.0.lock().unwrap();
                        if state
                            .unsaved_holds
                            .get(&key)
                            .is_some_and(|old| same_hold(old, &accepted))
                        {
                            state.unsaved_holds.remove(&key);
                        }
                        if let Some(flight) = &paid_flight {
                            state.finish_recovery(
                                &key,
                                flight,
                                matches!(outcome, RecoveryWrite::Saved | RecoveryWrite::Recorded),
                            );
                        }
                    }
                },
            )?
        };
        write
            .await
            .map_err(|_| RouteStateStoreError::other("recovered hold save did not settle"))?
    }

    pub(super) async fn retry_run_hold(
        &self,
        store: &SqliteRouteStateStore,
        flight: &Arc<OwnedMutexGuard<()>>,
        run: &Key,
    ) -> RouteStateResult<bool> {
        let hold = {
            let state = self.0.lock().unwrap();
            if let Some(paid) = state.paid_recoveries.get(run) {
                if paid.flight.strong_count() != 0 {
                    return Ok(false);
                }
                Some(paid.hold.clone())
            } else {
                state.unsaved_holds.get(run).cloned()
            }
        };
        let Some(hold) = hold else {
            return Ok(true);
        };
        self.save_run_hold(store, flight, run, run, &hold, None)
            .await
            .map(|outcome| outcome != RecoveryWrite::Conflict)
    }
}

impl State {
    pub(super) fn forget_paid_recovery(&mut self, run: &Key, flight: &Arc<()>) {
        self.finish_recovery(run, &Arc::downgrade(flight), false);
    }
}
