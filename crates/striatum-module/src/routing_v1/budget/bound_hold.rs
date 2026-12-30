use std::sync::Arc;

use striatum_core::route_state_store::{RouteStateResult, RouteStateStoreError};
use striatum_store::{AccountCommandKind, RecoveredRunHold, SqliteRouteStateStore};
use tokio::sync::OwnedMutexGuard;

use crate::account_state::{self, RecoveryWrite, RunBinding};

use super::{record_writer, transport, Budget, BudgetHold, EndWatch, Key, RunHold, State};

/// A question answers the hold and issuer that were bound when it went out.
/// Keep both views: after a move, memory can associate a hold with the run
/// that was moved, but the new admission's stored answer omits that run's ID.
#[derive(Clone, Debug, Default)]
pub(super) struct Stamp {
    recorded: Option<RunBinding>,
    pub(super) effective: Option<RunBinding>,
}

impl State {
    pub(super) fn live_run_hold(
        &self,
        store: &SqliteRouteStateStore,
        run: &Key,
    ) -> Option<RunHold> {
        let held = self.holds.get(run)?;
        (held.hold.expires_at_ms > crate::now_ms()
            && account_state::published_run_binding(store, run)
                .is_none_or(|binding| binding.matches(&held.hold)))
        .then(|| held.clone())
    }

    pub(super) fn stamp_binding(&self, store: &SqliteRouteStateStore, run: &Key) -> Stamp {
        let recorded = account_state::published_run_binding(store, run);
        let effective = self.effective_binding(run, recorded.clone());
        Stamp {
            recorded,
            effective,
        }
    }

    pub(super) fn effective_binding(
        &self,
        run: &Key,
        recorded: Option<RunBinding>,
    ) -> Option<RunBinding> {
        let held = self.holds.get(run);
        if let Some(mut binding) = recorded {
            if let Some(known) = held.filter(|known| binding.matches(&known.hold)) {
                binding.saved = Some(known.hold.clone());
            }
            return Some(binding);
        }
        held.map(|held| RunBinding {
            row: RecoveredRunHold {
                run: run.clone(),
                issuer: held.hold.owner().to_owned(),
                hold_id: Some(held.hold.hold_id.clone()),
                inherited: held.placed_by.is_none(),
                return_until_ms: None,
            },
            saved: Some(held.hold.clone()),
        })
    }
}

impl Stamp {
    pub(super) fn recorded(&self) -> Option<&RunBinding> {
        self.recorded.as_ref()
    }

    pub(super) fn agrees_with(&self, other: &Self) -> bool {
        RunBinding::same(self.effective.as_ref(), other.effective.as_ref())
    }
}

/// The applicable paid allow (or lack of one) checked again on every writer
/// run. Only a paid question under the original run ID can fill an empty row
/// or use the renewal rule to replace the run's hold.
#[derive(Clone, Debug)]
pub(super) struct Paid {
    pub(super) stamp: Stamp,
    pub(super) hold: Option<BudgetHold>,
    pub(super) exact: bool,
    pub(super) renewal: bool,
}

impl Paid {
    pub(super) fn update(
        &self,
        run: &Key,
        binding: Option<&RunBinding>,
    ) -> Result<Option<RecoveredRunHold>, ()> {
        let (Some(hold), Some(binding)) = (&self.hold, binding) else {
            return Ok(None);
        };
        if binding.matches(hold) {
            return Ok(None);
        }
        let row = &binding.row;
        if row.issuer != hold.owner()
            || !self.exact
            || (row.hold_id.is_some()
                && !(self.renewal
                    && binding
                        .saved
                        .as_ref()
                        .map_or(!row.inherited, |old| old.expires_at_ms <= crate::now_ms())))
        {
            return Err(());
        }
        Ok(Some(RecoveredRunHold {
            run: run.clone(),
            issuer: row.issuer.clone(),
            hold_id: Some(hold.hold_id.clone()),
            inherited: false,
            return_until_ms: None,
        }))
    }

    pub(super) fn check_on_writer(
        &self,
        run: &Key,
        recorded: Option<&RunBinding>,
        effective: Option<&RunBinding>,
    ) -> Result<Option<RecoveredRunHold>, ()> {
        if !RunBinding::same(self.stamp.recorded.as_ref(), recorded)
            || !RunBinding::same(self.stamp.effective.as_ref(), effective)
        {
            return Err(());
        }
        self.update(run, effective)
    }
}

impl Budget {
    pub(super) async fn change_lookup_binding(
        &self,
        store: &SqliteRouteStateStore,
        flight: &Arc<OwnedMutexGuard<()>>,
        run: &Key,
        expected: &Stamp,
        endpoint: &transport::Endpoint,
        hold: Option<&BudgetHold>,
        watch: Option<&EndWatch>,
    ) -> RouteStateResult<RecoveryWrite> {
        // The returned hold belongs to the run. Prevent unused cleanup from
        // excluding it while the writer decides whether to adopt it.
        let pin = match hold {
            Some(hold) => match self.pin_extension(store, hold.owner(), &hold.hold_id) {
                Some(pin) => Some(Arc::new(pin)),
                None => return Ok(RecoveryWrite::Conflict),
            },
            None => None,
        };
        let write = {
            let state = self.0.lock().unwrap();
            if watch.is_some_and(|watch| watch.get().is_some())
                || !account_state::spending_run_is_open(store, &run.0, &run.1)
            {
                return Ok(RecoveryWrite::RunEnded);
            }
            if !expected.agrees_with(&state.stamp_binding(store, run))
                || state.recovered_owner_differs(run, |old| old != endpoint.module())
                || state.unsaved_holds.contains_key(run)
                || state.paid_recoveries.contains_key(run)
                || !self.1.is_current(endpoint)
            {
                return Ok(RecoveryWrite::Conflict);
            }
            let command_budget = self.clone();
            let command_run = run.clone();
            let command_endpoint = endpoint.clone();
            let command_hold = hold.cloned();
            let command_expected = expected.clone();
            let budget = self.clone();
            let key = run.clone();
            let accepted = hold.cloned();
            let endpoint = endpoint.clone();
            let bridge = store.account_state_bridge().cloned();
            let pin_until_commit = pin.clone();
            record_writer::queue(
                store,
                AccountCommandKind::Repair,
                flight,
                move |tx| {
                    if !command_budget.1.is_current(&command_endpoint) {
                        return Ok(RecoveryWrite::Conflict);
                    }
                    tx.save_lookup_binding(
                        &command_run,
                        command_expected.recorded.as_ref(),
                        command_expected.effective.is_some(),
                        command_endpoint.module(),
                        command_hold.as_ref(),
                        None,
                    )
                },
                move |result| {
                    let _pin = pin_until_commit;
                    if matches!(result, Ok(RecoveryWrite::Saved | RecoveryWrite::Recorded)) {
                        let mut state = budget.0.lock().unwrap();
                        let current = bridge
                            .as_deref()
                            .and_then(|bridge| account_state::snapshot_run_binding(bridge, &key));
                        if let Some(hold) = accepted.filter(|hold| {
                            current
                                .as_ref()
                                .is_some_and(|binding| binding.matches(hold))
                        }) {
                            state.note_lookup_hold(key, hold, endpoint);
                        } else if current.is_some_and(|binding| binding.row.hold_id.is_none()) {
                            state.holds.remove(&key);
                        }
                    }
                },
            )?
        };
        write
            .await
            .map_err(|_| RouteStateStoreError::other("lookup binding save did not settle"))?
    }
}

impl State {
    fn note_lookup_hold(&mut self, run: Key, hold: BudgetHold, endpoint: transport::Endpoint) {
        if let Some(known) = self
            .holds
            .get_mut(&run)
            .filter(|known| super::same_hold(&known.hold, &hold))
        {
            known.hold = hold;
            known.placed_by = Some(endpoint.module().to_owned());
            known.run_owned = true;
            return;
        }
        self.holds.insert(
            run,
            RunHold {
                placed_by: Some(endpoint.module().to_owned()),
                hold,
                recovered_from: Some(endpoint),
                unannounced: true,
                run_owned: true,
            },
        );
    }
}
