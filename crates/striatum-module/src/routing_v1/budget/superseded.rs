use std::collections::VecDeque;
use std::sync::Arc;

use striatum_core::route_state_store::RouteStateResult;
use striatum_store::SqliteRouteStateStore;

use super::{
    same_hold, transport, ApprovedTerms, Budget, BudgetHold, Caller, End, EndWatch, Key,
    VerdictRequest, MAX_REFUSED,
};

pub(super) struct Hold {
    run: Key,
    pub(super) endpoint: transport::Endpoint,
    pub(super) hold: BudgetHold,
    requires_return_duty: bool,
}

/// A hold found too late to use is still the run's. Keep its old endpoint for
/// end handling, without making the hold available to any spending question.
#[derive(Default)]
pub(super) struct Holds(VecDeque<Hold>);

impl std::fmt::Debug for Holds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SupersededHolds")
            .field("count", &self.0.len())
            .finish()
    }
}

impl Holds {
    pub(super) fn contains(&self, hold: &BudgetHold) -> bool {
        self.0.iter().any(|old| same_hold(&old.hold, hold))
    }

    pub(super) fn remember(
        &mut self,
        run: &Key,
        endpoint: &transport::Endpoint,
        hold: BudgetHold,
        requires_return_duty: bool,
    ) {
        let now = crate::now_ms();
        self.0.retain(|old| {
            old.hold.expires_at_ms > now && !(old.run == *run && same_hold(&old.hold, &hold))
        });
        if self.0.len() == MAX_REFUSED {
            self.0.pop_front();
        }
        if hold.expires_at_ms > now {
            self.0.push_back(Hold {
                run: run.clone(),
                endpoint: endpoint.clone(),
                hold,
                requires_return_duty,
            });
        }
    }

    pub(super) fn take(&mut self, run: &Key, end: &End, owed: Option<&BudgetHold>) -> Vec<Hold> {
        let now = crate::now_ms();
        let mut ended = Vec::new();
        let mut live = VecDeque::new();
        while let Some(old) = self.0.pop_front() {
            if old.hold.expires_at_ms <= now {
                continue;
            }
            if old.run != *run {
                live.push_back(old);
                continue;
            }
            // Once a grant names the paid placement or an offer uses it, a
            // cached issuer endpoint cannot justify returning that hold unused.
            if old.requires_return_duty && !owed.is_some_and(|owed| same_hold(owed, &old.hold)) {
                continue;
            }
            let runner_knows_hold = end.named().is_some_and(|named| same_hold(named, &old.hold));
            let placed_unused = matches!(end, End::Unused { placed: Some(placed), .. }
                if same_hold(placed, &old.hold));
            if !runner_knows_hold || placed_unused {
                ended.push(old);
            }
        }
        self.0 = live;
        ended
    }

    pub(super) fn has_other_owner(
        &self,
        run: &Key,
        now: u64,
        mut differs: impl FnMut(&str) -> bool,
    ) -> bool {
        self.0
            .iter()
            .any(|old| old.run == *run && old.hold.expires_at_ms > now && differs(old.hold.owner()))
    }
}

impl Budget {
    pub(super) fn superseded_allow(&self, caller: &Caller, generation: Option<u64>) -> bool {
        caller.spend_check_wait && generation != Some(self.1.model_spend().generation())
    }

    pub(super) async fn discard_superseded_hold(
        &self,
        store: &SqliteRouteStateStore,
        endpoint: &transport::Endpoint,
        hold: BudgetHold,
        original: &Key,
        request: &VerdictRequest,
        run: Option<&Key>,
        watch: Option<&EndWatch>,
        turn: &Arc<tokio::sync::OwnedMutexGuard<()>>,
        terms: ApprovedTerms,
    ) -> RouteStateResult<()> {
        // An extension can name or change an existing hold. A stale answer
        // doesn't give routing permission to release it or change its owner.
        if request.hold_id.is_some() {
            return Ok(());
        }
        if let Some(run) = run {
            if request.request_id != run.1
                || self
                    .0
                    .lock()
                    .unwrap()
                    .disputes
                    .covers_hold(hold.owner(), &hold.hold_id)
            {
                return Ok(());
            }
            // A stale answer cannot authorize a move, but the hold the lookup
            // found still belongs to this run at the module that answered it.
            use crate::account_state::RecoveryWrite;
            if matches!(
                self.save_run_hold(store, turn, run, original, &hold, watch)
                    .await?,
                RecoveryWrite::Saved | RecoveryWrite::Recorded
            ) {
                let mut state = self.0.lock().unwrap();
                if state.check_arriving_hold(store, run, &hold, watch).is_ok() {
                    if let Some(known) = state
                        .holds
                        .get_mut(run)
                        .filter(|known| same_hold(&known.hold, &hold))
                    {
                        known.run_owned = true;
                    } else {
                        state.superseded_holds.remember(run, endpoint, hold, false);
                    }
                }
            }
            return Ok(());
        }
        {
            let state = self.0.lock().unwrap();
            if state.disputes.covers_hold(hold.owner(), &hold.hold_id)
                || state.release_excluded(store, hold.owner(), &hold.hold_id)
                || request.request_id != original.1
            {
                return Ok(());
            }
        }
        self.exclude_unused(
            store,
            turn,
            original,
            &request.request_id,
            Some(endpoint.clone()),
            hold,
            Some(terms),
        )
        .await?;
        Ok(())
    }
}
