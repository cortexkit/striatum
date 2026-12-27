use std::collections::VecDeque;

use super::{
    transport, Budget, BudgetHold, Caller, End, EndWatch, Key, RunHold, State, VerdictRequest,
    MAX_REFUSED,
};

pub(super) struct Hold {
    run: Key,
    pub(super) endpoint: transport::Endpoint,
    pub(super) hold: BudgetHold,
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
    fn remember(&mut self, run: &Key, endpoint: &transport::Endpoint, hold: BudgetHold) {
        let now = crate::now_ms();
        self.0.retain(|old| {
            old.hold.expires_at_ms > now
                && !(old.run == *run
                    && old.endpoint.module() == endpoint.module()
                    && old.hold.hold_id == hold.hold_id)
        });
        if self.0.len() == MAX_REFUSED {
            self.0.pop_front();
        }
        if hold.expires_at_ms > now {
            self.0.push_back(Hold {
                run: run.clone(),
                endpoint: endpoint.clone(),
                hold,
            });
        }
    }

    pub(super) fn take(&mut self, run: &Key, end: &End) -> Vec<Hold> {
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
            let runner_knows_hold = end
                .named()
                .is_some_and(|named| named.hold_id == old.hold.hold_id);
            let placed_unused = matches!(end, End::Unused { placed: Some(placed), .. }
                if placed.hold_id == old.hold.hold_id);
            if !runner_knows_hold || placed_unused {
                ended.push(old);
            }
        }
        self.0 = live;
        ended
    }
}

impl State {
    pub(super) fn fence_recovered_hold(&mut self, run: &Key, recovered: RunHold) {
        let Some(endpoint) = recovered.recovered_from else {
            return;
        };
        if self.holds.get(run).is_some_and(|active| {
            active.unannounced
                && active.hold.hold_id == recovered.hold.hold_id
                && active
                    .recovered_from
                    .as_ref()
                    .is_some_and(|issuer| issuer.module() == endpoint.module())
        }) {
            self.holds.remove(run);
            self.superseded_holds
                .remember(run, &endpoint, recovered.hold);
        }
    }
}

impl Budget {
    pub(super) fn superseded_allow(&self, caller: &Caller, generation: Option<u64>) -> bool {
        caller.spend_check_wait && generation != Some(self.1.model_spend().generation())
    }

    pub(super) fn discard_superseded_hold(
        &self,
        endpoint: &transport::Endpoint,
        hold: BudgetHold,
        original: &Key,
        request: &VerdictRequest,
        run: Option<&Key>,
        watch: Option<&EndWatch>,
        turn: &mut Option<tokio::sync::OwnedMutexGuard<()>>,
    ) {
        // An extension can name or change an existing hold. A stale answer
        // doesn't give routing permission to release it or change its owner.
        if request.hold_id.is_some() {
            return;
        }
        {
            let mut state = self.0.lock().unwrap();
            if state
                .holds
                .values()
                .any(|known| known.hold.hold_id == hold.hold_id)
                || state.disputes.covers_hold(&hold.hold_id)
            {
                return;
            }
            if let Some(run) = run {
                if request.request_id != run.1 {
                    return;
                }
                match watch.and_then(|watch| watch.get()) {
                    None => {
                        state.superseded_holds.remember(run, endpoint, hold);
                        return;
                    }
                    Some(Some(named)) if named.hold_id == hold.hold_id => return,
                    Some(_) => {}
                }
            } else if request.request_id != original.1 {
                return;
            }
        }

        // Answer the runner without waiting for the release. Keep this
        // admission's turn until it settles so a retry can't get the same hold
        // back while the earlier attempt is still giving it away.
        let turn = turn
            .take()
            .expect("only one superseded hold can be released per attempt");
        let budget = self.clone();
        let endpoint = endpoint.clone();
        tokio::spawn(async move {
            let _turn = turn;
            budget.give_back(endpoint, &hold.hold_id).await;
        });
    }
}
