use std::collections::HashMap;

use super::{transport::Endpoint, Budget, BudgetHold, Key};

#[derive(Clone, Debug)]
pub(super) struct Unreleased {
    endpoint: Endpoint,
    hold: BudgetHold,
}

#[derive(Debug)]
struct Obsolete {
    issuer: String,
    hold_id: String,
    pending: Option<Unreleased>,
}

/// A hold found on the old terms is no longer usable for this admission. Keep
/// its identity after release or expiry: the owner may still return the same
/// id if it linked the hold to a usage record. Questions with no known hold
/// don't belong here.
#[derive(Debug, Default)]
pub(super) struct ObsoletePlacements(HashMap<Key, Vec<Obsolete>>);

impl ObsoletePlacements {
    pub(super) fn contains(&self, admission: &Key, issuer: &str, hold_id: &str) -> bool {
        self.0.get(admission).is_some_and(|old| {
            old.iter()
                .any(|old| old.issuer == issuer && old.hold_id == hold_id)
        })
    }

    pub(super) fn remember(&mut self, admission: &Key, endpoint: Endpoint, hold: BudgetHold) {
        let issuer = endpoint.module().to_owned();
        let hold_id = hold.hold_id.clone();
        if !self.contains(admission, &issuer, &hold_id) {
            self.0.entry(admission.clone()).or_default().push(Obsolete {
                issuer,
                hold_id,
                pending: Some(Unreleased { endpoint, hold }),
            });
        }
    }

    pub(super) fn pending(&mut self, admission: &Key, now: u64) -> Option<Unreleased> {
        let holds = self.0.get_mut(admission)?;
        for old in holds {
            if old
                .pending
                .as_ref()
                .is_some_and(|pending| pending.hold.expires_at_ms <= now)
            {
                old.pending = None;
            } else if let Some(pending) = &old.pending {
                return Some(pending.clone());
            }
        }
        None
    }

    fn settled(&mut self, admission: &Key, pending: &Unreleased) {
        if let Some(old) = self.0.get_mut(admission).into_iter().flatten().find(|old| {
            old.issuer == pending.endpoint.module() && old.hold_id == pending.hold.hold_id
        }) {
            old.pending = None;
        }
    }
}

impl Budget {
    pub(super) async fn release_obsolete(&self, admission: &Key, pending: Unreleased) -> bool {
        let hold = &pending.hold;
        let issuer = pending.endpoint.module();
        let live = self.0.lock().unwrap().holds.values().any(|known| {
            known.hold.expires_at_ms > crate::now_ms()
                && known.hold.hold_id == hold.hold_id
                && known
                    .recovered_from
                    .as_ref()
                    .map(Endpoint::module)
                    .or(known.placed_by.as_deref())
                    .is_none_or(|known_issuer| known_issuer == issuer)
        });
        let released = if !live && crate::now_ms() < hold.expires_at_ms {
            // A reconnect may give the issuer a new connection. If another
            // tracker is selected, the original endpoint still names only the issuer.
            let endpoint = self
                .1
                .endpoint_for(Some(issuer))
                .unwrap_or_else(|| pending.endpoint.clone());
            self.give_back(endpoint, &hold.hold_id).await
        } else {
            false
        };
        if released || crate::now_ms() >= hold.expires_at_ms {
            self.0
                .lock()
                .unwrap()
                .obsolete_placements
                .settled(admission, &pending);
            true
        } else {
            false
        }
    }
}
