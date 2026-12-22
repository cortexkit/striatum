use std::sync::{Arc, Mutex, OnceLock, Weak};

use crate::broca_credentials::{BrocaCredentials, SharedBrocaCredentials};

const TTL_MS: i64 = 120_000;

struct Reservation {
    scope: Weak<Mutex<BrocaCredentials>>,
    provider: String,
    credential: String,
    owner: String,
    expires_at: i64,
}

fn reservations() -> &'static Mutex<Vec<Reservation>> {
    static RESERVATIONS: OnceLock<Mutex<Vec<Reservation>>> = OnceLock::new();
    RESERVATIONS.get_or_init(Default::default)
}

fn live(now: i64) -> std::sync::MutexGuard<'static, Vec<Reservation>> {
    let mut reservations = reservations()
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    reservations.retain(|entry| entry.expires_at > now && entry.scope.strong_count() > 0);
    reservations
}

/// One reservation: provider, credential, owner and end.
pub(super) type Held = (String, String, String, i64);

/// Every reservation of one credentials view.
pub(super) fn held(scope: &Weak<Mutex<BrocaCredentials>>, now: i64) -> Vec<Held> {
    live(now)
        .iter()
        .filter(|entry| entry.scope.ptr_eq(scope))
        .map(|entry| {
            (
                entry.provider.clone(),
                entry.credential.clone(),
                entry.owner.clone(),
                entry.expires_at,
            )
        })
        .collect()
}

pub(super) fn blocked_until(
    scope: &Weak<Mutex<BrocaCredentials>>,
    provider: &str,
    credential: &str,
    owner: Option<&str>,
    now: i64,
) -> Option<i64> {
    live(now)
        .iter()
        .find(|entry| {
            entry.scope.ptr_eq(scope)
                && entry.provider == provider
                && entry.credential == credential
                && Some(entry.owner.as_str()) != owner
        })
        .map(|entry| entry.expires_at)
}

/// Selection holds prospective probes while scoring. A durable decision claim
/// replaces the chosen credential's hold. Dropping the scoring view releases
/// the other holds, including all holds when selection fails.
pub(super) struct Selection {
    scope: Weak<Mutex<BrocaCredentials>>,
    pub owner: String,
}

impl Selection {
    pub fn new(
        credentials: &SharedBrocaCredentials,
        probes: Vec<(String, String)>,
        now: i64,
    ) -> (Self, Vec<(String, String, i64)>) {
        let scope = Arc::downgrade(credentials);
        let owner = super::new_id("probe");
        let mut reservations = live(now);
        let mut blocked = Vec::new();
        for (provider, credential) in probes {
            if let Some(holder) = reservations.iter().find(|entry| {
                entry.scope.ptr_eq(&scope)
                    && entry.provider == provider
                    && entry.credential == credential
            }) {
                if holder.owner != owner {
                    blocked.push((provider, credential, holder.expires_at));
                }
            } else {
                reservations.push(Reservation {
                    scope: scope.clone(),
                    provider,
                    credential,
                    owner: owner.clone(),
                    expires_at: now.saturating_add(TTL_MS),
                });
            }
        }
        (Self { scope, owner }, blocked)
    }

    pub fn release_selected(&self, provider: &str, credential: &str, now: i64) {
        live(now).retain(|entry| {
            !(entry.scope.ptr_eq(&self.scope)
                && entry.provider == provider
                && entry.credential == credential
                && entry.owner == self.owner)
        });
    }
}

impl Drop for Selection {
    fn drop(&mut self) {
        reservations()
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .retain(|entry| !entry.scope.ptr_eq(&self.scope) || entry.owner != self.owner);
    }
}

/// What a probe claim found: another owner's reservation, which refuses the
/// claim without asking the store, or the store's answer.
pub(super) enum ProbeClaim {
    /// Another owner's live reservation holds the probe until this time.
    ReservedUntil(i64),
    Store(striatum_store::CredentialProbeClaim),
}

pub(super) fn claim(
    scope: &Weak<Mutex<BrocaCredentials>>,
    provider: &str,
    credential: &str,
    owner: Option<&str>,
    now: i64,
    claim: impl FnOnce() -> striatum_core::route_state_store::RouteStateResult<
        striatum_store::CredentialProbeClaim,
    >,
) -> striatum_core::route_state_store::RouteStateResult<ProbeClaim> {
    let mut reservations = live(now);
    if let Some(holder) = reservations.iter().find(|entry| {
        entry.scope.ptr_eq(scope)
            && entry.provider == provider
            && entry.credential == credential
            && Some(entry.owner.as_str()) != owner
    }) {
        return Ok(ProbeClaim::ReservedUntil(holder.expires_at));
    }
    let claimed = claim()?;
    if matches!(claimed, striatum_store::CredentialProbeClaim::Claimed) {
        reservations.retain(|entry| {
            !entry.scope.ptr_eq(scope)
                || entry.provider != provider
                || entry.credential != credential
        });
    }
    Ok(ProbeClaim::Store(claimed))
}
