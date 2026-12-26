//! What a renewal extends: a run in progress, or a pin whose run is over.

use super::admission::{CandidateParams, CandidatesParams};
use super::*;

#[derive(Clone, Debug, Default)]
pub(super) enum RenewedRun {
    /// Memory can't say. The renewal is treated like one of a run in progress.
    #[default]
    Unknown,
    Running {
        /// The key of the admission that the run was admitted with.
        admission: String,
        login: String,
    },
    /// The run has ended, or gave no sign of life for half an hour. Then a
    /// renewal must not get past anything that would stop a new request.
    Over {
        /// The pin's login. `None` when the runner's own list leaves it out:
        /// that list then says why the request is refused.
        own: Option<CandidatesParams>,
    },
}

impl RenewedRun {
    pub(super) fn running(&self) -> Option<&str> {
        match self {
            Self::Running { admission, .. } => Some(admission),
            _ => None,
        }
    }

    /// The one login that the renewal can be granted on.
    pub(super) fn own_login(&self) -> Option<&str> {
        match self {
            Self::Running { login, .. } => Some(login),
            Self::Over { own } => own
                .as_ref()
                .and_then(|own| own.accounts.first())
                .map(|account| account.credential_id.as_str()),
            Self::Unknown => None,
        }
    }
}

/// Reads only the published account state.
pub(super) fn renewed_run(
    params: &AccountForParams,
    principal: &str,
    ctx: &Ctx<'_>,
    provider: &str,
    published: &crate::account_state::Published<'_>,
) -> RenewedRun {
    let Some((pin, generation)) = params.pin_to_renew() else {
        return RenewedRun::Unknown;
    };
    // No such pin: the writer answers that the pin has changed.
    let Some(renewed) = published.run_on_pin(principal, provider, (pin, generation), |salt| {
        conversation_hash(salt, principal, &params.conversation_key)
    }) else {
        return RenewedRun::Unknown;
    };
    if let Some(admission) = renewed.running {
        return RenewedRun::Running {
            admission,
            login: renewed.credential_id,
        };
    }
    let signed_in = ctx.classes.as_ref().is_none_or(|classes| {
        classes.credentials.listed_credentials().iter().any(|row| {
            row.id == renewed.credential_id && row.state == "active" && row.condition.is_none()
        })
    });
    if !signed_in {
        // Needs a new sign-in, whether or not something still runs.
        return RenewedRun::Unknown;
    }
    let offered = params.offers_pair(&renewed.account_id, &renewed.credential_id);
    RenewedRun::Over {
        own: offered.then(|| CandidatesParams {
            view_digest: String::new(),
            accounts: vec![CandidateParams {
                account_id: renewed.account_id,
                credential_id: renewed.credential_id,
            }],
        }),
    }
}

/// Whether the run that `params` was judged to extend has ended meanwhile. Its
/// end can be committed after that judgement and before the writer's turn.
pub(super) fn run_has_ended(
    tx: &AccountCommand<'_>,
    params: &AccountForParams,
    principal: &str,
    provider: &str,
    now: i64,
) -> bool {
    params.renewed_run.running().is_some()
        && params
            .pin_to_renew()
            .and_then(|pin| {
                tx.run_on_pin(principal, provider, pin, now, |salt| {
                    conversation_hash(salt, principal, &params.conversation_key)
                })
            })
            // On another pin, the writer answers that the pin has changed.
            .is_some_and(|renewed| renewed.running.is_none())
}
