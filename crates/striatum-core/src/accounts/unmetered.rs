//! Quota pools the provider names for an account but does not measure.
//!
//! Some logins (a Google Workspace Antigravity sign-in, for one) report which
//! pools exist and how each is paid for, but no usage numbers. A pool the
//! plan covers is used as if it had room, at the same neutral weight as an
//! account with no reading, until routing's own exhaustion record for that
//! account and pool says otherwise. A pool billed per request is never chosen
//! for a model that draws on it: nothing would check what it spends.
//!
//! Such a pool carries no percentage and no reset time, so it never lifts a
//! block, never counts as headroom and never appears as a share used.

use serde::{Deserialize, Serialize};

use super::types::QuotaReading;
use crate::quota_extract::{antigravity_capacity_draws_on_pool, ModelPool};

/// How requests on an unmetered pool are paid for, as routing acts on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnmeteredCharge {
    /// The plan covers the pool; its usage is simply not reported.
    Included,
    /// Each request may cost money beyond the plan. A charge value routing
    /// does not know is read as this.
    PayAsYouGo,
}

/// One unmetered pool of an account's latest reading.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnmeteredPoolReading {
    /// The pool id, named like the pooled windows without their period
    /// (`gemini`, `3p`).
    pub pool: String,
    pub charge: UnmeteredCharge,
}

impl UnmeteredPoolReading {
    pub fn from_usage(pool: &crate::quota::UnmeteredPool) -> Self {
        Self {
            pool: pool.id.clone(),
            charge: if pool.included() {
                UnmeteredCharge::Included
            } else {
                UnmeteredCharge::PayAsYouGo
            },
        }
    }
}

/// The unmetered pools of `reading` that `model` draws on, by the same pool
/// membership the pooled windows use.
fn drawn<'r>(
    reading: &'r QuotaReading,
    model: &'r str,
    model_pools: &'r [ModelPool],
) -> impl Iterator<Item = &'r UnmeteredPoolReading> + 'r {
    reading
        .unmetered_pools
        .iter()
        .filter(move |pool| antigravity_capacity_draws_on_pool(model, &pool.pool, model_pools))
}

/// The first pay-as-you-go pool `model` would draw on, if any. The account
/// must not serve that model at all.
pub fn pay_as_you_go_pool<'r>(
    reading: Option<&'r QuotaReading>,
    model: &'r str,
    model_pools: &'r [ModelPool],
) -> Option<&'r str> {
    drawn(reading?, model, model_pools)
        .find(|pool| pool.charge == UnmeteredCharge::PayAsYouGo)
        .map(|pool| pool.pool.as_str())
}

/// Whether `model` draws on at least one unmetered pool of the reading and
/// every unmetered pool it draws on is covered by the plan.
pub fn covered_by_included_pool(
    reading: &QuotaReading,
    model: &str,
    model_pools: &[ModelPool],
) -> bool {
    let mut pools = drawn(reading, model, model_pools).peekable();
    pools.peek().is_some() && pools.all(|pool| pool.charge == UnmeteredCharge::Included)
}

/// Whether a Usage Limits reading names any unmetered pool. Such a reading
/// has no window, so it is no quota signal, yet routing must still read
/// which of its pools are billed per request.
pub fn usage_names_unmetered_pools(usage: &crate::quota::Usage) -> bool {
    usage
        .unmetered_pools
        .as_ref()
        .is_some_and(|pools| !pools.is_empty())
}

/// Whether the routed capacity draws on an unmetered pool of `usage`. The
/// account can then be asked about the model: a plan-covered pool serves it
/// at a neutral weight and a pay-as-you-go pool refuses it by name, rather
/// than the account reading as unable to serve the model at all.
pub fn usage_draws_on_unmetered_pool(
    usage: &crate::quota::Usage,
    capacity_key: &str,
    model_pools: &[ModelPool],
) -> bool {
    usage
        .unmetered_pools
        .iter()
        .flatten()
        .any(|pool| antigravity_capacity_draws_on_pool(capacity_key, &pool.id, model_pools))
}
