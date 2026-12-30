//! Provider-independent account policy and per-admission facts.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::{AccountView, CreditExpiry, EpochMs, Fence, PoolKey, QuotaReading};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountStrategy {
    #[default]
    Sticky,
    RoundRobin,
    Hybrid,
    Ordered,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PoolFloor {
    pub key: PoolKey,
    pub remaining_percent: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CreditReading {
    pub observed_at_ms: EpochMs,
    pub spendable: bool,
    /// A prepaid balance the provider draws once the plan's limit is reached
    /// (the `credits` pool), as opposed to metered overage billed afterwards
    /// (`extra_usage`). Only prepaid credits may carry new work while routing's
    /// reserve, rather than the plan's limit, holds an account back.
    pub prepaid: bool,
}

impl CreditReading {
    pub(super) fn is_recent_at(&self, now: EpochMs) -> bool {
        (0..15 * 60_000).contains(&now.saturating_sub(self.observed_at_ms))
    }
}

/// How busy an account is and when it was last given work.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AccountRuns {
    pub in_progress: usize,
    /// `None` for an account that never had any.
    pub last_admitted_ms: Option<EpochMs>,
}

/// How far back an account's work counts when nothing says when its usage was
/// last measured. API keys never have a reading: with their whole history
/// counted, a new key would get every new conversation until it caught up.
pub const RECENT_WORK_MS: EpochMs = 5 * 60 * 60 * 1_000;

/// Facts that vary by admission, rather than operator policy. Unknown facts
/// are left absent; in particular no report fabricates a credit balance.
#[derive(Debug, Clone, Default)]
pub struct AllocationContext {
    pub fork_parent: Option<ForkParent>,
    /// The request extends the lease of work that already runs on the
    /// conversation's pin. It stays on that login or is refused.
    pub renewal: bool,
    /// The request extends a pin whose run is over. A new request's rules
    /// decide, but only about the pin's own login.
    pub renewal_without_run: bool,
    /// An explicit reassignment recovers work from an existing pin. It does
    /// not use the login preference for a new turn.
    pub reassigning: bool,
    /// Account-wide route fences exclude cold placement without hiding vault identities.
    pub route_fenced: BTreeSet<String>,
    /// Accounts that are only paused, after a transient error or a route fence,
    /// each with the time routing tries it again. One of them comes back by
    /// itself, so its free quota is waited for before credit is paid. An
    /// account can be named here after it lost its login for this decision.
    pub pauses: BTreeMap<String, EpochMs>,
    /// The conversation has a run in progress. It stays where it is: only its
    /// next run leaves an account that charges credit.
    pub mid_run: bool,
    /// The request moves or goes on with work that has begun, which should end
    /// rather than stop at the share in `keep_free_percent`.
    pub finishes_work: bool,
    /// The percent of each account's week that a person keeps for their own
    /// chats, for a request that may not use it. 0 when nothing is kept from
    /// this request.
    ///
    /// It stands beside the reserves of the policy, because it isn't one that
    /// bought credit may step over or that waiting work may use up: it only
    /// decides where work is placed.
    pub keep_free_percent: f64,
    /// Place this request on a plan or not at all, because paying is refused.
    pub plans_only: bool,
    /// The selection did not authorize paid credit, even for an existing run.
    pub project_nonpayable: bool,
    /// The retry time of a short observation backoff on the established pin.
    pub pinned_backoff_until_ms: Option<EpochMs>,
    /// A live account view excluded from continuation placement, used only to
    /// explain why an affinity to that exact login was left.
    pub continuation_pin_view: Option<Arc<AccountView>>,
    pub credential_probe_notes: BTreeMap<String, String>,
    /// Confirmed account or pool blocks bypassed for a due quota probe.
    /// They still invalidate an existing pin when another account can serve it.
    pub due_quota_probe_fences: Vec<Fence>,
    pub credit_backed_billing_probes: BTreeSet<String>,
    pub hold_ok: Option<bool>,
    pub parent_account_id: Option<String>,
    pub credits: BTreeMap<String, CreditReading>,
    /// Accounts that are missing in [`Self::credits`], because their last known
    /// reading is marked as an older value or left out for its age, although it
    /// showed credit that can be spent. That is enough to ask whether a request
    /// may cost money, but never to open credit. The value is the reading itself
    /// where the account's view leaves it out.
    pub older_credit: BTreeMap<String, Option<QuotaReading>>,
    /// For the strategies that spread work by runs in progress. Without them,
    /// the admissions of [`super::types::AllocatorState`] are counted.
    pub runs: BTreeMap<String, AccountRuns>,
    /// Accounts that work which would otherwise stop may use up to the
    /// provider's own limit: routing's built-in reserves don't count there.
    pub last_percent: BTreeSet<String>,
    /// Accounts whose reading stands at the limit without a refusal of the
    /// provider. The one request let through finds out whether it's true.
    pub at_limit: BTreeSet<String>,
    /// Credit expiry priority keyed by credential, separate from quota and eligibility.
    pub credit_expiry_by_credential: BTreeMap<String, CreditExpiry>,
}

/// A granted parent resolved by the router under the requesting principal.
#[derive(Debug, Clone)]
pub struct ForkParent {
    pub admission_id: String,
    pub account_id: String,
    pub credential_id: String,
    pub pin_id: String,
    pub pin_generation: u64,
    /// A refusal-backed route or credential block outside the account fences.
    pub blocked_until_ms: Option<EpochMs>,
}

/// Input-size bands are powers of two in tokens. A refusal at 169k tokens
/// therefore restricts 128k..256k, never a small prompt or the entire pool.
pub fn input_size_class(tokens: u64) -> u32 {
    63 - tokens.max(1).leading_zeros()
}
