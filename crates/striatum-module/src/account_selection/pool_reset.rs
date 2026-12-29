//! Display evidence from the original account class, independent of retry and placement.

use super::*;
use cortexkit_role_routing::{
    observe::ResetsAtSource,
    pool_reset::{build_pool_reset, BlockingWindow, EligibleAccount, PoolReset},
    service_tier::ServiceTier,
};
use striatum_core::accounts::eligibility::reading_class_refuses_login;
use striatum_core::accounts::{pools::PoolKey, unmetered::pay_as_you_go_pool, PoolScope};

mod windows;
use windows::Windows;

#[cfg(test)]
#[path = "pool_reset_tests.rs"]
mod tests;

pub(super) struct Request<'a> {
    pub params: &'a AccountForParams,
    pub class: Option<&'a RouteClass<'a>>,
    pub policy: &'a AllocatorPolicy,
    /// The tier actually used for the refusal, not the initial preference.
    pub tier: Option<ServiceTier>,
    /// Unfiltered blocks read in the admission transaction supersede the class snapshot.
    pub fences: Option<&'a [Fence]>,
    pub report: Option<Report<'a>>,
    pub keep_free_percent: f64,
    pub running_account: Option<&'a str>,
    pub at_limit: Option<&'a BTreeSet<String>>,
    pub last_percent: Option<&'a BTreeSet<String>>,
    /// Running renewals don't place work again or impose a new size check.
    pub apply_size: bool,
}

#[derive(Clone, Copy)]
pub(super) struct Report<'a> {
    pub account: &'a str,
    pub credential: &'a str,
    pub window: &'a str,
    pub pool: Option<&'a PoolKey>,
    pub observed_at_ms: i64,
    pub provider_reset: Option<u64>,
    pub set_back: bool,
    pub still_exhausted: bool,
}

#[derive(Default)]
struct Account {
    eligible: bool,
    uncertain: bool,
    windows: Windows,
    readings: Vec<QuotaReading>,
}

pub(super) fn unbound_tier_logins<'a>(
    classes: &ClassContext,
    route: &'a RouteClass<'_>,
    params: &AccountForParams,
    tier: ServiceTier,
) -> BTreeSet<&'a str> {
    let registry = classes.runner_registry();
    let Some(fact) = classes.fact_for(&normalize(&params.provider), &params.model) else {
        return BTreeSet::new();
    };
    let Some(runner) = registry
        .get(&params.caller.runner)
        .filter(|runner| registry.runs(&runner.policy, fact.route_id()))
    else {
        return BTreeSet::new();
    };
    route
        .rows
        .iter()
        .filter(|row| {
            // Test the tier after included quota returns, not the price of
            // carrying on with credits while the current windows are blocked.
            crate::service_tiers::level_charge(
                &classes.credentials,
                fact,
                row,
                route.subscription,
                tier.as_str(),
                false,
                classes.now_ms.max(0) as u64,
            )
            .is_ok()
                && crate::service_tiers::runner_supports(
                    &classes.credentials,
                    runner,
                    fact,
                    row,
                    tier.as_str(),
                )
        })
        .map(|row| row.id.as_str())
        .collect()
}

/// Apply the mode's additional constraints before collecting evidence. A caller
/// passes hard pin, bound-tier membership and sign-in restrictions here, never a
/// preferred account or the accounts left after quota pruning.
pub(super) fn collect(
    classes: &ClassContext,
    request: Request<'_>,
    allows_pair: impl Fn(&str, &str) -> bool,
) -> Option<PoolReset> {
    let rows = &request.class?.rows;
    let now = classes.now_ms;
    if !classes
        .credentials
        .can_confirm_missing_login(u64::try_from(now).ok()?)
    {
        return None;
    }
    let params = request.params;
    let provider = normalize(&params.provider);
    let model = params.model.as_str();
    let capacity = striatum_core::CapacityId::from_parts(provider.as_str(), model);
    let fact = classes.fact_for(&provider, model)?;
    let tier_pending = request.tier.is_some_and(|tier| !tier.is_standard())
        && (crate::service_tiers::unobserved_account_input(&classes.credentials).is_some()
            || crate::routing_v1::runners::tier_view_unknown(
                &classes.credentials,
                &params.caller.runner,
                now,
            ));
    let size = striatum_core::accounts::input_size_class(
        params
            .request_input_tokens
            .unwrap_or_else(|| params.initial_input_bytes.div_ceil(4)),
    );
    let policy = request.policy;
    let family = policy.family_for_model(model);
    let pool = admission::request_pool(params.pool.as_deref(), &provider, model);
    let fences = request
        .fences
        .or_else(|| classes.fences.get(&provider).map(Vec::as_slice));
    let mut accounts = BTreeMap::<&str, Account>::new();
    for row in rows {
        let account = classes.account_id(row);
        let credential = row.id.as_str();
        // A requested account can be ignored. Only the offered list and
        // enforced restrictions narrow the eligible pairs.
        if !params.offers_pair(account, credential)
            || !allows_pair(account, credential)
            || row.state != "active"
            || row.condition.is_some()
            || (request.apply_size
                && !classes.size_allows(&provider, model, account, credential, size))
            || classes.eligibility.iter().any(|entry| {
                entry.provider == provider
                    && entry.credential_id == credential
                    && (entry.model.is_empty() || entry.model == model)
            })
        {
            continue;
        }

        let report = request
            .report
            .filter(|report| report.account == account && report.window != "signed_out");
        let origins: Vec<_> = classes
            .indexed_origins(&provider, account, credential, model)
            .filter(|origin| classes.origin_targets(origin, &provider, account, credential, model))
            .collect();
        if nonquota_closed(classes, &provider, model, account, credential, &origins) {
            continue;
        }
        let (view, usage) = classes.view_with_usage(row, fact, true);
        if !view.model_reach.reaches(model)
            || pay_as_you_go_pool(view.quota.as_ref(), model, &policy.model_pools).is_some()
            || view.quota.as_ref().is_some_and(|reading| {
                reading
                    .error_class
                    .as_deref()
                    .is_some_and(reading_class_refuses_login)
                    || reading
                        .stale
                        .as_ref()
                        .and_then(|stale| stale.class.as_deref())
                        .is_some_and(reading_class_refuses_login)
            })
        {
            continue;
        }

        let credit = classes.withheld_credit.get(credential);
        if credit.is_some_and(|credit| !credit.unread)
            && !classes.plan_can_pay_after_reset(row, &provider)
        {
            continue;
        }
        let lifted_policy = request
            .last_percent
            .is_some_and(|ids| ids.contains(account))
            .then(|| striatum_core::accounts::limits::without_built_in_reserve(policy));
        let mut reading_windows = Windows::default();
        let at_limit = request.at_limit.is_some_and(|ids| ids.contains(account));
        if let Some(reading) = view
            .quota
            .as_ref()
            .filter(|_| !at_limit || credit.is_some())
        {
            let kept = if request.running_account == Some(account) {
                0.0
            } else {
                request.keep_free_percent
            };
            reading_windows.read(
                reading,
                usage,
                model,
                family,
                pool.as_deref(),
                params.caller_kind(),
                now,
                policy,
                lifted_policy.as_ref().unwrap_or(policy),
                kept,
                credit.is_some(),
            );
        }
        if credit.is_some_and(|credit| !credit.unread) && !reading_windows.has_blocker() {
            continue;
        }
        let entry = accounts.entry(account).or_default();
        if tier_pending || credit.is_some_and(|credit| credit.unread) {
            entry.uncertain = true;
            continue;
        }
        entry.eligible = true;
        entry.windows.merge(reading_windows);

        if origins.iter().any(|origin| {
            let owns_probe = params
                .model_decision_id
                .as_ref()
                .is_some_and(|id| origin.claim_owner.as_ref() == Some(id));
            !owns_probe && origin.holds_capacity_quota(capacity, now)
        }) {
            // The route's retry deadline does not identify a provider window
            // or prove when this account can use it again.
            entry.windows.standing(None, None, None);
        }

        // A key kept from purchased credit needs headroom in its plan, but
        // a standing provider fence can still keep the account closed.
        if let Some(reading) = view
            .quota
            .filter(|reading| !entry.readings.contains(reading))
        {
            entry.readings.push(reading);
        }
        for origin in origins.iter().filter(|origin| {
            quota_route_origin(origin) && !classes.origin_due(origin, account, model)
        }) {
            if report.is_some_and(|report| report.replaces_route_origin(origin, model)) {
                continue;
            }
            let name = limit_window::origin_window(origin);
            let key = PoolKey::for_report(name, None, family);
            entry.windows.standing(key, name, None);
        }
    }
    for (&account, entry) in accounts.iter_mut().filter(|(_, entry)| entry.eligible) {
        let report = request
            .report
            .filter(|report| report.account == account && report.window != "signed_out");
        let mut add_fence = |fence: &Fence, stored_name: Option<&'static str>| {
            if fence.account_id != account
                || !fence.applies_to(model, family, pool.as_deref(), &policy.model_pools)
                || report.is_some_and(|report| report.same_fence(fence, stored_name, model))
                || entry
                    .readings
                    .iter()
                    .any(|reading| block_end(fence, Some(reading), now, policy).is_some())
            {
                return;
            }
            let name = pool_name(fence.pool.as_ref()).or(stored_name);
            let key = fence
                .pool
                .clone()
                .or_else(|| PoolKey::for_report(name, None, family));
            entry.windows.standing(
                key,
                name,
                future(fence.reset.at_ms(), now, ResetsAtSource::Header),
            );
        };
        if let Some(fences) = fences {
            for fence in fences.iter().filter(|fence| fence.account_id == account) {
                add_fence(fence, classes.stored_fence_window(&provider, fence));
            }
        }
        if request.fences.is_none() {
            // A preparation refusal can precede the admission transaction.
            for origin in classes
                .indexed_origins(&provider, account, "", model)
                .filter(|origin| origin.kind == "account" && origin.quota)
            {
                if let Ok(fence) = serde_json::from_str::<Fence>(&origin.evidence) {
                    if fences.is_none_or(|fences| !fences.contains(&fence)) {
                        add_fence(&fence, limit_window::origin_window(origin));
                    }
                }
            }
        }
        if let Some(report) = report.filter(|report| report.still_exhausted) {
            let key = report
                .pool_for_model(model)
                .or_else(|| PoolKey::for_report(Some(report.window), None, family));
            let name = limit_window::runner_window(report.window);
            let reset = report
                .provider_reset
                .filter(|reset| *reset > now as u64)
                .filter(|_| {
                    report.window == "credit"
                        || key.as_ref().is_some_and(|key| key.window_minutes.is_some())
                })
                .map(|reset| (reset, ResetsAtSource::Body));
            entry.windows.standing(key, name, reset);
        }
    }
    snapshot(accounts)
}

fn nonquota_closed(
    classes: &ClassContext,
    provider: &str,
    model: &str,
    account: &str,
    credential: &str,
    origins: &[&striatum_store::FenceRecheck],
) -> bool {
    classes
        .pool_walls
        .contains(&(provider.to_owned(), credential.to_owned()))
        || classes.refusals.iter().any(|refusal| {
            refusal.provider_id == provider
                && refusal.credential_id == credential
                && (refusal.code == striatum_core::route_state_store::SIGNED_OUT_FENCE_CODE
                    || !origins.iter().any(|origin| {
                        origin.kind == "credential" && classes.origin_due(origin, account, model)
                    }))
        })
        || origins.iter().any(|origin| {
            !origin.quota
                && !quota_route_origin(origin)
                && matches!(
                    origin.kind.as_str(),
                    "credential" | "observation" | "transient_route" | "non_quota_route"
                )
                && !classes.origin_due(origin, account, model)
        })
}

fn quota_route_origin(origin: &striatum_store::FenceRecheck) -> bool {
    (origin.kind == "account_route" && origin.quota)
        || (origin.kind == "non_quota_route"
            // A contradicted provider report records its actual window here.
            // A payment-key refusal never records a provider credit window.
            && limit_window::origin_window(origin).is_some())
}

impl Report<'_> {
    fn pool_for_model(self, model: &str) -> Option<PoolKey> {
        let pool = self.pool?;
        if striatum_core::quota_extract::requires_account_pool(model) {
            if let Some((name, minutes)) = pool
                .name
                .as_deref()
                .and_then(striatum_core::quota_extract::antigravity_pool_key_for_window)
            {
                // The observation stores the parsed pool and period, not the combined id.
                return Some(PoolKey {
                    window_minutes: Some(minutes),
                    scope: PoolScope::EveryModel,
                    name: Some(name.into()),
                });
            }
        }
        Some(pool.clone())
    }

    fn same_fence(self, fence: &Fence, stored_name: Option<&str>, model: &str) -> bool {
        // An elapsed report alone stops holding the run, but does not clear a
        // stored block. The stored evidence still needs its own recovery check.
        (self.still_exhausted || self.set_back)
            && fence.observed_at_ms == self.observed_at_ms
            && fence.source == ConfirmationSource::BrocaAccountLimit
            && (self.pool_for_model(model).as_ref() == fence.pool.as_ref()
                || (self.pool.is_none()
                    && (stored_name == Some(self.window)
                        || (stored_name.is_none()
                            && limit_window::runner_window(self.window).is_none()))))
    }

    fn replaces_route_origin(self, origin: &striatum_store::FenceRecheck, model: &str) -> bool {
        if !self.still_exhausted
            || origin.kind != "non_quota_route"
            || origin.credential_id.as_deref() != Some(self.credential)
            || origin.model.as_deref() != Some(model)
            || origin.evidence_at != self.observed_at_ms
            || limit_window::origin_window(origin) != Some(self.window)
        {
            return false;
        }
        // Credit blocks are credential-wide. Usage blocks without a recorded
        // pool may be from a different limit on the same credential.
        self.window == "credit"
            || contradicted_limit(origin)
                .is_some_and(|(pool, _)| Some(pool) == self.pool_for_model(model))
    }
}

fn pool_name(pool: Option<&PoolKey>) -> Option<&'static str> {
    let pool = pool?;
    let length = pool.window_minutes?;
    let kind = is_month_window(None, Some(length)).then_some("monthly");
    limit_window::window_name(length, kind)
}

fn future(at: Option<i64>, now: i64, source: ResetsAtSource) -> Option<(u64, ResetsAtSource)> {
    Some((u64::try_from(at.filter(|at| *at > now)?).ok()?, source))
}

fn snapshot(accounts: BTreeMap<&str, Account>) -> Option<PoolReset> {
    if accounts
        .values()
        .any(|account| !account.eligible && account.uncertain)
    {
        return None;
    }
    if !accounts
        .values()
        .any(|account| account.eligible && account.windows.has_blocker())
    {
        return None;
    }
    let windows: Vec<_> = accounts
        .into_iter()
        .filter(|(_, account)| account.eligible)
        .map(|(id, account)| (id, account.windows.blocking()))
        .collect();
    let eligible: Vec<_> = windows
        .iter()
        .map(|(id, windows)| EligibleAccount::new(id, windows))
        .collect();
    build_pool_reset(Some(&eligible))
}
