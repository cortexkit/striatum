//! The plans on the page: one row per provider with a sign-in or key here.

use super::models::Plan;
use super::*;
use crate::account_selection::{Ctx, UnusableReason};
use crate::routing_v1::account_choices::grouped;
use crate::settings_page::{Cell, Source, Target};
use striatum_core::accounts::AccountStrategy;
use striatum_core::billing::RouteBilling;

#[derive(Serialize)]
pub(super) struct Row {
    id: String,
    billing: RouteBilling,
    accounts: Vec<AccountRow>,
    keep_free_percent: Setting<f64>,
    strategy: Setting<AccountStrategy>,
    account_order: AccountOrder,
    /// Null unless the plan is pay-per-use.
    paid_automatic: Option<Setting<bool>>,
    tasks: BTreeMap<String, Cell>,
}

#[derive(Serialize)]
struct AccountRow {
    account_id: String,
    label: Option<String>,
    /// The most used window, ignoring limited windows on ready accounts if any
    /// window still has headroom. Null when routing has no reading it trusts.
    used_percent: Option<f64>,
    window: Option<String>,
    resets_at_ms: Option<i64>,
    /// `ready`, `out_of_quota`, `unavailable`, or the vault's reason why the
    /// login can't be used.
    state: String,
    /// Why the account is `unavailable`, where routing knows it.
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<UnusableReason>,
}

#[derive(Serialize)]
struct AccountOrder {
    source: Source,
    locked: Option<Locked>,
    account_ids: Vec<String>,
}

pub(super) fn rows(shown: &Shown, view: &View<'_>, deps: &Deps<'_>) -> Vec<Row> {
    let quota = Arc::new(std::sync::Mutex::new(
        shown.known.classes.quota.as_ref().clone(),
    ));
    shown
        .known
        .plans
        .iter()
        .map(|(id, plan)| {
            let target = Target::Plan(id.clone());
            let order = view.account_order(id);
            Row {
                billing: plan.billing,
                accounts: accounts(id, plan, shown, deps, &quota),
                keep_free_percent: view.keep_free(id),
                strategy: view.strategy(Some(id)),
                account_order: AccountOrder {
                    source: order.source,
                    locked: order.locked,
                    account_ids: order.value,
                },
                paid_automatic: view.paid_automatic(id),
                tasks: shown
                    .tasks
                    .iter()
                    .map(|task| (task.id.clone(), view.cell(&target, &task.id)))
                    .collect(),
                id: id.clone(),
            }
        })
        .collect()
}

fn accounts(
    plan_id: &str,
    plan: &Plan,
    shown: &Shown,
    deps: &Deps<'_>,
    quota: &crate::account_quota::SharedAccountQuota,
) -> Vec<AccountRow> {
    let usable = usable(plan_id, plan, shown);
    plan.accounts
        .iter()
        .map(|account| {
            let ready = account.condition.is_none() && usable.contains(&account.id);
            let classes = &shown.known.classes;
            let unusable = || classes.unusable_reason(plan_id, &account.id);
            let (config, now_ms) = (&shown.config, classes.now_ms);
            let usage = Usage::read(plan_id, &account.id, config, now_ms, deps, quota, ready);
            let state = if let Some(condition) = &account.condition {
                condition.clone()
            } else if ready {
                "ready".into()
            } else if usage.limited
                || fenced(plan_id, &account.id, shown)
                || (unusable().is_none() && classes.limit_reported(plan_id, &account.id))
            {
                "out_of_quota".into()
            } else {
                "unavailable".into()
            };
            let reason = (state == "unavailable").then(unusable).flatten();
            AccountRow {
                account_id: account.id.clone(),
                label: account.label.clone(),
                used_percent: usage.percent,
                window: usage.window,
                resets_at_ms: usage.resets_at_ms,
                state,
                reason,
            }
        })
        .collect()
}

/// The accounts that could take new work for some model of the plan.
fn usable(plan_id: &str, plan: &Plan, shown: &Shown) -> BTreeSet<String> {
    let mut usable = BTreeSet::new();
    for model in shown.known.running(plan_id) {
        // Subscription accounts and paid keys form separate classes.
        for priced_per_token in [false, true] {
            usable.extend(shown.known.classes.select_eligible_accounts(
                plan_id,
                model,
                priced_per_token,
            ));
        }
        if plan
            .accounts
            .iter()
            .all(|account| usable.contains(&account.id))
        {
            break;
        }
    }
    usable
}

/// Whether a confirmed usage limit blocks the whole account.
fn fenced(plan_id: &str, account: &str, shown: &Shown) -> bool {
    shown
        .known
        .classes
        .fences
        .get(plan_id)
        .is_some_and(|fences| fences.iter().any(|fence| fence.account_id == account))
}

/// When the first account of a plan without usable quota has quota again, from
/// the limits the provider reported. `assumed` says that the plan only counts as
/// used up for a simulation, so an account that really has quota names no time.
pub(in crate::routing_v1) fn quota_returns_at(
    plan_id: &str,
    assumed: bool,
    classes: &crate::account_selection::ClassContext,
    config: &crate::config_overrides::LiveConfig,
    deps: &Deps<'_>,
) -> Option<i64> {
    let quota = Arc::new(std::sync::Mutex::new(classes.quota.as_ref().clone()));
    let mut accounts = grouped(&classes.credentials, &classes.quota);
    let fences = classes.fences.get(plan_id);
    accounts
        .remove(plan_id)?
        .into_iter()
        .filter(|(_, logins)| logins.iter().any(|row| row.condition.is_none()))
        .filter_map(|(account, _)| {
            let now = classes.now_ms;
            let usage = Usage::read(plan_id, &account, config, now, deps, &quota, false);
            // A limit of one model group doesn't matter for an account whose
            // whole quota is used up.
            let mut confirmed = fences
                .into_iter()
                .flatten()
                .filter(|fence| fence.account_id == account)
                .filter(|fence| fence.pool.is_none() || !usage.limited)
                .map(|fence| fence.reset.at_ms())
                .peekable();
            if confirmed.peek().is_none() {
                return usage.resets_at_ms.filter(|_| usage.limited || !assumed);
            }
            let window = usage.limited.then_some(usage.resets_at_ms);
            confirmed
                .chain(window)
                .try_fold(now, |latest, reset| Some(latest.max(reset?)))
        })
        .filter(|reset| *reset > classes.now_ms)
        .min()
}

#[derive(Default)]
struct Usage {
    limited: bool,
    percent: Option<f64>,
    window: Option<String>,
    resets_at_ms: Option<i64>,
}

impl Usage {
    /// The account's windows as `route.account_status` reports them. A reading
    /// that is missing, stale or malformed there is not known here.
    fn read(
        plan_id: &str,
        account: &str,
        config: &crate::config_overrides::LiveConfig,
        now_ms: i64,
        deps: &Deps<'_>,
        quota: &crate::account_quota::SharedAccountQuota,
        ready: bool,
    ) -> Self {
        let policy = config.allocator_policy(plan_id);
        let ctx = Ctx {
            store: deps.store.as_ref(),
            accounts: Some(quota),
            flags: config.account_flags(),
            policy: &policy,
            now_ms,
            classes: None,
        };
        let crate::account_selection::OpReply::Result(status) =
            crate::account_selection::status::account_status_with_windows(
                &json!({"provider": plan_id, "account_id": account}),
                &ctx,
                ready,
            )
        else {
            return Self::default();
        };
        let limited = status["reason"]["code"] == "within_reserve";
        if !limited && status["warm_ok"] != true {
            return Self::default();
        }
        let used = |window: &Value| window["used_percent"].as_f64();
        let window = status["windows"]
            .as_array()
            .into_iter()
            .flatten()
            .max_by(|a, b| used(a).unwrap_or(0.0).total_cmp(&used(b).unwrap_or(0.0)));
        Self {
            limited,
            percent: window.and_then(used),
            window: window.and_then(|window| Some(window["kind"].as_str()?.to_owned())),
            resets_at_ms: window
                .and_then(|window| window["resets_at"].as_str())
                .and_then(striatum_core::quota_extract::parse_rfc3339_ms),
        }
    }
}
