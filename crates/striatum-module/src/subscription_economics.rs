//! Optional read-only economics adapters. Replies are refreshed with account quota,
//! never from route.select. Missing services and unshipped fields are normal.

use crate::{
    account_quota::{
        map_scoped_window, scope_family_for_model, AccountEntry, AccountQuotaState,
        SharedAccountQuota,
    },
    quota_consumer::{QuotaConsumer, QuotaConsumerError},
};
use serde_json::{json, Value};

#[cfg(test)]
mod charge_basis_tests;
pub(crate) mod multiplier;
#[cfg(test)]
mod plan_names_tests;
#[cfg(test)]
mod pool_value_tests;
mod pool_values;
mod saved_resets;
#[cfg(test)]
mod window_reset_tests;
use pool_values::{CatalogPools, PlanPools, ProviderValues, ReportPlans};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    path::Path,
    sync::{Arc, Mutex, OnceLock},
};
use striatum_core::{
    accounts::{
        quota_now::{reading_now, StatedWindow},
        AllocatorPolicy, ResetTime,
    },
    model_facts::RoutePricing,
    model_router::ModelRouteStateSnapshot,
    quota_extract::parse_rfc3339_ms,
    subscription::{
        free_before_reset::AccountWindows, AccountLimits, MeasuredValue, PlanMeasurements,
        QuotaAccount, SubscriptionPlan, SubscriptionPool, DEFAULT_PLAN_FEE_USD,
    },
    ModelFact,
};

#[derive(Clone, Default)]
struct EconomicsCache {
    pools: HashMap<String, SubscriptionPool>,
    plan_values: HashMap<String, ProviderValues>,
    /// `insula`'s provider name for each pool whose accounts can hold saved
    /// resets, and the switch that says when those are used.
    saved_reset_providers: HashMap<String, String>,
    saved_resets: Arc<crate::saved_resets::SavedResets>,
    unpriced_tiers: BTreeSet<String>,
    refreshed_at_ms: i64,
}
#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum PlanGroup {
    Joined(String, Option<String>),
    // Without a report match, keep accounts grouped by roster tier and fee;
    // a tier identifies a quota budget but does not establish a measured plan.
    Unjoined(Option<String>, u64),
}

struct PlanBuilder {
    plan: SubscriptionPlan,
    values: Option<PlanPools>,
    pace: Vec<AccountWindows>,
    limits: Vec<AccountLimits>,
    joined_accounts: usize,
}
#[derive(Default)]
struct Runtime {
    economics: Arc<EconomicsCache>,
    inputs: Option<Arc<Inputs>>,
    report: ReportInput,
    multipliers: multiplier::State,
    poll: multiplier::PollSchedule,
    revision: u64,
    #[cfg(test)]
    rebuilds: usize,
}

struct Inputs {
    state: AccountQuotaState,
    prices: Value,
    credentials: BTreeMap<String, BTreeSet<String>>,
    unpriced_tiers: BTreeSet<String>,
}

#[derive(Clone)]
enum ReportInput {
    Poll(Arc<Value>),
    Bucket(Arc<[Arc<Value>]>),
}

impl Default for ReportInput {
    fn default() -> Self {
        Self::Poll(Arc::new(Value::Null))
    }
}

impl ReportInput {
    fn value(&self) -> Arc<Value> {
        match self {
            Self::Poll(report) => Arc::clone(report),
            Self::Bucket(rows) => {
                Arc::new(json!({"latest": rows.iter().map(Arc::as_ref).collect::<Vec<_>>()}))
            }
        }
    }
}

struct Rebuild {
    revision: u64,
    now: i64,
    inputs: Arc<Inputs>,
    report: ReportInput,
}

impl Rebuild {
    fn build(self) -> (u64, Arc<EconomicsCache>) {
        let mut economics = build_with_credentials(
            &self.inputs.state,
            &self.report.value(),
            &self.inputs.prices,
            self.now,
            &self.inputs.credentials,
        );
        economics.unpriced_tiers = self.inputs.unpriced_tiers.clone();
        (self.revision, Arc::new(economics))
    }
}

impl Runtime {
    fn prepare(&mut self, now: i64) -> Option<Rebuild> {
        self.revision = self.revision.wrapping_add(1);
        Some(Rebuild {
            revision: self.revision,
            now,
            inputs: self.inputs.clone()?,
            report: self.report.clone(),
        })
    }

    fn publish(
        &mut self,
        (revision, economics): (u64, Arc<EconomicsCache>),
    ) -> Arc<EconomicsCache> {
        if self.revision != revision {
            return economics;
        }
        #[cfg(test)]
        {
            self.rebuilds += 1;
        }
        std::mem::replace(&mut self.economics, economics)
    }

    fn accept_bucket_batch(&mut self, items: Vec<multiplier::Update>, now: i64) -> Option<Rebuild> {
        let mut changed = false;
        for item in items {
            changed |= self.multipliers.apply_update(item);
        }
        if !changed {
            return None;
        }
        self.report = ReportInput::Bucket(self.multipliers.rows());
        self.prepare(now)
    }

    #[cfg(test)]
    fn rebuild(&mut self, now: i64) {
        if let Some(work) = self.prepare(now) {
            self.publish(work.build());
        }
    }

    #[cfg(test)]
    fn bucket_item(&mut self, item: cortexkit_bus_client::BucketItem, now: i64) {
        self.bucket_batch(vec![item], now);
    }

    #[cfg(test)]
    fn bucket_batch(&mut self, items: Vec<cortexkit_bus_client::BucketItem>, now: i64) {
        if let Some(work) =
            self.accept_bucket_batch(items.into_iter().map(Into::into).collect(), now)
        {
            self.publish(work.build());
        }
    }

    fn poll_report(&mut self, report: Value, generation: u64, reader_bound: bool) {
        // A failed backstop cannot override a caught-up bucket. Without that
        // live source, retain the existing poll's Null/fallback behavior.
        if self.multipliers.generation == generation
            && (report["latest"].is_array() || !(reader_bound && self.multipliers.ready))
        {
            self.report = ReportInput::Poll(Arc::new(report));
        }
    }
}

static CACHE: OnceLock<Mutex<Runtime>> = OnceLock::new();
static WARNED_AMBIGUOUS_ACCOUNTS: OnceLock<Mutex<BTreeSet<String>>> = OnceLock::new();
fn cache() -> &'static Mutex<Runtime> {
    CACHE.get_or_init(|| Mutex::new(Runtime::default()))
}

async fn build_and_publish(work: Option<Rebuild>) {
    let Some(work) = work else { return };
    let result = crate::stage_timing::spawn_job_blocking(move || {
        let built = striatum_store::job_timing::sync("subscription_economics", || work.build());
        // A watch and an inventory poll can finish in either order. Only the
        // build made from the latest inputs may replace the serving snapshot.
        let retired = cache()
            .lock()
            .ok()
            .map(|mut runtime| runtime.publish(built));
        drop(retired);
    })
    .await;
    if let Err(error) = result {
        if error.is_panic() {
            std::panic::resume_unwind(error.into_panic());
        }
    }
}

fn price_matches_login(price: &Value, account_id: &str, credential_ref: Option<&str>) -> bool {
    // An explicit account reference is authoritative even when the price also
    // names the credential. Astrocyte omits it for key-only logins.
    match &price["account_ref"] {
        Value::Null => {
            credential_ref.is_some_and(|credential| price["credential_ref"] == credential)
        }
        account_ref => account_ref == account_id,
    }
}

#[cfg(test)]
fn account_plan<'a>(
    report: &'a Value,
    account_id: &str,
    credential_ref: Option<&str>,
) -> Result<Option<&'a Value>, ()> {
    Ok(ReportPlans::new(report)
        .account(account_id, credential_ref)?
        .map(|plan| plan.rows[0]))
}

fn warn_ambiguous_account(account_id: &str) {
    let mut warned = WARNED_AMBIGUOUS_ACCOUNTS
        .get_or_init(Default::default)
        .lock()
        .unwrap();
    if warned.insert(account_id.into()) {
        tracing::warn!(
            account_id,
            "Astrocyte lists an account under multiple plans; ignoring its plan mapping"
        );
    }
}

/// Read the joined plan's latest eligible observation.
/// `multiplier` is API list value divided by the subscription cost of quota used.
/// `fee_multiplier` instead compares value with fees paid and is not quota value.
fn latest_measurement(row: &Value) -> Option<MeasuredValue> {
    row["plan"].as_str()?;
    if row["routing_eligible"].as_bool() != Some(true) {
        return None;
    }
    decode_measurement(row, "observation_day")
}

fn decode_measurement(row: &Value, day_key: &str) -> Option<MeasuredValue> {
    let multiplier = row["multiplier"].as_f64()?;
    if multiplier <= 0.0 || !multiplier.is_finite() {
        return None;
    }
    Some(MeasuredValue {
        multiplier,
        // Recomputing an old day cannot freshen its evidence.
        interval_end_ms: row["interval_end_ms"].as_i64()?,
        row_date: row[day_key].as_str()?.to_string(),
    })
}

fn measured(row: &Value) -> Option<PlanMeasurements> {
    row["plan"].as_str()?;
    let latest = latest_measurement(row);
    let last_eligible = decode_measurement(&row["last_eligible"], "day");
    (latest.is_some() || last_eligible.is_some()).then_some(PlanMeasurements {
        latest,
        last_eligible,
    })
}

fn decimal(value: &Value, units_key: &str) -> Option<f64> {
    let units = value[units_key].as_i64()?;
    let exponent = value["exponent"].as_i64()?;
    if !(0..=18).contains(&exponent) {
        return None;
    }
    let result = units as f64 / 10_f64.powi(exponent as i32);
    (result.is_finite() && result > 0.0).then_some(result)
}

/// Login adapters and catalog plan providers can differ. Pricing and caps must
/// use the same join, while admissions keep their actual serving provider.
pub(crate) fn plan_price_key<'a>(
    reading: &'a crate::account_quota::StoredReading,
    identity: Option<&'a crate::account_quota::RosterIdentity>,
) -> Option<(&'a str, Option<&'a str>)> {
    Some((
        reading.routing_provider()?,
        identity.and_then(|row| row.plan_tier.as_deref()),
    ))
}

fn price_row<'a>(prices: &'a Value, provider: &str, tier: &str) -> Option<&'a Value> {
    prices["prices"]
        .as_array()?
        .iter()
        .find(|row| row["provider_id"] == provider && row["tier"] == tier)
}

fn astro_fee(row: &Value, account_id: &str, credential_ref: Option<&str>, now: i64) -> Option<f64> {
    let plan = row["plan"].as_str()?;
    let plan = row["plan_prices"].as_array()?.iter().find(|price| {
        price_matches_login(price, account_id, credential_ref) && price["plan"] == plan
    })?;
    if plan["review_by_ms"]
        .as_i64()
        .is_some_and(|review| review < now)
    {
        return None;
    }
    let fee = plan["monthly_nanos"].as_f64()? / 1e9;
    (fee.is_finite() && fee > 0.0).then_some(fee)
}

/// A `credits` spend pool with a positive balance the producer has not closed
/// (`spendable: false`). The provider draws it once the plan's limit is
/// reached, so the account keeps serving past a full window.
fn carries_prepaid_credits(reading: &Value) -> bool {
    reading["spend"].as_array().is_some_and(|pools| {
        pools.iter().any(|pool| {
            pool["id"] == "credits"
                && pool["spendable"].as_bool() != Some(false)
                && pool["remaining"]["minor"]
                    .as_i64()
                    .is_some_and(|minor| minor > 0)
        })
    })
}

/// The limits that a reading states for its account, whatever its age.
/// `observe` gets the name of each one in the order it's kept, with its model
/// group and whether it's the long limit.
fn stated_limits(
    reading: &Value,
    mut observe: impl FnMut(&str, &Value, Option<&'static str>, bool),
) -> Option<AccountLimits> {
    let usage = reading.get("usage")?;
    let windows: Vec<_> = ["primary", "secondary", "tertiary"]
        .iter()
        .filter_map(|&k| usage.get(k).filter(|w| w.is_object()).map(|w| (k, w)))
        .collect();
    let weekly = windows
        .iter()
        .find(|(_, w)| {
            w["windowKind"] == "weekly"
                || w["windowMinutes"]
                    .as_i64()
                    .is_some_and(|m| m >= 7 * 24 * 60)
        })
        .copied();
    // A producer can list the account's monthly total beside the per-model
    // windows. It limits every model, so it isn't one of them.
    let is_total = |extra: &Value| {
        extra["window"]["windowKind"] == "monthly" && extra["window"]["modelScope"] == "all"
    };
    let monthly_total = usage["extraRateWindows"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|extra| is_total(extra))
        .and_then(|extra| {
            let key = crate::account_quota::recent_pace::scoped_key(extra["id"].as_str()?);
            Some((key, extra.get("window")?))
        });
    // The price follows the plan's long limit. That's the month for a plan
    // that has no weekly one.
    let (weekly_name, weekly) = match (weekly, &monthly_total) {
        (Some(window), _) => window,
        (None, Some((name, window))) => (name.as_str(), *window),
        (None, None) => return None,
    };
    let minutes = |window: &Value| {
        window["windowMinutes"]
            .as_i64()
            .and_then(|minutes| u32::try_from(minutes).ok())
            .filter(|minutes| *minutes > 0)
    };
    let month_without_length =
        |window: &Value| window["windowKind"] == "monthly" && window["windowMinutes"].is_null();
    let stated = |window: &Value, window_minutes: u32| {
        let used = window
            .get("rawUsedPercent")
            .and_then(Value::as_f64)
            .or_else(|| window["usedPercent"].as_f64())
            .filter(|used| used.is_finite())?;
        Some(StatedWindow {
            used_percent: used.clamp(0.0, 100.0),
            resets_at: ResetTime::stated(window["resetsAt"].as_str()),
            window_minutes,
        })
    };
    let weekly_minutes = if month_without_length(weekly) {
        striatum_core::accounts::MONTH_WINDOW_MINUTES
    } else {
        minutes(weekly)?
    };
    let long_limit = stated(weekly, weekly_minutes)?;
    observe(weekly_name, weekly, None, true);
    let short = windows
        .iter()
        .copied()
        .chain(monthly_total.as_ref().map(|(name, w)| (name.as_str(), *w)))
        .filter(|(name, _)| *name != weekly_name)
        .filter_map(|(name, window)| {
            // Use headroom alone for a billing month: it has no fixed duration
            // to discount pressure as the reset approaches.
            let length = if month_without_length(window) {
                0
            } else {
                minutes(window)?
            };
            let limit = stated(window, length)?;
            observe(name, window, None, false);
            Some(limit)
        })
        .collect();
    let scoped = usage["extraRateWindows"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|extra| !is_total(extra))
        .filter_map(|extra| {
            let window = extra.get("window")?;
            let length = minutes(window)?;
            let id = extra["id"].as_str();
            let scope =
                map_scoped_window(reading["provider"].as_str()?, id, Some(i64::from(length)))?;
            let limit = stated(window, length)?;
            if let Some(id) = id {
                observe(
                    &crate::account_quota::recent_pace::scoped_key(id),
                    window,
                    Some(scope.family),
                    false,
                );
            }
            Some((scope.family, limit))
        })
        .collect();
    Some(AccountLimits {
        observed_at_ms: reading["fetchedAt"].as_str().and_then(parse_rfc3339_ms),
        last_good: !reading["stale"].is_null(),
        weekly: long_limit,
        short,
        scoped,
    })
}

/// Whether some account of `provider` has a reading, of any age, that states
/// its long limit. The share kept free of a plan can be checked only then.
pub(crate) fn quota_was_read(state: &AccountQuotaState, provider: &str) -> bool {
    state.readings.readings.values().any(|reading| {
        reading.routing_provider() == Some(provider)
            && stated_limits(&reading.entry, |_, _, _, _| {}).is_some()
    })
}

/// The account as the prices see it at `now`, or `None` when its limits don't
/// say what is left.
fn account(
    reading: &Value,
    limits: &AccountLimits,
    account_id: &str,
    now: i64,
) -> Option<QuotaAccount> {
    let saved = saved_resets::decode(&reading["savedResets"], account_id);
    let mut account = QuotaAccount {
        banked_resets: saved.count,
        banked_expires_at_ms: saved.soonest,
        banked_credit_expiries_ms: saved.credits,
        banked_kind_expiries_ms: saved.kinds,
        prepaid_credits: carries_prepaid_credits(reading),
        ..Default::default()
    };
    limits.apply(&mut account, now).then_some(account)
}

#[cfg(test)]
fn build(state: &AccountQuotaState, report: &Value, prices: &Value, now: i64) -> EconomicsCache {
    build_accounts(
        state,
        &ReportPlans::new(report),
        prices,
        &CatalogPools::new(prices),
        now,
    )
}

fn build_accounts(
    state: &AccountQuotaState,
    report: &ReportPlans<'_>,
    prices: &Value,
    catalog: &CatalogPools,
    now: i64,
) -> EconomicsCache {
    let mut out = EconomicsCache {
        refreshed_at_ms: now,
        saved_resets: Arc::clone(&state.saved_resets),
        ..Default::default()
    };
    let mut plans = BTreeMap::<(String, PlanGroup), PlanBuilder>::new();
    // Every plan's readings age alike, so the built-in limits serve here.
    let policy = AllocatorPolicy::default();
    for reading in state.readings.readings.values() {
        if reading.tombstoned_at_ms.is_some() {
            continue;
        }
        let Ok(entry) = serde_json::from_value::<AccountEntry>(reading.entry.clone()) else {
            continue;
        };
        // The account allocator judges a reading's age by the same function, so
        // the budget doesn't drop capacity that a placement can use.
        let origin = entry.origin();
        let usable_quota = reading_now(Some(origin), now, &policy).is_known();
        let credential_identity = if entry.account.is_none() {
            let Some(identity) = entry
                .credential_ref
                .as_deref()
                .and_then(|credential| state.credential_identities.get(credential))
                .filter(|identity| identity.account_id == reading.account_id)
            else {
                continue;
            };
            Some(identity)
        } else {
            None
        };
        let roster = state
            .roster
            .as_ref()
            .and_then(|r| crate::account_quota::identity_for_reading(r, reading));
        if roster.is_some_and(|r| r.active_credential_ids.is_empty())
            || credential_identity.is_some_and(|identity| !identity.active)
        {
            continue;
        }
        let Some((provider, tier)) = plan_price_key(reading, roster) else {
            continue;
        };
        let tier =
            tier.or_else(|| credential_identity.and_then(|identity| identity.plan_tier.as_deref()));
        let tier = tier.map(str::to_owned);
        let credential_ref = credential_identity.and(entry.credential_ref.as_deref());
        // Join by login reference, not provider/tier spelling: Antigravity's
        // quota provider can differ from the prefix of its catalog plan name.
        let joined = match report.account(&reading.account_id, credential_ref) {
            Ok(row) => row,
            Err(()) => {
                if usable_quota {
                    warn_ambiguous_account(&reading.account_id);
                }
                None
            }
        };
        let quota_provider = joined.and_then(|plan| plan.quota_provider);
        // A pool plan can have a value without a fresh reading or an aggregate
        // weekly window. Its account budget still requires the old evidence.
        if !usable_quota && quota_provider.is_none() {
            continue;
        }
        let astro_plan = joined.map(|plan| plan.name.to_owned());
        let row = tier
            .as_deref()
            .and_then(|tier| price_row(prices, provider, tier));
        let fee = row
            .and_then(|r| {
                (r["price"]["currency"] == "USD")
                    .then(|| decimal(&r["price"], "minor_units"))
                    .flatten()
            })
            .or_else(|| {
                joined.and_then(|plan| {
                    plan.rows
                        .iter()
                        .find_map(|row| astro_fee(row, &reading.account_id, credential_ref, now))
                })
            })
            .unwrap_or(DEFAULT_PLAN_FEE_USD);
        if crate::saved_resets::PROVIDERS.contains(&reading.provider.as_str()) {
            out.saved_reset_providers
                .entry(provider.into())
                .or_insert_with(|| reading.provider.clone());
        }
        out.pools
            .entry(provider.into())
            .or_insert_with(|| SubscriptionPool {
                provider: provider.into(),
                now_ms: now,
                ..Default::default()
            });
        let mut windows = AccountWindows::default();
        let account = usable_quota
            .then(|| {
                let limits = stated_limits(&reading.entry, |name, raw, scope, weekly| {
                    if let Some(sample) = state.recent_pace.reading(reading, name, raw) {
                        if weekly {
                            windows.weekly = Some(sample);
                        } else if let Some(scope) = scope {
                            windows.scoped.push((scope, sample));
                        } else {
                            windows.short.push(sample);
                        }
                    }
                })?;
                let account = account(&reading.entry, &limits, &reading.account_id, now)?;
                Some((account, limits))
            })
            .flatten();
        if account.is_none() && quota_provider.is_none() {
            continue;
        }
        let group = astro_plan.as_ref().map_or_else(
            || PlanGroup::Unjoined(tier.clone(), fee.to_bits()),
            |plan| PlanGroup::Joined(plan.clone(), quota_provider.map(str::to_owned)),
        );
        let build = plans.entry((provider.into(), group)).or_insert_with(|| {
            let (measured, values) = joined.map(|plan| plan.values(catalog)).unwrap_or_default();
            PlanBuilder {
                plan: SubscriptionPlan {
                    tier: tier.clone(),
                    plan: astro_plan,
                    measured,
                    fee_usd: fee,
                    accounts: Vec::new(),
                },
                values,
                pace: Vec::new(),
                limits: Vec::new(),
                joined_accounts: 0,
            }
        });
        // For report-joined accounts, fees are metadata rather than a grouping
        // key: capacity and value are pooled by report plan. Unjoined accounts
        // remain grouped by roster tier and fee.
        build.joined_accounts += 1;
        build.plan.fee_usd += (fee - build.plan.fee_usd) / build.joined_accounts as f64;
        if build.plan.tier != tier {
            build.plan.tier = None;
        }
        if usable_quota && !origin.last_good && quota_provider == Some(reading.provider.as_str()) {
            if let (Some(values), Some(usage), Some(observed_at_ms)) =
                (&mut build.values, &entry.usage, origin.observed_at_ms)
            {
                values.observe(usage, observed_at_ms);
            }
        }
        if let Some((account, limits)) = account {
            build.plan.accounts.push(account);
            build.pace.push(windows);
            build.limits.push(limits);
        }
    }
    for ((provider, _), build) in plans {
        let pool = out.pools.get_mut(&provider).unwrap();
        if let Some(values) = build.values {
            out.plan_values
                .entry(provider.clone())
                .or_default()
                .insert(pool.plans.len(), values);
        }
        pool.plans.push(build.plan);
        Arc::make_mut(
            &mut pool
                .free_before_reset
                .get_or_insert_with(Default::default)
                .plans,
        )
        .push(build.pace);
        Arc::make_mut(&mut pool.limits).push(build.limits);
    }
    out
}

fn fallback_plan() -> SubscriptionPlan {
    SubscriptionPlan {
        tier: None,
        plan: None,
        measured: None,
        fee_usd: DEFAULT_PLAN_FEE_USD,
        accounts: Vec::new(),
    }
}

fn build_with_credentials(
    state: &AccountQuotaState,
    report: &Value,
    prices: &Value,
    now: i64,
    credentials: &BTreeMap<String, BTreeSet<String>>,
) -> EconomicsCache {
    let report = ReportPlans::new(report);
    let catalog = CatalogPools::new(prices);
    let mut out = build_accounts(state, &report, prices, &catalog, now);
    for (provider, ids) in credentials {
        // Leave pools created from account-quota readings unchanged, even if no
        // usable capacity was found. Credential-only providers use the existing
        // unknown-capacity fallback.
        if out.pools.contains_key(provider) {
            continue;
        }
        let mut plans = ids.iter().map(|id| report.credential(id));
        let Some(Some(plan)) = plans.next() else {
            continue;
        };
        // Without capacity observations there is no basis for weighting distinct
        // plans. Every mapped API-key credential must identify the same plan.
        if !plans.all(|other| other.is_some_and(|other| std::ptr::eq(plan, other))) {
            continue;
        }
        let (measured, values) = plan.values(&catalog);
        if let Some(values) = values {
            out.plan_values
                .entry(provider.clone())
                .or_default()
                .insert(0, values);
        }
        out.pools.insert(
            provider.clone(),
            SubscriptionPool {
                provider: provider.clone(),
                now_ms: now,
                plans: vec![SubscriptionPlan {
                    plan: Some(plan.name.to_owned()),
                    measured,
                    ..fallback_plan()
                }],
                ..Default::default()
            },
        );
    }
    out
}

pub(crate) async fn fetch_plan_prices(
    connection: &Path,
    credentials: &crate::broca_credentials::SharedBrocaCredentials,
) -> Option<Value> {
    let mut fusi = QuotaConsumer::connect_module(connection, "fusiform", "tool_provider")
        .await
        .ok()?;
    let reply = fusi
        .query(json!({"name":"plan.prices", "arguments":{}}))
        .await;
    if let Err(QuotaConsumerError::Refused { code, .. }) = &reply {
        crate::catalog_trust::note_refusal(credentials, code).await;
    }
    let reply = reply.ok()?;
    reply["prices"].is_array().then_some(reply)
}

pub(crate) async fn refresh(
    connection: &Path,
    state: &SharedAccountQuota,
    listing: Option<&cortexkit_claustrum_client::ScopedCredentialListing>,
    credentials: &crate::broca_credentials::SharedBrocaCredentials,
) {
    let now = crate::now_ms() as i64;
    let from = now - 24 * 3_600_000;
    let (poll_due, generation) = cache()
        .lock()
        .map(|mut runtime| {
            let bound = runtime.multipliers.watch_ready();
            (
                runtime.poll.due(bound, std::time::Instant::now()),
                runtime.multipliers.generation,
            )
        })
        .unwrap_or((true, 0));
    let report = async {
        if !poll_due {
            return Value::Null;
        }
        if let Ok(mut astro) =
            QuotaConsumer::connect_module(connection, "astrocyte", "management_surface").await
        {
            astro
            .query(
                json!({"method":"spend.multiplier.report", "params":{"from_ms":from,"to_ms":now}}),
            )
            .await
            .unwrap_or(Value::Null)
        } else {
            Value::Null
        }
    };
    // Admission needs plan prices even when Astro's spend report is slow.
    // Publish them as soon as Fusiform answers, without waiting for Astro.
    let prices = async {
        if let Some(prices) = fetch_plan_prices(connection, credentials).await {
            crate::catalog_trust::publish_plan_prices(credentials, &prices).await;
        }
    };
    let ((), report) = tokio::join!(
        striatum_store::job_timing::run("plan_price_refresh", prices),
        striatum_store::job_timing::run("spend_report_refresh", report)
    );
    let (credential_ids, prices) = credentials
        .lock()
        .ok()
        .map(|credentials| {
            (
                credentials.api_key_credentials_by_provider(now as u64),
                credentials.plan_prices.clone(),
            )
        })
        .unwrap_or_default();
    let Some(snapshot) = state.lock().ok().map(|s| s.clone()) else {
        return;
    };
    let inputs = Arc::new(Inputs {
        state: snapshot,
        unpriced_tiers: listing
            .map(|listing| unpriced_tiers(listing, &prices))
            .unwrap_or_default(),
        prices,
        credentials: credential_ids,
    });
    let (work, previous_inputs) = {
        let Ok(mut guard) = cache().lock() else {
            return;
        };
        if poll_due {
            guard.poll.completed(std::time::Instant::now());
            // A watch update received during the call is newer than the poll's
            // snapshot. Do not overwrite it when the slower call returns.
            let watch_ready = guard.multipliers.watch_ready();
            guard.poll_report(report, generation, watch_ready);
        }
        let previous_inputs = guard.inputs.replace(inputs);
        (guard.prepare(now), previous_inputs)
    };
    drop(previous_inputs);
    build_and_publish(work).await;
    // A catalog refresh can publish another catalog's prices while this job was
    // collecting its inputs. Don't leave the older ones behind.
    adopt_plan_prices(credentials).await;
}

/// Rebuild plan values from the published prices when they come from another
/// catalog than the prices last used here.
pub(crate) async fn adopt_plan_prices(
    credentials: &crate::broca_credentials::SharedBrocaCredentials,
) {
    use crate::catalog_trust::reply_id;
    let Some(prices) = credentials
        .lock()
        .ok()
        .map(|credentials| credentials.plan_prices.clone())
    else {
        return;
    };
    let work = {
        let Ok(mut guard) = cache().lock() else {
            return;
        };
        let Some(inputs) = guard
            .inputs
            .as_ref()
            .filter(|inputs| reply_id(&inputs.prices) != reply_id(&prices))
        else {
            return;
        };
        let inputs = Inputs {
            state: inputs.state.clone(),
            prices,
            credentials: inputs.credentials.clone(),
            unpriced_tiers: inputs.unpriced_tiers.clone(),
        };
        guard.inputs = Some(Arc::new(inputs));
        guard.prepare(crate::now_ms() as i64)
    };
    build_and_publish(work).await;
}

fn unpriced_tiers(
    listing: &cortexkit_claustrum_client::ScopedCredentialListing,
    prices: &Value,
) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for credential in &listing.credentials {
        if let Some(tier) = &credential.plan_tier {
            for provider in &credential.provider_ids {
                if price_row(prices, provider, tier)
                    .and_then(|r| {
                        (r["price"]["currency"] == "USD")
                            .then(|| decimal(&r["price"], "minor_units"))
                            .flatten()
                    })
                    .is_none()
                {
                    out.insert(format!("unpriced plan tier: {provider}/{tier}"));
                }
            }
        }
    }
    out
}

pub(crate) fn health_detail() -> Value {
    cache()
        .lock()
        .map(|c| json!({"refreshedAtMs":c.economics.refreshed_at_ms,"unpricedPlanTiers":c.economics.unpriced_tiers,
            "multiplierBucket": c.multipliers.health(), "multiplierPollSeconds":c.poll.interval().as_secs()}))
        .unwrap_or(Value::Null)
}

pub(crate) fn overlay(
    snapshot: &mut ModelRouteStateSnapshot,
    facts: &[ModelFact],
    now: i64,
    pricing: &RoutePricing,
) {
    let economics = cache()
        .lock()
        .map(|c| Arc::clone(&c.economics))
        .unwrap_or_default();
    overlay_economics(&economics, snapshot, facts, now, pricing);
}

pub(crate) struct CapturedEconomics {
    economics: Arc<EconomicsCache>,
    pools: HashMap<String, SubscriptionPool>,
}

impl CapturedEconomics {
    pub(crate) fn read(
        pricing: &RoutePricing,
    ) -> Result<Self, crate::storage_answers::StoreFailure> {
        let economics = cache()
            .lock()
            .map_err(crate::storage_answers::StoreFailure::from)?
            .economics
            .clone();
        let pools = priced_pools(&economics, pricing);
        Ok(Self { economics, pools })
    }

    pub(crate) fn overlay(
        &self,
        snapshot: &mut ModelRouteStateSnapshot,
        facts: &[ModelFact],
        now: i64,
        pricing: &RoutePricing,
    ) {
        overlay_pools_with_values(
            self.pools.clone(),
            &self.economics.plan_values,
            snapshot,
            facts,
            now,
            pricing,
        );
    }
}

fn overlay_economics(
    economics: &EconomicsCache,
    snapshot: &mut ModelRouteStateSnapshot,
    facts: &[ModelFact],
    now: i64,
    pricing: &RoutePricing,
) {
    overlay_pools_with_values(
        priced_pools(economics, pricing),
        &economics.plan_values,
        snapshot,
        facts,
        now,
        pricing,
    );
}

fn priced_pools(
    economics: &EconomicsCache,
    pricing: &RoutePricing,
) -> HashMap<String, SubscriptionPool> {
    let mut pools = economics.pools.clone();
    for (provider, name) in &economics.saved_reset_providers {
        if let Some(pool) = pools.get_mut(provider) {
            // Read here, not at the last refresh: "switched off" counts at once.
            pool.banked_as_capacity = pricing.banked_resets_capacity.contains(provider)
                || economics.saved_resets.used_when_work_stops(name);
        }
    }
    pools
}

#[cfg(test)]
pub(crate) fn test_account_pools(
    state: &AccountQuotaState,
    prices: &Value,
    now: i64,
) -> HashMap<String, SubscriptionPool> {
    test_account_pools_with_report(state, &Value::Null, prices, now)
}

#[cfg(test)]
pub(crate) fn test_account_pools_with_report(
    state: &AccountQuotaState,
    report: &Value,
    prices: &Value,
    now: i64,
) -> HashMap<String, SubscriptionPool> {
    build(state, report, prices, now).pools
}

#[cfg(test)]
pub(crate) fn test_pools(pools: HashMap<String, SubscriptionPool>) -> impl Drop {
    struct Restore(HashMap<String, SubscriptionPool>);
    impl Drop for Restore {
        fn drop(&mut self) {
            Arc::make_mut(&mut cache().lock().unwrap().economics).pools =
                std::mem::take(&mut self.0);
        }
    }
    Restore(std::mem::replace(
        &mut Arc::make_mut(&mut cache().lock().unwrap().economics).pools,
        pools,
    ))
}

#[cfg(test)]
pub(crate) fn test_pools_with_recent_pace(
    state: &AccountQuotaState,
    mut others: HashMap<String, SubscriptionPool>,
    now: i64,
) -> impl Drop {
    others.extend(test_account_pools(state, &Value::Null, now));
    test_pools(others)
}

#[cfg(test)]
fn overlay_pools(
    pools: HashMap<String, SubscriptionPool>,
    snapshot: &mut ModelRouteStateSnapshot,
    facts: &[ModelFact],
    now: i64,
    pricing: &RoutePricing,
) {
    overlay_pools_with_values(pools, &HashMap::new(), snapshot, facts, now, pricing);
}

/// Attach the cached subscription pools to the selection's snapshot. Every
/// pool takes its keep-free reserve from the selection's `pricing`, not from
/// the settings at the last refresh.
fn overlay_pools_with_values(
    mut pools: HashMap<String, SubscriptionPool>,
    values: &HashMap<String, ProviderValues>,
    snapshot: &mut ModelRouteStateSnapshot,
    facts: &[ModelFact],
    now: i64,
    pricing: &RoutePricing,
) {
    for fact in facts {
        let pool = pools
            .entry(fact.provider_id.clone())
            .or_insert_with(|| SubscriptionPool {
                provider: fact.provider_id.clone(),
                ..Default::default()
            });
        if pool.plans.is_empty() {
            pool.plans.push(fallback_plan());
        }
    }
    let policy = AllocatorPolicy::default();
    for (provider, pool) in pools.iter_mut() {
        pool.keep_free_percent = pricing.keep_free_percent(provider);
        pool.bring_to(now, &policy);
    }
    let shared: HashMap<_, _> = pools
        .into_iter()
        .map(|(key, value)| (key, Arc::new(value)))
        .collect();
    let mut scoped = HashMap::new();
    for fact in facts {
        let state = snapshot
            .by_capacity
            .entry(fact.route_id().capacity().to_owned_id())
            .or_default();
        state.subscription_pool = shared.get(&fact.provider_id).map(|pool| {
            let pool = scope_family_for_model(&fact.model_id).map_or_else(
                || Arc::clone(pool),
                |scope| {
                    Arc::clone(
                        scoped
                            .entry((fact.provider_id.as_str(), scope.family))
                            .or_insert_with(|| pool_for_scope(pool, scope.family)),
                    )
                },
            );
            match values.get(&fact.provider_id) {
                Some(values) => pool_values::project(pool, values, &fact.model_id, now, &policy),
                None => pool,
            }
        });
    }
}

fn pool_for_scope(pool: &Arc<SubscriptionPool>, family: &'static str) -> Arc<SubscriptionPool> {
    if !pool
        .plans
        .iter()
        .flat_map(|plan| &plan.accounts)
        .any(|account| {
            account
                .scoped_windows
                .iter()
                .any(|(scope, _)| *scope == family)
        })
    {
        return Arc::clone(pool);
    }
    // Keep the provider budget shared. Only models that use the same scope
    // share this narrower projection of its accounts and window pressure.
    let mut scoped = (**pool).clone();
    if let Some(pace) = &mut scoped.free_before_reset {
        // The same catalog scope selects the pace readings for these windows.
        pace.scope = Some(family);
    }
    for account in scoped.plans.iter_mut().flat_map(|plan| &mut plan.accounts) {
        for (scope, window) in std::mem::take(&mut account.scoped_windows) {
            if scope != family {
                continue;
            }
            match window {
                Some(window) => {
                    account.short_walled |= window.remaining_points <= 0.0;
                    account.short_windows.push(window);
                }
                None => account.short_walled = true,
            }
        }
    }
    Arc::new(scoped)
}

#[cfg(test)]
mod tests {
    fn account(reading: &Value, now: i64) -> Option<QuotaAccount> {
        let limits = stated_limits(reading, |_, _, _, _| {})?;
        super::account(
            reading,
            &limits,
            reading["account"].as_str().unwrap_or("test"),
            now,
        )
    }
    #[cfg(feature = "heap-measure")]
    #[test]
    #[ignore = "repository subscription-economics heap profile; run alone"]
    fn subscription_economics_heap() {
        use crate::memory_measurements::{operation, profiler, release};
        let _profiler = profiler("subscription-economics");
        let runtime = operation("subscription_economics_runtime", || {
            let now = 1_800_000_000_000;
            let mut runtime = super::Runtime {
                inputs: Some(Arc::new(super::Inputs {
                    state: v2_state(now),
                    prices: prices(),
                    credentials: Default::default(),
                    unpriced_tiers: Default::default(),
                })),
                report: ReportInput::Poll(Arc::new(report_v2())),
                ..Default::default()
            };
            runtime.rebuild(now);
            runtime
        });
        println!(
            "COUNTS economics_sample_readings={} economics_pools={}",
            runtime
                .inputs
                .as_ref()
                .unwrap()
                .state
                .readings
                .readings
                .len(),
            runtime.economics.pools.len()
        );
        release("subscription_economics_Runtime_sample", runtime);
    }
    #[test]
    fn multiplier_watch_reuses_the_quota_bus_connection() {
        let source = include_str!("quota_bus.rs");
        assert_eq!(source.matches("BusClient::connect(").count(), 1);
        assert!(source.contains("multiplier::watch(&client)"));
        let watch = include_str!("subscription_economics/multiplier.rs");
        assert!(!watch.contains("BusClient::connect("));
        assert!(!watch.contains("SubcConsumer::connect("));
        let compact: String = watch.chars().filter(|c| !c.is_whitespace()).collect();
        assert!(compact.contains("client.bucket(\"astrocyte\",\"multiplier\")"));
        let bucket = cortexkit_bus_naming::MODULE_BUCKETS
            .iter()
            .find(|bucket| bucket.owner == "astrocyte" && bucket.name == "multiplier")
            .unwrap();
        assert!(bucket.readers.contains(&"striatum"));
        assert_eq!(bucket.max_value_bytes, 64 * 1024);
    }

    fn multiplier_put(key: &str, row: &Value) -> cortexkit_bus_client::BucketItem {
        cortexkit_bus_client::BucketItem::Put {
            key: key.into(),
            revision: 1,
            value: serde_json::to_vec(row).unwrap().into(),
        }
    }

    fn multiplier_runtime(
        report: &Value,
        state: AccountQuotaState,
        credentials: BTreeMap<String, BTreeSet<String>>,
        now: i64,
    ) -> Runtime {
        let mut runtime = Runtime {
            inputs: Some(Arc::new(Inputs {
                state,
                prices: prices(),
                credentials,
                unpriced_tiers: BTreeSet::new(),
            })),
            ..Default::default()
        };
        runtime.multipliers.begin();
        for (index, row) in report["latest"]
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
            .rev()
        {
            // Opaque keys deliberately carry no provider or plan spelling.
            runtime.bucket_item(multiplier_put(&format!("opaque-{index}"), row), now);
        }
        runtime.bucket_item(cortexkit_bus_client::BucketItem::CaughtUp, now);
        runtime
    }

    const DAY_MS: i64 = 86_400_000;
    const KIMI_NOW: i64 = 1_795_046_400_000;
    const KIMI_PROVIDER: &str = "kimi-for-coding";
    const KIMI_PLAN: &str = "kimi-code-plan-global/allegro";
    const KIMI_CREDENTIAL: &str = "apikey:test-kimi-for-coding";
    const KIMI_LAST_ELIGIBLE: &str = "astrocyte last eligible 2026-11-14";

    fn kimi_multiplier_report() -> Value {
        json!({"latest": [{
            "quota_provider": KIMI_PROVIDER,
            "plan": KIMI_PLAN,
            "routing_eligible": false,
            "eligibility_reasons": ["insufficient_points"],
            "observation_day": "2026-11-19",
            "interval_end_ms": KIMI_NOW - 1,
            "multiplier": 8.0,
            "last_eligible": {
                "day": "2026-11-14",
                "interval_end_ms": KIMI_NOW - 5 * DAY_MS,
                "multiplier": 4.4,
                "fee_multiplier": 9.0
            },
            "plan_prices": [{"plan": KIMI_PLAN, "credential_ref": KIMI_CREDENTIAL}]
        }]})
    }

    fn kimi_credentials() -> BTreeMap<String, BTreeSet<String>> {
        [(KIMI_PROVIDER.into(), [KIMI_CREDENTIAL.into()].into())].into()
    }

    #[test]
    fn multiplier_burst_rebuilds_once_and_identical_rows_do_not_rebuild() {
        let report = kimi_multiplier_report();
        let mut runtime = multiplier_runtime(
            &report,
            AccountQuotaState::default(),
            kimi_credentials(),
            KIMI_NOW,
        );
        let builds = runtime.rebuilds;
        let mut row = report["latest"][0].clone();
        let unchanged = multiplier_put("opaque-0", &row);
        row["last_eligible"]["multiplier"] = json!(6.0);
        let first = multiplier_put("opaque-0", &row);
        row["last_eligible"]["multiplier"] = json!(7.0);
        runtime.bucket_batch(
            vec![unchanged, first, multiplier_put("opaque-0", &row)],
            KIMI_NOW,
        );
        assert_eq!(
            runtime.rebuilds - builds,
            1,
            "one watch burst must publish just one rebuild"
        );
        assert_eq!(
            credential_route_price(
                runtime.economics.pools.clone(),
                KIMI_NOW,
                KIMI_PROVIDER,
                None
            )
            .value_multiplier,
            7.0
        );
        let generation = runtime.multipliers.generation;
        runtime.bucket_batch(vec![multiplier_put("opaque-0", &row)], KIMI_NOW);
        assert_eq!(runtime.rebuilds - builds, 1);
        assert_eq!(runtime.multipliers.generation, generation);
    }

    #[test]
    fn multiplier_publication_swaps_complete_pools_and_rejects_late_rebuilds() {
        let report = kimi_multiplier_report();
        let mut runtime = multiplier_runtime(
            &report,
            AccountQuotaState::default(),
            kimi_credentials(),
            KIMI_NOW,
        );
        let old = Arc::clone(&runtime.economics);
        let mut row = report["latest"][0].clone();
        row["last_eligible"]["multiplier"] = json!(6.0);
        let late = runtime
            .accept_bucket_batch(vec![multiplier_put("opaque-0", &row).into()], KIMI_NOW)
            .unwrap();
        row["last_eligible"]["multiplier"] = json!(7.0);
        let latest = runtime
            .accept_bucket_batch(vec![multiplier_put("opaque-0", &row).into()], KIMI_NOW)
            .unwrap();
        assert!(Arc::ptr_eq(&runtime.economics, &old));

        let expected = latest.build();
        let rebuilt = Arc::clone(&expected.1);
        assert!(Arc::ptr_eq(&runtime.economics, &old));
        runtime.publish(expected);
        runtime.publish(late.build());
        assert!(Arc::ptr_eq(&runtime.economics, &rebuilt));
        let price = |snapshot: &EconomicsCache| {
            credential_route_price(snapshot.pools.clone(), KIMI_NOW, KIMI_PROVIDER, None)
                .value_multiplier
        };
        assert_eq!(price(&old), 4.4);
        assert_eq!(price(&runtime.economics), 7.0);
    }

    fn kimi_report_price(
        report: &Value,
        now: i64,
        operator: Option<f64>,
    ) -> striatum_core::subscription::SubscriptionPricing {
        let pools = build_with_credentials(
            &AccountQuotaState::default(),
            report,
            &Value::Null,
            now,
            &kimi_credentials(),
        )
        .pools;
        credential_route_price(pools, now, KIMI_PROVIDER, operator)
    }

    fn assert_kimi_last_eligible(price: &striatum_core::subscription::SubscriptionPricing) {
        assert_eq!(price.value_multiplier, 4.4, "expected last eligible value");
        assert_eq!(price.value_source, KIMI_LAST_ELIGIBLE);
        let wire = serde_json::to_value(price).unwrap();
        assert_eq!(wire["planValues"][0]["plan"], KIMI_PLAN);
        assert_eq!(wire["planValues"][0]["source"], KIMI_LAST_ELIGIBLE);
    }

    #[test]
    fn multiplier_last_eligible_recent_beats_operator() {
        assert_kimi_last_eligible(&kimi_report_price(
            &kimi_multiplier_report(),
            KIMI_NOW,
            Some(3.0),
        ));
    }

    #[test]
    fn multiplier_last_eligible_expires_after_thirty_days() {
        let report = kimi_multiplier_report();
        for now in [KIMI_NOW + 25 * DAY_MS + 1, KIMI_NOW + 26 * DAY_MS] {
            let price = kimi_report_price(&report, now, Some(3.0));
            assert_eq!(price.value_multiplier, 3.0);
            assert_eq!(price.value_source, "operator override");
        }
        assert_kimi_last_eligible(&kimi_report_price(
            &report,
            KIMI_NOW + 25 * DAY_MS,
            Some(3.0),
        ));
    }

    #[test]
    fn multiplier_last_eligible_does_not_displace_fresh_measurement() {
        let mut report = kimi_multiplier_report();
        let row = &mut report["latest"][0];
        row["routing_eligible"] = json!(true);
        row["observation_day"] = json!("2026-11-14");
        row["interval_end_ms"] = row["last_eligible"]["interval_end_ms"].clone();
        row["multiplier"] = row["last_eligible"]["multiplier"].clone();
        let end = row["interval_end_ms"].as_i64().unwrap();
        let price = kimi_report_price(&report, end + 2 * DAY_MS - 1, Some(3.0));
        assert_eq!(price.value_multiplier, 4.4);
        assert_eq!(price.value_source, "astrocyte 2026-11-14");
        assert_eq!(price.plan_values[0].source, "measured");
        assert_kimi_last_eligible(&kimi_report_price(&report, end + 2 * DAY_MS, Some(3.0)));
    }

    #[test]
    fn multiplier_last_eligible_absence_preserves_operator_and_default() {
        let report = kimi_multiplier_report();
        let mut absent = report.clone();
        absent["latest"][0]
            .as_object_mut()
            .unwrap()
            .remove("last_eligible");
        for (operator, multiplier, source, plan_source) in [
            (Some(3.0), 3.0, "operator override", "operator"),
            (None, 1.0, "unmeasured", "default"),
        ] {
            let price = kimi_report_price(&absent, KIMI_NOW, operator);
            assert_eq!(price.value_multiplier, multiplier);
            assert_eq!(price.value_source, source);
            assert_eq!(price.plan_values[0].source, plan_source);
        }
        assert_kimi_last_eligible(&kimi_report_price(&report, KIMI_NOW, Some(3.0)));
    }

    #[test]
    fn multiplier_last_eligible_malformed_keeps_the_kv_plan() {
        let mut report = kimi_multiplier_report();
        for (key, value) in [
            ("multiplier", json!(0.0)),
            ("multiplier", json!(-1.0)),
            ("multiplier", json!("4.4")),
            ("day", json!(14)),
            ("interval_end_ms", json!("yesterday")),
        ] {
            let mut malformed = report.clone();
            malformed["latest"][0]["last_eligible"][key] = value;
            let bucket = multiplier_runtime(
                &malformed,
                AccountQuotaState::default(),
                kimi_credentials(),
                KIMI_NOW,
            );
            assert_eq!(bucket.multipliers.health()["planCount"], 1);
            let price = credential_route_price(
                bucket.economics.pools.clone(),
                KIMI_NOW,
                KIMI_PROVIDER,
                Some(3.0),
            );
            assert_eq!(price.plan_values[0].plan.as_deref(), Some(KIMI_PLAN));
            assert_eq!(price.value_multiplier, 3.0, "malformed {key}");
            assert_eq!(price, kimi_report_price(&malformed, KIMI_NOW, Some(3.0)));
        }
        assert_kimi_last_eligible(&kimi_report_price(&report, KIMI_NOW, Some(3.0)));

        report["latest"][0]["last_eligible"]["multiplier"] = json!(0.0);
        let row = report["latest"][0]
            .to_string()
            .replace("\"multiplier\":0.0", "\"multiplier\":1e400");
        assert!(row.contains("1e400"));
        let mut state = multiplier::State::default();
        state.apply(cortexkit_bus_client::BucketItem::Put {
            key: "opaque".into(),
            revision: 1,
            value: row.into_bytes().into(),
        });
        assert_eq!(state.health()["planCount"], 1);
        assert_eq!(
            kimi_report_price(&state.report(), KIMI_NOW, Some(3.0)).value_multiplier,
            3.0
        );
    }

    #[test]
    fn multiplier_last_eligible_kv_matches_report() {
        let mut report = kimi_multiplier_report();
        report["latest"][0]["last_eligible"]["fee_multiplier"] = Value::Null;
        let bucket = multiplier_runtime(
            &report,
            AccountQuotaState::default(),
            kimi_credentials(),
            KIMI_NOW,
        );
        assert_eq!(bucket.multipliers.health()["planCount"], 1);
        let price = credential_route_price(
            bucket.economics.pools.clone(),
            KIMI_NOW,
            KIMI_PROVIDER,
            Some(3.0),
        );
        assert_eq!(price, kimi_report_price(&report, KIMI_NOW, Some(3.0)));
        assert_kimi_last_eligible(&price);
    }

    #[test]
    fn multiplier_kv_and_poll_fixtures_have_identical_multipliers_and_selection_prices() {
        let (mut credential_report, credentials, _) = credential_fixture();
        for row in credential_report["latest"].as_array_mut().unwrap() {
            if ["opencodego", "kimi-for-coding"].contains(&row["quota_provider"].as_str().unwrap())
            {
                row["routing_eligible"] = json!(true);
                row["multiplier"] = json!(8.0);
            }
        }
        for report in [report_v2(), credential_report] {
            let now = report["latest"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["interval_end_ms"].as_i64().unwrap())
                .max()
                .unwrap()
                + 1;
            let state = v2_state(now);
            let polled =
                build_with_credentials(&state, &report, &prices(), now, &credentials).pools;
            let bucket = multiplier_runtime(&report, state, credentials.clone(), now);
            assert_eq!(
                bucket.multipliers.health()["planCount"],
                report["latest"].as_array().unwrap().len()
            );
            assert_eq!(bucket.economics.pools, polled);
            for provider in polled.keys() {
                for operator in [None, Some(6.0)] {
                    assert_eq!(
                        credential_route_price(
                            bucket.economics.pools.clone(),
                            now,
                            provider,
                            operator
                        ),
                        credential_route_price(polled.clone(), now, provider, operator),
                        "selection pricing for {provider} with operator {operator:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn multiplier_delete_and_change_match_a_fresh_load_and_update_pricing() {
        let report = report_v2();
        let now = report["latest"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["interval_end_ms"].as_i64().unwrap())
            .max()
            .unwrap()
            + 1;
        let index = report["latest"]
            .as_array()
            .unwrap()
            .iter()
            .position(|row| row["plan"] == "openai/pro_200")
            .unwrap();
        let key = format!("opaque-{index}");
        let state = v2_state(now);
        let mut runtime = multiplier_runtime(&report, state.clone(), BTreeMap::new(), now);
        assert_eq!(
            runtime.economics.pools["openai"].plans[1]
                .measured
                .as_ref()
                .unwrap()
                .latest
                .as_ref()
                .unwrap()
                .multiplier,
            20.0
        );
        runtime.bucket_item(
            cortexkit_bus_client::BucketItem::Delete {
                key: key.clone(),
                revision: 2,
            },
            now,
        );
        assert!(runtime.economics.pools["openai"]
            .plans
            .iter()
            .all(|plan| plan.measured.is_none()));
        let mut remaining = report.clone();
        remaining["latest"].as_array_mut().unwrap().remove(index);
        assert_eq!(
            runtime.economics.pools,
            build(&state, &remaining, &prices(), now).pools
        );
        assert_eq!(runtime.multipliers.health()["planCount"], 4);

        let mut changed = report["latest"][index].clone();
        changed["multiplier"] = json!(37.0);
        runtime.bucket_item(multiplier_put(&key, &changed), now);
        remaining["latest"].as_array_mut().unwrap().push(changed);
        assert_eq!(
            runtime.economics.pools,
            build(&state, &remaining, &prices(), now).pools
        );
        assert_eq!(
            runtime.economics.pools["openai"].plans[1]
                .measured
                .as_ref()
                .unwrap()
                .latest
                .as_ref()
                .unwrap()
                .multiplier,
            37.0
        );
    }

    #[test]
    fn multiplier_bad_value_retains_last_good_once_per_key_and_isolates_other_keys() {
        let report = report_v2();
        let now = report["latest"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["interval_end_ms"].as_i64().unwrap())
            .max()
            .unwrap()
            + 1;
        let mut runtime = multiplier_runtime(&report, v2_state(now), BTreeMap::new(), now);
        let before = runtime.economics.pools.clone();
        let good = runtime.report.value();
        let index = report["latest"]
            .as_array()
            .unwrap()
            .iter()
            .position(|row| row["plan"] == "openai/pro_200")
            .unwrap();
        let key = format!("opaque-{index}");
        let mut invalid = report["latest"][index].clone();
        invalid["multiplier"] = json!("not a number");
        for bytes in [
            b"not JSON".to_vec(),
            serde_json::to_vec(&invalid).unwrap(),
            b"{}".to_vec(),
        ] {
            runtime.bucket_item(
                cortexkit_bus_client::BucketItem::Put {
                    key: key.clone(),
                    revision: 2,
                    value: bytes.into(),
                },
                now,
            );
            assert_eq!(runtime.report.value(), good);
            assert_eq!(runtime.economics.pools, before);
        }
        assert_eq!(
            runtime.multipliers.health()["badValueKeys"],
            json!([key.clone()])
        );
        let other_index = report["latest"]
            .as_array()
            .unwrap()
            .iter()
            .position(|row| row["plan"] == "openai/pro_100")
            .unwrap();
        let mut changed = report["latest"][other_index].clone();
        changed["routing_eligible"] = json!(true);
        changed["multiplier"] = json!(11.0);
        runtime.bucket_item(
            multiplier_put(&format!("opaque-{other_index}"), &changed),
            now,
        );
        assert_eq!(
            runtime.economics.pools["openai"].plans[0]
                .measured
                .as_ref()
                .unwrap()
                .latest
                .as_ref()
                .unwrap()
                .multiplier,
            11.0
        );
        assert_eq!(
            runtime.economics.pools["openai"].plans[1],
            before["openai"].plans[1]
        );

        runtime.multipliers.begin();
        runtime.bucket_item(
            cortexkit_bus_client::BucketItem::Put {
                key,
                revision: 3,
                value: b"still bad".to_vec().into(),
            },
            now,
        );
        runtime.bucket_item(cortexkit_bus_client::BucketItem::CaughtUp, now);
        assert_eq!(
            runtime.economics.pools["openai"]
                .plans
                .iter()
                .find_map(|plan| plan.measured.as_ref())
                .unwrap()
                .latest
                .as_ref()
                .unwrap()
                .multiplier,
            20.0
        );
        assert_eq!(runtime.multipliers.health()["planCount"], 1);
    }

    #[test]
    fn multiplier_rebind_replaces_the_map_including_missing_keys_and_empty_buckets() {
        let report = report_v2();
        let mut runtime = multiplier_runtime(&report, v2_state(NOW), BTreeMap::new(), NOW);
        let before = runtime.report.value();
        runtime.multipliers.begin();
        runtime.bucket_item(multiplier_put("new-opaque-key", &report["latest"][0]), NOW);
        assert_eq!(
            runtime.report.value(),
            before,
            "a partial snapshot must not remove live rows"
        );
        runtime.bucket_item(cortexkit_bus_client::BucketItem::CaughtUp, NOW);
        let remaining = json!({"latest":[report["latest"][0]]});
        assert_eq!(*runtime.report.value(), remaining);
        let fresh = multiplier_runtime(&remaining, v2_state(NOW), BTreeMap::new(), NOW);
        assert_eq!(runtime.economics.pools, fresh.economics.pools);
        assert_eq!(
            runtime.multipliers.health()["keys"],
            json!(["new-opaque-key"])
        );
        runtime.multipliers.begin();
        runtime.bucket_item(cortexkit_bus_client::BucketItem::CaughtUp, NOW);
        assert_eq!(*runtime.report.value(), json!({"latest":[]}));
        assert_eq!(runtime.multipliers.health()["planCount"], 0);
    }

    #[test]
    fn multiplier_failed_backstop_preserves_caught_up_rows_but_unbound_poll_keeps_old_fallback() {
        let report = report_v2();
        let mut runtime = multiplier_runtime(&report, v2_state(NOW), BTreeMap::new(), NOW);
        let before = runtime.economics.pools.clone();
        runtime.poll_report(Value::Null, runtime.multipliers.generation, true);
        runtime.rebuild(NOW);
        assert_eq!(runtime.economics.pools, before);
        runtime.poll_report(Value::Null, runtime.multipliers.generation, false);
        runtime.rebuild(NOW);
        assert_eq!(
            runtime.economics.pools,
            build(&v2_state(NOW), &Value::Null, &prices(), NOW).pools
        );
    }

    #[test]
    fn multiplier_watch_update_wins_over_an_in_flight_poll() {
        let report = report_v2();
        let mut runtime = multiplier_runtime(&report, v2_state(NOW), BTreeMap::new(), NOW);
        let generation = runtime.multipliers.generation;
        runtime.bucket_item(
            cortexkit_bus_client::BucketItem::Delete {
                key: "opaque-0".into(),
                revision: 2,
            },
            NOW,
        );
        let after_delete = runtime.report.value();
        runtime.poll_report(report, generation, true);
        assert_eq!(runtime.report.value(), after_delete);
    }

    use super::*;

    fn credential_fixture() -> (Value, BTreeMap<String, BTreeSet<String>>, i64) {
        use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
        let report = serde_json::from_str::<Value>(include_str!(
            "../fixtures/synthetic-astrocyte-credential-multiplier-report-v2.json"
        ))
        .unwrap()["result"]
            .clone();
        let now = report["latest"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["interval_end_ms"].as_i64().unwrap())
            .max()
            .unwrap()
            + 1;
        let mut credentials = crate::broca_credentials::BrocaCredentials::default();
        credentials.apply_listing(
            &ScopedCredentialListing {
                view: "credential-plans".into(),
                credentials: [
                    ("apikey:test-opencode-go", "opencode-go"),
                    ("apikey:test-kimi-for-coding", "kimi-for-coding"),
                ]
                .into_iter()
                .map(|(id, provider)| ListedCredential {
                    id: id.into(),
                    state: "active".into(),
                    categories: vec!["llm-provider".into()],
                    credential_type: "apikey".into(),
                    auth_method: Some("apikey".into()),
                    provider_ids: vec![provider.into()],
                    ..Default::default()
                })
                .collect(),
                ..Default::default()
            },
            now as u64,
        );
        (
            report,
            credentials.api_key_credentials_by_provider(now as u64),
            now,
        )
    }

    fn credential_route_price(
        pools: HashMap<String, SubscriptionPool>,
        now: i64,
        provider: &str,
        operator: Option<f64>,
    ) -> striatum_core::subscription::SubscriptionPricing {
        use striatum_core::model_router::{select_model_route, SelectModelRouteInput};
        let mut snapshot = ModelRouteStateSnapshot::default();
        let mut pricing = RoutePricing::default();
        if let Some(value) = operator {
            pricing
                .subscription_multipliers
                .insert(provider.into(), value);
        }
        let mut fact: ModelFact = serde_json::from_value(json!({
            "providerID":provider, "modelID":"fixture", "confidence":"curated", "family":"fixture",
            "scores":{"elo":1960.0,"eq":2200.0,"speed":0.0}, "costPerMTokOut":20.0
        }))
        .unwrap();
        fact.subscription_multiplier = operator;
        overlay_pools(pools, &mut snapshot, &[fact.clone()], now, &pricing);
        select_model_route(SelectModelRouteInput {
            target_agent: "alfonso".into(),
            target_is_head: true,
            requirements: striatum_core::ModelRequirements { iq: 70.0, eq: 0.0 },
            facts: vec![fact],
            runtime_snapshot: Some(snapshot),
            available_models: striatum_core::RouteSet::from_capacities([
                striatum_core::CapacityId::from_parts(provider, "fixture").to_owned_id(),
            ]),
            is_subscription_route: Some(Box::new(|_| true)),
            exclude_route_keys: Vec::new(),
            computed_operator_exclusions: Vec::new(),
            operator_exclude_keys: Vec::new(),
            required_capabilities: None,
            min_best_effort_adequacy: None,
            prefer_prompt_cache: false,
            providers_without_prompt_cache: Default::default(),
            providers_without_cache_write_reports: Default::default(),
        })
        .unwrap()
        .score
        .objective
        .subscription_pricing
        .unwrap()
    }

    #[test]
    fn subscription_credential_eligible_rows_price_mapped_routes() {
        let (mut report, credentials, now) = credential_fixture();
        assert_eq!(
            credentials["opencode-go"],
            BTreeSet::from(["apikey:test-opencode-go".to_string()])
        );
        for row in report["latest"].as_array_mut().unwrap() {
            if ["opencodego", "kimi-for-coding"].contains(&row["quota_provider"].as_str().unwrap())
            {
                row["routing_eligible"] = json!(true);
                row["multiplier"] = json!(if row["quota_provider"] == "opencodego" {
                    8.0
                } else {
                    13.0
                });
            }
        }
        let pools = build_with_credentials(
            &AccountQuotaState::default(),
            &report,
            &Value::Null,
            now,
            &credentials,
        )
        .pools;
        for (provider, plan, multiplier) in [
            ("opencode-go", "opencode-go/go", 8.0),
            ("kimi-for-coding", "kimi-code-plan-global/allegro", 13.0),
        ] {
            assert!(pools[provider].plans[0].accounts.is_empty());
            for operator in [Some(6.0), None] {
                let price = credential_route_price(pools.clone(), now, provider, operator);
                assert_eq!(price.value_multiplier, multiplier);
                assert_eq!(price.plan_values[0].plan.as_deref(), Some(plan));
                assert_eq!(price.plan_values[0].source, "measured");
                assert_eq!(price.plan_values[0].weight, 1.0);
            }
        }
        report["latest"].as_array_mut().unwrap().reverse();
        assert_eq!(
            pools,
            build_with_credentials(
                &AccountQuotaState::default(),
                &report,
                &Value::Null,
                now,
                &credentials
            )
            .pools
        );
    }

    #[test]
    fn subscription_credential_ineligible_rows_use_operator_then_default() {
        let (report, credentials, now) = credential_fixture();
        for eligibility in [Some(false), None] {
            let mut report = report.clone();
            for row in report["latest"].as_array_mut().unwrap() {
                if row["plan_prices"][0]["credential_ref"].is_string() {
                    row["multiplier"] = json!(19.0);
                    if let Some(eligible) = eligibility {
                        row["routing_eligible"] = json!(eligible);
                    } else {
                        row.as_object_mut().unwrap().remove("routing_eligible");
                    }
                }
            }
            let pools = build_with_credentials(
                &AccountQuotaState::default(),
                &report,
                &Value::Null,
                now,
                &credentials,
            )
            .pools;
            for provider in ["opencode-go", "kimi-for-coding"] {
                assert!(pools[provider].plans[0].measured.is_none());
                for operator in [Some(6.0), None] {
                    let price = credential_route_price(pools.clone(), now, provider, operator);
                    assert_eq!(price.value_multiplier, operator.unwrap_or(1.0));
                    assert_eq!(
                        price.plan_values[0].source,
                        if operator.is_some() {
                            "operator"
                        } else {
                            "default"
                        }
                    );
                }
            }
        }
    }

    #[test]
    fn subscription_credential_join_rejects_unmatched_and_ambiguous_ids() {
        let (mut report, credentials, now) = credential_fixture();
        let row = report["latest"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|row| row["quota_provider"] == "opencodego")
            .unwrap();
        row["routing_eligible"] = json!(true);
        row["multiplier"] = json!(8.0);
        let row = row.clone();
        let mut unmatched = credentials.clone();
        unmatched.insert("opencode-go".into(), ["apikey:not-listed".into()].into());
        let unknown = build_with_credentials(
            &AccountQuotaState::default(),
            &report,
            &Value::Null,
            now,
            &unmatched,
        )
        .pools;
        let price = credential_route_price(unknown, now, "opencode-go", None);
        assert_eq!(price.value_multiplier, 1.0);
        assert!(price.plan_values[0].plan.is_none());
        assert_eq!(price.plan_values[0].source, "default");

        let mut shared = report.clone();
        shared["latest"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|row| row["quota_provider"] == "opencodego")
            .unwrap()["plan_prices"]
            .as_array_mut()
            .unwrap()
            .push(json!({"credential_ref":"opaque-second-key"}));
        let mut shared_ids = credentials.clone();
        shared_ids
            .get_mut("opencode-go")
            .unwrap()
            .insert("opaque-second-key".into());
        let shared_pools = build_with_credentials(
            &AccountQuotaState::default(),
            &shared,
            &Value::Null,
            now,
            &shared_ids,
        )
        .pools;
        assert_eq!(shared_pools["opencode-go"].plans.len(), 1);
        assert_eq!(
            credential_route_price(shared_pools, now, "opencode-go", None).value_multiplier,
            8.0
        );

        for different_plan in [false, true] {
            let mut report = report.clone();
            let mut duplicate = row.clone();
            if different_plan {
                duplicate["plan"] = json!("opencode-go/other");
                duplicate["plan_prices"][0]["plan"] = json!("opencode-go/other");
            }
            report["latest"].as_array_mut().unwrap().push(duplicate);
            for reverse in [false, true] {
                if reverse {
                    report["latest"].as_array_mut().unwrap().reverse();
                }
                let pools = build_with_credentials(
                    &AccountQuotaState::default(),
                    &report,
                    &Value::Null,
                    now,
                    &credentials,
                )
                .pools;
                assert!(!pools.contains_key("opencode-go"));
                let price = credential_route_price(pools, now, "opencode-go", Some(6.0));
                assert_eq!(price.value_multiplier, 6.0);
                assert!(price.plan_values[0].plan.is_none());
                assert_eq!(price.plan_values[0].source, "operator");
            }
        }
        unmatched
            .get_mut("opencode-go")
            .unwrap()
            .insert("apikey:test-opencode-go".into());
        assert!(!build_with_credentials(
            &AccountQuotaState::default(),
            &report,
            &Value::Null,
            now,
            &unmatched
        )
        .pools
        .contains_key("opencode-go"));
    }

    #[test]
    fn subscription_credential_capture_does_not_change_account_pools_or_v1() {
        let (capture, mut credentials, now) = credential_fixture();
        let mut report = report_v2();
        report["latest"].as_array_mut().unwrap().extend(
            capture["latest"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|row| row["plan_prices"][0]["credential_ref"].is_string())
                .cloned(),
        );
        credentials.insert("openai".into(), ["apikey:test-opencode-go".into()].into());
        let state = v2_state(now);
        let accounts = build(&state, &report, &Value::Null, now).pools;
        assert!(accounts["openai"]
            .plans
            .iter()
            .any(|plan| plan.measured.is_some()));
        let combined =
            build_with_credentials(&state, &report, &Value::Null, now, &credentials).pools;
        for (provider, pool) in accounts {
            assert_eq!(combined[&provider], pool);
        }
        assert!(build_with_credentials(
            &AccountQuotaState::default(),
            &self::report(),
            &Value::Null,
            now,
            &credentials
        )
        .pools
        .is_empty());
    }

    #[test]
    fn subscription_credential_fixture_is_digest_pinned() {
        let bytes =
            include_bytes!("../fixtures/synthetic-astrocyte-credential-multiplier-report-v2.json");
        assert_eq!(bytes.len(), 10_741);
        assert_eq!(
            format!("{:x}", Sha256::digest(bytes)),
            "fc6e18041dc406b3887f5e13de322591f7ff7f71275a5b1af4fefe247fe9f70e"
        );
    }

    use crate::account_quota::{RosterIdentity, StoredReading, VaultRoster};
    use sha2::{Digest, Sha256};
    const NOW: i64 = 1791507600000;

    // This synthetic fixture follows the served v1 spend.multiplier.report
    // shape, with both providers' latest observations and daily series.
    fn report() -> Value {
        serde_json::from_str::<Value>(include_str!(
            "../fixtures/synthetic-astrocyte-multiplier-report-v1.json"
        ))
        .unwrap()["result"]
            .clone()
    }
    fn report_v2() -> Value {
        serde_json::from_str::<Value>(include_str!(
            "../fixtures/synthetic-astrocyte-account-multiplier-report-v2.json"
        ))
        .unwrap()["result"]
            .clone()
    }
    fn prices() -> Value {
        // Keep measured quota_value fields distinct from the plan fees: routing
        // reads the fees but must not apply those fields as multipliers.
        serde_json::from_str(include_str!(
            "../fixtures/synthetic-fusiform-plan-prices.json"
        ))
        .unwrap()
    }
    fn state(raw: f64, tier: Option<&str>) -> AccountQuotaState {
        let mut state = AccountQuotaState::default();
        state.readings.readings.insert(("claude".into(), "a".into()), StoredReading { provider: "claude".into(), account_id: "a".into(), received_at_ms: NOW, tombstoned_at_ms: None,
            entry: json!({"provider":"claude", "apiProvider":"anthropic", "account":"a", "fetchedAt":"2026-10-09T01:00:00Z", "usage":{"secondary":{"usedPercent":0,"rawUsedPercent":raw,"windowKind":"weekly","windowMinutes":10080,"resetsAt":"2026-10-16T00:00:00Z"}}, "savedResets":{"availableCount":3}}) });
        state.roster = Some(VaultRoster {
            view: "scoped".into(),
            fetched_at_ms: NOW,
            grants: Vec::new(),
            identities: vec![RosterIdentity {
                refresh_adapter: "claude".into(),
                account_id: "a".into(),
                credential_ids: vec!["oauth:anthropic:a".into()],
                active_credential_ids: vec!["oauth:anthropic:a".into()],
                first_seen_ms: NOW,
                plan_tier: tier.map(str::to_string),
            }],
        });
        state
    }

    #[test]
    fn cached_window_pressure_ages_until_the_reported_reset() {
        let facts = [crate::tests::fact("anthropic", "claude-fable-5")];
        for scoped in [false, true] {
            let mut quota = state(30.0, None);
            let entry = &mut quota.readings.readings.values_mut().next().unwrap().entry;
            let window = json!({"usedPercent":95,"windowMinutes":if scoped {10080} else {60},
                "resetsAt":if scoped {"2026-10-09T02:40:00Z"} else {"2026-10-09T01:12:00Z"}});
            if scoped {
                entry["usage"]["extraRateWindows"] = json!([{"id":"Fable","window":window}]);
            } else {
                entry["usage"]["primary"] = window;
            }
            let cached = build(&quota, &Value::Null, &Value::Null, NOW);
            let price = |minutes: i64| {
                let mut snapshot = ModelRouteStateSnapshot::default();
                overlay_pools(
                    cached.pools.clone(),
                    &mut snapshot,
                    &facts,
                    NOW + minutes * 60_000,
                    &RoutePricing::default(),
                );
                snapshot.by_capacity[&striatum_core::CapacityId::from_parts(
                    "anthropic".to_owned(),
                    "claude-fable-5".to_owned(),
                )]
                    .subscription_pool
                    .as_ref()
                    .unwrap()
                    .price(1.0, None, 0.0, false)
            };
            let before = price(0).unwrap();
            let later = price(11).unwrap();
            let (initial, aged, duration) = if scoped {
                (100., 89., 10080.)
            } else {
                (12., 1., 60.)
            };
            assert!(
                (before.short_window_pressure.unwrap() - initial / duration / 0.05_f64.powi(2))
                    .abs()
                    < 1e-8
            );
            assert!(
                (later.short_window_pressure.unwrap() - aged / duration / 0.05_f64.powi(2)).abs()
                    < 1e-8,
                "scoped={scoped}: before={before:?}, later={later:?}"
            );
            if !scoped {
                assert!(before.dollars() > 20.0 && later.dollars() < 20.0);
                // The window began anew at its reset, just like in a pool that
                // is built after it.
                let after = price(12).unwrap();
                let rebuilt = build(&quota, &Value::Null, &Value::Null, NOW + 12 * 60_000).pools
                    ["anthropic"]
                    .price(1.0, None, 0.0, false)
                    .unwrap();
                assert_eq!(after.short_window_pressure, None);
                assert_eq!(after.available_points, rebuilt.available_points);
                assert!((after.dollars() - rebuilt.dollars()).abs() < 1e-9);
            }
        }
    }

    #[test]
    fn scoped_fable_quota_does_not_change_opus_budget_or_pressure() {
        let facts: Vec<ModelFact> = ["claude-opus-5", "claude-fable-5"]
            .map(|model| crate::tests::fact("anthropic", model))
            .into();
        let pricing = RoutePricing {
            keep_free_percent: HashMap::from([("anthropic".into(), 10.0)]),
            ..Default::default()
        };
        let quote = |fable_used| {
            let mut s = state(30.0, None);
            let entry = &mut s.readings.readings.values_mut().next().unwrap().entry;
            entry["usage"]["primary"] = json!({"usedPercent":20,"windowMinutes":300,
                "resetsAt":"2026-10-09T06:00:00Z"});
            entry["usage"]["extraRateWindows"] = json!([{"id":"Fable", "window":{
                "usedPercent":fable_used,"windowMinutes":10080,"resetsAt":"2026-10-15T00:00:00Z"}}]);
            let mut snapshot = ModelRouteStateSnapshot::default();
            overlay_pools(
                build(&s, &Value::Null, &Value::Null, NOW).pools,
                &mut snapshot,
                &facts,
                NOW,
                &pricing,
            );
            ["anthropic/claude-opus-5", "anthropic/claude-fable-5"].map(|key| {
                let pool = snapshot.by_capacity[&striatum_core::CapacityId::from_legacy_key(key)
                    .unwrap()
                    .to_owned_id()]
                    .subscription_pool
                    .as_ref()
                    .unwrap();
                assert_eq!(
                    pool.available(10.0, false),
                    pool.price(1.0, None, 10.0, false).is_some()
                );
                pool.price(1.0, None, 10.0, false)
            })
        };
        let [opus_open, fable_open] = quote(99.0);
        let [opus_full, fable_full] = quote(100.0);
        assert_eq!(
            opus_full, opus_open,
            "a Fable wall must not change Opus economics"
        );
        let opus = opus_full.unwrap();
        let fable = fable_open.unwrap();
        assert_eq!(opus.available_points, Some(60.0));
        assert!(fable.plan_pressure > opus.plan_pressure);
        assert!(fable_full.is_none());
    }

    #[test]
    fn saved_reset_decoder_bounds_counts_and_does_not_expand_kind_expiries() {
        let s = state(95.0, None);
        let mut entry = s.readings.readings.values().next().unwrap().entry.clone();
        entry["account"] = json!("banked-reset-regression");
        let expiry = "2026-12-10T22:00:00Z";
        for (first, second) in [(10_001, 0), (6_000, 4_001)] {
            entry["savedResets"] = json!({"kinds":[
                {"kind":"weekly","availableCount":first,"soonestExpiresAt":expiry},
                {"kind":"full","availableCount":second,"soonestExpiresAt":expiry}
            ]});
            assert_eq!(
                account(&entry, NOW).unwrap().banked_resets,
                0,
                "{first} + {second}"
            );
        }
        entry["savedResets"] = json!({"availableCount":10_001});
        assert_eq!(account(&entry, NOW).unwrap().banked_resets, 0);
        let warnings = crate::take_operator_warnings();
        assert_eq!(
            warnings
                .iter()
                .filter(|warning| warning.contains("banked-reset-regression"))
                .count(),
            1,
            "{warnings:?}"
        );

        entry["savedResets"] = json!({"kinds":[
            {"kind":"weekly","availableCount":10_000,"soonestExpiresAt":expiry}
        ]});
        let quota = account(&entry, NOW).unwrap();
        assert_eq!(quota.banked_resets, 10_000);
        assert!(quota.banked_credit_expiries_ms.is_empty());
        assert_eq!(
            quota.banked_kind_expiries_ms,
            vec![(parse_rfc3339_ms(expiry).unwrap(), 10_000)]
        );
        let check_window = |now_ms| {
            SubscriptionPool {
                now_ms,
                banked_as_capacity: true,
                plans: vec![SubscriptionPlan {
                    accounts: vec![quota.clone()],
                    ..fallback_plan()
                }],
                ..Default::default()
            }
            .price(1.0, None, 0.0, false)
            .unwrap()
            .banked_resets_applied
        };
        assert_eq!(check_window(NOW), 10_000);
        assert_eq!(check_window(parse_rfc3339_ms(expiry).unwrap()), 0);
    }

    #[test]
    fn error_only_restart_keeps_last_good_in_subscription_budget() {
        use crate::account_quota::apply_usage_reply;
        let good = |id: &str, fetched| {
            json!({
                "provider": "claude", "apiProvider": "anthropic", "account": id,
                "fetchedAt": crate::account_selection::rfc3339(fetched),
                "usage": {
                    "primary": {"usedPercent": 20.0, "windowMinutes": 300, "resetsAt": "2026-10-09T06:00:00Z"},
                    "secondary": {"usedPercent": 30.0, "windowMinutes": 10080, "resetsAt": "2026-10-09T07:00:00Z"}
                }
            })
        };
        let mut quota = AccountQuotaState::default();
        let original = good("a", NOW);
        let body =
            json!({"result": [original.clone(), good("b", NOW)], "completeProviders": ["claude"]});
        apply_usage_reply(&mut quota, &serde_json::to_vec(&body).unwrap(), NOW).unwrap();
        assert!(build(&quota, &report(), &prices(), NOW).pools["anthropic"].available(20.0, false));

        let later = NOW + 27 * 60_000;
        let failed = json!({"provider": "claude", "apiProvider": "anthropic", "account": "a",
            "fetchedAt": crate::account_selection::rfc3339(later),
            "error": "no reading after restart", "errorClass": "upstream_failed"});
        let body = json!({"result": [failed, good("b", later)], "completeProviders": ["claude"]});
        apply_usage_reply(&mut quota, &serde_json::to_vec(&body).unwrap(), later).unwrap();
        let built = build(&quota, &report(), &prices(), later);
        let pool = &built.pools["anthropic"];
        assert!(
            pool.available(20.0, false),
            "last-good capacity must survive in the subscription budget: {}",
            pool.reserve_diagnostic(20.0, false)
        );
        assert_eq!(pool.plans[0].accounts.len(), 2);
        assert_eq!(
            quota.readings.readings[&("claude".into(), "a".into())].entry["usage"],
            original["usage"]
        );
        assert_eq!(pool.plans[0].accounts[0].weekly_used, 30.0);
        assert_eq!(
            pool.price(0.1, None, 20.0, false).unwrap().available_points,
            Some(100.0)
        );

        let expired = build(&quota, &report(), &prices(), NOW + 30 * 60_000);
        let pool = &expired.pools["anthropic"];
        assert_eq!(
            pool.plans[0].accounts.len(),
            1,
            "source age expires without another poll"
        );
        assert_eq!(
            pool.price(0.1, None, 20.0, false).unwrap().available_points,
            Some(50.0)
        );
        assert!(pool.available(20.0, true));
    }

    /// A plan without a week, as Kimi's: five hours and a monthly total that
    /// states a reset but no length.
    #[test]
    fn a_plan_without_a_week_is_priced_by_its_monthly_total() {
        use crate::account_selection::rfc3339;
        let reading = |used: f64, resets_at: &str, five_hours: f64| {
            let mut quota = state(30.0, None);
            let entry = &mut quota.readings.readings.values_mut().next().unwrap().entry;
            entry["usage"] = json!({
                "secondary": {"usedPercent": five_hours, "windowMinutes": 300,
                    "resetsAt": rfc3339(NOW + 2 * 3_600_000)},
                "extraRateWindows": [{"id": "example-monthly", "title": "Total usage",
                    "window": {"modelScope": "all", "windowKind": "monthly",
                        "usedPercent": used, "resetsAt": resets_at}}]
            });
            account(entry, NOW)
        };
        let day = |days: i64| rfc3339(NOW + days * 24 * 3_600_000);

        let half = reading(75.0, &day(15), 20.0).unwrap();
        assert_eq!(half.weekly_used, 75.0);
        assert_eq!(half.weekly_remaining_fraction, 0.5);
        assert_eq!(half.short_windows.len(), 1, "the five hours alone");
        assert!(
            half.scoped_windows.is_empty(),
            "the total isn't a model's window"
        );
        assert!(!half.short_walled);
        assert!(reading(75.0, &day(15), 100.0).unwrap().short_walled);
        let renewed = reading(75.0, &day(-1), 20.0).unwrap();
        assert_eq!(renewed.weekly_used, 0.0, "the month began anew");
        assert_eq!(renewed.weekly_remaining_fraction, 1.0);

        // Beside a week, the month still closes the account.
        let mut quota = state(30.0, None);
        let entry = &mut quota.readings.readings.values_mut().next().unwrap().entry;
        entry["usage"]["extraRateWindows"] = json!([{"id": "example-monthly",
            "window": {"modelScope": "all", "windowKind": "monthly",
                "usedPercent": 100.0, "resetsAt": day(9)}}]);
        let both = account(entry, NOW).unwrap();
        assert_eq!(both.weekly_used, 30.0);
        assert!(both.short_walled);
    }

    #[test]
    fn expired_short_window_in_last_good_is_unknown_to_subscription_budget() {
        let mut quota = state(30.0, None);
        let entry = &mut quota.readings.readings.values_mut().next().unwrap().entry;
        entry["usage"]["primary"] =
            json!({"usedPercent": 0.0, "windowMinutes": 300, "resetsAt": "2026-10-09T01:01:00Z"});
        entry["stale"] = json!({"since": "2026-10-09T01:00:30Z", "class": "upstream_failed"});
        let later = NOW + 2 * 60_000;
        assert!(account(entry, later).is_none());
        let built = build(&quota, &report(), &prices(), later);
        assert!(built.pools["anthropic"].plans.is_empty());
        assert!(!built.pools["anthropic"].available(20.0, false));
    }

    #[test]
    fn v1_reply_parses_but_supplies_no_plan_measurement() {
        assert!(account_plan(&json!({"latest":[],"series":[]}), "a", None)
            .unwrap()
            .is_none());
        let report = report();
        assert!(report["latest"].is_array());
        assert!(account_plan(&report, "a", None).unwrap().is_none());
        assert!(report["latest"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| measured(row).is_none()));
        let pool = build(&state(30.0, Some("max_20x")), &report, &prices(), NOW)
            .pools
            .remove("anthropic")
            .unwrap();
        assert_eq!(
            pool.price(1.0, Some(6.0), 0.0, false)
                .unwrap()
                .value_multiplier,
            6.0
        );
        assert_eq!(
            pool.price(1.0, None, 0.0, false).unwrap().value_multiplier,
            1.0
        );
    }

    #[test]
    fn plan_observation_uses_quota_multiplier_and_interval_end() {
        let report = json!({"latest":[{"quota_provider":"claude","plan":"anthropic/max_20x","routing_eligible":true,"observation_day":"2026-10-09","snapshot_at_ms":NOW,"interval_end_ms":NOW-1,"api_nanos":284000000000i64,"delta_percent":10.0,"subscription_nanos":4666666667i64,"multiplier":60.8,"fee_multiplier":123.0}],"series":[]});
        let row = measured(&report["latest"][0]).unwrap().latest.unwrap();
        assert_eq!(row.multiplier, 60.8);
        assert_eq!(row.interval_end_ms, NOW - 1);
        assert_eq!(row.row_date, "2026-10-09");
    }

    #[test]
    fn missing_or_invalid_quota_multiplier_never_uses_fees_or_point_value() {
        for multiplier in [Value::Null, json!(0.0), json!(-1.0), json!("60.8")] {
            let report = json!({"latest":[{
                "quota_provider":"claude", "observation_day":"2026-10-09",
                "plan":"anthropic/max_20x", "routing_eligible":true,
                "interval_end_ms":NOW-1, "api_nanos":284000000000i64,
                "delta_percent":10.0, "fee_multiplier":123.0, "multiplier":multiplier
            }]});
            assert!(measured(&report["latest"][0]).is_none());
        }
        let report = json!({"latest":[{
            "quota_provider":"claude", "observation_day":"2026-10-09",
            "plan":"anthropic/max_20x", "routing_eligible":true,
            "interval_end_ms":NOW-1, "multiplier":60.8
        }]});
        assert_eq!(
            measured(&report["latest"][0])
                .unwrap()
                .latest
                .unwrap()
                .multiplier,
            60.8
        );
    }

    #[test]
    fn subscription_requires_explicit_eligibility_and_non_null_plan() {
        for eligibility in [None, Some(json!(false)), Some(json!("true"))] {
            let mut row = json!({"quota_provider":"codex", "plan":"openai/pro_200",
                "multiplier":21.45, "interval_end_ms":NOW, "observation_day":"2026-10-09"});
            if let Some(flag) = eligibility {
                row["routing_eligible"] = flag;
            }
            assert!(measured(&row).is_none());
        }
        let row = json!({"quota_provider":"codex", "plan":null, "routing_eligible":true,
            "multiplier":99.0, "interval_end_ms":NOW, "observation_day":"2026-10-09"});
        let report = json!({"latest":[row]});
        assert!(measured(&report["latest"][0]).is_none());
        assert!(account_plan(&report, "test-account-10", None)
            .unwrap()
            .is_none());
        assert!(astro_fee(&report["latest"][0], "test-account-10", None, NOW).is_none());
    }

    fn v2_state(now: i64) -> AccountQuotaState {
        let mut state = AccountQuotaState::default();
        let mut identities = Vec::new();
        for (quota_provider, provider, tier, account_id) in [
            ("antigravity", "antigravity", "ultra_5x", "test-account-1"),
            ("claude", "anthropic", "max_20x", "test-account-2"),
            ("claude", "anthropic", "max_20x", "test-account-3"),
            ("claude", "anthropic", "max_20x", "test-account-4"),
            ("claude", "anthropic", "max_20x", "test-account-5"),
            ("claude", "anthropic", "max_20x", "test-account-6"),
            ("claude", "anthropic", "max_20x", "test-account-7"),
            ("claude", "anthropic", "max_20x", "test-account-8"),
            ("codex", "openai", "pro_100", "test-account-9"),
            ("codex", "openai", "pro_200", "test-account-10"),
            ("codex", "openai", "pro_200", "test-account-11"),
            ("muse", "meta", "power_usage", "test-account-12"),
        ] {
            identities.push(RosterIdentity {
                refresh_adapter: quota_provider.into(),
                account_id: account_id.into(),
                credential_ids: vec![format!("oauth:{provider}:{account_id}")],
                active_credential_ids: vec![format!("oauth:{provider}:{account_id}")],
                first_seen_ms: now,
                plan_tier: Some(tier.into()),
            });
            state.readings.readings.insert((quota_provider.into(), account_id.into()), StoredReading {
                provider: quota_provider.into(), account_id: account_id.into(), received_at_ms: now,
                tombstoned_at_ms: None,
                entry: json!({"provider":quota_provider, "apiProvider":provider, "account":account_id,
                    "fetchedAt":crate::account_selection::rfc3339(now), "usage":{"secondary":{
                        "usedPercent":0.0, "windowKind":"weekly", "windowMinutes":10080,
                        "resetsAt":crate::account_selection::rfc3339(now + 7 * 24 * 60 * 60_000)}}}),
            });
        }
        state.roster = Some(VaultRoster {
            view: "scoped".into(),
            fetched_at_ms: now,
            grants: Vec::new(),
            identities,
        });
        state
    }

    #[test]
    fn subscription_v2_capture_prices_each_plan_and_ignores_row_order() {
        use striatum_core::model_router::{select_model_route, SelectModelRouteInput};
        let mut report = report_v2();
        let now = report["latest"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["interval_end_ms"].as_i64().unwrap())
            .max()
            .unwrap()
            + 1;
        let state = v2_state(now);
        let original = build(&state, &report, &Value::Null, now).pools;
        assert_eq!(
            original
                .values()
                .flat_map(|pool| &pool.plans)
                .map(|p| p.accounts.len())
                .sum::<usize>(),
            12
        );
        assert_eq!(
            original["antigravity"].plans[0].plan.as_deref(),
            Some("google/ultra_5x")
        );
        assert_eq!(
            original["anthropic"].plans[0].plan.as_deref(),
            Some("anthropic/max_20x")
        );
        assert_eq!(
            original["meta"].plans[0].plan.as_deref(),
            Some("meta/power_usage")
        );
        assert_eq!(report["latest"].as_array().unwrap().len(), 5);
        assert_eq!(original["openai"].plans[0].tier.as_deref(), Some("pro_100"));
        assert!(original["openai"].plans[0].measured.is_none());
        assert_eq!(
            original["openai"].plans[1]
                .measured
                .as_ref()
                .unwrap()
                .latest
                .as_ref()
                .unwrap()
                .multiplier,
            20.0
        );
        report["latest"].as_array_mut().unwrap().reverse();
        let reversed = build(&state, &report, &Value::Null, now).pools;
        assert_eq!(original, reversed);

        for operator in [Some(6.0), None] {
            for provider in ["openai", "anthropic", "antigravity", "meta"] {
                let mut snapshot = ModelRouteStateSnapshot::default();
                let mut pricing = RoutePricing::default();
                if let Some(m) = operator {
                    pricing.subscription_multipliers.insert(provider.into(), m);
                }
                let mut fact: ModelFact = serde_json::from_value(json!({
                    "providerID":provider, "modelID":"fixture", "confidence":"curated", "family":"fixture",
                    "scores":{"elo":1960.0,"eq":2200.0,"speed":0.0}, "costPerMTokOut":20.0
                })).unwrap();
                fact.subscription_multiplier = operator;
                overlay_pools(
                    reversed.clone(),
                    &mut snapshot,
                    &[fact.clone()],
                    now,
                    &pricing,
                );
                let selected = select_model_route(SelectModelRouteInput {
                    target_agent: "mason".into(),
                    target_is_head: false,
                    requirements: striatum_core::ModelRequirements { iq: 70.0, eq: 0.0 },
                    facts: vec![fact],
                    runtime_snapshot: Some(snapshot),
                    available_models: striatum_core::RouteSet::from_capacities([
                        striatum_core::CapacityId::from_parts(provider, "fixture").to_owned_id(),
                    ]),
                    is_subscription_route: Some(Box::new(|_| true)),
                    exclude_route_keys: Vec::new(),
                    computed_operator_exclusions: Vec::new(),
                    operator_exclude_keys: Vec::new(),
                    required_capabilities: None,
                    min_best_effort_adequacy: None,
                    prefer_prompt_cache: false,
                    providers_without_prompt_cache: Default::default(),
                    providers_without_cache_write_reports: Default::default(),
                })
                .unwrap();
                let price = selected.score.objective.subscription_pricing.unwrap();
                let fallback = operator.unwrap_or(1.0);
                let fallback_source = if operator.is_some() {
                    "operator"
                } else {
                    "default"
                };
                if provider == "openai" {
                    assert!(
                        (price.value_multiplier
                            - 1.0 / ((1.0 / 3.0) / fallback + (2.0 / 3.0) / 20.0))
                            .abs()
                            < 1e-12
                    );
                    assert_eq!(price.plan_values[0].source, fallback_source);
                    assert_eq!(price.plan_values[0].value_multiplier, fallback);
                    assert_eq!(price.plan_values[0].weight, 1.0 / 3.0);
                    assert_eq!(price.plan_values[0].plan.as_deref(), Some("openai/pro_100"));
                    assert_eq!(price.plan_values[1].source, "measured");
                    assert_eq!(price.plan_values[1].value_multiplier, 20.0);
                    assert_eq!(price.plan_values[1].weight, 2.0 / 3.0);
                    assert_eq!(price.plan_values[1].plan.as_deref(), Some("openai/pro_200"));
                } else {
                    assert_eq!(price.value_multiplier, fallback);
                    assert_eq!(price.plan_values[0].source, fallback_source);
                    assert_eq!(price.plan_values[0].weight, 1.0);
                }
            }
        }
    }

    #[test]
    fn subscription_astro_fee_is_matched_by_plan_and_account() {
        let mut report = report_v2();
        let now = report["latest"][0]["interval_end_ms"].as_i64().unwrap();
        let pro100 = account_plan(&report, "test-account-9", None)
            .unwrap()
            .unwrap();
        let pro200 = account_plan(&report, "test-account-10", None)
            .unwrap()
            .unwrap();
        assert_eq!(astro_fee(pro100, "test-account-9", None, now), Some(120.0));
        assert_eq!(astro_fee(pro200, "test-account-10", None, now), Some(240.0));
        assert_eq!(astro_fee(pro100, "test-account-10", None, now), None);
        report["latest"].as_array_mut().unwrap().reverse();
        let pro200 = account_plan(&report, "test-account-10", None)
            .unwrap()
            .unwrap();
        assert_eq!(astro_fee(pro200, "test-account-10", None, now), Some(240.0));
        let built = build(&v2_state(now), &report, &Value::Null, now);
        assert_eq!(built.pools["openai"].plans[0].fee_usd, 120.0);
        assert_eq!(built.pools["openai"].plans[1].fee_usd, 240.0);
        assert_eq!(built.pools["antigravity"].plans[0].fee_usd, 80.0);
        assert_eq!(built.pools["meta"].plans[0].fee_usd, 60.0);
        let row = report["latest"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|r| r["plan"] == "openai/pro_200")
            .unwrap();
        row["plan_prices"][0]["review_by_ms"] = json!(now - 1);
        assert_eq!(astro_fee(row, "test-account-10", None, now), None);
    }

    #[test]
    fn subscription_account_plan_join_rejects_ambiguous_and_unlisted_accounts() {
        let mut report = report_v2();
        let now = report["latest"][0]["interval_end_ms"].as_i64().unwrap() + 1;
        let pro100 = report["latest"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|row| row["plan"] == "openai/pro_100")
            .unwrap();
        pro100["plan_prices"].as_array_mut().unwrap().push(json!({
            "account_ref":"test-account-10", "plan":"openai/pro_100", "monthly_nanos":120_000_000_000i64
        }));
        assert!(account_plan(&report, "test-account-10", None).is_err());
        report["latest"].as_array_mut().unwrap().reverse();
        assert!(account_plan(&report, "test-account-10", None).is_err());
        let mut state = v2_state(now);
        let mut unlisted =
            state.readings.readings[&("codex".into(), "test-account-11".into())].clone();
        unlisted.account_id = "not-listed".into();
        unlisted.entry["account"] = json!("not-listed");
        state
            .readings
            .readings
            .insert(("codex".into(), "not-listed".into()), unlisted);
        let roster = state.roster.as_mut().unwrap();
        let mut identity = roster
            .identities
            .iter()
            .find(|id| id.account_id == "test-account-11")
            .unwrap()
            .clone();
        identity.account_id = "not-listed".into();
        roster.identities.push(identity);
        assert!(account_plan(&report, "not-listed", None).unwrap().is_none());
        let built = build(&state, &report, &Value::Null, now);
        let pool = &built.pools["openai"];
        let unknown = pool.plans.iter().find(|p| p.plan.is_none()).unwrap();
        assert_eq!(unknown.accounts.len(), 2);
        assert!(unknown.measured.is_none());
        assert_eq!(unknown.tier.as_deref(), Some("pro_200"));
        for operator in [None, Some(6.0)] {
            let price = pool.price(1.0, operator, 0.0, false).unwrap();
            let unknown = price.plan_values.iter().find(|p| p.plan.is_none()).unwrap();
            assert_eq!(unknown.value_multiplier, operator.unwrap_or(1.0));
            assert_eq!(unknown.weight, 0.5);
            assert_eq!(
                unknown.source,
                if operator.is_some() {
                    "operator"
                } else {
                    "default"
                }
            );
        }
        assert!(WARNED_AMBIGUOUS_ACCOUNTS
            .get()
            .unwrap()
            .lock()
            .unwrap()
            .contains("test-account-10"));
    }

    #[test]
    fn subscription_v2_fixture_is_digest_pinned() {
        assert_eq!(
            format!(
                "{:x}",
                Sha256::digest(include_bytes!(
                    "../fixtures/synthetic-astrocyte-account-multiplier-report-v2.json"
                ))
            ),
            "a1e71e656f42b50d46e92238d8315880541436be0fb1488581de4686fe3eff79"
        );
    }

    #[test]
    fn raw_used_percent_survives_banked_reset_zeroing() {
        let state = state(89.0, Some("max_20x"));
        let cache = build(&state, &report(), &prices(), NOW);
        let pool = &cache.pools["anthropic"];
        assert_eq!(pool.plans[0].accounts[0].weekly_used, 89.0);
        assert_eq!(pool.plans[0].accounts[0].banked_resets, 3);
        assert!(!pool.available(20.0, false));
        let mut entry = state
            .readings
            .readings
            .values()
            .next()
            .unwrap()
            .entry
            .clone();
        entry["usage"]["secondary"]
            .as_object_mut()
            .unwrap()
            .remove("rawUsedPercent");
        entry["usage"]["secondary"]["usedPercent"] = json!(73.0);
        assert_eq!(account(&entry, NOW).unwrap().weekly_used, 73.0);
    }

    #[test]
    fn fusiform_plan_prices_fixture_is_digest_pinned() {
        let digest = format!(
            "{:x}",
            Sha256::digest(include_bytes!(
                "../fixtures/synthetic-fusiform-plan-prices.json"
            ))
        );
        assert_eq!(
            digest,
            "2ded6d2a50d150ef0f9ab9038c17a2a4adf186167d31924b68cad0463c523a61"
        );
    }

    #[test]
    fn fusiform_quota_values_never_supply_subscription_multipliers() {
        let p = prices();
        let row = price_row(&p, "anthropic", "max_20x").unwrap();
        assert_eq!(row["quota_value"]["state"], "measured");
        for (tier, expected_fee) in [(None, 200.0), (Some("max_20x"), 250.0)] {
            let built = build(&state(3.0, tier), &Value::Null, &p, NOW);
            let pool = &built.pools["anthropic"];
            let price = pool.price(1.0, None, 0.0, false).unwrap();
            assert_eq!(price.value_multiplier, 1.0);
            assert_eq!(price.value_source, "unmeasured");
            let price = pool.price(1.0, Some(6.0), 0.0, false).unwrap();
            assert_eq!(price.value_multiplier, 6.0);
            assert_eq!(price.value_source, "operator override");
            assert_eq!(pool.plans[0].fee_usd, expected_fee);
        }
    }

    #[test]
    fn unpriced_tier_health_is_deduplicated_and_names_unknown_and_refused_rows() {
        use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
        let unknown = ListedCredential {
            provider_ids: vec!["anthropic".into()],
            plan_tier: Some("pro_5x".into()),
            ..Default::default()
        };
        let refused = ListedCredential {
            provider_ids: vec!["openai".into()],
            plan_tier: Some("pro".into()),
            ..Default::default()
        };
        let listing = ScopedCredentialListing {
            credentials: vec![
                unknown.clone(),
                unknown,
                refused.clone(),
                refused,
                ListedCredential {
                    provider_ids: vec!["anthropic".into()],
                    plan_tier: Some("max_20x".into()),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        assert_eq!(
            unpriced_tiers(&listing, &prices()),
            BTreeSet::from([
                "unpriced plan tier: anthropic/pro_5x".into(),
                "unpriced plan tier: openai/pro".into()
            ])
        );
        let mut without_quota_values = prices();
        for row in without_quota_values["prices"].as_array_mut().unwrap() {
            row.as_object_mut().unwrap().remove("quota_value");
        }
        assert_eq!(
            unpriced_tiers(&listing, &without_quota_values),
            BTreeSet::from([
                "unpriced plan tier: anthropic/pro_5x".into(),
                "unpriced plan tier: openai/pro".into()
            ])
        );
    }

    #[test]
    fn a_pool_is_reserved_on_the_selection_pricing_not_the_cached_one() {
        let mut pools = build(&state(3.0, None), &report(), &prices(), NOW).pools;
        pools.get_mut("anthropic").unwrap().keep_free_percent = 0.0;
        let pricing = RoutePricing {
            keep_free_percent: HashMap::from([("anthropic".into(), 100.0)]),
            ..Default::default()
        };
        let facts = [claude_fact()];
        let mut snapshot = ModelRouteStateSnapshot::default();

        overlay_pools(pools, &mut snapshot, &facts, NOW, &pricing);

        let pool = snapshot.by_capacity[&striatum_core::CapacityId::from_parts(
            "anthropic".to_owned(),
            "claude-opus-5-5".to_owned(),
        )]
            .subscription_pool
            .as_ref()
            .unwrap();
        assert_eq!(pool.keep_free_percent, 100.0);
        assert!(!pool.available(pool.keep_free_percent, false));
    }

    fn claude_fact() -> ModelFact {
        serde_json::from_value(json!({
            "providerID":"anthropic", "modelID":"claude-opus-5-5", "confidence":"curated",
            "scores":{"elo":1960.0,"eq":2200.0,"speed":0.0}, "costPerMTokOut":20.0
        }))
        .unwrap()
    }

    /// A saved reset is a week that's there while it's used by itself when
    /// work would stop, or where a person who uses it by hand says so. The
    /// switch counts at once, without a refresh.
    #[test]
    fn a_saved_reset_counts_in_the_price_only_when_work_would_use_it() {
        let state = state(95.0, None);
        let economics = build(&state, &report(), &prices(), NOW);
        let applied_with = |pricing: &RoutePricing| {
            let mut snapshot = ModelRouteStateSnapshot::default();
            overlay_economics(&economics, &mut snapshot, &[claude_fact()], NOW, pricing);
            let pool = snapshot.by_capacity[&striatum_core::CapacityId::from_parts(
                "anthropic".to_owned(),
                "claude-opus-5-5".to_owned(),
            )]
                .subscription_pool
                .clone()
                .unwrap();
            pool.price(0.1, None, 0.0, false)
                .unwrap()
                .banked_resets_applied
        };
        let applied = || applied_with(&RoutePricing::default());
        let always = |provider: &str| {
            applied_with(&RoutePricing {
                banked_resets_capacity: [provider.to_owned()].into(),
                ..Default::default()
            })
        };
        assert_eq!(applied(), 0, "absent means by hand");
        assert_eq!(always("anthropic"), 3, "a person counts them");
        assert_eq!(always("openai"), 0, "another provider's setting");
        for (value, resets) in [
            ("by_hand", 0),
            ("before_expiry", 0),
            ("when_work_stops", 3),
            ("some_future_value", 0),
        ] {
            state
                .saved_resets
                .observe_usage(&json!({"savedResetUse":{"claude":value}}));
            assert_eq!(applied(), resets, "{value}");
        }
        state
            .saved_resets
            .observe_usage(&json!({"savedResetUse":{"codex":"when_work_stops"}}));
        assert_eq!(applied(), 0, "another provider's switch");
    }

    #[test]
    fn banked_reset_kinds_only_count_weekly_window_resets() {
        let mut s = state(95.0, None);
        let entry = &mut s.readings.readings.values_mut().next().unwrap().entry;
        entry["savedResets"] = json!({
            "availableCount": 3,
            "credits": [
                {"expiresAt": "2026-12-10T22:00:00Z"},
                {"expiresAt": "2027-03-09T07:59:00Z"},
                {"expiresAt": "2027-03-09T07:59:00Z"}
            ],
            "kinds": [
                {"availableCount": 1, "kind": "weekly", "soonestExpiresAt": "2026-12-10T22:00:00Z"},
                {"availableCount": 2, "kind": "model_weekly", "soonestExpiresAt": "2027-03-09T07:59:00Z"}
            ],
            "soonestExpiresAt": "2026-12-10T22:00:00Z"
        });
        let quota = account(entry, NOW).unwrap();
        let expiry = parse_rfc3339_ms("2026-12-10T22:00:00Z").unwrap();
        assert_eq!(quota.banked_resets, 1);
        assert_eq!(quota.banked_expires_at_ms, Some(expiry));
        assert_eq!(quota.banked_kind_expiries_ms, vec![(expiry, 1)]);

        let mut pools = build(&s, &report(), &prices(), NOW).pools;
        let pool = pools.get_mut("anthropic").unwrap();
        for (capacity, applied) in [(false, 0), (true, 1)] {
            pool.banked_as_capacity = capacity;
            assert_eq!(
                pool.price(0.1, None, 0.0, false)
                    .unwrap()
                    .banked_resets_applied,
                applied,
                "capacity={capacity}"
            );
        }
    }

    #[test]
    fn banked_reset_kinds_full_excludes_session_and_unknown() {
        let s = state(95.0, None);
        let mut entry = s.readings.readings.values().next().unwrap().entry.clone();
        entry["savedResets"] = json!({
            "availableCount": 4,
            "soonestExpiresAt": "2026-11-01T00:00:00Z",
            "credits": [
                {"expiresAt": "2026-11-01T00:00:00Z"},
                {"expiresAt": "2026-12-10T22:00:00Z"},
                {"expiresAt": "2027-03-09T07:59:00Z"},
                {"expiresAt": "2027-04-01T00:00:00Z"}
            ],
            "kinds": [
                {"availableCount": 1, "kind": "session", "soonestExpiresAt": "2026-11-01T00:00:00Z"},
                {"availableCount": 2, "kind": "full", "soonestExpiresAt": "2026-12-10T22:00:00Z"},
                {"availableCount": 1, "kind": "future_kind", "soonestExpiresAt": "2026-11-01T00:00:00Z"}
            ]
        });
        let quota = account(&entry, NOW).unwrap();
        let expiry = parse_rfc3339_ms("2026-12-10T22:00:00Z").unwrap();
        assert_eq!(quota.banked_resets, 2);
        assert_eq!(quota.banked_expires_at_ms, Some(expiry));
        assert_eq!(quota.banked_kind_expiries_ms, vec![(expiry, 2)]);

        entry["savedResets"]["kinds"][0] = json!({
            "availableCount": 1, "kind": "weekly", "soonestExpiresAt": "2026-11-01T00:00:00Z"
        });
        let quota = account(&entry, NOW).unwrap();
        let weekly_expiry = parse_rfc3339_ms("2026-11-01T00:00:00Z").unwrap();
        assert_eq!(quota.banked_resets, 3);
        assert_eq!(quota.banked_expires_at_ms, Some(weekly_expiry));
        assert_eq!(
            quota.banked_kind_expiries_ms,
            vec![(weekly_expiry, 1), (expiry, 2)]
        );
    }

    #[test]
    fn banked_reset_kinds_empty_ignores_aggregate_credits() {
        let s = state(95.0, None);
        let mut entry = s.readings.readings.values().next().unwrap().entry.clone();
        entry["savedResets"] = json!({
            "availableCount": 2,
            "soonestExpiresAt": "2026-12-10T22:00:00Z",
            "credits": [{"expiresAt": "2026-12-10T22:00:00Z"}],
            "kinds": []
        });
        let quota = account(&entry, NOW).unwrap();
        assert_eq!(quota.banked_resets, 0);
        assert_eq!(quota.banked_expires_at_ms, None);
        assert!(quota.banked_credit_expiries_ms.is_empty());
    }

    #[test]
    fn banked_expiration_reads_insula_soonest_expires_at_and_credits() {
        let s = state(95.0, None);
        let mut entry = s.readings.readings.values().next().unwrap().entry.clone();
        entry["savedResets"] = json!({"availableCount":2,"soonestExpiresAt":"2026-10-22T21:05:54.769036000+00:00","credits":[{"expiresAt":"2026-10-29T19:37:32.795474000+00:00"},{"expiresAt":"2026-10-22T21:05:54.769036000+00:00"}]});
        let quota = account(&entry, NOW).unwrap();
        let soonest = parse_rfc3339_ms("2026-10-22T21:05:54.769036000+00:00").unwrap();
        let later = parse_rfc3339_ms("2026-10-29T19:37:32.795474000+00:00").unwrap();
        assert_eq!(quota.banked_resets, 2);
        assert_eq!(quota.banked_expires_at_ms, Some(soonest));
        assert_eq!(quota.banked_credit_expiries_ms, vec![later, soonest]);
        entry["savedResets"]
            .as_object_mut()
            .unwrap()
            .remove("soonestExpiresAt");
        assert_eq!(account(&entry, NOW).unwrap(), quota);
    }

    fn outage_fixture() -> (AccountQuotaState, Value) {
        // Vary producer fetch times independently of the poll receipt time so
        // the readings retain their own freshness in the selection snapshot.
        let fixture: Value = serde_json::from_str(include_str!(
            "../fixtures/synthetic-routing-reserve-outage.json"
        ))
        .unwrap();
        let now = fixture["now_ms"].as_i64().unwrap();
        let mut state = AccountQuotaState::default();
        let mut identities = Vec::new();
        for row in fixture["accounts"].as_array().unwrap() {
            let entry = row["entry"].clone();
            let provider = entry["provider"].as_str().unwrap().to_string();
            let account_id = entry["account"].as_str().unwrap().to_string();
            let credential = format!("fixture:{account_id}");
            identities.push(RosterIdentity {
                refresh_adapter: provider.clone(),
                account_id: account_id.clone(),
                credential_ids: vec![credential.clone()],
                active_credential_ids: vec![credential],
                first_seen_ms: now - 86_400_000,
                plan_tier: Some(row["tier"].as_str().unwrap().into()),
            });
            state.readings.readings.insert(
                (provider.clone(), account_id.clone()),
                StoredReading {
                    provider,
                    account_id,
                    entry,
                    received_at_ms: fixture["observed_at_ms"].as_i64().unwrap(),
                    tombstoned_at_ms: None,
                },
            );
        }
        state.roster = Some(VaultRoster {
            view: "outage-fixture".into(),
            fetched_at_ms: now,
            grants: Vec::new(),
            identities,
        });
        (state, fixture)
    }

    fn outage_selection() -> Result<
        striatum_core::model_router::SelectedModelRoute,
        striatum_core::model_router::NoRouteError,
    > {
        use striatum_core::model_router::{
            select_model_route, RouteRuntimeState, SelectModelRouteInput,
        };
        let (state, fixture) = outage_fixture();
        let now = fixture["now_ms"].as_i64().unwrap();
        let mut pools = build(&state, &Value::Null, &prices(), now).pools;
        pools.get_mut("anthropic").unwrap().keep_free_percent = 20.0;
        pools.get_mut("openai").unwrap().keep_free_percent = 0.0;
        let mut snapshot = ModelRouteStateSnapshot {
            now: now as f64,
            ..Default::default()
        };
        // These scores and rates are from the copied routing catalog. The three
        // subscription routes share provider pools. The xAI route has a live
        // quota wall, so this test must find capacity on a subscription route.
        let facts: Vec<ModelFact> = [
            json!({"providerID":"anthropic", "modelID":"claude-opus-5-5", "scores":{"elo":1960.0,"eq":2200.0,"speed":0.0}, "confidence":"curated", "costPerMTokOut":20.0}),
            json!({"providerID":"openai", "modelID":"gpt-6.1-sol", "scores":{"elo":1884.0,"eq":1620.0,"speed":0.0}, "confidence":"curated", "costPerMTokOut":10.0}),
            json!({"providerID":"openai", "modelID":"gpt-6-luna", "scores":{"elo":1641.0,"eq":1555.0,"speed":0.0}, "confidence":"curated", "costPerMTokOut":0.5}),
            json!({"providerID":"xai", "modelID":"grok-4.7", "scores":{"elo":1808.0,"eq":1600.0,"speed":0.0}, "confidence":"curated", "costPerMTokOut":6.0}),
        ].into_iter().map(|value| serde_json::from_value(value).unwrap()).collect();
        for fact in &facts {
            let runtime = if fact.provider_id == "xai" {
                RouteRuntimeState {
                    quota_exhausted_until: fixture["xai_wall_until_ms"].as_f64(),
                    ..Default::default()
                }
            } else {
                RouteRuntimeState {
                    subscription_pool: Some(Arc::new(pools[&fact.provider_id].clone())),
                    ..Default::default()
                }
            };
            snapshot
                .by_capacity
                .insert(fact.route_id().capacity().to_owned_id(), runtime);
        }
        select_model_route(SelectModelRouteInput {
            target_agent: "mason".into(),
            target_is_head: false,
            requirements: striatum_core::model_facts::ModelRequirements { iq: 70.0, eq: 0.0 },
            available_models: facts
                .iter()
                .map(striatum_core::ModelFact::route_id)
                .collect(),
            facts,
            runtime_snapshot: Some(snapshot),
            exclude_route_keys: Vec::new(),
            computed_operator_exclusions: Vec::new(),
            operator_exclude_keys: Vec::new(),
            required_capabilities: None,
            is_subscription_route: Some(Box::new(|r| r.id().capacity().provider() != "xai")),
            min_best_effort_adequacy: None,
            prefer_prompt_cache: false,
            providers_without_prompt_cache: Default::default(),
            providers_without_cache_write_reports: Default::default(),
        })
    }

    #[test]
    fn realistic_outage_snapshot_leaves_iq70_worker_route_without_spending_saved_resets() {
        let selected = outage_selection().expect("pooled quota can serve a worker");
        assert_eq!(selected.route_id.legacy_route_key(), "openai/gpt-6.1-sol");
        assert!(selected
            .rejected
            .iter()
            .any(|r| r.route_id.legacy_route_key() == "xai/grok-4.7"
                && r.reason == "quota_exhausted"));
        let pricing = selected.score.objective.subscription_pricing.unwrap();
        // Neither provider has a measured or operator value, so both use M = 1.
        // Sol wins with unmeasured value; saved resets remain unused.
        assert_eq!(pricing.value_multiplier, 1.0);
        assert_eq!(pricing.value_source, "unmeasured");
        assert_eq!(pricing.plan_tier.as_deref(), Some("pro_100"));
        assert_eq!(pricing.banked_resets_applied, 0);
        assert_eq!(pricing.available_points, Some(80.0));
        assert!(!selected
            .rejected
            .iter()
            .any(|r| r.route_id.legacy_route_key() == "anthropic/claude-opus-5-5"));

        // The five Claude accounts contribute 60 + 60 + 70 + 0 + 5
        // points after their per-account margin, but still lose on price.
        let (state, fixture) = outage_fixture();
        let pools = build(
            &state,
            &Value::Null,
            &prices(),
            fixture["now_ms"].as_i64().unwrap(),
        )
        .pools;
        let claude = pools["anthropic"].price(20.0, None, 20.0, false).unwrap();
        assert_eq!(claude.available_points, Some(195.0));
        assert_eq!(claude.banked_resets_applied, 0);
    }
}
