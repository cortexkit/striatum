//! Request-local account classes and indexes.
//! Keep credential coverage and eligibility together so selection and allocation use the same snapshot.

use std::collections::HashMap;

use super::*;
use crate::storage_answers::StoreFailure;
use striatum_core::{
    blocks::QuotaWindows, make_capacity_key, model_identity::CapacityLookup, CapacityId,
};

mod allowance;
pub(super) use allowance::{
    covered_recovery_probe, AllowanceBlocks, LoginAllowance, TransientPause,
};
mod bought_credit;
mod continuation_credit;
mod coverage_identity;
mod selection_payment;
pub(crate) use bought_credit::BoughtCredit;
pub(super) use continuation_credit::Balance as ContinuationBalance;
mod credit_expiry;

pub(super) enum RosterPayment<'a> {
    NothingExtra,
    Ordinary,
    QuotaContinuation(&'a continuation::Inputs),
    BillingContinuation,
}

/// The login that a conversation already uses, when logins are filtered for a
/// service level.
#[derive(Clone, Copy)]
pub(crate) enum OwnLogin<'a> {
    None,
    /// The conversation's next run is being placed. It returns to its own login,
    /// where its cache is, but not to pay credit while another login has quota:
    /// moving costs the cache once, credit costs money at every step.
    LastRun(&'a str),
    /// A run in progress uses this login. It stays among the others, also when
    /// it draws credit, so that the allocator can keep the run there.
    Running(&'a str),
    /// This login or none, whatever it costs and whoever else has room.
    Only(&'a str),
}

#[derive(Clone, Default)]
pub(crate) struct LoginConditions {
    reasons: BTreeSet<String>,
    credential_ids: BTreeSet<String>,
}

impl LoginConditions {
    pub(crate) fn requires_provider_verification(&self) -> bool {
        self.reasons.len() == 1 && self.reasons.contains("provider_verification_required")
    }

    pub(crate) fn extend(&mut self, other: Self) {
        self.reasons.extend(other.reasons);
        self.credential_ids.extend(other.credential_ids);
    }

    pub(crate) fn detail(&self) -> Value {
        json!({
            "cause": "login_condition", "reasons": self.reasons, "credential_ids": self.credential_ids,
        })
    }
}

// Tests count eligibility calls rather than inferring avoided work from timing.
#[cfg(test)]
pub(crate) static SELECT_ELIGIBILITY_PROBES: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// What of the model list was in the store when a request began. Sampled before
/// the facts are read: otherwise a request could pair old, empty facts with the
/// readiness of a list that was applied in between.
#[derive(Clone)]
pub(crate) struct CatalogStart {
    first_pending: bool,
    coverage: std::sync::Arc<crate::fusiform_catalog::ImportCoverage>,
}

impl CatalogStart {
    fn sample(
        credentials: &crate::broca_credentials::SharedBrocaCredentials,
    ) -> Result<Self, StoreFailure> {
        let credentials = credentials.lock()?;
        Ok(Self {
            first_pending: credentials.awaiting_first_catalog(),
            coverage: std::sync::Arc::clone(&credentials.catalog_import_coverage),
        })
    }
}

/// One immutable vault/config/catalog view shared by selection and allocation.
#[derive(Clone)]
pub(crate) struct ClassContext {
    pub(super) serving_index: std::sync::Arc<crate::serving_index::ServingIndex>,
    pub(super) indexes: RequestIndexes,
    /// `None` for contexts that answer no admission.
    pub(super) catalog_start: Option<CatalogStart>,
    // Clones share predicate-validated entries, never references into a clone's
    // credential vector. Every hit rechecks the resolver's effective inputs.
    pub(super) class_memo: std::sync::Arc<std::sync::Mutex<ClassMemo>>,
    pub(super) rechecks: Vec<striatum_store::FenceRecheck>,
    pub(super) probe_authorizations: Vec<striatum_store::ProbeAuthorization>,
    pub(super) account_ids: crate::broca_credentials::CredentialAccounts,
    pub credentials: crate::broca_credentials::BrocaCredentials,
    pub config: std::sync::Arc<crate::config_overrides::LiveConfig>,
    pub refusals: Vec<striatum_core::route_state_store::CredentialEntitlementFence>,
    pub quota: std::sync::Arc<AccountQuotaState>,
    pub(super) quota_module_absent: bool,
    pub fences: BTreeMap<String, Vec<Fence>>,
    pub now_ms: i64,
    pub(super) eligibility: Vec<striatum_store::AccountEligibilityFact>,
    pub(super) size_refusals: Vec<striatum_store::AccountSizeRefusal>,
    pub(super) route_fences: Vec<striatum_store::AccountRouteFence>,
    pub(super) transient_route_fences: Vec<striatum_store::AccountRouteFence>,
    pub(super) pool_walls: BTreeSet<(String, String)>,
    /// Keys whose last credit the settings keep from this request. Only an
    /// account request fills it, because selection closes the route instead.
    pub(super) withheld_credit: BTreeMap<String, BoughtCredit>,
    pub(super) catalog: std::sync::Arc<AccountCatalog>,
    /// The neutral row of the engine that a media request names.
    pub(super) engine_fact: Option<std::sync::Arc<striatum_core::ModelFact>>,
    pub(super) vendorless_quota: quota_route::VendorlessQuota,
    pub(super) tier_accounts: Option<HashMap<CapacityId, Vec<String>>>,
    /// Set only while building a tier-specific selection for a restricted request.
    pub(crate) restricted_selection: bool,
    pub(super) continuation_credential: Option<String>,
    pub(super) selection_nonpayable: bool,
    pub(super) nonpayable_routes: Option<std::sync::Arc<striatum_core::RouteSet>>,
    pub(super) media_route: bool,
    pub(super) probe_scope:
        std::sync::Weak<std::sync::Mutex<crate::broca_credentials::BrocaCredentials>>,
    pub(super) probe_owner: Option<String>,
    pub(super) holds_due_probes: bool,
    pub(super) selection_probes: Option<std::sync::Arc<probe_reservations::Selection>>,
    /// Only in an evaluation of several tasks.
    pub(super) shared_answers: Option<std::sync::Arc<shared_answers::SharedAnswers>>,
    /// Accounts that a live selection uses beyond their readings.
    pub(crate) opened: saved_reset::Opened,
}

pub(crate) enum ProbeBinding {
    Bound(Option<striatum_core::route_state_store::ProviderOutcome>),
    Lost { retry_at: i64 },
}

/// The account recovery named by selection, including the stored block class.
#[derive(Clone, Debug)]
pub(crate) struct AccountBlock {
    pub reset_at_ms: Option<i64>,
    /// Provider quota recovery, not a local recheck deadline for a fenced account.
    pub quota_reset_at_ms: Option<i64>,
    pub limit_window: Option<&'static str>,
    pub lifetime: striatum_core::blocks::LifetimeClass,
    /// The provider named an account limit, but no reading shows it. The block
    /// isn't quota, so its time is the next test and not a quota recheck.
    pub account_limit: bool,
    pub credential_code: Option<String>,
    /// Selection may not take this due probe. Only provider reset evidence can date it.
    pub due_probe: bool,
}

impl AccountBlock {
    /// Whether callers are told that the account's limit is used up, rather
    /// than that a login is paused or refused.
    pub(crate) fn out_of_quota(&self) -> bool {
        self.lifetime == striatum_core::blocks::LifetimeClass::Quota
            || (self.account_limit && self.credential_code.is_none())
    }

    pub(crate) fn retry_at_ms(&self) -> Option<i64> {
        self.reset_at_ms
    }
}

/// Why a legacy launch could not claim the probes its route needs.
// Keep the details in test failures when a legacy launch is unexpectedly refused.
#[cfg(test)]
#[allow(dead_code)]
#[derive(Debug)]
pub(crate) enum LaunchRefusal {
    /// Another request holds the probe, or it is not due yet: the caller
    /// may try another route, or retry at `retry_at`.
    Lost { retry_at: i64 },
    /// A refusal with no retry time, with its contract code.
    Refused { code: String, message: String },
}

#[cfg(test)]
impl LaunchRefusal {
    /// A store failure, including a writer batch whose state disagreed with
    /// SQL on both of its runs: the caller cannot tell whether any account
    /// is eligible.
    pub(crate) fn store(error: impl std::fmt::Display) -> Self {
        Self::Refused {
            code: "store_error".into(),
            message: error.to_string(),
        }
    }
}

pub(super) type ClassMemo = std::collections::HashMap<
    String,
    std::collections::HashMap<String, [Option<ClassMemoEntry>; 4]>,
>;

#[derive(Clone, Copy, PartialEq, Eq)]
struct ClassRowInputs {
    index: usize,
    covered: bool,
    metered: bool,
    usable: bool,
}

pub(super) struct ClassMemoEntry {
    inputs: Vec<ClassRowInputs>,
    class: IndexedRouteClass,
    #[cfg(test)]
    misses: usize,
}

#[derive(Default)]
pub(super) struct RequestIndexes {
    blocks: std::sync::OnceLock<std::sync::Arc<BlockIndex>>,
    readings: std::sync::OnceLock<std::sync::Arc<ReadingIndex>>,
    rechecks: std::sync::OnceLock<RecheckIndex>,
    probe_holds: std::sync::Mutex<std::collections::HashMap<ProbeHoldKey, i64>>,
    /// The shared answers of contexts equal to this one. A clone looks them up
    /// again, because it can be changed.
    pub(super) answers: std::sync::OnceLock<std::sync::Arc<shared_answers::Group>>,
}

/// Provider, credential and the context's probe owner.
pub(super) type ProbeHoldKey = (String, String, Option<String>);

#[cfg(test)]
static INDEX_BUILDS: [std::sync::atomic::AtomicU64; 3] =
    [const { std::sync::atomic::AtomicU64::new(0) }; 3];

#[cfg(test)]
pub(crate) fn take_index_build_counts() -> [u64; 3] {
    std::array::from_fn(|index| INDEX_BUILDS[index].swap(0, std::sync::atomic::Ordering::Relaxed))
}

#[cfg(test)]
fn count_index_build(index: usize) {
    INDEX_BUILDS[index].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

impl Clone for RequestIndexes {
    fn clone(&self) -> Self {
        // Clones share the structural ServingIndex, but not the dynamic cells:
        // each clone can reserve a different probe and read newer refusal and
        // fence evidence without changing the original context's answers.
        // Remembered probe holds must survive cloning: a hold can disappear
        // when another selection records a durable claim this snapshot cannot see.
        Self {
            probe_holds: std::sync::Mutex::new(self.probe_holds.lock().unwrap().clone()),
            ..Self::default()
        }
    }
}

impl RequestIndexes {
    /// A copy for a context equal to this one. The indexes of the rechecks are
    /// left out, because they know their rows by address.
    fn for_equal_context(&self) -> Self {
        Self {
            blocks: self.blocks.clone(),
            readings: self.readings.clone(),
            answers: self.answers.clone(),
            ..self.clone()
        }
    }
}

#[derive(Default)]
struct BlockIndex {
    eligibility: BTreeMap<(String, String), Vec<usize>>,
    refusals: BTreeSet<(String, String)>,
}

#[derive(Clone)]
struct ReadingRecord {
    reading: account_quota::StoredReading,
    decoded: Option<AccountEntry>,
    fetched: Option<i64>,
}

#[derive(Default)]
struct ReadingIndex {
    accounts: BTreeMap<String, Vec<ReadingRecord>>,
    credential_keys: BTreeMap<String, Vec<ReadingRecord>>,
    quota_signal: BTreeSet<String>,
}

type RecheckScopes =
    BTreeMap<String, BTreeMap<String, BTreeMap<String, BTreeMap<String, Vec<usize>>>>>;
type DueKey = (usize, String, String, i64, Option<String>, usize);

#[derive(Default)]
struct RecheckIndex {
    limited: limit_blocks::LimitedModels,
    scopes: RecheckScopes,
    due: std::sync::Mutex<std::collections::HashMap<DueKey, bool>>,
}

impl ClassContext {
    pub(crate) fn choice_pricing(
        &self,
        provider: &str,
        model: &str,
        method: Option<&str>,
        credential: &str,
    ) -> (
        Option<striatum_core::ModelFact>,
        crate::fusiform_catalog::RouteTimeWindows,
        bool,
    ) {
        let Some(fact) = self.fact_for(&normalize(provider), model) else {
            return (None, Default::default(), false);
        };
        let included = self.subscription_covers(fact, credential)
            && !self.spends_bought_credit(credential, fact);
        let time_windows = self.credentials.time_windows_for(fact);
        let mut fact = fact.clone();
        if let Some(method) = method {
            self.credentials
                .price_for_method(&mut fact, method, self.config.pricing());
        }
        (Some(fact), time_windows, included)
    }

    /// Build what [`Self::clone_with_indexes`] hands on.
    pub(crate) fn index_for_equal_contexts(&self) {
        self.block_index();
        self.reading_index();
        self.group();
    }

    /// A copy that keeps the indexes and shared answers. Whatever changes one
    /// of their inputs also takes the index away, as for the original.
    pub(crate) fn clone_with_indexes(&self) -> Self {
        #[cfg(test)]
        crate::routing_v1::pin_search_trace::count(
            crate::routing_v1::pin_search_trace::Event::ClassClone,
        );
        Self {
            indexes: self.indexes.for_equal_context(),
            ..self.clone()
        }
    }

    pub(super) fn replace_rechecks(&mut self, rechecks: Vec<striatum_store::FenceRecheck>) {
        self.rechecks = rechecks;
        self.indexes.rechecks.take();
        self.indexes.answers.take();
    }

    pub(super) fn replace_fences(&mut self, fences: BTreeMap<String, Vec<Fence>>) {
        self.fences = fences;
        self.indexes.rechecks.take();
        self.indexes.answers.take();
    }

    pub(super) fn replace_refusals(
        &mut self,
        refusals: Vec<striatum_core::route_state_store::CredentialEntitlementFence>,
    ) {
        self.refusals = refusals;
        self.indexes.blocks.take();
        self.indexes.answers.take();
    }

    fn block_index(&self) -> &BlockIndex {
        self.indexes.blocks.get_or_init(|| {
            #[cfg(test)]
            count_index_build(0);
            let mut index = BlockIndex::default();
            for (i, fact) in self.eligibility.iter().enumerate() {
                index
                    .eligibility
                    .entry((fact.provider.clone(), fact.credential_id.clone()))
                    .or_default()
                    .push(i);
            }
            index.refusals.extend(
                self.refusals
                    .iter()
                    .map(|f| (f.provider_id.clone(), f.credential_id.clone())),
            );
            index.into()
        })
    }

    fn reading_index(&self) -> &ReadingIndex {
        self.indexes.readings.get_or_init(|| {
            #[cfg(test)]
            count_index_build(1);
            let mut index = ReadingIndex::default();
            let key_providers: BTreeMap<_, _> = self
                .credentials
                .credential_keyed_api_key_providers()
                .collect();
            for (key, reading) in &self.quota.readings.readings {
                let verdict = self.quota.stable_verdict(key, reading);
                if verdict.binding_conflict || verdict.tombstoned {
                    continue;
                }
                let decoded: Option<AccountEntry> =
                    serde_json::from_value(reading.entry.clone()).ok();
                let fetched = reading
                    .entry
                    .get("fetchedAt")
                    .and_then(Value::as_str)
                    .and_then(striatum_core::quota_extract::parse_rfc3339_ms);
                let record = ReadingRecord {
                    reading: reading.clone(),
                    decoded,
                    fetched,
                };
                // A provider can report its own account for a key. Attach the
                // reading to that exact vault credential without renaming it or
                // replacing the producer-account lookup used by sign-ins.
                if let Some((credential, provider)) = reading.entry["credentialRef"]
                    .as_str()
                    .zip(reading.routing_provider())
                    .filter(|(credential, _)| *credential != reading.account_id)
                {
                    if key_providers
                        .get(credential)
                        .is_some_and(|providers| providers.iter().any(|id| id == provider))
                    {
                        index
                            .credential_keys
                            .entry(credential.to_owned())
                            .or_default()
                            .push(record.clone());
                    }
                }
                index
                    .accounts
                    .entry(reading.account_id.clone())
                    .or_default()
                    .push(record);
            }
            index.quota_signal.extend(
                index
                    .accounts
                    .keys()
                    .filter(|account| {
                        crate::credential_fences::has_quota_signal_for_account(&self.quota, account)
                    })
                    .cloned(),
            );
            index.into()
        })
    }

    fn account_readings<'a>(
        &'a self,
        row: &'a cortexkit_claustrum_client::ListedCredential,
        fact: &'a striatum_core::ModelFact,
    ) -> impl Iterator<Item = &'a ReadingRecord> {
        self.provider_readings(row, &fact.provider_id)
    }

    fn provider_readings<'a>(
        &'a self,
        row: &'a cortexkit_claustrum_client::ListedCredential,
        provider_id: &'a str,
    ) -> impl Iterator<Item = &'a ReadingRecord> {
        let index = self.reading_index();
        let linked = crate::broca_credentials::is_credential_keyed_api_key(row)
            .then(|| index.credential_keys.get(&row.id))
            .flatten()
            .into_iter()
            .flatten()
            .filter(move |record| {
                record.reading.routing_provider().is_some_and(|provider| {
                    provider == provider_id
                        || self
                            .catalog
                            .targets
                            .get(provider_id)
                            .is_some_and(|target| target == provider)
                })
            });
        index
            .accounts
            .get(self.account_id(row))
            .into_iter()
            .flatten()
            .chain(linked)
    }

    /// The models that some login is closed for after a reported account limit.
    pub(super) fn limited_models(&self) -> &limit_blocks::LimitedModels {
        &self.recheck_index().limited
    }

    fn recheck_index(&self) -> &RecheckIndex {
        self.indexes.rechecks.get_or_init(|| {
            #[cfg(test)]
            count_index_build(2);
            let mut index = RecheckIndex::default();
            for (i, origin) in self.rechecks.iter().enumerate() {
                index.limited.note(origin);
                let mapped = origin
                    .credential_id
                    .as_deref()
                    .filter(|_| {
                        origin.quota
                            || matches!(
                                origin.kind.as_str(),
                                "account_route" | "non_quota_route" | "transient_route"
                            )
                    })
                    .and_then(|id| {
                        crate::credential_fences::credential_account_id(&self.account_ids, id)
                    });
                let (account, credential) = if let Some(account) = mapped {
                    (account, String::new())
                } else {
                    (
                        origin.account_id.clone().unwrap_or_default(),
                        origin.credential_id.clone().unwrap_or_default(),
                    )
                };
                index
                    .scopes
                    .entry(origin.provider.clone())
                    .or_default()
                    .entry(account)
                    .or_default()
                    .entry(credential)
                    .or_default()
                    .entry(origin.model.clone().unwrap_or_default())
                    .or_default()
                    .push(i);
            }
            index
        })
    }

    pub(super) fn indexed_origins<'a>(
        &'a self,
        provider: &str,
        account: &str,
        credential: &str,
        model: &str,
    ) -> impl Iterator<Item = &'a striatum_store::FenceRecheck> {
        let index = self.recheck_index();
        let mut positions = Vec::new();
        for p in std::iter::once("").chain((!provider.is_empty()).then_some(provider)) {
            let Some(accounts) = index.scopes.get(p) else {
                continue;
            };
            for a in std::iter::once("").chain((!account.is_empty()).then_some(account)) {
                let Some(credentials) = accounts.get(a) else {
                    continue;
                };
                for c in std::iter::once("").chain((!credential.is_empty()).then_some(credential)) {
                    let Some(models) = credentials.get(c) else {
                        continue;
                    };
                    for m in std::iter::once("").chain((!model.is_empty()).then_some(model)) {
                        if let Some(rows) = models.get(m) {
                            positions.extend(rows.iter().copied());
                        }
                    }
                }
            }
        }
        positions.into_iter().map(|i| &self.rechecks[i])
    }

    fn indexed_origin_due(
        &self,
        origin: &striatum_store::FenceRecheck,
        account: &str,
        model: &str,
    ) -> bool {
        let key = (
            origin as *const _ as usize,
            account.to_owned(),
            model.to_owned(),
            self.now_ms,
            self.probe_owner.clone(),
            std::sync::Arc::as_ptr(&self.config) as usize,
        );
        let mut due = self
            .indexes
            .rechecks
            .get()
            .expect("origins indexed before due lookup")
            .due
            .lock()
            .unwrap();
        *due.entry(key)
            .or_insert_with(|| self.origin_due(origin, account, model))
    }

    /// When another owner's probe reservation blocks this credential.
    ///
    /// A reservation can vanish while a request is still running: its holder
    /// may claim the probe, which replaces the reservation with a stored claim
    /// this context's snapshot cannot see, or a selection may finish scoring
    /// and release it. A hold this context has seen therefore stays in force
    /// for the context's life. The empty-roster refusal then names the hold
    /// that emptied the roster, and its end as the retry time, instead of
    /// finding no cause and answering `account_not_authorized`. A remembered
    /// hold still ends at its expiry, as a live one would.
    pub(super) fn probe_reserved_until(&self, provider: &str, credential: &str) -> Option<i64> {
        let key = (
            provider.to_owned(),
            credential.to_owned(),
            self.probe_owner.clone(),
        );
        if let Some(until) = self
            .probe_holds()
            .get(&key)
            .filter(|until| **until > self.now_ms)
        {
            return Some(*until);
        }
        let captured = self
            .shared_answers
            .as_ref()
            .and_then(|shared| shared.probes.as_ref());
        let until = if let Some(probes) = captured {
            probes
                .iter()
                .find_map(|(held_provider, held_credential, owner, until)| {
                    (held_provider == provider
                        && held_credential == credential
                        && Some(owner.as_str()) != self.probe_owner.as_deref())
                    .then_some(*until)
                })
        } else {
            probe_reservations::blocked_until(
                &self.probe_scope,
                provider,
                credential,
                self.probe_owner.as_deref(),
                self.now_ms,
            )
        }?;
        self.probe_holds().insert(key, until);
        Some(until)
    }

    /// Record a hold that refused this context's probe claim, so a later
    /// empty-roster refusal in the same request still sees it.
    pub(super) fn note_probe_reserved(&self, provider: &str, credential: &str, until: i64) {
        self.probe_holds().insert(
            (
                provider.to_owned(),
                credential.to_owned(),
                self.probe_owner.clone(),
            ),
            until,
        );
    }

    /// Whether a blocked model returns in a moment: its logins are paused after
    /// a rate limit or a failure, or another request is testing one. A used-up
    /// quota or a refused login can last for days.
    pub(crate) fn pauses_briefly(
        &self,
        fact: &striatum_core::ModelFact,
        block: &AccountBlock,
        priced: bool,
    ) -> bool {
        (!block.out_of_quota() && block.credential_code.is_none())
            || self.class(fact, priced).rows.into_iter().any(|row| {
                self.probe_reserved_until(&fact.provider_id, &row.id)
                    .is_some()
            })
    }

    pub(crate) fn remember_probe_holds(&self, other: &Self) {
        let holds = other.probe_holds().clone();
        self.probe_holds().extend(holds);
    }

    pub(super) fn probe_holds(
        &self,
    ) -> std::sync::MutexGuard<'_, std::collections::HashMap<ProbeHoldKey, i64>> {
        self.indexes
            .probe_holds
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[cfg(test)]
type ProbeBindHook = Box<dyn FnOnce(&SqliteRouteStateStore) + Send>;

/// Where a test hook runs: before a probe's durable binding, or in a launch
/// claim between its read of the published state and its writer command.
#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum HookPoint {
    ProbeBind,
    LaunchCommand,
}

#[cfg(test)]
static BEFORE_PROBE_BIND: std::sync::Mutex<Vec<(usize, HookPoint, ProbeBindHook)>> =
    std::sync::Mutex::new(Vec::new());

/// Run once after scoring chose a probe and before its durable binding.
#[cfg(test)]
pub(crate) fn before_probe_bind(
    credentials: &crate::broca_credentials::SharedBrocaCredentials,
    hook: impl FnOnce(&SqliteRouteStateStore) + Send + 'static,
) {
    BEFORE_PROBE_BIND.lock().unwrap().push((
        std::sync::Arc::as_ptr(credentials) as usize,
        HookPoint::ProbeBind,
        Box::new(hook),
    ));
}

/// Run once in a launch claim, after it read the published state to choose
/// its branch and before its writer command, so a test can commit a block
/// on the far side of that read.
#[cfg(test)]
pub(crate) fn before_launch_command(
    credentials: &crate::broca_credentials::SharedBrocaCredentials,
    hook: impl FnOnce(&SqliteRouteStateStore) + Send + 'static,
) {
    BEFORE_PROBE_BIND.lock().unwrap().push((
        std::sync::Arc::as_ptr(credentials) as usize,
        HookPoint::LaunchCommand,
        Box::new(hook),
    ));
}

#[cfg(test)]
fn run_before_probe_bind_hook(
    scope: &std::sync::Weak<std::sync::Mutex<crate::broca_credentials::BrocaCredentials>>,
    store: &SqliteRouteStateStore,
) {
    run_hook(scope, store, HookPoint::ProbeBind);
}

#[cfg(test)]
fn run_hook(
    scope: &std::sync::Weak<std::sync::Mutex<crate::broca_credentials::BrocaCredentials>>,
    store: &SqliteRouteStateStore,
    point: HookPoint,
) {
    let hook = {
        let mut hooks = BEFORE_PROBE_BIND.lock().unwrap();
        hooks
            .iter()
            .position(|(key, at, _)| *key == scope.as_ptr() as usize && *at == point)
            .map(|at| hooks.remove(at).2)
    };
    if let Some(hook) = hook {
        hook(store);
    }
}

#[cfg(test)]
thread_local! {
    pub(crate) static CONTEXT_LOADS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

pub(crate) struct RouteClass<'a> {
    pub rows: Vec<&'a cortexkit_claustrum_client::ListedCredential>,
    pub subscription: bool,
}

/// A resolved class can travel with a writer command without copying the vault
/// rows. The indices are valid for the immutable credential snapshot that was
/// used to resolve the class.
#[derive(Clone)]
pub(super) struct IndexedRouteClass {
    indices: std::sync::Arc<[usize]>,
    subscription: bool,
}

impl IndexedRouteClass {
    pub(super) fn reborrow<'a>(&self, classes: &'a ClassContext) -> RouteClass<'a> {
        let rows = classes.credentials.listed_credentials();
        RouteClass {
            rows: self.indices.iter().map(|&index| &rows[index]).collect(),
            subscription: self.subscription,
        }
    }
}

pub(crate) fn media_credential_serves(
    row: &cortexkit_claustrum_client::ListedCredential,
    provider: &str,
) -> bool {
    row.state == "active"
        && row
            .categories
            .iter()
            .any(|category| category == "media-provider")
        // The vault lists an API key with auth method `apikey`, the same
        // spelling the rest of routing's credential matching uses.
        && row.auth_method.as_deref() == Some("apikey")
        && row.provider_ids.iter().any(|id| id == provider)
}

/// Coverage is established before eligibility. A refusal cannot turn an OAuth
/// subscription into permission to spend on a metered key.
pub(crate) fn resolve_class<'a>(
    rows: &'a [cortexkit_claustrum_client::ListedCredential],
    fact: &striatum_core::ModelFact,
    catalog: &crate::broca_credentials::AuthCatalog,
    credentials: &crate::broca_credentials::CredentialData,
    specs: &(impl striatum_core::provider_model_spec::SpecResolver + ?Sized),
    borrowed: bool,
    priced_per_token: bool,
    metered_fallback: bool,
    usable: impl Fn(&cortexkit_claustrum_client::ListedCredential) -> bool,
) -> RouteClass<'a> {
    let key = fact.route_id().capacity().legacy_capacity_key();
    let serving: Vec<_> = rows
        .iter()
        .filter(|row| {
            crate::broca_credentials::credential_serves_fact(row, fact, catalog, credentials)
        })
        .collect();
    let covered = |row: &&cortexkit_claustrum_client::ListedCredential| {
        crate::plan_coverage::row_plan_covered(specs, &key, row, borrowed)
    };
    let has_subscription = serving.iter().any(covered);
    let can_fallback = metered_fallback
        && serving
            .iter()
            .filter(|row| !covered(row))
            .any(|row| usable(row));
    let subscription = !priced_per_token
        && has_subscription
        && (!can_fallback
            || serving
                .iter()
                .filter(|row| covered(row))
                .any(|row| usable(row)));
    RouteClass {
        rows: serving
            .into_iter()
            .filter(|row| {
                covered(row) == subscription
                    && (!priced_per_token
                        || row
                            .auth_method
                            .as_deref()
                            .is_some_and(striatum_core::billing::is_api_metered_auth_method))
            })
            .collect(),
        subscription,
    }
}

/// Why routing doesn't use an account of a plan, apart from used-up quota and
/// the vault's own marks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum UnusableReason {
    /// The provider refused it because its paid balance is empty.
    NoCredit,
    /// The provider refused the login for another reason.
    Refused,
    /// Requests failed several times, and routing tries again soon.
    Paused,
}

impl ClassContext {
    pub(crate) fn unusable_reason(&self, provider: &str, account: &str) -> Option<UnusableReason> {
        let logins: BTreeSet<_> = self
            .credentials
            .listed_credentials()
            .iter()
            .filter(|row| self.account_id(row) == account)
            .map(|row| row.id.as_str())
            .collect();
        let refusal = self
            .refusals
            .iter()
            .filter(|refusal| {
                refusal.provider_id == provider && logins.contains(refusal.credential_id.as_str())
            })
            .max_by_key(|refusal| refusal.observed_at_ms);
        if let Some(refusal) = refusal {
            return Some(
                if crate::credential_fences::is_billing_code(&refusal.code) {
                    UnusableReason::NoCredit
                } else {
                    UnusableReason::Refused
                },
            );
        }
        self.transient_route_fences
            .iter()
            .any(|pause| {
                pause.provider == provider && logins.contains(pause.credential_id.as_str())
            })
            .then_some(UnusableReason::Paused)
    }

    /// The logins of a route, each with routing's account for it.
    pub(crate) fn login_accounts<'a>(&'a self, class: &RouteClass<'a>) -> Vec<(&'a str, &'a str)> {
        class
            .rows
            .iter()
            .map(|row| (row.id.as_str(), self.account_id(row)))
            .collect()
    }

    pub(super) fn account_id<'a>(
        &'a self,
        row: &'a cortexkit_claustrum_client::ListedCredential,
    ) -> &'a str {
        self.joined_account_id(&row.id).unwrap_or(&row.id)
    }

    pub(crate) fn joined_account_id(&self, credential: &str) -> Option<&str> {
        self.account_ids
            .get(credential)
            .and_then(|account| account.as_deref())
    }

    pub(crate) fn probe_accounts(&self) -> BTreeMap<String, String> {
        self.credentials
            .listed_credentials()
            .iter()
            .filter_map(|row| {
                crate::credential_fences::credential_account_id(&self.account_ids, &row.id)
                    .map(|account| (row.id.clone(), account))
            })
            .collect()
    }

    pub(crate) fn pool_recheck_hint(
        &self,
        providers: &[&str],
        model: &str,
        account: &str,
        credential: &str,
    ) -> Option<i64> {
        let origins: Vec<_> = self
            .rechecks
            .iter()
            .filter(|origin| {
                providers.iter().any(|provider| {
                    self.origin_applies(origin, provider, account, credential, model)
                }) && !self.origin_recovered(origin, account)
            })
            .collect();
        let mut quota_at =
            striatum_store::FenceRecheck::quota_group_at(origins.iter().copied(), None);
        if origins.iter().any(|origin| origin.quota) && quota_at <= self.now_ms {
            quota_at = origins
                .iter()
                .filter_map(|origin| origin.reset_check_at)
                .filter(|at| *at > self.now_ms)
                .chain(std::iter::once(self.now_ms.saturating_add(
                    striatum_core::fence_lifetimes::QUOTA_FENCE_RECHECK_MS,
                )))
                .min()
                .unwrap();
        }
        origins
            .iter()
            .filter(|origin| !origin.quota)
            .map(|origin| origin.due_at())
            .chain(std::iter::once(quota_at))
            .filter(|at| *at > self.now_ms)
            .max()
    }
    #[cfg(test)]
    pub(crate) fn fence_config(&self) -> &crate::config_overrides::LiveConfig {
        &self.config
    }
    pub(crate) fn pool_fences_allow(
        &self,
        providers: &[&str],
        model: &str,
        account: &str,
        credential: &str,
        route: Option<striatum_core::RouteId<&str>>,
    ) -> bool {
        let origins: Vec<_> = self
            .rechecks
            .iter()
            .filter(|origin| {
                !matches!(origin.kind.as_str(), "pool_billing" | "pool_rate")
                    || self.console_credit_binds_origin(origin)
            })
            .filter(|origin| {
                origin.applies_to_probe_route(route)
                    && providers.iter().any(|provider| {
                        self.origin_applies(origin, provider, account, credential, model)
                    })
            })
            .collect();
        let quota_due = striatum_store::FenceRecheck::quota_group_due(
            origins.iter().copied(),
            self.now_ms,
            None,
        );
        origins.iter().all(|origin| {
            if origin.quota {
                self.origin_recovered(origin, account)
                    || (quota_due
                        && !crate::credential_fences::current_quota_reading(
                            &self.quota,
                            account,
                            self.now_ms,
                            &self.config.allocator_policy(&origin.provider),
                        ))
            } else {
                self.origin_due(origin, account, model)
            }
        })
    }
    pub(crate) fn recovered_pool_origins(
        &self,
        provider: &str,
        model: &str,
        account: &str,
        credential: &str,
        route: Option<striatum_core::RouteId<&str>>,
    ) -> Vec<striatum_store::RecoveredOrigin> {
        self.rechecks
            .iter()
            .filter(|origin| {
                origin.applies_to_probe_route(route)
                    && self.origin_applies(origin, provider, account, credential, model)
                    && self.origin_recovered(origin, account)
            })
            .map(|origin| {
                (
                    origin.kind.clone(),
                    origin.origin_key.clone(),
                    origin.evidence.clone(),
                )
            })
            .collect()
    }
    /// A media admission uses only media vault metadata, even when its provider
    /// also serves language models. A neutral model fact lets the allocator
    /// look up quota readings by provider/model without inventing LLM scores
    /// or token prices for engine selection.
    pub(crate) fn for_engine(&mut self, provider: &str, model: &str) -> Result<(), StoreFailure> {
        let fact = serde_json::from_value(json!({
            "providerID": provider, "modelID": model,
            "scores": {"elo": 0, "eq": 0, "speed": 0}, "confidence": "unknown"
        }))?;
        self.engine_fact = Some(std::sync::Arc::new(fact));
        self.media_route = true;
        Ok(())
    }

    /// Whether media account admission (`route.account_for`) would find a
    /// usable credential for this engine right now. Engine selection asks this
    /// so it skips a provider whose media keys are all blocked: refused by the
    /// provider (credential fence), under a pooled-key wall, or on an account
    /// with a route fence or transient backoff. A refused key that is due for
    /// its scheduled probe still counts as usable, so the provider can be retried.
    pub(crate) fn engine_has_eligible_credential(
        &mut self,
        provider: &str,
        model: &str,
    ) -> Result<bool, StoreFailure> {
        self.for_engine(provider, model)?;
        if !self
            .credentials
            .media_listing_ready(self.now_ms.max(0) as u64)
        {
            return Ok(false);
        }
        let (mut roster, _) = self.roster_and_fences_for(provider, model, true);
        self.avoid_transient_accounts(&mut roster, provider, model);
        Ok(roster.roster.is_some_and(|roster| {
            roster
                .accounts
                .iter()
                .any(|account| !account.credentials.is_empty())
        }))
    }
    pub(crate) fn apply_configured_service_tiers(
        &mut self,
        facts: &mut Vec<striatum_core::ModelFact>,
        resolve: impl Fn(
            &striatum_core::ModelFact,
        ) -> Option<cortexkit_role_routing::service_tier::ServiceTier>,
        runners: &[crate::config_policy::RunnerPolicy],
        registry: &crate::routing_v1::runners::Registry,
        priced: bool,
    ) -> HashMap<striatum_core::CapacityId, cortexkit_role_routing::service_tier::ServiceTier> {
        use cortexkit_role_routing::service_tier::fallback;
        let mut chosen = HashMap::new();
        let mut accounts = HashMap::new();
        facts.retain_mut(|fact| {
            self.tier_accounts = None;
            let requested = resolve(fact);
            for tier in fallback(requested.unwrap_or_default()) {
                self.tier_accounts = None;
                if tier.is_standard() {
                    let route = fact.route_id();
                    let mut ids: Vec<_> = self
                        .static_credential_class(fact, priced)
                        .rows
                        .iter()
                        .map(|row| row.id.clone())
                        .collect();
                    if self.restricted_selection {
                        ids.extend(
                            self.nothing_extra_allocation_class(fact, priced)
                                .rows
                                .into_iter()
                                .map(|row| row.id.clone()),
                        );
                    }
                    accounts.insert(route.capacity().to_owned_id(), ids);
                    if requested.is_some() {
                        chosen.insert(route.capacity().to_owned_id(), tier);
                    }
                    return true;
                }
                self.apply_service_tier(
                    std::slice::from_mut(fact),
                    tier.as_str(),
                    runners,
                    registry,
                    priced,
                    OwnLogin::None,
                    false,
                );
                let eligible = self.service_tier_accounts(&fact.provider_id, &fact.model_id);
                if !eligible.is_empty() {
                    let route = fact.route_id();
                    accounts.insert(route.capacity().to_owned_id(), eligible);
                    chosen.insert(route.capacity().to_owned_id(), tier);
                    return true;
                }
            }
            // Drop this route rather than leaving its account list empty: a
            // review panel also considers routes that need no account and so
            // have no list, and could then seat this one.
            false
        });
        self.tier_accounts = (!accounts.is_empty()).then_some(accounts);
        chosen
    }

    // Admission filters for the level before asking the allocator about
    // current availability, so a supported account can still yield a hold.
    pub(super) fn accounts_supporting_tier(
        &self,
        fact: &striatum_core::ModelFact,
        tier: &str,
        runner: &str,
        priced: bool,
    ) -> BTreeSet<String> {
        let registry = self.runner_registry();
        let Some(runner) = registry.get(runner) else {
            return BTreeSet::new();
        };
        if !registry.runs(&runner.policy, fact.route_id()) {
            return BTreeSet::new();
        }
        let class = self.class(fact, priced);
        let covered = class.subscription;
        class
            .rows
            .into_iter()
            .filter(|row| {
                self.tier_charge(fact, row, covered, tier).is_ok()
                    && crate::service_tiers::runner_supports(
                        &self.credentials,
                        runner,
                        fact,
                        row,
                        tier,
                    )
            })
            .map(|row| row.id.clone())
            .collect()
    }

    pub(crate) fn apply_service_tier(
        &mut self,
        facts: &mut [striatum_core::ModelFact],
        tier: &str,
        runners: &[crate::config_policy::RunnerPolicy],
        registry: &crate::routing_v1::runners::Registry,
        priced: bool,
        own: OwnLogin<'_>,
        keep_used_up: bool,
    ) -> Vec<Value> {
        self.apply_service_tier_for_logins(
            facts,
            tier,
            runners,
            registry,
            priced,
            own,
            keep_used_up,
            None,
        )
    }

    pub(super) fn apply_service_tier_for_logins(
        &mut self,
        facts: &mut [striatum_core::ModelFact],
        tier: &str,
        runners: &[crate::config_policy::RunnerPolicy],
        registry: &crate::routing_v1::runners::Registry,
        priced: bool,
        own: OwnLogin<'_>,
        keep_used_up: bool,
        included_logins: Option<&BTreeSet<String>>,
    ) -> Vec<Value> {
        let running = |id: &str| matches!(own, OwnLogin::Running(own) if own == id);
        let mut allowed = HashMap::new();
        let mut rejections = Vec::new();
        for fact in facts {
            let capacity = fact.route_id().capacity().to_owned_id();
            let key = capacity.legacy_capacity_key();
            let covered_class = (self.restricted_selection || included_logins.is_some())
                .then(|| self.nothing_extra_allocation_class(fact, priced));
            let class = covered_class
                .filter(|class| included_logins.is_some() || !class.rows.is_empty())
                .unwrap_or_else(|| self.static_credential_class(fact, priced));
            let mut candidates = Vec::new();
            let last_run = match own {
                OwnLogin::LastRun(id) => class.rows.iter().copied().find(|row| row.id == id),
                _ => None,
            };
            let last_run_credits =
                last_run.and_then(|row| self.admitted_on_credits(row, fact, true));
            let own_on_credits = last_run_credits == Some(true);
            let is_probe = |id: &str| self.probe_eligible(&fact.provider_id, &fact.model_id, id);
            // Let the allocator prefer a local login after it has chosen the
            // account. Admission only sees the logins saved with the selected tier.
            let shared_account = last_run
                .filter(|row| {
                    class.subscription
                        && last_run_credits == Some(false)
                        && row.shared_copy == Some(true)
                        && !is_probe(&row.id)
                })
                .and_then(|row| self.joined_account_id(&row.id));
            let shared_tier_credits = std::cell::OnceCell::new();
            let reject =
                |check: &str, row: Option<&cortexkit_claustrum_client::ListedCredential>| {
                    json!({
                        "route": key,
                        "check": check,
                        "credential_id": row.map(|row| &row.id),
                        "wire_family": row.and_then(|row| row.auth_method.as_deref())
                            .and_then(|method| self.credentials.wire_api(fact, method)),
                    })
                };
            if class.rows.is_empty() {
                let check = if crate::service_tiers::model_offers(&self.credentials, fact, tier) {
                    "account"
                } else {
                    "model"
                };
                rejections.push(reject(check, None));
            } else {
                let covered = class.subscription;
                for row in class.rows {
                    // Skip ineligible logins before comparing quota rates, so
                    // a cheaper login cannot rule out one that can serve.
                    if included_logins.is_some_and(|ids| !ids.contains(&row.id)) {
                        continue;
                    }
                    if !crate::service_tiers::level_offered(
                        &self.credentials,
                        fact,
                        row,
                        covered,
                        tier,
                        self.now_ms.max(0) as u64,
                    ) {
                        rejections.push(reject("model", Some(row)));
                        continue;
                    }
                    let on_credits = if last_run.is_some_and(|last| last.id == row.id) {
                        last_run_credits
                    } else {
                        self.admitted_on_credits(row, fact, true)
                    };
                    let only_own = match own {
                        OwnLogin::Only(own) => own != row.id,
                        OwnLogin::LastRun(own) if !own_on_credits && own != row.id => {
                            !shared_account.is_some_and(|account| {
                                on_credits == Some(false)
                                    && row.shared_copy != Some(true)
                                    && self.joined_account_id(&row.id) == Some(account)
                                    && !is_probe(&row.id)
                            })
                        }
                        _ => false,
                    };
                    if only_own
                        || (included_logins.is_some() && on_credits == Some(true))
                        || !(keep_used_up || self.restricted_selection || on_credits.is_some())
                    {
                        rejections.push(reject("account", Some(row)));
                        continue;
                    }
                    if !runners.iter().any(|runner| {
                        registry.runs(runner, fact.route_id())
                            && registry.get(runner).is_some_and(|runner| {
                                crate::service_tiers::runner_supports(
                                    &self.credentials,
                                    runner,
                                    fact,
                                    row,
                                    tier,
                                )
                            })
                    }) {
                        rejections.push(reject("runner", Some(row)));
                        continue;
                    }
                    let account = self.account_id(row);
                    let credits = if included_logins.is_some() {
                        false
                    } else if shared_account == Some(account) {
                        *shared_tier_credits.get_or_init(|| self.tier_draws_credits(account))
                    } else {
                        self.tier_draws_credits(account)
                    };
                    if let Some(charge) = crate::service_tiers::level_price(
                        &self.credentials,
                        fact,
                        row,
                        covered,
                        tier,
                        credits,
                        self.now_ms.max(0) as u64,
                    ) {
                        candidates.push((row.id.clone(), charge.draw(), on_credits));
                    } else {
                        rejections.push(reject("plan", Some(row)));
                    }
                }
            }
            // Credits can state a lower multiple than included quota, but the
            // two don't compare: credits are money, and quota that isn't used
            // is lost. Credits come only when no account has quota left.
            if candidates
                .iter()
                .any(|(_, _, credits)| *credits == Some(false))
            {
                candidates.retain(|(id, _, credits)| *credits == Some(false) || running(id));
            }
            if let (OwnLogin::LastRun(own), true) = (own, own_on_credits) {
                // It's gone when another login has quota. Then nobody is left
                // here, and the caller chooses anew without the last run.
                candidates.retain(|(id, _, _)| id == own);
            } else if let (OwnLogin::LastRun(own), Some(_)) = (own, shared_account) {
                // A local login must support the same draw as the shared one,
                // so it can't change the price or displace the shared fallback.
                let own_draw = candidates
                    .iter()
                    .find_map(|(id, draw, _)| (id == own).then_some(*draw));
                candidates.retain(|(id, draw, _)| id == own || own_draw == Some(*draw));
            }
            // Accounts on one route share its standard prices. Keep only the
            // least expensive eligible draw, so later allocation cannot silently
            // replace the account cost used to rank that route.
            // A running login doesn't set the price for the others: a level can
            // cost credit less than it costs a plan's quota, and then no plan
            // would be left.
            let lowest_of = |running_too: bool| {
                candidates
                    .iter()
                    .filter(|(id, _, _)| running_too || !running(id))
                    .map(|(_, rate, _)| *rate)
                    .min_by(f64::total_cmp)
            };
            let lowest = lowest_of(false).or_else(|| lowest_of(true));
            let ids = candidates
                .into_iter()
                .filter(|(id, rate, _)| Some(*rate) == lowest || running(id))
                .map(|(id, _, _)| id)
                .collect();
            if let Some(rate) = lowest {
                // Flex and Spot are estimated at Standard until the provider
                // reports the level it served; eligibility above already
                // required the requested level's own price.
                let priced_at = cortexkit_role_routing::service_tier::ServiceTier::parse(tier)
                    .map_or(tier, |level| {
                        crate::service_tiers::unreported_price_level(level).as_str()
                    });
                crate::service_tiers::price_fact(
                    &self.credentials,
                    fact,
                    priced_at,
                    class.subscription,
                    rate,
                );
            }
            allowed.insert(capacity, ids);
        }
        self.tier_accounts = Some(allowed);
        rejections
    }

    /// What `row` pays for `tier` under the route's account class, reading
    /// whether the account is drawing credits from its latest quota reading.
    fn tier_charge(
        &self,
        fact: &striatum_core::ModelFact,
        row: &cortexkit_claustrum_client::ListedCredential,
        covered: bool,
        tier: &str,
    ) -> Result<crate::service_tiers::LevelCharge, crate::service_tiers::LevelGap> {
        crate::service_tiers::level_charge(
            &self.credentials,
            fact,
            row,
            covered,
            tier,
            self.tier_draws_credits(self.account_id(row)),
            self.now_ms.max(0) as u64,
        )
    }

    fn tier_draws_credits(&self, account: &str) -> bool {
        self.quota
            .readings
            .readings
            .values()
            .filter(|reading| reading.account_id == account && reading.tombstoned_at_ms.is_none())
            .max_by_key(|reading| reading.received_at_ms)
            .is_some_and(|reading| crate::service_tiers::drawing_credits(&reading.entry))
    }

    pub(crate) fn service_tier_accounts(&self, provider: &str, model: &str) -> Vec<String> {
        let capacity = CapacityId::from_parts(provider, model);
        self.tier_accounts
            .as_ref()
            .and_then(|accounts| accounts.get(&capacity as &dyn CapacityLookup))
            .cloned()
            .unwrap_or_default()
    }

    pub(super) fn service_tier_allows(
        &self,
        capacity: &CapacityId<&str>,
        credential: &str,
    ) -> bool {
        self.tier_accounts.as_ref().is_none_or(|accounts| {
            accounts
                .get(capacity as &dyn CapacityLookup)
                .is_some_and(|ids| ids.iter().any(|id| id == credential))
        })
    }

    pub(crate) fn tier_runner_serves(
        &self,
        runner: &crate::routing_v1::runners::EffectiveRunner,
        fact: &striatum_core::ModelFact,
        tier: &str,
    ) -> bool {
        self.service_tier_accounts(&fact.provider_id, &fact.model_id)
            .iter()
            .any(|id| {
                self.credentials
                    .listed_credentials()
                    .iter()
                    .find(|row| &row.id == id)
                    .is_some_and(|row| {
                        crate::service_tiers::runner_supports(
                            &self.credentials,
                            runner,
                            fact,
                            row,
                            tier,
                        )
                    })
            })
    }

    pub(crate) fn catalog_limits_for_account(
        &self,
        provider: &str,
        model: &str,
        method: &str,
    ) -> (Option<u64>, Option<u64>) {
        let fact = self.fact_for(provider, model);
        let provider = self
            .catalog
            .targets
            .get(provider)
            .map_or(provider, String::as_str);
        let plane = self.credentials.billing_catalog.token_limits(
            &(provider.into(), method.into()),
            &make_capacity_key(provider, model),
        );
        let context = plane.and_then(|limits| limits.context).or_else(|| {
            fact.and_then(|fact| fact.context_window)
                .filter(|window| window.is_finite() && *window >= 0.0)
                .map(|window| window as u64)
        });
        let output = plane.map_or_else(
            || fact.and_then(|fact| fact.max_output_tokens),
            |limits| limits.output,
        );
        (context, output)
    }

    /// A catalog provider is known even before it has a login that imports its rows.
    pub(super) fn catalog_names_provider(&self, provider: &str) -> bool {
        self.catalog_start
            .as_ref()
            .is_some_and(|start| start.coverage.names_provider(provider))
    }

    /// Why a model of `provider` that this context doesn't know may exist all
    /// the same: routing hasn't read its models yet.
    pub(super) fn models_pending(&self, provider: &str) -> Option<&'static str> {
        let start = self.catalog_start.as_ref()?;
        if start.first_pending {
            Some("first_catalog_pending")
        } else {
            start
                .coverage
                .awaits(&self.credentials, provider)
                .then_some("provider_models_pending")
        }
    }

    pub(crate) fn load(
        store: &SqliteRouteStateStore,
        credentials: &crate::broca_credentials::SharedBrocaCredentials,
        config: std::sync::Arc<crate::config_overrides::LiveConfig>,
        accounts: Option<&SharedAccountQuota>,
        now_ms: i64,
    ) -> Result<Self, StoreFailure> {
        let catalog_start = CatalogStart::sample(credentials)?;
        let snapshot = store.get_selection_catalog()?;
        let mut context = Self::read_for_sweep(
            store,
            credentials,
            config,
            accounts,
            &snapshot,
            now_ms,
            None,
        )?;
        context.catalog_start = Some(catalog_start);
        Ok(context)
    }

    pub(crate) fn load_for_choice(
        store: &SqliteRouteStateStore,
        credentials: &crate::broca_credentials::SharedBrocaCredentials,
        config: std::sync::Arc<crate::config_overrides::LiveConfig>,
        accounts: Option<&SharedAccountQuota>,
        now_ms: i64,
    ) -> Result<Self, StoreFailure> {
        let catalog_start = CatalogStart::sample(credentials)?;
        let snapshot = store.get_selection_catalog()?;
        let mut context = Self::read_context(
            store,
            credentials,
            config,
            accounts,
            &snapshot,
            now_ms,
            None,
            true,
            None,
        )?;
        context.catalog_start = Some(catalog_start);
        Ok(context)
    }

    pub(crate) fn read_for_sweep(
        store: &SqliteRouteStateStore,
        credentials: &crate::broca_credentials::SharedBrocaCredentials,
        config: std::sync::Arc<crate::config_overrides::LiveConfig>,
        accounts: Option<&SharedAccountQuota>,
        catalog_snapshot: &striatum_store::CatalogFactsSnapshot,
        now_ms: i64,
        sweep: Option<&dry_run::Sweep>,
    ) -> Result<Self, StoreFailure> {
        #[cfg(test)]
        if let Some(oracle) = sweep.and_then(|sweep| sweep.oracle.as_ref()) {
            return Self::read_for_sweep(
                oracle,
                credentials,
                config,
                accounts,
                catalog_snapshot,
                now_ms,
                None,
            );
        }
        Self::read_context(
            store,
            credentials,
            config,
            accounts,
            catalog_snapshot,
            now_ms,
            sweep,
            false,
            None,
        )
    }

    pub(crate) fn load_for_media_search(
        store: &SqliteRouteStateStore,
        credentials: &crate::broca_credentials::SharedBrocaCredentials,
        config: std::sync::Arc<crate::config_overrides::LiveConfig>,
        accounts: Option<&SharedAccountQuota>,
        snapshot: crate::broca_credentials::BrocaCredentials,
        now_ms: i64,
    ) -> Result<Self, StoreFailure> {
        let catalog = store.get_selection_catalog()?;
        let preview = dry_run::Sweep::capture_preview(store)?;
        Self::read_context(
            store,
            credentials,
            config,
            accounts,
            &catalog,
            now_ms,
            Some(&preview),
            false,
            Some(snapshot),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn read_context(
        store: &SqliteRouteStateStore,
        credentials: &crate::broca_credentials::SharedBrocaCredentials,
        config: std::sync::Arc<crate::config_overrides::LiveConfig>,
        accounts: Option<&SharedAccountQuota>,
        catalog_snapshot: &striatum_store::CatalogFactsSnapshot,
        now_ms: i64,
        sweep: Option<&dry_run::Sweep>,
        choice_probe: bool,
        snapshot: Option<crate::broca_credentials::BrocaCredentials>,
    ) -> Result<Self, StoreFailure> {
        let shared_answers = sweep.and_then(|sweep| sweep.shared.clone());
        let now_ms = shared_answers
            .as_ref()
            .map_or(now_ms, |shared| shared.now_ms(now_ms));
        #[cfg(test)]
        CONTEXT_LOADS.with(|loads| loads.set(loads.get() + 1));
        // Expired admission probes and continuation offers read as released
        // through the published state's `as_of` view; the next command
        // releases them durably, so this read sends no release command. A
        // sweep's private copy applies the same releases to itself.
        if let Some(sweep) = sweep {
            sweep.expire(now_ms);
        }
        let refusals = match (sweep, &snapshot) {
            (Some(sweep), Some(snapshot)) => sweep.listing_snapshot(snapshot, now_ms)?,
            (Some(sweep), None) => sweep.listing(credentials, now_ms)?,
            (None, _) if choice_probe => {
                crate::credential_fences::preview_for_choice(store, credentials)?
            }
            (None, _) => crate::credential_fences::live_with_eligibility(store, credentials, true)?,
        };
        let probe_scope = std::sync::Arc::downgrade(credentials);
        let credentials = match snapshot {
            Some(snapshot) => snapshot,
            None => credentials.lock()?.snapshot(),
        };
        let eligibility = dry_run::published(store, sweep, now_ms)
            .and_then(|blocks| blocks.account_eligibility())?;
        let mut size_refusals = dry_run::published(store, sweep, now_ms)
            .and_then(|blocks| blocks.account_size_refusals(now_ms))?;
        let catalog = AccountCatalog::prepared(catalog_snapshot, &credentials);
        let media_providers: BTreeSet<_> = credentials
            .listed_credentials()
            .iter()
            .flat_map(|row| {
                row.provider_ids
                    .iter()
                    .filter(|provider| media_credential_serves(row, provider))
                    .cloned()
            })
            .collect();
        // Only for these providers do the walls and cooldowns of pool keys count.
        // No pool lends the media keys among them.
        let pools: BTreeSet<&str> = catalog
            .targets
            .keys()
            .chain(&media_providers)
            .map(String::as_str)
            .collect();
        let mut pool_walls = if pools.is_empty() {
            BTreeSet::new()
        } else {
            crate::account_writer::held_pool_keys(
                store,
                now_ms,
                choice_probe,
                sweep.map(Sweep::published),
            )?
        };
        pool_walls.retain(|(provider, _)| pools.contains(provider.as_str()));
        let read_quota = || {
            accounts
                .and_then(|accounts| accounts.lock().ok().map(|state| state.clone()))
                .unwrap_or_default()
                .into()
        };
        let quota = match &shared_answers {
            Some(shared) => shared.quota(read_quota),
            None => read_quota(),
        };
        let quota_module_absent = quota.source.absent();
        let vendorless_quota = quota_route::vendorless_quota(&quota, &catalog_snapshot.facts);
        let account_ids = credentials.quota_account_ids(&quota);
        let size_clocks =
            dry_run::published(store, sweep, now_ms).and_then(|blocks| blocks.fence_rechecks())?;
        for fact in &size_refusals {
            if !size_clocks.iter().any(|origin| {
                origin.kind == "size"
                    && origin.provider == fact.provider
                    && origin.credential_id.as_deref() == Some(&fact.credential_id)
                    && origin.model.as_deref() == Some(&fact.model)
                    && origin.size_class == Some(fact.size_class as i64)
                    && origin.evidence_at == fact.observed_at
            }) {
                continue;
            }
            let recovered =
                crate::credential_fences::credential_account_id(&account_ids, &fact.credential_id)
                    .is_some_and(|account| {
                        block_recovery::model_has_room(
                            &quota,
                            &account,
                            (&fact.provider, &fact.model),
                            fact.observed_at,
                            now_ms,
                            &config.allocator_policy(&fact.provider),
                            config.quota_model_pools_ref(),
                        )
                    });
            if recovered {
                // Compare evidence time so a concurrently reported refusal is
                // never erased by the older recovery snapshot.
                if let Some(sweep) = sweep {
                    sweep.clear_size(fact);
                } else {
                    crate::account_writer::clear_account_size_refusal(
                        store,
                        &fact.provider,
                        &fact.credential_id,
                        &fact.model,
                        fact.size_class,
                        fact.observed_at.saturating_add(1),
                    )?;
                }
            }
        }
        // Each read below takes the state published after the commands
        // above, so it sees what they changed.
        size_refusals = dry_run::published(store, sweep, now_ms)
            .and_then(|blocks| blocks.account_size_refusals(now_ms))?;
        let blocks = dry_run::published(store, sweep, now_ms)?;
        let mut route_fences = blocks.account_route_fences(now_ms)?;
        let recorded_route_fences = route_fences.clone();
        let latest_reports = blocks.route_fence_latest_reports()?;
        let transient_route_fences = blocks.transient_account_route_fences(now_ms)?;
        drop(blocks);
        if let Some(sweep) = sweep {
            for (provider, credential, model, at) in
                route_fence_recoveries(sweep, &account_ids, &quota, &config, now_ms)?
            {
                match model {
                    Some(model) => sweep.clear_route(&provider, &credential, &model, at),
                    None => sweep.clear_routes(&provider, &credential, at),
                }
            }
        } else {
            repair_route_fences(store, &account_ids, &quota, &config, now_ms, || {})?;
        }
        route_fences = dry_run::published(store, sweep, now_ms)
            .and_then(|blocks| blocks.account_route_fences(now_ms))?;
        for fence in &mut route_fences {
            if let Some(reset) = route_exhausted_reset(&quota, &account_ids, fence, &config, now_ms)
            {
                let fetched = crate::credential_fences::credential_account_id(
                    &account_ids,
                    &fence.credential_id,
                )
                .and_then(|account| {
                    crate::credential_fences::latest_reading_for_account(&quota, &account)
                })
                .and_then(|reading| reading.entry.get("fetchedAt").and_then(Value::as_str))
                .and_then(striatum_core::quota_extract::parse_rfc3339_ms);
                let newer = fetched
                    .zip(latest_reports.get(&fence.credential_id))
                    .is_some_and(|(fetched, reported)| fetched > *reported);
                let until = if newer {
                    reset
                } else {
                    reset.max(fence.until_ms)
                };
                if until != fence.until_ms {
                    if let Some(sweep) = sweep {
                        sweep.reconcile_route(fence, until);
                    } else {
                        crate::account_writer::reconcile_account_route_fence(
                            store,
                            fence,
                            until,
                            latest_reports[&fence.credential_id],
                        )?;
                    }
                    fence.until_ms = until;
                }
            }
        }
        let refusals = if let Some(sweep) = sweep {
            reconcile_credential_quota_holds(
                sweep,
                &account_ids,
                &quota,
                &config,
                refusals,
                &recorded_route_fences,
                now_ms,
                true,
                &mut false,
            )?
        } else {
            refresh_credential_quota_holds(
                store,
                &account_ids,
                &quota,
                &config,
                refusals,
                &recorded_route_fences,
                now_ms,
            )?
        };
        let blocks = dry_run::published(store, sweep, now_ms)?;
        let fences = catalog
            .providers_with_rows()
            .chain(media_providers.iter().map(String::as_str))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(|provider| Ok((provider.to_owned(), load_fences(&blocks, provider)?)))
            .collect::<RouteStateResult<_>>()?;
        let rechecks = blocks.fence_rechecks()?;
        let probe_authorizations = blocks.probe_authorizations_for_origins(&rechecks)?;
        drop(blocks);
        let mut context = Self {
            serving_index: crate::serving_index::ServingIndex::get(
                &config,
                &credentials,
                catalog_snapshot,
            ),
            indexes: Default::default(),
            class_memo: Default::default(),
            rechecks,
            probe_authorizations,
            account_ids,
            credentials,
            config,
            refusals,
            quota,
            quota_module_absent,
            vendorless_quota,
            fences,
            now_ms,
            eligibility,
            size_refusals,
            route_fences,
            transient_route_fences,
            pool_walls,
            withheld_credit: BTreeMap::new(),
            catalog,
            engine_fact: None,
            tier_accounts: None,
            restricted_selection: false,
            continuation_credential: None,
            selection_nonpayable: false,
            nonpayable_routes: None,
            media_route: false,
            probe_scope,
            catalog_start: None,
            probe_owner: None,
            holds_due_probes: sweep.is_some_and(|sweep| sweep.holds_due_probes),
            opened: Default::default(),
            selection_probes: None,
            shared_answers,
        };
        let recovered: Vec<_> = context
            .rechecks
            .iter()
            .filter(|origin| {
                origin.kind == "account"
                    && origin
                        .account_id
                        .as_ref()
                        .is_some_and(|account| context.origin_recovered(origin, account))
            })
            .filter_map(|origin| {
                serde_json::from_str::<Vec<String>>(&origin.origin_key)
                    .ok()
                    .and_then(|mut ids| ids.pop())
            })
            .collect();
        let set_back = context.contradicted_limits_set_back();
        if !recovered.is_empty() || !set_back.is_empty() {
            let fences = context.fences.clone();
            let fences = if let Some(sweep) = sweep {
                for (provider, credential, model, at) in &set_back {
                    sweep.clear_contradicted_route(provider, credential, model, *at);
                }
                for id in &recovered {
                    sweep.repair(
                        striatum_store::DryRunRepair::ClearFence(
                            id.clone(),
                            "fresh_headroom".into(),
                        ),
                        now_ms,
                    )?;
                }
                let mut fences = fences;
                for (provider, fences) in &mut fences {
                    *fences = load_fences(sweep, provider)?;
                }
                fences
            } else {
                crate::account_writer::repair(store, move |tx| {
                    for (provider, credential, model, at) in &set_back {
                        // Only reports from before the reading: a newer
                        // refusal keeps its block.
                        tx.clear_account_route_fence_before(
                            "non_quota_route",
                            provider,
                            credential,
                            model,
                            *at,
                        )?;
                    }
                    for id in &recovered {
                        tx.clear_fence(id, now_ms, "fresh_headroom")?;
                    }
                    let mut fences = fences.clone();
                    for (provider, fences) in &mut fences {
                        *fences = load_fences(&*tx, provider)?;
                    }
                    Ok(fences)
                })?
            };
            context.replace_fences(fences);
            context.replace_rechecks(
                dry_run::published(store, sweep, now_ms)
                    .and_then(|blocks| blocks.fence_rechecks())?,
            );
        }
        Ok(context)
    }

    /// Blocks after a refusal that the last reading contradicted, and that a
    /// later reading proves over: provider, credential, model, reading time.
    fn contradicted_limits_set_back(&self) -> Vec<(String, String, String, i64)> {
        self.rechecks
            .iter()
            .filter(|origin| origin.kind == "non_quota_route")
            .filter_map(|origin| {
                let credential = origin.credential_id.as_ref()?;
                let account =
                    crate::credential_fences::credential_account_id(&self.account_ids, credential)?;
                let at = contradicted_limit_set_back(
                    origin,
                    &account,
                    &self.quota,
                    self.now_ms,
                    self.config.allocator_policy_ref(&origin.provider),
                )?;
                Some((
                    origin.provider.clone(),
                    credential.clone(),
                    origin.model.clone()?,
                    at,
                ))
            })
            .collect()
    }

    pub(crate) fn reserve_selection_probes(
        &mut self,
        store: &SqliteRouteStateStore,
        credentials: &crate::broca_credentials::SharedBrocaCredentials,
    ) -> Result<(), StoreFailure> {
        self.reserve_selection_probes_where(store, credentials, |_| true)
    }

    pub(crate) fn reserve_selection_probes_where(
        &mut self,
        store: &SqliteRouteStateStore,
        credentials: &crate::broca_credentials::SharedBrocaCredentials,
        consider: impl Fn(&striatum_core::ModelFact) -> bool,
    ) -> Result<(), StoreFailure> {
        #[cfg(test)]
        crate::routing_v1::pin_search_trace::count(
            crate::routing_v1::pin_search_trace::Event::ProbeReservation,
        );
        let mut probes = Vec::new();
        for row in self.credentials.listed_credentials() {
            for fact in self.facts() {
                if consider(fact)
                    && self.may_reserve_selection_probe(fact, &row.id)
                    && self.probe_eligible(&fact.provider_id, &fact.model_id, &row.id)
                {
                    probes.push((fact.provider_id.clone(), row.id.clone()));
                }
            }
        }
        if probes.is_empty() {
            return Ok(());
        }
        let (hold, blocked) = probe_reservations::Selection::new(credentials, probes, self.now_ms);
        self.probe_owner = Some(hold.owner.clone());
        self.selection_probes = Some(std::sync::Arc::new(hold));
        // A competing selection can bind and release its hold before scoring
        // first checks eligibility. Remember the hold while still using the
        // snapshot that predates its durable claim.
        for (provider, credential, until) in blocked {
            self.note_probe_reserved(&provider, &credential, until);
        }
        // A direct admission can claim a probe between the first store read
        // and reservation. Read after taking the hold so its renewed fence
        // cannot remain probe-eligible in this scoring snapshot.
        self.replace_refusals(refresh_credential_quota_holds(
            store,
            &self.account_ids,
            &self.quota,
            &self.config,
            crate::credential_fences::live(store, credentials)?,
            &self.route_fences,
            self.now_ms,
        )?);
        self.replace_rechecks(
            crate::account_state::published(store, self.now_ms)
                .and_then(|blocks| blocks.fence_rechecks())?,
        );
        Ok(())
    }

    /// Report when scoring lost its probe, leaving a timed hold for a
    /// fresh selection attempt. Store failures remain errors, not probe losses.
    #[cfg(test)]
    pub(crate) fn bind_selected_probe(
        &self,
        store: &SqliteRouteStateStore,
        provider: &str,
        model: &str,
        priced: bool,
        decision: &str,
    ) -> RouteStateResult<ProbeBinding> {
        self.bind_route_probe(store, provider, model, priced, decision, None)
    }

    pub(crate) fn bind_selected_route_probe(
        &self,
        store: &SqliteRouteStateStore,
        route: striatum_core::RouteId<&str>,
        priced: bool,
        decision: &str,
    ) -> RouteStateResult<ProbeBinding> {
        #[cfg(test)]
        crate::routing_v1::pin_search_trace::count(
            crate::routing_v1::pin_search_trace::Event::ProbeBinding,
        );
        self.bind_route_probe(
            store,
            route.capacity().provider(),
            route.capacity().model(),
            priced,
            decision,
            Some(route),
        )
    }

    fn bind_route_probe(
        &self,
        store: &SqliteRouteStateStore,
        provider: &str,
        model: &str,
        priced: bool,
        decision: &str,
        route: Option<striatum_core::RouteId<&str>>,
    ) -> RouteStateResult<ProbeBinding> {
        let Outcome::Admit(admission) = self
            .probe(provider, model, priced, false, None, "probe-reservation")
            .outcome
        else {
            if self.selection_probes.is_none() {
                return Ok(ProbeBinding::Bound(None));
            }
            return Ok(ProbeBinding::Lost {
                retry_at: self
                    .blocked_reset(provider, model, priced)
                    .flatten()
                    .unwrap_or(self.now_ms.saturating_add(120_000)),
            });
        };
        // A block recorded since this context was read must still be
        // claimed or waited for: ask the current published state, which
        // holds every committed block, what applies now that this context
        // did not see; only then is a command needed.
        // Only blocks this context has not seen: what it saw, the selection
        // already weighed (some, such as a transient retry, it lets pass
        // until admission).
        let applies_now = || -> RouteStateResult<Vec<striatum_store::FenceRecheck>> {
            let published = crate::account_state::published(store, self.now_ms)?;
            let fences = load_fences(&published, provider)?;
            Ok(published
                .fence_rechecks()?
                .into_iter()
                .filter(|origin| {
                    !self.rechecks.iter().any(|seen| {
                        seen.kind == origin.kind
                            && seen.origin_key == origin.origin_key
                            && seen.evidence == origin.evidence
                    })
                })
                .filter(|origin| {
                    origin.applies_to_probe_route(route)
                        && self.origin_applies_with(
                            &fences,
                            origin,
                            provider,
                            &admission.account_id,
                            &admission.credential_id,
                            model,
                        )
                        && !self.origin_recovered(origin, &admission.account_id)
                })
                .collect())
        };
        let owner = match &self.selection_probes {
            Some(hold) => {
                if !self.probe_eligible_for_route(provider, model, &admission.credential_id, route)
                    && applies_now()?.is_empty()
                {
                    return Ok(ProbeBinding::Bound(None));
                }
                hold.owner.clone()
            }
            None => {
                // No probe reservation to bind; the admission claims any
                // due probe this context saw. A block it did not see that
                // is not due yet makes the selection wait for it instead of
                // going ahead. One that is already due is claimed for the
                // decision here: a legacy send has no later admission or
                // launch claim to take it, and would otherwise go ahead
                // without claiming that due probe.
                let needs_exact_probe = route.is_some()
                    && self.rechecks.iter().any(|origin| {
                        matches!(origin.kind.as_str(), "route" | "failure")
                            && origin.applies_to_probe_route(route)
                            && self.origin_due(origin, &admission.account_id, model)
                    });
                if !needs_exact_probe
                    && self.probe_eligible(provider, model, &admission.credential_id)
                {
                    return Ok(ProbeBinding::Bound(None));
                }
                let unseen = applies_now()?;
                let waiting: Vec<_> = unseen
                    .iter()
                    .filter(|origin| origin.due_at() > self.now_ms)
                    .cloned()
                    .collect();
                if !waiting.is_empty() {
                    return Ok(ProbeBinding::Lost {
                        retry_at: lost_probe_retry_at(&waiting, None, self.now_ms),
                    });
                }
                if unseen.is_empty() && !needs_exact_probe {
                    return Ok(ProbeBinding::Bound(None));
                }
                // With no reservation owner, the decision claims directly.
                decision.to_owned()
            }
        };
        #[cfg(test)]
        run_before_probe_bind_hook(&self.probe_scope, store);
        let context = self.clone();
        let owned_provider = provider.to_owned();
        let owned_model = model.to_owned();
        let decision = decision.to_owned();
        let claimed_admission = admission.clone();
        let route = route.map(|route| route.to_owned_id());
        let release_at = self.now_ms;
        let (claimed, has_origins, retry_at) = crate::account_writer::repair(store, move |tx| {
            // What the selection read as released is released first.
            tx.release_expired(release_at)?;
            let provider = owned_provider.as_str();
            let model = owned_model.as_str();
            let admission = claimed_admission.clone();
            // The command's own fences, not the context's: a block
            // recorded after the context was read is claimed too.
            let fences = load_fences(&*tx, provider)?;
            let mut origins: Vec<_> =
                tx.fence_rechecks()?
                    .into_iter()
                    .filter(|origin| {
                        origin.applies_to_probe_route(
                            route.as_ref().map(striatum_core::RouteId::as_view),
                        ) && context.origin_applies_with(
                            &fences,
                            origin,
                            &provider,
                            &admission.account_id,
                            &admission.credential_id,
                            &model,
                        ) && !context.origin_recovered(origin, &admission.account_id)
                    })
                    .collect();
            // The block rows these origins were chosen from (and the rows
            // that ruled others out) are checked against SQL before the
            // claim, because the claim names only the chosen origins.
            tx.check_decision_inputs(&[provider, ""])?;
            let retry_at = origins.iter().map(|origin| origin.next_recheck_at).max();
            if origins
                .iter()
                .any(|origin| context.console_credit_binds_origin(origin))
            {
                return Ok((false, true, retry_at));
            }
            context.mark_early_billing_probes(&mut origins);
            let claimed = tx.bind_decision_probe(
                &origins,
                &owner,
                &decision,
                &admission.account_id,
                &admission.credential_id,
                context.now_ms,
            )?;
            Ok((claimed, !origins.is_empty(), retry_at))
        })?;
        if !claimed {
            let retry_at = retry_at
                .unwrap_or(self.now_ms)
                .max(self.now_ms.saturating_add(1));
            self.note_probe_reserved(provider, &admission.credential_id, retry_at);
            return Ok(ProbeBinding::Lost { retry_at });
        }
        // A runner may send without a later account admission, so its
        // decision durably owns the probe's interval by now; the in-memory
        // reservation, if the selection took one, is no longer needed.
        if let Some(hold) = &self.selection_probes {
            hold.release_selected(provider, &admission.credential_id, self.now_ms);
        }
        // A decision ID can own a probe before its ledger row exists. Carry
        // the granted credential to that INSERT rather than deriving it again.
        Ok(ProbeBinding::Bound(has_origins.then(|| {
            striatum_core::route_state_store::ProviderOutcome {
                account_ref: admission.account_id,
                credential_id: Some(admission.credential_id),
                ..Default::default()
            }
        })))
    }

    pub(crate) fn class(
        &self,
        fact: &striatum_core::ModelFact,
        priced_per_token: bool,
    ) -> RouteClass<'_> {
        if self.selection_limits_payment(&fact.provider_id, &fact.model_id) {
            return self.nonpayable_class(fact, priced_per_token);
        }
        self.indexed_class(fact, priced_per_token).reborrow(self)
    }

    fn indexed_class(
        &self,
        fact: &striatum_core::ModelFact,
        priced_per_token: bool,
    ) -> IndexedRouteClass {
        let rows = self.credentials.listed_credentials();
        let entry = self.serving_index.fact(
            &self.config,
            &self.credentials,
            fact,
            &self.catalog.auth,
            &self.catalog.targets,
        );
        let continuation = self
            .continuation_credential
            .as_deref()
            .map(|id| self.method(id));
        let allowed = |index: usize| {
            continuation.is_none_or(|method| {
                method != "unknown" && rows[index].auth_method.as_deref() == Some(method)
            })
        };
        let serving: Vec<_> = entry
            .selection
            .iter()
            .filter(|row| allowed(row.index))
            .collect();
        let fallback = self.config.metered_fallback(&fact.provider_id);
        let usable = |row: &crate::serving_index::ServingRow| {
            if !self.eligible(&rows[row.index], fact) {
                return false;
            }
            let siblings = serving
                .iter()
                .filter(|other| other.covered == row.covered)
                .map(|other| &rows[other.index])
                .filter(|other| self.eligible(other, fact))
                .map(|other| self.view(other, fact))
                .collect();
            matches!(
                striatum_core::accounts::decide_with_context(
                    &synthetic_request(&fact.provider_id, &fact.model_id, "class-preflight".into()),
                    &AllocatorState {
                        roster: Some(self.roster(siblings)), affinity: None,
                        fences: self.probe_fences(&fact.provider_id, &fact.model_id, self.fences.get(&fact.provider_id).cloned().unwrap_or_default()),
                        principal_exclusions: Vec::new(), admissions: Vec::new(), operator_override: None,
                        policy: self.config.allocator_policy_ref(&fact.provider_id).clone(),
                    }, self.now_ms, &self.allocation_context(&fact.provider_id, &fact.model_id),
                ).outcome,
                Outcome::Admit(admission) if admission.account_id == self.account_id(&rows[row.index])
            )
        };
        let mut inputs: Vec<_> = if self.media_route {
            rows.iter()
                .enumerate()
                .filter(|(_, row)| media_credential_serves(row, &fact.provider_id))
                .map(|(index, _)| ClassRowInputs {
                    index,
                    covered: false,
                    metered: false,
                    usable: false,
                })
                .collect()
        } else {
            serving
                .iter()
                .map(|row| ClassRowInputs {
                    index: row.index,
                    covered: row.covered,
                    metered: row.metered,
                    usable: fallback && usable(row),
                })
                .collect()
        };
        // Keep vault order, including for serving indexes built in route order.
        inputs.sort_unstable_by_key(|row| row.index);
        let slot = usize::from(priced_per_token) + 2 * usize::from(self.media_route);
        let mut memo = self.class_memo.lock().unwrap();
        let cached = memo
            .get(fact.provider_id.as_str())
            .and_then(|models| models.get(fact.model_id.as_str()))
            .and_then(|slots| slots[slot].as_ref());
        if let Some(entry) = cached.filter(|entry| entry.inputs == inputs) {
            return entry.class.clone();
        }
        let can_fallback = fallback && inputs.iter().any(|row| !row.covered && row.usable);
        let subscription = !self.media_route
            && !priced_per_token
            && inputs.iter().any(|row| row.covered)
            && (!can_fallback || inputs.iter().any(|row| row.covered && row.usable));
        let indices = inputs
            .iter()
            .filter(|row| {
                self.media_route
                    || (row.covered == subscription && (!priced_per_token || row.metered))
            })
            .map(|row| row.index)
            .collect();
        let class = IndexedRouteClass {
            indices,
            subscription,
        };
        let entry = ClassMemoEntry {
            inputs,
            class: class.clone(),
            #[cfg(test)]
            misses: cached.map_or(1, |entry| entry.misses + 1),
        };
        memo.entry(fact.provider_id.clone())
            .or_default()
            .entry(fact.model_id.clone())
            .or_insert_with(|| std::array::from_fn(|_| None))[slot] = Some(entry);
        class
    }

    /// Ways to pay that the vault listing and consumer allow, before any
    /// account availability checks. A plan and an enabled metered fallback
    /// give no single answer until scoring chooses a payer.
    pub(crate) fn standing_pin_billing(
        &self,
        fact: &striatum_core::ModelFact,
        priced_per_token: bool,
    ) -> Option<striatum_core::billing::RouteBilling> {
        use striatum_core::billing::RouteBilling;
        let entry = self.serving_index.fact(
            &self.config,
            &self.credentials,
            fact,
            &self.catalog.auth,
            &self.catalog.targets,
        );
        let covered = !priced_per_token && entry.selection.iter().any(|row| row.covered);
        let metered = (!covered || self.config.metered_fallback(&fact.provider_id))
            && entry
                .selection
                .iter()
                .any(|row| !row.covered && (!priced_per_token || row.metered));
        match (covered, metered) {
            (true, false) => Some(RouteBilling::Subscription),
            (false, true) => Some(RouteBilling::from_priced_fact(fact, false)),
            _ => None,
        }
    }

    /// Read the chosen login's plan coverage from the same serving rows that
    /// determine which accounts selection prices as subscription-covered.
    pub(super) fn subscription_covers(
        &self,
        fact: &striatum_core::ModelFact,
        credential: &str,
    ) -> bool {
        let rows = self.credentials.listed_credentials();
        self.serving_index
            .fact(
                &self.config,
                &self.credentials,
                fact,
                &self.catalog.auth,
                &self.catalog.targets,
            )
            .selection
            .iter()
            .any(|row| row.covered && rows[row.index].id == credential)
    }

    /// Resolve a bound decision's roster before metered fallback has a chance
    /// to substitute payable keys for a plan that is busy or out of quota.
    pub(super) fn request_class(
        &self,
        fact: &striatum_core::ModelFact,
        priced: bool,
        project_nonpayable: bool,
    ) -> RouteClass<'_> {
        if !project_nonpayable {
            return self.class(fact, priced);
        }
        self.nonpayable_class(fact, priced)
    }

    fn nonpayable_class(&self, fact: &striatum_core::ModelFact, priced: bool) -> RouteClass<'_> {
        self.indexed_nonpayable_class(fact, priced).reborrow(self)
    }

    fn indexed_nonpayable_class(
        &self,
        fact: &striatum_core::ModelFact,
        priced: bool,
    ) -> IndexedRouteClass {
        let rows = self.credentials.listed_credentials();
        let serving = self.serving_index.fact(
            &self.config,
            &self.credentials,
            fact,
            &self.catalog.auth,
            &self.catalog.targets,
        );
        let continuation = self
            .continuation_credential
            .as_deref()
            .map(|id| self.method(id));
        let indices: Vec<_> = serving
            .selection
            .iter()
            .filter_map(|entry| {
                let row = &rows[entry.index];
                (continuation.is_none_or(|method| {
                    method != "unknown" && row.auth_method.as_deref() == Some(method)
                }) && !priced
                    && entry.covered
                    && !crate::routing_v1::budget::pays_for_use(
                        row.auth_method.as_deref(),
                        false,
                        || entry.covered,
                    ))
                .then_some(entry.index)
            })
            .collect();
        IndexedRouteClass {
            subscription: !indices.is_empty(),
            indices: indices.into(),
        }
    }

    /// Whether `row` serves `fact` in the account class a routing decision
    /// allows. Unlike [`Self::class`], this ignores which class quota and
    /// metered fallback pick right now: a fork stays on its parent's login
    /// while that login is merely exhausted, and only a login the decision
    /// could never use is ruled out.
    pub(super) fn serves_decision_class(
        &self,
        row: &cortexkit_claustrum_client::ListedCredential,
        fact: &striatum_core::ModelFact,
        priced_per_token: bool,
    ) -> bool {
        if self.media_route {
            return media_credential_serves(row, &fact.provider_id);
        }
        let rows = self.credentials.listed_credentials();
        self.serving_index
            .fact(
                &self.config,
                &self.credentials,
                fact,
                &self.catalog.auth,
                &self.catalog.targets,
            )
            .selection
            .iter()
            .any(|serving| {
                rows[serving.index].id == row.id
                    && (!priced_per_token || (serving.metered && !serving.covered))
            })
    }

    #[cfg(test)]
    pub(crate) fn revalidate_credential(&mut self, credential: &str) {
        self.continuation_credential = Some(credential.into());
    }

    pub(super) fn quota_without_source(&self) -> Option<&AccountQuotaState> {
        self.quota_module_absent.then_some(&self.quota)
    }

    fn leftover_reading(&self, reading: &ReadingRecord, provider: &str) -> bool {
        use striatum_core::accounts::{decision::AgeBand, quota_now::reading_age_band};

        self.quota_module_absent
            && matches!(
                reading_age_band(
                    reading.fetched,
                    reading
                        .decoded
                        .as_ref()
                        .is_some_and(|entry| entry.stale.is_some()),
                    self.now_ms,
                    self.config.allocator_policy_ref(provider),
                ),
                Ok((AgeBand::Excluded, _, _))
            )
    }

    pub(super) fn view(
        &self,
        row: &cortexkit_claustrum_client::ListedCredential,
        fact: &striatum_core::ModelFact,
    ) -> AccountView {
        self.view_with_usage(row, fact, false).0
    }

    fn latest_route_reading<'a>(
        &'a self,
        row: &'a cortexkit_claustrum_client::ListedCredential,
        fact: &'a striatum_core::ModelFact,
        capacity: &str,
        matches_login: impl Fn(&ReadingRecord) -> bool,
    ) -> Option<&'a ReadingRecord> {
        let account_id = self.account_id(row);
        self.account_readings(row, fact)
            .filter(|reading| matches_login(reading))
            .filter(|reading| {
                let reading = &reading.reading;
                let vendor = reading.routing_provider();
                let reason = if !self.quota_serves(reading, row, fact, capacity) {
                    if vendor.is_none() {
                        "vendorless"
                    } else {
                        "foreign"
                    }
                } else if vendor.is_some()
                    && self.quota.roster.as_ref().is_some_and(|roster| {
                        let mut matches = roster
                            .identities
                            .iter()
                            .filter(|identity| identity.account_id == account_id);
                        matches.next().is_some_and(|identity| {
                            !identity.credential_ids.contains(&row.id) || matches.next().is_some()
                        })
                    })
                {
                    "ambiguous"
                } else {
                    return true;
                };
                warn_rejected_quota(&row.id, reading, reason, self.now_ms);
                false
            })
            .max_by_key(|reading| reading.fetched)
    }

    /// Also return the selected source's pool labels and timestamps. Display
    /// evidence still needs the reading when a due probe bypasses it for scoring.
    pub(super) fn view_with_usage<'a>(
        &'a self,
        row: &'a cortexkit_claustrum_client::ListedCredential,
        fact: &'a striatum_core::ModelFact,
        keep_due_readings: bool,
    ) -> (AccountView, Option<&'a striatum_core::quota::Usage>) {
        let account_id = self.account_id(row).to_owned();
        let capacity = fact.route_id().capacity().legacy_capacity_key();
        let model_pools = self.config.quota_model_pools();
        let index = self.reading_index();
        let reading = self
            .latest_route_reading(row, fact, &capacity, |_| true)
            // When the Usage Limits module is known to be absent, a reading too
            // old to use counts as no reading, since nothing will ever refresh it.
            .filter(|reading| !self.leftover_reading(reading, &fact.provider_id));
        let usage = reading
            .and_then(|reading| reading.decoded.as_ref())
            .and_then(|entry| entry.usage.as_ref());
        let pooled = usage
            .as_ref()
            .and_then(|usage| usage.extra_rate_windows.as_ref())
            .into_iter()
            .flatten()
            .any(striatum_core::quota_extract::is_account_pool_window);
        let model_reach = if pooled {
            ModelReach::Only(
                usage
                    .as_ref()
                    .filter(|usage| {
                        !striatum_core::quota_extract::account_rate_windows(
                            usage,
                            Some(&capacity),
                            &model_pools,
                        )
                        .is_empty()
                            || striatum_core::accounts::unmetered::usage_draws_on_unmetered_pool(
                                usage,
                                &capacity,
                                &model_pools,
                            )
                    })
                    .map(|_| fact.model_id.clone())
                    .into_iter()
                    .collect(),
            )
        } else {
            ModelReach::All
        };
        let view = AccountView {
            account_id: account_id.clone(),
            routing_provider: fact.provider_id.clone(),
            refresh_adapter: row.refresh_adapter.clone().unwrap_or_default(),
            credentials: vec![CredentialRecord {
                credential_id: row.id.clone(),
                default_record: is_default_record(&row.id),
                shared_copy: row.shared_copy == Some(true),
                needs_reauth: false,
            }],
            model_reach,
            quota: reading
                .filter(|_| {
                    keep_due_readings
                        || !self
                            .indexed_origins(
                                &fact.provider_id,
                                &account_id,
                                &row.id,
                                &fact.model_id,
                            )
                            .any(|origin| {
                                origin.quota
                                    && self.origin_applies(
                                        origin,
                                        &fact.provider_id,
                                        &account_id,
                                        &row.id,
                                        &fact.model_id,
                                    )
                                    && self.indexed_origin_due(origin, &account_id, &fact.model_id)
                            })
                })
                .filter(|reading| {
                    index.quota_signal.contains(&reading.reading.account_id)
                        // A reading that names unmetered pools has no window,
                        // so it is no quota signal; the allocator still reads
                        // it to learn which pools are billed per request.
                        || reading
                            .decoded
                            .as_ref()
                            .and_then(|entry| entry.usage.as_ref())
                            .is_some_and(
                                striatum_core::accounts::unmetered::usage_names_unmetered_pools,
                            )
                        // A sign-in whose latest reading is an error has
                        // unknown quota, not none: dropping that reading would
                        // place it at the neutral weight of an account never
                        // read, which could spend on a pool billed per request.
                        // API keys are left out; their spending has its own
                        // checks and their rows carry no plan quota.
                        || (row.credential_type == "oauth"
                            && reading
                                .decoded
                                .as_ref()
                                .is_some_and(|entry| entry.has_error()))
                })
                .and_then(|reading| {
                    quota_reading_from_entry(
                        reading.decoded.as_ref()?,
                        &reading.reading.account_id,
                        Some(&capacity),
                        &model_pools,
                    )
                }),
        };
        let usage = view.quota.as_ref().and(usage);
        (view, usage)
    }

    pub(super) fn eligible(
        &self,
        row: &cortexkit_claustrum_client::ListedCredential,
        fact: &striatum_core::ModelFact,
    ) -> bool {
        row.condition.is_none() && self.eligible_without_login_condition(row, fact)
    }

    fn eligible_without_login_condition(
        &self,
        row: &cortexkit_claustrum_client::ListedCredential,
        fact: &striatum_core::ModelFact,
    ) -> bool {
        if self.withheld_credit.contains_key(&row.id) {
            return false;
        }
        // Keep account quota in the allocator's roster, not its entitlement
        // filter. A scheduled probe temporarily bypasses that quota restriction;
        // admission must still claim the attempt before sending.
        !self
            .indexed_origins(
                &fact.provider_id,
                self.account_id(row),
                &row.id,
                &fact.model_id,
            )
            .any(|origin| {
                !striatum_core::blocks::eligible(
                    &origin.origin(),
                    || {
                        self.origin_applies(
                            origin,
                            &fact.provider_id,
                            self.account_id(row),
                            &row.id,
                            &fact.model_id,
                        )
                    },
                    || self.indexed_origin_due(origin, self.account_id(row), &fact.model_id),
                )
            })
            && !self.probe_held_for(&fact.provider_id, &fact.model_id, &row.id)
            && self.service_tier_allows(fact.route_id().capacity(), &row.id)
            && !self
                .block_index()
                .eligibility
                .get(&(fact.provider_id.clone(), row.id.clone()))
                .into_iter()
                .flatten()
                .any(|&i| {
                    let fact_ = &self.eligibility[i];
                    fact_.model.is_empty() || fact_.model == fact.model_id
                })
            && (!self
                .block_index()
                .refusals
                .contains(&(fact.provider_id.clone(), row.id.clone()))
                || self.probe_eligible(&fact.provider_id, &fact.model_id, &row.id))
    }

    /// When a request may retry a credential whose one probe another
    /// selection holds reserved: the later of the hold's end and the next
    /// check of the credential's blocks that are not due. `None` when no
    /// reservation keeps this credential out.
    pub(super) fn reserved_probe_retry_at(
        &self,
        provider: &str,
        model: &str,
        row: &cortexkit_claustrum_client::ListedCredential,
    ) -> Option<i64> {
        self.probe_hold_retry(provider, model, row).flatten()
    }

    pub(super) fn probe_held_for(&self, provider: &str, model: &str, credential: &str) -> bool {
        self.probe_eligible(provider, model, credential)
            && (self.holds_due_probes || self.probe_reserved_until(provider, credential).is_some())
    }

    // The outer option denotes a held probe, the inner an actual later time.
    pub(super) fn probe_hold_retry(
        &self,
        provider: &str,
        model: &str,
        row: &cortexkit_claustrum_client::ListedCredential,
    ) -> Option<Option<i64>> {
        if self.holds_due_probes {
            if !self.probe_eligible(provider, model, &row.id) {
                return None;
            }
            let account = self.account_id(row);
            return Some(
                self.indexed_origins(provider, account, &row.id, model)
                    .filter(|origin| self.origin_applies(origin, provider, account, &row.id, model))
                    .filter_map(|origin| {
                        if self.origin_due(origin, account, model) {
                            origin.reset_check_at
                        } else {
                            Some(self.recheck_at(origin, account, model))
                        }
                    })
                    .filter(|at| *at > self.now_ms)
                    .max(),
            );
        }
        let until = self
            .probe_eligible(provider, model, &row.id)
            .then(|| self.probe_reserved_until(provider, &row.id))
            .flatten()?;
        Some(Some(
            self.rechecks
                .iter()
                .filter(|origin| {
                    self.origin_applies(origin, provider, self.account_id(row), &row.id, model)
                        && !self.origin_due(origin, self.account_id(row), model)
                })
                .map(|origin| self.recheck_hint(origin, self.account_id(row), model))
                .max()
                .map_or(until, |at| at.max(until)),
        ))
    }

    /// The accounts a request may use that the class context left out of
    /// its roster because another selection holds their probe reserved, with
    /// when each may be retried.
    pub(super) fn reserved_probe_accounts(
        &self,
        provider: &str,
        model: &str,
        params: &AccountForParams,
    ) -> Vec<(String, i64)> {
        self.reserved_probe_accounts_scoped(provider, model, params, |_| true)
    }

    pub(super) fn reserved_probe_accounts_scoped(
        &self,
        provider: &str,
        model: &str,
        params: &AccountForParams,
        eligible: impl Fn(&str) -> bool,
    ) -> Vec<(String, i64)> {
        self.credentials
            .listed_credentials()
            .iter()
            .filter(|row| {
                eligible(&row.id)
                    && params.offers_pair(self.account_id(row), &row.id)
                    && params
                        .bound_tier
                        .as_ref()
                        .is_none_or(|bound| bound.supports(&row.id))
            })
            .filter_map(|row| {
                self.reserved_probe_retry_at(provider, model, row)
                    .map(|until| (self.account_id(row).to_owned(), until))
            })
            .collect()
    }

    pub(super) fn probe_eligible(&self, provider: &str, model: &str, credential: &str) -> bool {
        self.probe_eligible_for_route(provider, model, credential, None)
    }

    fn probe_eligible_for_route(
        &self,
        provider: &str,
        model: &str,
        credential: &str,
        route: Option<striatum_core::RouteId<&str>>,
    ) -> bool {
        let account =
            crate::credential_fences::credential_account_id(&self.account_ids, credential)
                .unwrap_or_else(|| credential.into());
        self.indexed_origins(provider, &account, credential, model)
            .any(|origin| {
                striatum_core::blocks::probe_eligible(
                    origin.applies_to_probe_route(route)
                        && self.origin_applies(origin, provider, &account, credential, model),
                    || self.indexed_origin_due(origin, &account, model),
                )
            })
    }

    pub(super) fn origin_applies(
        &self,
        origin: &striatum_store::FenceRecheck,
        provider: &str,
        account: &str,
        credential: &str,
        model: &str,
    ) -> bool {
        let fences = self.fences.get(provider).map_or(&[][..], Vec::as_slice);
        self.origin_applies_with(fences, origin, provider, account, credential, model)
    }

    /// [`Self::origin_applies`] with the account fences given instead of the
    /// ones this context read. A writer command passes the fences it loaded
    /// from its own working state, so an account block recorded after this
    /// context was read still decides what the command claims.
    fn origin_applies_with(
        &self,
        fences: &[Fence],
        origin: &striatum_store::FenceRecheck,
        provider: &str,
        account: &str,
        credential: &str,
        model: &str,
    ) -> bool {
        striatum_core::blocks::origin_applies(
            &origin.origin(),
            || self.origin_targets(origin, provider, account, credential, model),
            || {
                Some(fences).is_some_and(|fences| {
                    fences.iter().any(|fence| {
                        fence.account_id == account
                            && fence.observed_at_ms == origin.evidence_at
                            && fence.applies_to(
                                model,
                                self.config
                                    .allocator_policy_ref(provider)
                                    .family_for_model(model),
                                request_pool(None, provider, model).as_deref(),
                                self.config.quota_model_pools_ref(),
                            )
                    })
                })
            },
        )
    }

    pub(super) fn origin_targets(
        &self,
        origin: &striatum_store::FenceRecheck,
        provider: &str,
        account: &str,
        credential: &str,
        model: &str,
    ) -> bool {
        let named = origin
            .credential_id
            .as_deref()
            .filter(|id| {
                origin.quota
                    && crate::credential_fences::credential_account_id(&self.account_ids, id)
                        .as_deref()
                        == Some(account)
            })
            .unwrap_or(credential);
        origin.applies(provider, account, named, model)
    }

    pub(super) fn origin_due(
        &self,
        origin: &striatum_store::FenceRecheck,
        account: &str,
        model: &str,
    ) -> bool {
        if self.console_credit_binds_origin(origin) {
            return false;
        }
        if self.origin_recovered(origin, account) {
            return true;
        }
        let owned = self.probe_owner.is_some() && origin.claim_owner == self.probe_owner;
        (self.recheck_at(origin, account, model) <= self.now_ms
            || owned
            || self.legacy_billing_credit_probe(origin))
            && (!origin.quota || !self.origin_has_binding_reading(origin, account))
    }

    pub(super) fn origin_has_binding_reading(
        &self,
        origin: &striatum_store::FenceRecheck,
        account: &str,
    ) -> bool {
        // A model's quota block on a pooled reading is held back only by the
        // model's own pools: a spent pool that it never draws on must not stop
        // its recheck.
        if let Some(model) = origin
            .model
            .as_deref()
            .filter(|_| origin.quota_windows() == QuotaWindows::Model)
        {
            let usage = crate::credential_fences::latest_reading_for_account(&self.quota, account)
                .and_then(|reading| reading_usage(&reading.entry));
            if route_is_pooled(usage.as_ref(), &origin.provider, model) {
                return route_pool_spent(
                    &self.quota,
                    account,
                    &origin.provider,
                    model,
                    self.config.quota_model_pools_ref(),
                    self.now_ms,
                );
            }
            // Nor does a spent window that meters another model family, when the
            // model's own windows have room.
            let policy = self.config.allocator_policy(&origin.provider);
            if !crate::credential_fences::fresh_headroom_after_for_account(
                &self.quota,
                account,
                i64::MIN,
                self.now_ms,
                &policy,
            ) && block_recovery::model_has_room(
                &self.quota,
                account,
                (&origin.provider, model),
                i64::MIN,
                self.now_ms,
                &policy,
                self.config.quota_model_pools_ref(),
            ) {
                return false;
            }
        }
        // A block keyed to a named pool on a pooled reading is held back only
        // by its own pool being spent, as a pooled route fence is. Once the
        // reading ages out of the freshness band, or the spent window's reset
        // passes, the 15-minute recheck runs again.
        if origin.kind == "account" {
            let matching: Vec<_> = self
                .fences
                .get(&origin.provider)
                .into_iter()
                .flatten()
                .filter(|fence| {
                    fence.account_id == account && fence.observed_at_ms == origin.evidence_at
                })
                .collect();
            if let Some(spent) =
                named_pool_blocks_spent(&matching, &self.quota, account, self.now_ms)
            {
                return spent;
            }
        }
        let policy = self.config.allocator_policy(&origin.provider);
        if !crate::credential_fences::current_quota_reading(
            &self.quota,
            account,
            self.now_ms,
            &policy,
        ) {
            return false;
        }
        let reading = crate::credential_fences::latest_reading_for_account(&self.quota, account)
            .and_then(|reading| quota_reading_for_model(&reading.entry, account, None, &[]));
        quota_reading_binds_origin(
            origin,
            account,
            self.fences.get(&origin.provider).map_or(&[], Vec::as_slice),
            reading.as_ref(),
            self.now_ms,
            &policy,
        )
    }

    fn recheck_at(&self, origin: &striatum_store::FenceRecheck, account: &str, model: &str) -> i64 {
        if origin.quota {
            let related: Vec<_> = self
                .rechecks
                .iter()
                .filter(|other| {
                    other.quota
                        && self.origin_targets(other, &origin.provider, account, "", model)
                        && other.principal.is_none()
                        && other
                            .size_class
                            .is_none_or(|class| Some(class) == origin.size_class)
                        && (other.kind != "account"
                            || self.origin_applies(other, &origin.provider, account, "", model))
                })
                .collect();
            striatum_store::FenceRecheck::quota_group_at(related, self.probe_owner.as_deref())
        } else {
            origin.due_at()
        }
    }

    pub(super) fn recheck_hint(
        &self,
        origin: &striatum_store::FenceRecheck,
        account: &str,
        model: &str,
    ) -> i64 {
        if self.console_credit_binds_origin(origin) {
            return i64::MIN;
        }
        let at = self.recheck_at(origin, account, model);
        if origin.quota && at <= self.now_ms {
            self.rechecks
                .iter()
                .filter(|other| {
                    other.quota && self.origin_applies(other, &origin.provider, account, "", model)
                })
                .filter_map(|other| other.reset_check_at)
                .filter(|reset| *reset > self.now_ms)
                .chain(std::iter::once(self.now_ms.saturating_add(
                    striatum_core::fence_lifetimes::QUOTA_FENCE_RECHECK_MS,
                )))
                .min()
                .unwrap()
        } else {
            at
        }
    }

    pub(super) fn origin_recovered(
        &self,
        origin: &striatum_store::FenceRecheck,
        account: &str,
    ) -> bool {
        if !origin.quota {
            return false;
        }
        let policy = self.config.allocator_policy(&origin.provider);
        if origin.kind == "account" {
            let reading =
                crate::credential_fences::latest_reading_for_account(&self.quota, account)
                    .and_then(|reading| {
                        quota_reading_for_model(&reading.entry, account, None, &[])
                    });
            let matching: Vec<_> = self
                .fences
                .get(&origin.provider)
                .into_iter()
                .flatten()
                .filter(|fence| {
                    fence.account_id == account && fence.observed_at_ms == origin.evidence_at
                })
                .collect();
            return !matching.is_empty()
                && matching.iter().all(|fence| {
                    block_cleared(fence, reading.as_ref(), self.now_ms, &policy).is_some()
                });
        }
        // Refused logins and a login's blocked models are cleared in the store
        // by a reading, which looks at every report of the login.
        matches!(origin.kind.as_str(), "provider" | "route" | "size")
            && match (origin.quota_windows(), origin.model.as_deref()) {
                (QuotaWindows::Model, Some(model)) => block_recovery::model_has_room(
                    &self.quota,
                    account,
                    (&origin.provider, model),
                    origin.evidence_at,
                    self.now_ms,
                    &policy,
                    self.config.quota_model_pools_ref(),
                ),
                _ => crate::credential_fences::fresh_headroom_after_for_account(
                    &self.quota,
                    account,
                    origin.evidence_at,
                    self.now_ms,
                    &policy,
                ),
            }
    }

    fn probe_fences(&self, provider: &str, model: &str, fences: Vec<Fence>) -> Vec<Fence> {
        fences
            .into_iter()
            .filter(|fence| {
                !self.rechecks.iter().any(|origin| {
                    origin.kind == "account"
                        && origin.applies(provider, &fence.account_id, "", model)
                        && origin.evidence_at == fence.observed_at_ms
                        && self.origin_due(origin, &fence.account_id, model)
                })
            })
            .collect()
    }

    pub(super) fn quota_hold_reset(&self, provider: &str, credential: &str) -> Option<i64> {
        let account =
            crate::credential_fences::credential_account_id(&self.account_ids, credential)?;
        let stored = self
            .fences
            .get(provider)
            .into_iter()
            .flatten()
            .filter_map(|fence| {
                if fence.account_id == account && fence.pool.is_none() {
                    match fence.reset {
                        ResetTime::At(reset) if reset > self.now_ms => Some(reset),
                        _ => None,
                    }
                } else {
                    None
                }
            });
        stored
            .chain(crate::credential_fences::exhausted_quota_reset(
                &self.quota,
                &self.account_ids,
                credential,
                self.now_ms,
                &self.config.allocator_policy(provider),
            ))
            .max()
    }

    /// A stale refusal is a fallback, never a reason to probe while an
    /// unfenced eligible identity in the same payment class can serve.
    pub(super) fn eligible_rows<'a>(
        &self,
        rows: Vec<&'a cortexkit_claustrum_client::ListedCredential>,
        fact: &striatum_core::ModelFact,
    ) -> Vec<&'a cortexkit_claustrum_client::ListedCredential> {
        let rows: Vec<_> = rows
            .into_iter()
            .filter(|row| self.eligible(row, fact))
            .collect();
        rows
    }

    #[cfg(test)]
    pub(super) fn usable(
        &self,
        row: &cortexkit_claustrum_client::ListedCredential,
        fact: &striatum_core::ModelFact,
    ) -> bool {
        self.admitted_on_credits(row, fact, false).is_some()
    }

    /// Whether the allocator would admit this login for new work, looking at it
    /// alone when `only` is set, and if so whether it would draw bought credits.
    fn admitted_on_credits(
        &self,
        row: &cortexkit_claustrum_client::ListedCredential,
        fact: &striatum_core::ModelFact,
        only: bool,
    ) -> Option<bool> {
        if !self.eligible(row, fact) {
            return None;
        }
        let specs = &self.config.compiled_routing_policy().subscription;
        let key = fact.route_id().capacity().legacy_capacity_key();
        let borrowed = self.catalog.targets.contains_key(&fact.provider_id);
        let covered = |row: &cortexkit_claustrum_client::ListedCredential| {
            crate::plan_coverage::row_plan_covered(specs, &key, row, borrowed)
        };
        let rows = self
            .credentials
            .listed_credentials()
            .iter()
            .filter(|other| {
                (!only || other.id == row.id)
                    && covered(other) == covered(row)
                    && self.eligible(other, fact)
                    && crate::broca_credentials::credential_serves_fact(
                        other,
                        fact,
                        &self.catalog.auth,
                        &self.credentials,
                    )
            })
            .collect();
        let roster = self.roster(
            self.eligible_rows(rows, fact)
                .into_iter()
                .map(|other| self.view(other, fact))
                .collect(),
        );
        let fences = self
            .fences
            .get(&fact.provider_id)
            .cloned()
            .unwrap_or_default();
        let decision = striatum_core::accounts::decide_with_context(
            &synthetic_request(&fact.provider_id, &fact.model_id, "class-preflight".into()),
            &AllocatorState {
                roster: Some(roster),
                affinity: None,
                fences: self.probe_fences(&fact.provider_id, &fact.model_id, fences),
                principal_exclusions: Vec::new(),
                admissions: Vec::new(),
                operator_override: None,
                policy: self.config.allocator_policy_ref(&fact.provider_id).clone(),
            },
            self.now_ms,
            &self.allocation_context(&fact.provider_id, &fact.model_id),
        );
        match decision.outcome {
            Outcome::Admit(admission) if admission.account_id == self.account_id(row) => {
                Some(admission.uses_paid_credits)
            }
            _ => None,
        }
    }

    pub(super) fn roster(&self, accounts: Vec<AccountView>) -> Roster {
        let view = self.credentials.listing_version().map(|(view, _)| view);
        Roster {
            view_digest: view.unwrap_or("unavailable").into(),
            fetched_at_ms: self.credentials.listing_usable_from().unwrap_or(0) as i64,
            accounts,
        }
    }

    pub(super) fn roster_for(
        &self,
        provider: &str,
        model: &str,
        priced_per_token: bool,
    ) -> RosterBuild {
        let mut roster = self
            .roster_and_fences_for(provider, model, priced_per_token)
            .0;
        self.avoid_transient_accounts(&mut roster, provider, model);
        roster
    }

    /// A new conversation has no cache to preserve, so it avoids accounts that
    /// are paused after a transient error while another one is open.
    fn avoid_transient_accounts(&self, build: &mut RosterBuild, provider: &str, model: &str) {
        let paused = self.transient_pauses(build, provider, model);
        build.skip_route_fenced(&paused);
    }

    /// The accounts that a new conversation avoids because they are paused
    /// after a transient error, each with the end of its pause. None when every
    /// account is: the request then needs the one that is tried first. A
    /// blocked credential doesn't hide an unblocked sibling credential.
    pub(super) fn transient_pauses(
        &self,
        roster: &RosterBuild,
        provider: &str,
        model: &str,
    ) -> BTreeMap<String, i64> {
        let accounts = self.accounts_fenced_by(&self.transient_route_fences, provider, model);
        let fenced = |account: &AccountView| {
            accounts.contains_key(&account.account_id)
                && account.credentials.iter().all(|credential| {
                    self.rechecks.iter().any(|origin| {
                        origin.kind == "transient_route"
                            && origin.applies(
                                provider,
                                &account.account_id,
                                &credential.credential_id,
                                model,
                            )
                            && !self.origin_due(origin, &account.account_id, model)
                    })
                })
        };
        let views = roster.roster.iter().flat_map(|roster| &roster.accounts);
        if views.clone().all(&fenced) {
            return BTreeMap::new();
        }
        views
            .filter(|view| fenced(view))
            .map(|view| (view.account_id.clone(), accounts[&view.account_id]))
            .collect()
    }

    /// The roster that the choice of a model sees for one route, and accounts
    /// temporarily excluded by its applicable evidence, each with the next
    /// permitted recheck time.
    pub(super) fn roster_and_fences_for(
        &self,
        provider: &str,
        model: &str,
        priced_per_token: bool,
    ) -> (RosterBuild, BTreeMap<String, i64>) {
        self.shared_roster(provider, model, priced_per_token, || {
            let (mut roster, mut fenced) = self.build_route_roster(
                provider,
                model,
                priced_per_token,
                false,
                RosterPayment::Ordinary,
                self.selection_limits_payment(provider, model),
            );
            roster.skip_route_fenced(&fenced);
            fenced.extend(self.skip_limited_logins(&mut roster, provider, model));
            (roster, fenced)
        })
    }

    /// Admission applies the condition gate after the decision's tier, size,
    /// and offered-account restrictions, so it can explain what made it empty.
    pub(super) fn roster_before_login_conditions(
        &self,
        provider: &str,
        model: &str,
        priced_per_token: bool,
        project_nonpayable: bool,
    ) -> (RosterBuild, BTreeMap<String, i64>) {
        self.roster_before_login_conditions_for_payment(
            provider,
            model,
            priced_per_token,
            RosterPayment::Ordinary,
            project_nonpayable,
        )
    }

    pub(super) fn roster_before_login_conditions_for_payment(
        &self,
        provider: &str,
        model: &str,
        priced_per_token: bool,
        payment: RosterPayment<'_>,
        project_nonpayable: bool,
    ) -> (RosterBuild, BTreeMap<String, i64>) {
        self.build_route_roster(
            provider,
            model,
            priced_per_token,
            true,
            payment,
            project_nonpayable,
        )
    }

    fn indexed_quota_continuation_class(
        &self,
        fact: &striatum_core::ModelFact,
        priced_per_token: bool,
        input: &continuation::Inputs,
    ) -> Option<IndexedRouteClass> {
        use striatum_core::accounts::AllowedAccountClass::PricedPerTokenOnly;

        // A newly usable plan can change the class for new work, not for an
        // admitted run. Keep the saved class out of the ordinary class cache.
        let (subscription, stored_class) = input.payment_class()?;
        let metered_only = priced_per_token || stored_class == PricedPerTokenOnly;
        let rows = self.credentials.listed_credentials();
        let indices = self
            .serving_index
            .fact(
                &self.config,
                &self.credentials,
                fact,
                &self.catalog.auth,
                &self.catalog.targets,
            )
            .selection
            .iter()
            .filter(|serving| {
                serving.covered == subscription
                    && (!priced_per_token || !serving.covered)
                    && (!metered_only || serving.metered)
                    && rows[serving.index].auth_method.as_deref()
                        == Some(input.auth_method.as_str())
            })
            .map(|serving| serving.index)
            .collect();
        Some(IndexedRouteClass {
            indices,
            subscription,
        })
    }

    fn billing_continuation_rows(
        &self,
        fact: &striatum_core::ModelFact,
        priced_per_token: bool,
    ) -> Vec<&cortexkit_claustrum_client::ListedCredential> {
        // The run has already chosen its payment class. A plan with room must
        // not displace its paid keys, and this result must not populate the
        // cache that chooses between classes for ordinary admissions.
        let rows = self.credentials.listed_credentials();
        self.serving_index
            .fact(
                &self.config,
                &self.credentials,
                fact,
                &self.catalog.auth,
                &self.catalog.targets,
            )
            .selection
            .iter()
            .filter_map(|serving| {
                let row = &rows[serving.index];
                (!serving.covered
                    && row.auth_method.as_deref() == Some("apikey")
                    && (!priced_per_token || serving.metered))
                    .then_some(row)
            })
            .collect()
    }

    fn build_route_roster(
        &self,
        provider: &str,
        model: &str,
        priced_per_token: bool,
        include_conditioned: bool,
        payment: RosterPayment<'_>,
        project_nonpayable: bool,
    ) -> (RosterBuild, BTreeMap<String, i64>) {
        let (roster, fenced, _) = self.build_route_roster_with_class(
            provider,
            model,
            priced_per_token,
            include_conditioned,
            payment,
            project_nonpayable,
        );
        (roster, fenced)
    }

    pub(super) fn build_route_roster_with_class(
        &self,
        provider: &str,
        model: &str,
        priced_per_token: bool,
        include_conditioned: bool,
        payment: RosterPayment<'_>,
        project_nonpayable: bool,
    ) -> (
        RosterBuild,
        BTreeMap<String, i64>,
        Option<IndexedRouteClass>,
    ) {
        self.build_roster_for_fact(
            self.fact_for(provider, model),
            provider,
            model,
            priced_per_token,
            include_conditioned,
            payment,
            project_nonpayable,
        )
    }

    pub(super) fn build_roster_for_fact(
        &self,
        fact: Option<&striatum_core::ModelFact>,
        provider: &str,
        model: &str,
        priced_per_token: bool,
        include_conditioned: bool,
        payment: RosterPayment<'_>,
        project_nonpayable: bool,
    ) -> (
        RosterBuild,
        BTreeMap<String, i64>,
        Option<IndexedRouteClass>,
    ) {
        let restricted = matches!(payment, RosterPayment::NothingExtra);
        let covered = fact
            .filter(|_| restricted)
            .map(|fact| self.nothing_extra_allocation_class(fact, priced_per_token));
        let fenced = self.route_fenced_accounts(provider, model);
        let class = fact.and_then(|fact| match &payment {
            _ if project_nonpayable && !restricted => {
                Some(self.indexed_nonpayable_class(fact, priced_per_token))
            }
            RosterPayment::Ordinary | RosterPayment::NothingExtra => {
                Some(self.indexed_class(fact, priced_per_token))
            }
            RosterPayment::QuotaContinuation(input) => {
                self.indexed_quota_continuation_class(fact, priced_per_token, input)
            }
            RosterPayment::BillingContinuation => None,
        });
        let mut skipped = BTreeMap::new();
        let mut accounts: BTreeMap<String, AccountView> = BTreeMap::new();
        if let Some(fact) = fact {
            let rows = match &class {
                Some(original) => original.reborrow(self).rows,
                None if matches!(payment, RosterPayment::BillingContinuation) => {
                    self.billing_continuation_rows(fact, priced_per_token)
                }
                _ => Vec::new(),
            };
            let covered_rows = covered.iter().flat_map(|class| class.rows.iter().copied());
            let covered_ids: BTreeSet<_> = covered_rows.clone().map(|row| &row.id).collect();
            // Keep the ordinary fallback for diagnostics until the allocator
            // knows which credentials this request may use. A covered login
            // that the runner did not offer cannot stand in for a metered one.
            let rows = covered_rows.map(|row| (row, true)).chain(
                rows.into_iter()
                    .filter(|row| !covered_ids.contains(&row.id))
                    .map(|row| (row, false)),
            );
            for (row, _) in rows.filter(|(row, covered)| {
                (!project_nonpayable
                    || restricted
                    || self.payable_bought_credit(row, fact).is_none())
                    && (include_conditioned || *covered || row.condition.is_none())
                    && if *covered {
                        // Keep existing blocks so the allowance check can name
                        // the provider's reset without reserving a probe.
                        !self.withheld_credit.contains_key(&row.id)
                            && self.service_tier_allows(fact.route_id().capacity(), &row.id)
                    } else {
                        self.eligible_without_login_condition(row, fact)
                    }
            }) {
                let mut view = self.view(row, fact);
                if restricted && (row.state != "active" || row.condition.is_some()) {
                    view.credentials[0].needs_reauth = true;
                }
                if let Some(until) = fenced.get(&view.account_id).filter(|_| !restricted) {
                    skipped.insert(view.account_id.clone(), *until);
                }
                if let Some(existing) = accounts.get_mut(&view.account_id) {
                    existing.credentials.extend(view.credentials);
                } else {
                    accounts.insert(view.account_id.clone(), view);
                }
            }
        }
        (
            RosterBuild {
                roster: Some(self.roster(accounts.into_values().collect())),
                // Recorded only when true, so stored decisions for subscription
                // rosters keep their earlier shape.
                context: if priced_per_token {
                    json!({"provider": provider, "account_classes": true, "priced_per_token": true})
                } else {
                    json!({"provider": provider, "account_classes": true})
                },
            },
            skipped,
            if restricted { None } else { class },
        )
    }

    pub(super) fn filter_login_conditions(
        &self,
        build: &mut RosterBuild,
        offered: impl Fn(&str, &str) -> bool,
    ) -> Option<LoginConditions> {
        let marked: BTreeMap<_, _> = self
            .credentials
            .listed_credentials()
            .iter()
            .filter_map(|row| Some((row.id.as_str(), row.condition.as_ref()?)))
            .collect();
        if marked.is_empty() {
            return None;
        }
        let mut conditions = LoginConditions::default();
        let mut has_unmarked = false;
        let roster = build.roster.as_mut()?;
        for account in &mut roster.accounts {
            account.credentials.retain(|credential| {
                let id = &credential.credential_id;
                let condition = marked.get(id.as_str());
                if offered(&account.account_id, id) {
                    if let Some(condition) = condition {
                        conditions.credential_ids.insert(id.clone());
                        conditions.reasons.insert(condition.reason.clone());
                    } else {
                        has_unmarked = true;
                    }
                }
                condition.is_none()
            });
        }
        roster
            .accounts
            .retain(|account| !account.credentials.is_empty());
        (!has_unmarked && !conditions.credential_ids.is_empty()).then_some(conditions)
    }

    pub(crate) fn login_condition_detail(
        &self,
        provider: &str,
        model: &str,
        priced: bool,
    ) -> Option<LoginConditions> {
        if !self
            .credentials
            .listed_credentials()
            .iter()
            .any(|row| row.condition.is_some())
        {
            return None;
        }
        let (mut roster, fenced) =
            self.roster_before_login_conditions(provider, model, priced, false);
        if !fenced.is_empty() {
            return None;
        }
        self.filter_login_conditions(&mut roster, |_, _| true)
    }

    /// Accounts closed by a shared quota route fence or an account-wide backoff
    /// observation, each with its deadline. Credential-scoped route backoffs
    /// reach admission so its atomic probe check can judge the exact credential;
    /// the choice of a model leaves out some of them by itself (see
    /// [`limit_blocks`]).
    pub(super) fn route_fenced_accounts(
        &self,
        provider: &str,
        model: &str,
    ) -> BTreeMap<String, i64> {
        // A refusal probe must reach admission to claim its single-request
        // reservation. A quota route fence must not hide that same probe;
        // allocator quota blocks and observation backoffs still apply.
        let mut fenced = BTreeMap::new();
        for origin in self
            .rechecks
            .iter()
            .filter(|origin| matches!(origin.kind.as_str(), "account_route" | "observation"))
        {
            let account = origin.account_id.clone().or_else(|| {
                origin.credential_id.as_ref().and_then(|id| {
                    crate::credential_fences::credential_account_id(&self.account_ids, id)
                })
            });
            let Some(account) = account else { continue };
            if origin.applies(
                provider,
                &account,
                origin.credential_id.as_deref().unwrap_or(""),
                model,
            ) && !self.origin_due(origin, &account, model)
            {
                let until = self
                    .recheck_hint(origin, &account, model)
                    .max(self.now_ms + 1);
                fenced
                    .entry(account)
                    .and_modify(|at: &mut i64| *at = (*at).max(until))
                    .or_insert(until);
            }
        }
        fenced
    }

    fn accounts_fenced_by(
        &self,
        fences: &[striatum_store::AccountRouteFence],
        provider: &str,
        model: &str,
    ) -> BTreeMap<String, i64> {
        let mut fenced: BTreeMap<String, i64> = BTreeMap::new();
        for fence in fences
            .iter()
            .filter(|fence| fence.provider == provider && fence.model == model)
        {
            let account = self
                .credentials
                .listed_credentials()
                .iter()
                .find(|row| row.id == fence.credential_id)
                .map(|row| self.account_id(row).to_owned())
                .unwrap_or_else(|| fence.credential_id.clone());
            if let Some(origin) = self.rechecks.iter().find(|origin| {
                origin.kind == "transient_route"
                    && origin.applies(provider, &account, &fence.credential_id, model)
            }) {
                if !self.origin_due(origin, &account, model) {
                    let until = fenced
                        .entry(account)
                        .or_insert(origin.due_at().max(self.now_ms + 1));
                    *until = (*until).max(origin.due_at().max(self.now_ms + 1));
                }
            }
        }
        fenced
    }

    fn route_fence_reset(&self, provider: &str, model: &str, priced: bool) -> Option<i64> {
        self.shared_fence_reset(provider, model, priced, || {
            let (roster, fenced) = self.roster_and_fences_for(provider, model, priced);
            if roster
                .roster
                .as_ref()
                .is_none_or(|roster| roster.accounts.is_empty())
            {
                fenced.values().min().copied()
            } else {
                None
            }
        })
    }

    pub(super) fn method(&self, credential: &str) -> &str {
        if self.media_route {
            return self
                .credentials
                .listed_credentials()
                .iter()
                .find(|row| row.id == credential)
                .map(|row| {
                    row.refresh_adapter
                        .as_deref()
                        .unwrap_or(&row.credential_type)
                })
                .unwrap_or("unknown");
        }
        self.credentials
            .listed_credentials()
            .iter()
            .find(|row| row.id == credential)
            .and_then(|row| row.auth_method.as_deref())
            .unwrap_or("unknown")
    }

    pub(crate) fn probe(
        &self,
        provider: &str,
        model: &str,
        priced: bool,
        hold_ok: bool,
        wait: Option<u64>,
        conversation: &str,
    ) -> Decision {
        self.probe_with_policy(
            provider,
            model,
            priced,
            hold_ok,
            wait,
            conversation,
            self.config.allocator_policy_ref(provider).clone(),
        )
    }

    /// Probe each roster account independently, without an affinity lookup or a
    /// reservation. A blocked sibling must not prevent an otherwise eligible
    /// account from being returned.
    pub(crate) fn select_eligible_accounts(
        &self,
        provider: &str,
        model: &str,
        priced: bool,
    ) -> Vec<String> {
        self.select_accounts_by_kept_share(provider, model, priced, false)
            .into_iter()
            .map(|(account, _)| account)
            .collect()
    }

    /// Concurrency also needs to know which otherwise eligible accounts a new
    /// automatic choice would leave for chats. A general listing still includes
    /// these accounts because a chat or an operator pin can use them.
    pub(crate) fn select_accounts_by_kept_share(
        &self,
        provider: &str,
        model: &str,
        priced: bool,
        check_keep_free: bool,
    ) -> Vec<(String, bool)> {
        #[cfg(test)]
        SELECT_ELIGIBILITY_PROBES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let kept = if check_keep_free && !priced {
            self.config.pricing().keep_free_percent(provider)
        } else {
            0.0
        };
        self.allocator_eligible_accounts(provider, model, priced, kept, |account| {
            Some(account.account_id.clone())
        })
    }

    fn allocator_eligible_accounts<T>(
        &self,
        provider: &str,
        model: &str,
        priced: bool,
        kept: f64,
        consider: impl Fn(&AccountView) -> Option<T>,
    ) -> Vec<(T, bool)> {
        let Some(roster) = self.roster_for(provider, model, priced).roster else {
            return Vec::new();
        };
        let request = synthetic_request(provider, model, "demand-preflight".into());
        let mut inputs = self.allocation_context(provider, model);
        inputs.hold_ok = Some(false);
        roster
            .accounts
            .iter()
            .filter_map(|account| {
                let result = consider(account)?;
                let mut only = roster.clone();
                only.accounts = vec![account.clone()];
                let state = AllocatorState {
                    roster: Some(only),
                    affinity: None,
                    fences: self.probe_fences(
                        provider,
                        model,
                        self.fences.get(provider).cloned().unwrap_or_default(),
                    ),
                    principal_exclusions: Vec::new(),
                    admissions: Vec::new(),
                    operator_override: None,
                    policy: self.config.allocator_policy_ref(provider).clone(),
                };
                let kept_share = if kept > 0.0 {
                    striatum_core::accounts::decide::probe_cold_account_kept_share(
                        &request,
                        &state,
                        self.now_ms,
                        &inputs,
                        kept,
                    )?
                } else {
                    let decision = striatum_core::accounts::decide_with_context(
                        &request,
                        &state,
                        self.now_ms,
                        &inputs,
                    );
                    if !matches!(decision.outcome, Outcome::Admit(_)) {
                        return None;
                    }
                    false
                };
                Some((result, kept_share))
            })
            .collect()
    }

    pub(super) fn account_tiers_without_quota(
        &self,
        provider: &str,
        model: &str,
    ) -> BTreeSet<Option<String>> {
        self.shared_tiers(provider, model, || {
            self.allocator_eligible_accounts(provider, model, false, 0.0, |account| {
                account.quota.is_none().then(|| {
                    account
                        .credentials
                        .iter()
                        .map(|credential| {
                            self.credentials
                                .listed_credentials()
                                .iter()
                                .find(|row| row.id == credential.credential_id)
                                .and_then(|row| row.plan_tier.clone())
                        })
                        .collect::<Vec<_>>()
                })
            })
            .into_iter()
            .flat_map(|(tiers, _)| tiers)
            .collect()
        })
    }

    /// Inspect the requesting payment class with the allocator's own filters.
    /// A new session has no account affinity and must leave the allocator's
    /// minimum quota headroom intact. Those floors make an account unavailable
    /// just as a confirmed wall does; model selection must not relax them.
    pub(crate) fn blocked_reset(
        &self,
        provider: &str,
        model: &str,
        priced: bool,
    ) -> Option<Option<i64>> {
        self.blocked_account(provider, model, priced)
            .map(|block| block.reset_at_ms)
    }

    pub(crate) fn blocked_account(
        &self,
        provider: &str,
        model: &str,
        priced: bool,
    ) -> Option<AccountBlock> {
        self.shared_block(provider, model, priced, || {
            self.blocked_account_with_policy(
                provider,
                model,
                priced,
                self.config.allocator_policy_ref(provider),
            )
        })
    }

    /// One route's recovery in a fresh [`recovery_view::RecoveryView`]. A caller
    /// reading several routes builds the view once and reads each from it.
    pub(crate) fn account_recovery_with_keep_free(
        &self,
        provider: &str,
        model: &str,
        priced: bool,
        keep_free: f64,
    ) -> Option<AccountBlock> {
        self.recovery_view()
            .account_recovery(provider, model, priced, keep_free)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn probe_with_policy(
        &self,
        provider: &str,
        model: &str,
        priced: bool,
        hold_ok: bool,
        wait: Option<u64>,
        conversation: &str,
        policy: AllocatorPolicy,
    ) -> Decision {
        self.probe_with_policy_for(
            provider,
            model,
            priced,
            hold_ok,
            wait,
            conversation,
            policy,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn probe_with_policy_for(
        &self,
        provider: &str,
        model: &str,
        priced: bool,
        hold_ok: bool,
        wait: Option<u64>,
        conversation: &str,
        mut policy: AllocatorPolicy,
        admission: Option<(&AccountForParams, &str)>,
    ) -> Decision {
        let mut request = admission.map_or_else(
            || synthetic_request(provider, model, conversation.into()),
            |(params, _)| params.request(conversation, false),
        );
        if let Some(wait) = wait {
            request.hold_wait_max_s = wait;
        }
        let mut inputs = self.allocation_context(provider, model);
        inputs.hold_ok = Some(hold_ok);
        inputs.project_nonpayable |=
            admission.is_some_and(|(params, _)| params.decision.project_nonpayable());
        // A continuation spends its existing prompt cache. Reuse affinity's
        // fence checks, retaining a healthy account even when quota readings are
        // missing or stale, rather than making a cold choice.
        let affinity = self.continuation_credential.as_ref().and_then(|id| {
            let row = self
                .credentials
                .listed_credentials()
                .iter()
                .find(|row| row.id == *id)?;
            policy.strategy = AccountStrategy::Sticky;
            Some(ConversationAffinity {
                pin_id: String::new(),
                account_id: self.account_id(row).to_owned(),
                credential_id: row.id.clone(),
                affinity_model: model.into(),
                pin_generation: 1,
                expires_at_ms: i64::MAX,
                lease_active: true,
            })
        });
        inputs.mid_run = affinity.is_some();
        // The allocator has to know of a paused account that will serve again:
        // it waits for that account's free quota instead of paying credit.
        let (open, mut paused) = if inputs.project_nonpayable {
            let (mut roster, mut fenced) = self.build_route_roster(
                provider,
                model,
                priced,
                false,
                RosterPayment::Ordinary,
                true,
            );
            roster.skip_route_fenced(&fenced);
            fenced.extend(self.skip_limited_logins(&mut roster, provider, model));
            (roster, fenced)
        } else {
            self.roster_and_fences_for(provider, model, priced)
        };
        let mut roster = if inputs.project_nonpayable {
            let mut roster = open.clone();
            self.avoid_transient_accounts(&mut roster, provider, model);
            roster
        } else {
            self.roster_for(provider, model, priced)
        };
        if !paused.is_empty() {
            // An account behind a reported limit isn't paused: another one goes
            // on to its bought credit meanwhile, as it does in the admission.
            let fenced = self.route_fenced_accounts(provider, model);
            paused.retain(|account, _| fenced.contains_key(account));
        }
        let fenced = !paused.is_empty();
        paused.extend(self.transient_pauses(&open, provider, model));
        if !paused.is_empty()
            && roster
                .roster
                .as_ref()
                .is_some_and(|roster| !roster.accounts.is_empty())
        {
            roster = if fenced {
                let mut all = self
                    .build_route_roster(
                        provider,
                        model,
                        priced,
                        false,
                        RosterPayment::Ordinary,
                        inputs.project_nonpayable,
                    )
                    .0;
                self.skip_limited_logins(&mut all, provider, model);
                all
            } else {
                open
            };
            inputs.route_fenced.extend(paused.keys().cloned());
            inputs.pauses = paused;
        }
        if let Some((params, credential)) = admission {
            self.restrict_size(
                &mut roster,
                provider,
                model,
                params
                    .request_input_tokens
                    .unwrap_or_else(|| params.initial_input_bytes.div_ceil(4)),
            );
            if let Some(roster) = &mut roster.roster {
                for account in &mut roster.accounts {
                    account
                        .credentials
                        .retain(|row| row.credential_id == credential);
                }
                roster
                    .accounts
                    .retain(|account| !account.credentials.is_empty());
            }
        }
        striatum_core::accounts::decide_with_context(
            &request,
            &AllocatorState {
                roster: roster.roster,
                affinity,
                fences: self.probe_fences(
                    provider,
                    model,
                    self.fences.get(provider).cloned().unwrap_or_default(),
                ),
                principal_exclusions: Vec::new(),
                admissions: Vec::new(),
                operator_override: None,
                policy,
            },
            self.now_ms,
            &inputs,
        )
    }

    pub(crate) fn refusal_mark(
        &self,
        fact: &striatum_core::ModelFact,
        priced: bool,
    ) -> Option<striatum_core::CredentialRefusalMark> {
        if !self.credentials.listed_credentials().iter().any(|row| {
            crate::broca_credentials::credential_serves_fact(
                row,
                fact,
                &self.catalog.auth,
                &self.credentials,
            )
        }) {
            return None;
        }
        let class = self.static_credential_class(fact, priced);
        if class.rows.iter().any(|row| self.eligible(row, fact)) {
            return None;
        }
        if let Some(detail) = self.login_condition_detail(&fact.provider_id, &fact.model_id, priced)
        {
            return Some(striatum_core::CredentialRefusalMark {
                reason: "login_condition",
                credential_ids: detail.credential_ids.into_iter().collect(),
            });
        }
        let refused: Vec<_> = class.rows.iter().map(|row| row.id.clone()).collect();
        let reason = if !refused.is_empty()
            && class.rows.iter().all(|row| {
                self.refusals.iter().any(|refusal| {
                    refusal.provider_id == fact.provider_id && refusal.credential_id == row.id
                })
            }) {
            crate::credential_fences::rejection_reason(&self.refusals, &fact.provider_id, &refused)
        } else {
            "no_eligible_account"
        };
        Some(striatum_core::CredentialRefusalMark {
            reason,
            credential_ids: refused,
        })
    }

    pub(crate) fn apply_eligibility<'a>(
        &self,
        snapshot: &mut striatum_core::ModelRouteStateSnapshot,
        facts: impl IntoIterator<Item = &'a striatum_core::ModelFact>,
        priced: bool,
        defer_pool_pin: bool,
    ) {
        for fact in facts {
            let route = fact.route_id();
            let capacity = *route.capacity();
            if !priced {
                if let Some(pool) = snapshot
                    .capacity_state_mut(capacity)
                    .and_then(|state| state.subscription_pool.as_mut())
                    .filter(|pool| {
                        pool.free_before_reset
                            .as_ref()
                            .is_some_and(|pace| pace.has_surplus_reading(pool.now_ms))
                    })
                {
                    let tiers = self.account_tiers_without_quota(&fact.provider_id, &fact.model_id);
                    if !tiers.is_empty() {
                        std::sync::Arc::make_mut(pool)
                            .free_before_reset
                            .as_mut()
                            .unwrap()
                            .unobserved_tiers
                            .extend(tiers);
                    }
                }
            }
            if defer_pool_pin && self.catalog.targets.contains_key(&fact.provider_id) {
                continue;
            }
            let mark = self.shared_mark(fact, priced, || self.refusal_mark(fact, priced));
            if let Some(mark) = mark {
                snapshot
                    .by_capacity
                    .entry(capacity.to_owned_id())
                    .or_default()
                    .credential_refusal = Some(mark);
            }
        }
    }

    /// Legacy selection needs request-local account walls because it does not run
    /// allocator preflight. V1 must keep these walls at account preflight: a
    /// capacity wall would hide an adequate route and lose `accounts_blocked`
    /// and the reset that lets the caller wait.
    ///
    /// Every wall reads as a used-up quota in the snapshot. Returned are the
    /// capacity keys of the models that are only away for a moment, as
    /// [`Self::pauses_briefly`] says.
    pub(crate) fn apply_legacy_route_fences<'a>(
        &self,
        snapshot: &mut striatum_core::ModelRouteStateSnapshot,
        facts: impl IntoIterator<Item = &'a striatum_core::ModelFact>,
        priced: bool,
        defer_pool_pin: bool,
    ) -> std::collections::HashSet<striatum_core::CapacityId> {
        let mut pausing = std::collections::HashSet::new();
        for fact in facts {
            if defer_pool_pin && self.catalog.targets.contains_key(&fact.provider_id) {
                continue;
            }
            let route = fact.route_id();
            let capacity = route.capacity();
            let block = self.blocked_account(&fact.provider_id, &fact.model_id, priced);
            if block
                .as_ref()
                .is_some_and(|block| self.pauses_briefly(fact, block, priced))
            {
                pausing.insert(capacity.to_owned_id());
            }
            if let Some(reset) = block
                .and_then(|block| block.reset_at_ms)
                .or_else(|| self.route_fence_reset(&fact.provider_id, &fact.model_id, priced))
            {
                let state = snapshot
                    .by_capacity
                    .entry(capacity.to_owned_id())
                    .or_default();
                state.quota_exhausted_until =
                    Some(state.quota_exhausted_until.unwrap_or(0.0).max(reset as f64));
                state.quota_pressure = Some(1.0);
            }
        }
        pausing
    }

    #[cfg(test)]
    pub(crate) fn launch_credential(
        &self,
        provider: &str,
        model: &str,
        priced: bool,
    ) -> Result<String, LaunchRefusal> {
        match self
            .probe(provider, model, priced, false, None, "launch-preflight")
            .outcome
        {
            Outcome::Admit(admission) => Ok(admission.credential_id),
            // Selection scored this route as admissible; refusing it now
            // means its evidence changed or another request took its probe
            // since. Return a retry time, as when another request
            // takes the probe first.
            _ => Err(LaunchRefusal::Lost {
                retry_at: self
                    .blocked_reset(provider, model, priced)
                    .flatten()
                    .unwrap_or(self.now_ms.saturating_add(120_000)),
            }),
        }
    }

    /// A legacy send has no later account admission. Claim its selected
    /// origins here, or fail closed when the runner cannot pin the credential
    /// needed for a due account-local probe. Route/provider probes need no
    /// pin. A probe that another request holds, or that is not due yet, is a
    /// timed refusal, so the caller can try another route or wait.
    ///
    /// On success the answer is the credential the launch must pin, or
    /// `None` when it needs no pin. That is decided on the state the claim
    /// decided on, never on this context's older read: a block recorded on
    /// another login since the read still requires the pin, so the send
    /// cannot land on the blocked login.
    #[cfg(test)]
    pub(crate) fn claim_launch_credential(
        &self,
        store: &SqliteRouteStateStore,
        provider: &str,
        model: &str,
        priced: bool,
        pinnable: bool,
        owner: Option<&str>,
    ) -> Result<Option<String>, LaunchRefusal> {
        // Whether anything needs claiming, and which branch claims it, is
        // decided on the current published state, which holds every block
        // committed since this context was read.
        let current = crate::account_state::published(store, self.now_ms)
            .and_then(|published| published.fence_rechecks())
            .map_err(LaunchRefusal::store)?;
        #[cfg(test)]
        run_hook(&self.probe_scope, store, HookPoint::LaunchCommand);
        let account_scoped = |origin: &striatum_store::FenceRecheck| {
            origin.provider == provider
                && origin.model.as_deref().is_none_or(|named| named == model)
                && (origin.account_id.is_some() || origin.credential_id.is_some())
                && origin.principal.is_none()
                && origin.size_class.is_none()
        };
        if !self.needs_credential_pin_with(&current, provider, model)
            && !current.iter().any(|origin| {
                origin.provider == provider
                    && origin.model.as_deref().is_none_or(|named| named == model)
            })
        {
            return Ok(None);
        }
        if !pinnable && !current.iter().any(account_scoped) {
            // The login this context would launch on. Only an account block
            // that applies to it stops this launch; another login's block
            // does not. Without one, any account block on the provider does.
            let launch = self
                .launch_credential(provider, model, priced)
                .ok()
                .map(|credential| {
                    let account = crate::credential_fences::credential_account_id(
                        &self.account_ids,
                        &credential,
                    )
                    .unwrap_or_else(|| credential.clone());
                    (account, credential)
                });
            let context = self.clone();
            let owned_provider = provider.to_owned();
            let owned_model = model.to_owned();
            let owned_owner = owner.map(str::to_owned);
            let release_at = context.now_ms;
            let granted = crate::account_writer::repair(store, move |tx| {
                tx.release_expired(release_at)?;
                let provider = owned_provider.as_str();
                let model = owned_model.as_str();
                let owner = owned_owner.as_deref();

                let all = tx.fence_rechecks()?;
                let fences = load_fences(&*tx, provider)?;
                tx.check_decision_inputs(&[provider, ""])?;
                // An account block recorded since the branch was chosen on
                // the login this launch uses: this runner cannot pin its
                // credential, so it waits for it.
                let scoped: Vec<_> = all
                    .iter()
                    .filter(|origin| {
                        origin.provider == provider
                            && origin.model.as_deref().is_none_or(|named| named == model)
                            && (origin.account_id.is_some() || origin.credential_id.is_some())
                            && origin.principal.is_none()
                            && origin.size_class.is_none()
                    })
                    .filter(|origin| match &launch {
                        Some((account, credential)) => {
                            context.origin_applies_with(
                                &fences, origin, provider, account, credential, model,
                            ) && !context.origin_recovered(origin, account)
                        }
                        None => true,
                    })
                    .cloned()
                    .collect();
                if !scoped.is_empty() {
                    return Ok(Some(lost_probe_retry_at(
                        &scoped,
                        owner.or(context.probe_owner.as_deref()),
                        context.now_ms,
                    )));
                }
                let origins: Vec<_> = all
                    .into_iter()
                    .filter(|origin| {
                        origin.account_id.is_none()
                            && origin.credential_id.is_none()
                            && origin.principal.is_none()
                            && origin.size_class.is_none()
                            && origin.applies(provider, "", "", model)
                    })
                    .collect();
                let granted = tx.grant_fence_rechecks(
                    &origins,
                    context.now_ms,
                    owner.or(context.probe_owner.as_deref()),
                )?;
                Ok((!granted).then(|| {
                    lost_probe_retry_at(
                        &origins,
                        owner.or(context.probe_owner.as_deref()),
                        context.now_ms,
                    )
                }))
            })
            .map_err(LaunchRefusal::store)?;
            return match granted {
                None => Ok(None),
                Some(retry_at) => Err(LaunchRefusal::Lost { retry_at }),
            };
        }
        let credential = self.launch_credential(provider, model, priced)?;
        let account =
            crate::credential_fences::credential_account_id(&self.account_ids, &credential)
                .unwrap_or_else(|| credential.clone());
        let context = self.clone();
        let owned_provider = provider.to_owned();
        let owned_model = model.to_owned();
        let owned_owner = owner.map(str::to_owned);
        let owned_credential = credential.clone();
        let release_at = context.now_ms;
        let claimed = crate::account_writer::repair(store, move |tx| {
            tx.release_expired(release_at)?;
            let provider = owned_provider.as_str();
            let model = owned_model.as_str();
            // The claim is made for this owner, or for the selection's probe
            // owner when it names none; a probe clock (`fence_recheck` row) that owner
            // already claimed counts as its own claim.
            let owner = owned_owner.as_deref().or(context.probe_owner.as_deref());
            let credential = owned_credential.clone();
            // The command's own fences, not the context's (see bind).
            let fences = load_fences(&*tx, provider)?;
            let all = tx.fence_rechecks()?;
            // Whether the launch must pin its credential, on the clocks this
            // command decides on.
            let pin = context.needs_credential_pin_with(&all, provider, model);
            let mut origins: Vec<_> = all
                .into_iter()
                .filter(|origin| {
                    context.origin_applies_with(
                        &fences,
                        origin,
                        provider,
                        &account,
                        &credential,
                        model,
                    ) && !context.origin_recovered(origin, &account)
                })
                .collect();
            tx.check_decision_inputs(&[provider, ""])?;
            let due = |origin: &striatum_store::FenceRecheck| {
                context.origin_due(origin, &account, model)
                    || owner.is_some() && origin.claim_owner.as_deref() == owner
            };
            // Use the store's current group of quota recheck clocks. `origin_due`
            // uses the earlier context snapshot and can treat a newly recorded
            // quota clock as due.
            let clock_due = |origin: &striatum_store::FenceRecheck| {
                if origin.quota {
                    striatum_store::FenceRecheck::quota_group_due(
                        origins.iter().filter(|other| other.quota),
                        context.now_ms,
                        owner,
                    )
                } else {
                    origin.due_at() <= context.now_ms
                        || context.legacy_billing_credit_probe(origin)
                        || owner.is_some() && origin.claim_owner.as_deref() == owner
                }
            };
            // Only a due account probe needs a runner that pins its
            // credential; a block that is not due yet is waited for, as by a
            // pinning runner.
            if !pinnable
                && origins.iter().any(|origin| {
                    (origin.account_id.is_some() || origin.credential_id.is_some())
                        && due(origin)
                        && clock_due(origin)
                })
            {
                return Ok(Err(LaunchRefusal::Refused {
                    code: "no_eligible_account".into(),
                    message: format!(
                        "{}: a probe requires a credential-pinning runner",
                        make_capacity_key(provider, model)
                    ),
                }));
            }
            context.mark_early_billing_probes(&mut origins);
            let lost = || LaunchRefusal::Lost {
                retry_at: lost_probe_retry_at(&origins, owner, context.now_ms),
            };
            if !origins.iter().all(due) {
                return Ok(Err(lost()));
            }
            Ok(
                if tx.grant_fence_rechecks(&origins, context.now_ms, owner)? {
                    Ok(pin)
                } else {
                    Err(lost())
                },
            )
        })
        .map_err(LaunchRefusal::store)?;
        claimed.map(|pin| pin.then_some(credential))
    }

    /// Whether a launch of `provider`/`model` must pin its credential: an
    /// account-scoped clock among `rechecks` (the clocks a claim decides on,
    /// never only this context's older read), a continuation, or a refusal,
    /// eligibility fact, size refusal or route fence this context read.
    #[cfg(test)]
    fn needs_credential_pin_with(
        &self,
        rechecks: &[striatum_store::FenceRecheck],
        provider: &str,
        model: &str,
    ) -> bool {
        if rechecks.iter().any(|origin| {
            origin.provider == provider
                && origin.principal.is_none()
                && origin.size_class.is_none()
                && origin.model.as_deref().is_none_or(|named| named == model)
                && (origin.account_id.is_some() || origin.credential_id.is_some())
        }) {
            return true;
        }
        self.continuation_credential.is_some()
            || self
                .refusals
                .iter()
                .any(|fact| fact.provider_id == provider)
            || self.eligibility.iter().any(|fact| {
                fact.provider == provider && (fact.model.is_empty() || fact.model == model)
            })
            || self
                .size_refusals
                .iter()
                .any(|fact| fact.provider == provider && fact.model == model)
            || self.route_fences.iter().any(|fence| {
                fence.provider == provider && fence.model == model && fence.until_ms > self.now_ms
            })
    }

    pub(super) fn allocation_context(
        &self,
        provider: &str,
        model: &str,
    ) -> striatum_core::accounts::AllocationContext {
        let mut context = self.shared_allocation(provider, model, || {
            self.find_allocation_context(provider, model)
        });
        context.project_nonpayable = self.selection_limits_payment(provider, model);
        if !self.opened.is_empty() {
            context.last_percent.clone_from(&self.opened.last_percent);
            context.at_limit.clone_from(&self.opened.at_limit);
        }
        context
    }

    fn find_allocation_context(
        &self,
        provider: &str,
        model: &str,
    ) -> striatum_core::accounts::AllocationContext {
        let mut context = striatum_core::accounts::AllocationContext::default();
        for row in self.credentials.listed_credentials() {
            let account = self.account_id(row);
            let mut due = self
                .indexed_origins(provider, account, &row.id, model)
                .filter(|origin| {
                    self.origin_applies(origin, provider, account, &row.id, model)
                        && self.indexed_origin_due(origin, account, model)
                });
            if let Some(first) = due.next() {
                context.credential_probe_notes.insert(
                    row.id.clone(),
                    crate::credential_fences::probe_note(provider, &row.id),
                );
                if self.legacy_billing_credit_probe(first)
                    && due.all(|origin| self.legacy_billing_credit_probe(origin))
                {
                    context.credit_backed_billing_probes.insert(row.id.clone());
                }
            }
        }
        let class = self.fact_for(provider, model);
        if let Some(fact) = class {
            let serving = self.serving_index.fact(
                &self.config,
                &self.credentials,
                fact,
                &self.catalog.auth,
                &self.catalog.targets,
            );
            for row in serving
                .selection
                .iter()
                .map(|row| &self.credentials.listed_credentials()[row.index])
            {
                let account = self.account_id(row);
                let Some(reading) = self
                    .account_readings(row, fact)
                    .max_by_key(|reading| reading.fetched)
                else {
                    continue;
                };
                let entry = &reading.reading.entry;
                if !self.leftover_reading(reading, provider) {
                    add_credit_inputs(&mut context, account, entry);
                } else if open_credit(entry).is_some_and(|credit| credit.spendable) {
                    let left_out = reading.decoded.as_ref().and_then(|entry| {
                        quota_reading_from_entry(
                            entry,
                            account,
                            Some(&make_capacity_key(provider, model)),
                            self.config.quota_model_pools_ref(),
                        )
                    });
                    context.older_credit.insert(account.to_owned(), left_out);
                }
            }
        }
        context
    }

    /// Whether one of these opened accounts serves the model.
    pub(crate) fn serves_with(
        &self,
        fact: &striatum_core::ModelFact,
        priced_per_token: bool,
        opened: &saved_reset::Opened,
    ) -> bool {
        self.class(fact, priced_per_token)
            .rows
            .iter()
            .any(|row| opened.contains(self.account_id(row)))
    }

    pub(super) fn restrict_size(
        &self,
        roster: &mut RosterBuild,
        provider: &str,
        model: &str,
        tokens: u64,
    ) {
        let class = striatum_core::accounts::input_size_class(tokens);
        if let Some(roster) = &mut roster.roster {
            for view in &mut roster.accounts {
                view.credentials.retain(|credential| {
                    self.size_allows(
                        provider,
                        model,
                        &view.account_id,
                        &credential.credential_id,
                        class,
                    )
                });
            }
            roster.accounts.retain(|view| !view.credentials.is_empty());
        }
    }

    pub(super) fn size_allows(
        &self,
        provider: &str,
        model: &str,
        account: &str,
        credential: &str,
        class: u32,
    ) -> bool {
        !self.size_refusals.iter().any(|fact| {
            fact.provider == provider
                && fact.model == model
                && fact.credential_id == credential
                && fact.size_class == class
                && self.rechecks.iter().any(|origin| {
                    matches!(origin.kind.as_str(), "size" | "non_quota_size")
                        && origin.applies(provider, account, credential, model)
                        && origin.size_class == Some(class as i64)
                        && !self.origin_due(origin, account, model)
                })
        })
    }
}

fn add_credit_inputs(
    context: &mut striatum_core::accounts::AllocationContext,
    account: &str,
    entry: &Value,
) {
    let Some(credit) = open_credit(entry) else {
        return;
    };
    add_credit_reading(context, account, entry, credit);
}

fn add_credit_reading(
    context: &mut striatum_core::accounts::AllocationContext,
    account: &str,
    entry: &Value,
    credit: OpenCredit,
) {
    use striatum_core::accounts::CreditReading;
    let read_at = entry
        .get("fetchedAt")
        .and_then(Value::as_str)
        .and_then(striatum_core::quota_extract::parse_rfc3339_ms);
    let marked = ["errorClass", "error", "stale"]
        .iter()
        .any(|mark| entry.get(mark).is_some_and(|value| !value.is_null()));
    match read_at.filter(|_| !marked) {
        Some(observed_at_ms) => {
            context.credits.insert(
                account.to_owned(),
                CreditReading {
                    observed_at_ms,
                    spendable: credit.spendable,
                    prepaid: credit.prepaid,
                },
            );
        }
        None if credit.spendable => {
            context.older_credit.insert(account.to_owned(), None);
        }
        None => {}
    }
}

/// What a reading says about bought credit and paid overage.
#[derive(Default)]
pub(super) struct OpenCredit {
    pub(super) spendable: bool,
    prepaid: bool,
}

pub(super) fn open_credit(entry: &Value) -> Option<OpenCredit> {
    read_credit_pools(entry).0
}

fn read_credit_pools(entry: &Value) -> (Option<OpenCredit>, bool) {
    // A reading may list both credit pools: prepaid `credits` and metered
    // `extra_usage`. Merge them, so their order can't decide the account's
    // reading: it can spend when either pool can, and counts as prepaid when a
    // spendable pool is the prepaid one.
    let mut credit: Option<OpenCredit> = None;
    let mut unreadable_pool = false;
    for pool in entry
        .get("spend")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let pool_id = pool.get("id").and_then(Value::as_str);
        if !matches!(pool_id, Some("extra_usage" | "credits")) {
            continue;
        }
        let Some(remaining) = pool
            .get("remaining")
            .and_then(|value| {
                serde_json::from_value::<striatum_core::quota::SpendBalance>(value.clone()).ok()
            })
            .map(|balance| balance.minor as f64 * 10_f64.powi(-balance.exponent))
            .filter(|amount| amount.is_finite())
        else {
            unreadable_pool = true;
            continue;
        };
        let spendable =
            pool.get("spendable").and_then(Value::as_bool) != Some(false) && remaining > 0.0;
        let prepaid = spendable && pool_id == Some("credits");
        let merged = credit.get_or_insert_with(OpenCredit::default);
        merged.spendable |= spendable;
        merged.prepaid |= prepaid;
    }
    (credit, unreadable_pool)
}

#[cfg(test)]
mod credit_input_tests {
    use super::*;

    #[test]
    fn absent_or_failed_spend_readings_do_not_authorize_credits() {
        let at = 1_800_000_000_000;
        let entry = json!({"fetchedAt":rfc3339(at),"spend":[{"id":"credits","remaining":{"minor":100,"exponent":0,"unit":"credit"}}]});
        for unusable in [
            json!({}),
            json!({"fetchedAt":rfc3339(at)}),
            json!({"fetchedAt":rfc3339(at),"spend":[{"id":"credits","spendable":true}]}),
            json!({"fetchedAt":rfc3339(at),"spend":[{"id":"extra_usage","spendable":true}]}),
            {
                let mut failed = entry.clone();
                failed["errorClass"] = json!("upstream_failed");
                failed
            },
            {
                let mut stale = entry.clone();
                stale["stale"] = json!({"class":"upstream_failed"});
                stale
            },
        ] {
            let mut context = striatum_core::accounts::AllocationContext::default();
            add_credit_inputs(&mut context, "a", &unusable);
            assert!(context.credits.is_empty(), "{unusable}");
        }
        let mut context = striatum_core::accounts::AllocationContext::default();
        add_credit_inputs(&mut context, "a", &entry);
        assert!(context.credits["a"].spendable);
        assert!(context.credits["a"].prepaid, "the credits pool is prepaid");
        assert_eq!(context.credits["a"].observed_at_ms, at);
        let overage = json!({"fetchedAt":rfc3339(at),"spend":[{"id":"extra_usage","remaining":{"minor":100,"exponent":0,"unit":"usd"}}]});
        let mut context = striatum_core::accounts::AllocationContext::default();
        add_credit_inputs(&mut context, "a", &overage);
        assert!(context.credits["a"].spendable);
        assert!(
            !context.credits["a"].prepaid,
            "extra usage is metered overage"
        );
    }

    /// One reading can list both a prepaid `credits` pool and an
    /// `extra_usage` pool. Their order in the reading must not decide whether
    /// the account can spend: any spendable pool makes it spendable, and it is
    /// prepaid when a spendable pool is the prepaid one.
    #[test]
    fn both_credit_pools_in_one_reading_merge_whatever_their_order() {
        let at = 1_800_000_000_000;
        let pool = |id: &str, minor: i64, spendable: bool| json!({"id":id,"spendable":spendable,"remaining":{"minor":minor,"exponent":0,"unit":"usd"}});
        for (pools, spendable, prepaid) in [
            (
                [pool("credits", 100, true), pool("extra_usage", 0, false)],
                true,
                true,
            ),
            (
                [pool("extra_usage", 100, true), pool("credits", 0, true)],
                true,
                false,
            ),
            (
                [pool("extra_usage", 100, true), pool("credits", 100, true)],
                true,
                true,
            ),
            (
                [pool("extra_usage", 0, true), pool("credits", 0, false)],
                false,
                false,
            ),
        ] {
            for reversed in [false, true] {
                let mut pools = pools.to_vec();
                if reversed {
                    pools.reverse();
                }
                let entry = json!({"fetchedAt":rfc3339(at),"spend":pools});
                let mut context = striatum_core::accounts::AllocationContext::default();
                add_credit_inputs(&mut context, "a", &entry);
                assert_eq!(
                    (context.credits["a"].spendable, context.credits["a"].prepaid),
                    (spendable, prepaid),
                    "{entry}"
                );
            }
        }
    }
}

#[cfg(test)]
mod compiled_class_tests;
#[cfg(test)]
mod quota_rejection_tests;
#[cfg(test)]
mod serving_index_tests;
