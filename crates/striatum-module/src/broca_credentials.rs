//! Broca reachability from Claustrum's non-secret credential metadata.
//!
//! `provider_ids` supplies explicit provider membership. When that mapping is
//! empty, exactly one catalog provider named in `serves` supplies membership.
//! A mapped provider with no catalog rows (`anthropic-platform`) borrows the
//! rows of the one catalog provider its credentials' `serves` names; see
//! [`BrocaCredentials::catalog_resolution`].

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    sync::{Arc, Mutex},
};

use cortexkit_causes::Cause;
use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
#[cfg(test)]
use striatum_core::make_route_key;
use striatum_core::model_identity::CapacityLookup;
use striatum_core::{make_capacity_key, CapacityId, ModelFact};

use crate::causes::{self, common};
use crate::health_report::{Area, Concern, Health};
use crate::shared::Shared;

/// The same maximum age as the quota snapshot: a failed poll may keep the last
/// good answer briefly, but cannot assert reachability indefinitely.
const MAX_AGE_MS: u64 = 15 * 60 * 1000;

/// How long new work may still be chosen from the last listing while the vault
/// doesn't answer: as long as the account allocator admits new conversations
/// from it (`AllocatorPolicy::roster_max_age_ms`). An old list can at worst name
/// a login that was removed meanwhile, and the vault then refuses that login's
/// credential. Refusing all work instead would stop the logins still there.
const SELECTION_MAX_AGE_MS: u64 = crate::account_quota::ROSTER_MAX_AGE_MS as u64;

/// No credential maps an explicit-only pool provider, or the listing is unknown.
pub(crate) const EXPLICIT_PROVIDER_CREDENTIAL_UNRESOLVED: &str =
    "explicit_provider_credential_unresolved";

pub(crate) type CredentialAccounts = BTreeMap<String, Option<String>>;

/// Provider membership and documented `login_methods` coverage from one complete
/// fact snapshot. Curated auth restrictions describe only their own row. Build
/// before filtering candidates: a model outside a panel or pick can still
/// establish that its provider limits a sign-in to documented models.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct AuthCatalog {
    pub providers: BTreeSet<String>,
    signins: BTreeMap<String, BTreeSet<String>>,
}

impl<'a> FromIterator<&'a ModelFact> for AuthCatalog {
    fn from_iter<T: IntoIterator<Item = &'a ModelFact>>(facts: T) -> Self {
        let mut catalog = Self::default();
        for fact in facts {
            catalog.providers.insert(fact.provider_id.clone());
            for method in fact
                .auth_methods
                .iter()
                .filter(|_| fact.login_methods_documented)
                .flatten()
                .filter(|method| *method != "apikey")
            {
                catalog
                    .signins
                    .entry(fact.provider_id.clone())
                    .or_default()
                    .insert(method.clone());
            }
        }
        catalog
    }
}

impl std::ops::Deref for AuthCatalog {
    type Target = BTreeSet<String>;
    fn deref(&self) -> &Self::Target {
        &self.providers
    }
}

impl AuthCatalog {
    pub(crate) fn inherit_aliases(&mut self, targets: &BTreeMap<String, String>) {
        for (alias, target) in targets {
            if let Some(methods) = self.signins.get(target).cloned() {
                self.signins.insert(alias.clone(), methods);
            }
        }
    }

    fn allows(&self, fact: &ModelFact, method: Option<&str>) -> bool {
        if method.is_some_and(|method| {
            method != "apikey"
                && self
                    .signins
                    .get(&fact.provider_id)
                    .is_some_and(|methods| methods.contains(method))
        }) && !fact.login_methods_documented
        {
            return false;
        }
        fact.auth_methods.as_ref().is_none_or(|allowed| {
            method.is_some_and(|method| allowed.iter().any(|value| value == method))
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct BrocaCredentials {
    inner: Arc<CredentialData>,
    pub(crate) account_call_log: Arc<crate::account_selection::call_log::RepeatLog>,
    #[cfg(test)]
    pub(crate) spending_key_search: bool,
}

impl BrocaCredentials {
    pub(crate) fn paid_extra_rates(
        &self,
        fact: &striatum_core::ModelFact,
        method: &str,
        tier: Option<&str>,
        input_tokens: u64,
        at_ms: u64,
    ) -> Option<(f64, f64, Option<f64>)> {
        if method.is_empty() || method == "unknown" {
            return None;
        }
        crate::fusiform_catalog::credit_billing::step_quote_rates(
            &self.credit_billing,
            self.catalog_snapshot.as_deref()?,
            &self.catalog_route_key(fact),
            method,
            tier,
            input_tokens,
            i64::try_from(at_ms).ok()?,
        )
    }

    pub(crate) fn set_watch_confirmed(&mut self, view: Option<&str>) {
        let confirmed = view.is_some() && self.inner.view.as_deref() == view;
        if self.inner.watch_confirmed != confirmed {
            Arc::make_mut(&mut self.inner).watch_confirmed = confirmed;
        }
    }

    pub fn apply_listing(&mut self, listing: &ScopedCredentialListing, at_ms: u64) -> bool {
        std::ops::DerefMut::deref_mut(self).apply_listing(listing, at_ms)
    }

    pub(crate) fn publish_billing_catalog(
        &mut self,
        catalog: crate::fusiform_catalog::PlaneCatalog,
    ) {
        std::ops::DerefMut::deref_mut(self).publish_billing_catalog(catalog);
    }

    /// Retain an immutable request view without copying catalog pages. Pollers
    /// copy on write, so a request never holds the credentials lock across I/O.
    pub(crate) fn snapshot(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            account_call_log: Arc::clone(&self.account_call_log),
            #[cfg(test)]
            spending_key_search: self.spending_key_search,
        }
    }

    /// Whether nothing changed between two views.
    pub(crate) fn same_snapshot(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    pub(crate) fn restore_catalog_cursor(
        &mut self,
        store: &striatum_store::SqliteRouteStateStore,
    ) -> Result<(), striatum_core::RouteStateStoreError> {
        Arc::make_mut(&mut self.inner).restored_catalog_cursor = store.fusiform_catalog_cursor()?;
        self.inner
            .catalog_trust
            .restore(store.fusiform_catalog_withdrawn()?);
        Ok(())
    }

    pub(crate) fn awaiting_first_catalog(&self) -> bool {
        // A cursor is written with the full set of facts, and a live snapshot
        // is published after application. Version zero can be a valid cursor.
        self.restored_catalog_cursor.is_none() && self.catalog_snapshot.is_none()
    }

    /// The trust id of the loaded model list, or of the stored copy until this
    /// process has read a list. The outer `None` means there is neither.
    pub(crate) fn loaded_catalog_trust(&self) -> Option<Option<String>> {
        match &self.catalog_snapshot {
            Some(snapshot) => Some(snapshot.trust_id().map(str::to_owned)),
            None => self
                .restored_catalog_cursor
                .as_ref()
                .map(|cursor| cursor.trust_id.clone()),
        }
    }

    /// The version of the loaded model list, or of the stored copy until this
    /// process has read a list.
    pub(crate) fn loaded_catalog_version(&self) -> Option<i64> {
        match &self.catalog_snapshot {
            Some(snapshot) => Some(snapshot.version()),
            None => self
                .restored_catalog_cursor
                .as_ref()
                .map(|cursor| cursor.catalog_version),
        }
    }

    /// Give every loaded catalog part `id`, as one refresh would.
    #[cfg(test)]
    pub(crate) fn stamp_trust(&mut self, id: Option<&str>) {
        let snapshot = self.catalog_snapshot.as_deref().cloned();
        self.catalog_snapshot = snapshot.map(|snapshot| Arc::new(snapshot.with_trust_id(id)));
        self.billing_catalog = self.billing_catalog.clone().with_trust_id(id);
        if self.plan_prices["prices"].is_array() {
            self.plan_prices["trust_id"] = serde_json::json!(id);
        }
    }

    pub(crate) fn loaded_trust(&self) -> crate::catalog_trust::Loaded {
        let rates = self
            .billing_catalog
            .is_loaded()
            .then(|| self.billing_catalog.trust_id().map(str::to_owned));
        let prices = self.plan_prices["prices"]
            .is_array()
            .then(|| crate::catalog_trust::reply_id(&self.plan_prices).map(str::to_owned));
        crate::catalog_trust::Loaded(
            [self.loaded_catalog_trust(), rates, prices]
                .into_iter()
                .flatten()
                .collect(),
        )
    }

    /// Drop the derived serving caches one at a time, printing what each held.
    #[cfg(all(test, feature = "heap-measure"))]
    pub(crate) fn release_serving_caches_for_measurement(&mut self) {
        use crate::memory_measurements::release;
        let data = Arc::make_mut(&mut self.inner);
        let revision = std::mem::take(&mut data.serving_revision);
        release("serving_revision.previous", revision.take_previous());
        release("serving_revision.current", revision.current);
        release("serving_refresh_inputs", data.serving_refresh_inputs.take());
    }

    #[cfg(test)]
    pub(crate) fn api_test_credentials(facts: &[ModelFact]) -> Self {
        Self {
            inner: Arc::new(CredentialData::api_test_credentials(facts)),
            account_call_log: Arc::default(),
            spending_key_search: false,
        }
    }
}

impl std::ops::Deref for BrocaCredentials {
    type Target = CredentialData;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl std::ops::DerefMut for BrocaCredentials {
    fn deref_mut(&mut self) -> &mut Self::Target {
        let data = Arc::make_mut(&mut self.inner);
        if let Some(current) = data.serving_revision.current.take() {
            data.serving_revision.previous = Mutex::new(Some(current));
        }
        data
    }
}

#[derive(Default)]
struct ServingRevision {
    /// The inputs of the snapshot this one was changed from. The first
    /// comparison takes them, so a replaced catalog isn't kept until the next
    /// change.
    previous: Mutex<Option<Arc<ServingInputs>>>,
    current: std::sync::OnceLock<Arc<ServingInputs>>,
}

impl ServingRevision {
    fn take_previous(&self) -> Option<Arc<ServingInputs>> {
        self.previous
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }
}

impl Clone for ServingRevision {
    fn clone(&self) -> Self {
        let previous = self
            .previous
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self {
            previous: Mutex::new(previous.clone()),
            current: self.current.clone(),
        }
    }
}

impl std::fmt::Debug for ServingRevision {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Populating a derived cache is not a change to the credential snapshot.
        f.write_str("ServingRevision")
    }
}

#[derive(Debug)]
struct ServingInputs {
    generation: u64,
    view: Option<String>,
    listed: Shared<Vec<ListedCredential>>,
    declarations: BTreeMap<String, crate::routing_v1::runners::RunnerDeclaration>,
    declarations_seen: BTreeSet<String>,
    retained_declarations: BTreeSet<String>,
    billing: crate::fusiform_catalog::PlaneCatalog,
    wire_apis: Shared<BTreeMap<String, String>>,
    wire_api_models: Shared<BTreeSet<String>>,
    priced_targets: BTreeMap<String, String>,
    routed_accounts: BTreeMap<String, Vec<String>>,
}

#[derive(Debug, Clone, PartialEq)]
struct ServingRefreshInputs {
    catalog: striatum_store::CatalogFingerprintKey,
    view: Option<String>,
    listed: Shared<Vec<ListedCredential>>,
    declarations: BTreeMap<String, crate::routing_v1::runners::RunnerDeclaration>,
    billing: crate::fusiform_catalog::PlaneCatalog,
    wire_apis: Shared<BTreeMap<String, String>>,
    identities: Option<Vec<(String, String, Vec<String>)>>,
    provider_links: Vec<(String, Option<String>)>,
}

impl ServingRefreshInputs {
    fn read(
        credentials: &CredentialData,
        state: &crate::account_quota::AccountQuotaState,
        catalog: striatum_store::CatalogFingerprintKey,
    ) -> Self {
        // Keep refresh_serving_methods' structural dependencies in this one key.
        // Adding an input to that join requires adding it here too. The account
        // roster supplies credential IDs through identity/account/provider joins; quota
        // values, model reach, poll times and current time do not filter those IDs.
        Self {
            catalog,
            view: credentials.view.clone(),
            listed: credentials.listed.clone(),
            declarations: credentials.runner_declarations.clone(),
            billing: credentials.billing_catalog.clone(),
            wire_apis: credentials.wire_apis.clone(),
            identities: state.roster.as_ref().map(|roster| {
                roster
                    .identities
                    .iter()
                    .map(|identity| {
                        (
                            identity.refresh_adapter.clone(),
                            identity.account_id.clone(),
                            identity.credential_ids.clone(),
                        )
                    })
                    .collect()
            }),
            provider_links: state
                .readings
                .readings
                .values()
                .map(|reading| {
                    (
                        reading.account_id.clone(),
                        reading.routing_provider().map(str::to_owned),
                    )
                })
                .collect(),
        }
    }
}

pub(crate) const MODEL_KEYS: &str = "llm-provider";
pub(crate) const GATEWAY_KEYS: &str = "llm-gateway";
pub(crate) const MEDIA_KEYS: &str = "media-provider";

/// The groups of keys that routing lists, by the vault's name for them.
pub(crate) const KEY_GROUPS: [&str; 3] = [MODEL_KEYS, GATEWAY_KEYS, MEDIA_KEYS];

/// Whether the vault lets routing list the keys of a group.
fn may_list(listing: &ScopedCredentialListing, group: &str) -> bool {
    listing.grant_tuples.iter().any(|grant| {
        grant.selector_kind == "category" && grant.selector == group && grant.operation == "list"
    })
}

/// The permissions that setup gives routing, as the vault's list names them.
#[cfg(test)]
pub(crate) fn every_permission() -> Vec<cortexkit_claustrum_client::ListedGrant> {
    KEY_GROUPS
        .into_iter()
        .map(|group| cortexkit_claustrum_client::ListedGrant {
            selector_kind: "category".into(),
            selector: group.into(),
            operation: "list".into(),
        })
        .collect()
}

#[doc(hidden)]
#[derive(Debug, Clone, Default)]
pub struct CredentialData {
    serving_revision: ServingRevision,
    serving_refresh_inputs: Option<ServingRefreshInputs>,
    #[cfg(test)]
    serving_refresh_builds: usize,
    view: Option<String>,
    reached_at_ms: Option<u64>,
    /// When this process took over the listing that the previous one saved. The
    /// saved time is that of the last change, not of the last answer, because
    /// an unchanged listing isn't written again. It can be months old although
    /// the vault confirmed the listing a minute before the restart.
    restored_at_ms: Option<u64>,
    /// Set from the start of this process until it has asked every runner once.
    /// Until then a missing runner isn't known to be missing.
    pub(crate) awaiting_runners: bool,
    // A held watch confirms the applied digest without extending the age limit
    // after disconnect. Never restore this evidence from a saved listing.
    watch_confirmed: bool,
    /// See [`Self::reread_listing`].
    listing_incomplete: bool,
    providers: HashSet<String>,
    active: usize,
    unmapped: usize,
    unmapped_ids: Vec<String>,
    unreadable: usize,
    last_error: Option<String>,
    /// Listed sign-ins, each split workspace's sign-ins carrying their seat
    /// keys as `account_id` (see `crate::seat_accounts`).
    listed: Shared<Vec<ListedCredential>>,
    /// How those seat keys relate to the vault's own account ids.
    pub(crate) seat_accounts: Arc<crate::seat_accounts::SeatAccounts>,
    media_list_granted: bool,
    model_list_granted: bool,
    grants_unreadable: bool,
    gateway_grant_warned: bool,
    /// The groups of keys that routing may not list. A person can take such a
    /// permission back; the vault then only leaves the keys out.
    withheld_groups: Vec<&'static str>,
    /// Whether a vault list has named a permission yet.
    permissions_named: bool,
    catalog_providers: AuthCatalog,
    pub(crate) runner_declarations: BTreeMap<String, crate::routing_v1::runners::RunnerDeclaration>,
    // Process-lifetime marks prevent an expired declaration from becoming a
    // legacy runner. After routing restarts, an absent configured runner is
    // treated as legacy until it first declares again.
    pub(crate) runner_declarations_seen: BTreeSet<String>,
    pub(crate) runner_retained_declarations: BTreeSet<String>,
    /// Modules that run and whose declaration, as last read, names no runner
    /// role. A module that routing hasn't read yet, or whose declaration it
    /// couldn't read, isn't here, because it may still be a runner.
    pub(crate) modules_without_runner: BTreeSet<String>,
    // Spawn identities for daemon-verified modules with a live runner declaration.
    pub(crate) catalog_enrolled_runners:
        BTreeMap<String, crate::routing_v1::runners::enrollment::Identity>,
    pub(crate) runner_catalog_wake: Arc<tokio::sync::Notify>,
    /// Wakes the reader of the vault's list.
    pub(crate) vault_list_wake: Arc<tokio::sync::Notify>,
    /// Tells the requests that wait for a lapsed list (see
    /// `routing_v1::lapsed_lists`) that a list was read, or that reading failed.
    pub(crate) list_reads: Arc<tokio::sync::watch::Sender<()>>,
    /// Wakes the reader of the runners' lists when they may have changed: with
    /// the vault's list, because a runner serves only providers it has a login
    /// for, and when a person looks at a picker without models.
    pub(crate) runner_logins_wake: Arc<tokio::sync::Notify>,
    /// When a picker without models last woke that reader.
    empty_picker_at_ms: Arc<std::sync::atomic::AtomicU64>,
    pub(crate) runner_service_tiers:
        BTreeMap<String, crate::routing_v1::runners::RunnerServiceTiers>,
    pub(crate) runner_routed_accounts: BTreeMap<String, Vec<String>>,
    pub(crate) runner_describe_identities:
        BTreeMap<String, crate::routing_v1::runners::enrollment::Identity>,
    pub(crate) runner_decision_accounts_only:
        BTreeMap<String, crate::routing_v1::runners::DecisionAccounts>,
    pub(crate) runner_serves: BTreeMap<String, crate::routing_v1::runners::RunnerServes>,
    pub(crate) runner_list_absences: BTreeMap<String, crate::routing_v1::runners::ListAbsences>,
    pub(crate) runner_describe_connected: BTreeSet<String>,
    /// Successful describes, including explicit withdrawals of tier support.
    /// Shared timestamps let admission-time refreshes renew the poller's view.
    pub(crate) runner_describe_observed: BTreeMap<String, i64>,
    pub(crate) runner_describe_logs: crate::account_refusal_log::LogLimiter,
    pub(crate) classifier_models: BTreeMap<String, Vec<crate::routing_v1::classifier::ServedModel>>,
    pub(crate) plan_prices: serde_json::Value,
    pub(crate) credit_billing: Arc<[fusiform_protocol::CreditBillingWire]>,
    pub(crate) concurrency_caps: crate::concurrency_caps::CapInputs,
    pub(crate) wire_apis: Shared<BTreeMap<String, String>>,
    /// Endpoint presence from served `wire.api`; `wire_apis` stores `wire.family`.
    pub(crate) wire_api_models: Shared<BTreeSet<String>>,
    serving: HashMap<CapacityId, ServingMethod>,
    pub(crate) billing_catalog: crate::fusiform_catalog::PlaneCatalog,
    subscription_plan_providers: Option<HashSet<String>>,
    billing_loaded: Arc<tokio::sync::Notify>,
    listing_loaded: Arc<(Mutex<bool>, std::sync::Condvar)>,
    restored_catalog_cursor: Option<striatum_store::FusiformCatalogCursor>,
    pub(crate) catalog_trust: Arc<crate::catalog_trust::CatalogTrust>,
    pub(crate) catalog_snapshot: Option<Arc<crate::fusiform_catalog::CatalogSnapshot>>,
    pub(crate) catalog_import_coverage: Arc<crate::fusiform_catalog::ImportCoverage>,
    pub(crate) catalog_retirements: Arc<crate::fusiform_catalog::retirements::CatalogRetirements>,
    pub(crate) catalog_wake: Arc<tokio::sync::Notify>,
    pub(crate) catalog_rebind_wake: Arc<tokio::sync::Notify>,
    pub(crate) connection_file_path: Option<std::path::PathBuf>,
    /// One on-demand account-input fetch shared by concurrent admissions.
    pub(crate) admission_inputs: Arc<tokio::sync::Mutex<()>>,
    pub(crate) admission_describes: crate::routing_v1::runners::AdmissionDescribes,
    pub(crate) spending_tracker: crate::routing_v1::budget::Budget,
    /// The providers with no catalog rows that resolved to a catalog provider
    /// at the last [`Self::refresh_serving_methods`], each with its catalog
    /// provider. Such a provider has no Fusiform plane of its own: its serving
    /// method is read from the credentials mapped to it, and its rates from the
    /// catalog provider's plane under that method.
    priced_targets: BTreeMap<String, String>,
    #[cfg(test)]
    pub(crate) legacy_pricing_baseline: bool,
    #[cfg(test)]
    pub(crate) engine_clock_offset_ms: u64,
    #[cfg(test)]
    pub(crate) engine_test_facts: BTreeMap<(String, String), (Option<f64>, Option<f64>)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ServingMethod {
    pub auth_method: Option<String>,
    pub reason: String,
}

const NOT_LISTED: &str = "credential listing unavailable";

fn unknown_reach(reason: &str, summary: &'static str, cause: Option<Cause>) -> Concern {
    // Answers in the older request format say from this listing whether the
    // Broca runner can be reached, so the note names that runner.
    let runner = crate::legacy_wire::BROCA;
    Concern {
        area: Area::Logins,
        note: format!("{runner} reachability unknown: {reason}"),
        summary,
        cause,
    }
}

/// For health when a panic left the credentials locked: only a new process can
/// use them.
pub(crate) fn lost_health() -> (Health, serde_json::Value) {
    let mut health = Health::default();
    health.add(unknown_reach(
        NOT_LISTED,
        "After an internal error, AI Model Routing can't read the list of your logins, so new requests can fail; to repair this, run `ck module restart striatum`.",
        causes::local_cause(&causes::health::LOGIN_CHECK_FAILED, []),
    ));
    (health, CredentialData::default().health_metrics())
}

/// Explicit provider mappings win. Without them, infer membership only when
/// exactly one provider named in `serves` is present in the catalog.
pub(crate) fn credential_providers(
    row: &ListedCredential,
    catalog: &BTreeSet<String>,
) -> Vec<String> {
    resolve_provider_mapping(&row.provider_ids, &row.serves, catalog)
}

/// An API key the vault lists without a provider account id. Its account is
/// the credential itself, however a quota reading names the provider's own
/// account for it, so runners and routing agree on the id.
pub(crate) fn is_credential_keyed_api_key(row: &ListedCredential) -> bool {
    row.account_id.is_none()
        && row.auth_method.as_deref().unwrap_or(&row.credential_type) == "apikey"
}

pub(crate) fn resolve_provider_mapping(
    provider_ids: &[String],
    serves: &[String],
    catalog: &BTreeSet<String>,
) -> Vec<String> {
    if !provider_ids.is_empty() {
        return provider_ids.to_vec();
    }
    let vendors: BTreeSet<_> = serves
        .iter()
        .filter(|vendor| catalog.contains(*vendor))
        .collect();
    if vendors.len() == 1 {
        vendors.into_iter().cloned().collect()
    } else {
        Vec::new()
    }
}

pub(crate) fn credential_serves_fact(
    row: &ListedCredential,
    fact: &ModelFact,
    catalog: &AuthCatalog,
    _credentials: &CredentialData,
) -> bool {
    row.state == "active" && credential_matches_fact(row, fact, catalog, row.auth_method.as_deref())
}

/// Route reach does not establish that the credential is signed in right now.
pub(crate) fn credential_matches_fact(
    row: &ListedCredential,
    fact: &ModelFact,
    catalog: &AuthCatalog,
    method: Option<&str>,
) -> bool {
    row.categories
        .iter()
        .any(|category| matches!(category.as_str(), "llm-provider" | "llm-gateway"))
        && credential_providers(row, catalog).contains(&fact.provider_id)
        && catalog.allows(fact, method)
}

fn choose_method(roster: BTreeSet<String>, listed: BTreeSet<String>) -> ServingMethod {
    let (methods, source) = if roster.is_empty() {
        (listed, "single listed method")
    } else {
        (roster, "roster")
    };
    ServingMethod {
        auth_method: (methods.len() == 1).then(|| methods.iter().next().unwrap().clone()),
        reason: if methods.len() == 1 {
            source.into()
        } else {
            format!(
                "ambiguous ({source}: {})",
                methods.into_iter().collect::<Vec<_>>().join(", ")
            )
        },
    }
}

pub type SharedBrocaCredentials = Arc<Mutex<BrocaCredentials>>;

/// Called on the route handler's blocking pool, before taking a request snapshot.
/// A fresh store gets the same 1.5 s startup allowance as selection's catalog.
/// Persisted listings are restored before serving, so only a fresh store (or an
/// older store without a full listing) whose vault is unreachable should time out.
pub(crate) fn wait_for_first_listing(credentials: &SharedBrocaCredentials) -> bool {
    let Ok(loaded) = credentials
        .lock()
        .map(|guard| Arc::clone(&guard.listing_loaded))
    else {
        // Let context loading report a poisoned cache, not a missing listing.
        return true;
    };
    let ready = loaded
        .0
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (ready, _) = loaded
        .1
        .wait_timeout_while(ready, std::time::Duration::from_millis(1500), |ready| {
            !*ready
        })
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    *ready
}

pub(crate) fn listing_not_ready(
    params: &serde_json::Value,
    valid: bool,
) -> crate::account_selection::OpReply {
    let mut reply = not_loaded(
        params,
        "Routing is awaiting its first credential listing; retry shortly.",
        "credential_listing_not_loaded",
        "routing just started and hasn't read the credential list yet",
    );
    if valid {
        if let crate::account_selection::OpReply::Error { detail, .. } = &mut reply {
            *detail = causes::attach_to_detail(
                detail.take(),
                common::single(&common::LOGINS_LOADING).as_ref(),
            );
        }
    }
    reply
}

/// The answer to an account request while routing has not loaded one of its own inputs.
pub(crate) fn not_loaded(
    params: &serde_json::Value,
    message: &str,
    cause: &str,
    reason: &str,
) -> crate::account_selection::OpReply {
    // Keep the 3-second startup retry interval and candidate explanation, so
    // this earlier check does not change an existing caller's retry behavior.
    let exclusions: Vec<_> = params["candidates"]["accounts"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|candidate| {
            serde_json::json!({"account_id": candidate["account_id"],
            "reason": reason})
        })
        .collect();
    crate::account_selection::OpReply::typed(
        "account_selection_unavailable",
        message,
        serde_json::json!({"code": "account_selection_unavailable", "retry_after_s": 3,
            "retry_after_ms": 3000,
            "cause": cause,
            "decision_id": params["decision_id"], "exclusions": exclusions}),
    )
}

/// What routing's last vault listing says about one credential.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ListingLookup {
    /// Routing has not read a listing yet, so nothing can be compared.
    Unknown,
    /// The listing no longer names the credential.
    Absent,
    /// The credential's fingerprint (see [`listing_fingerprint_of`]).
    Listed(String),
}

/// Entitlement metadata shared by all auth methods. Sign-in record versions
/// are not entitlement evidence: refreshing a token bumps its version. The
/// account is: somebody whose account is refused can sign in with another one
/// under the same name.
pub(crate) fn listing_fingerprint_of(row: &ListedCredential) -> String {
    let mut provider_ids = row.provider_ids.clone();
    provider_ids.sort();
    provider_ids.dedup();
    let mut fingerprint = format!(
        "provider_ids={};plan_tier={};state={}",
        provider_ids.join(","),
        row.plan_tier.as_deref().unwrap_or(""),
        row.state
    );
    let key = matches!(row.auth_method.as_deref(), Some("apikey" | "gateway"));
    for (name, id) in [("account", &row.account_id), ("person", &row.person_id)] {
        if let Some(id) = id.as_ref().filter(|_| !key) {
            fingerprint.push_str(&format!(";{name}={id}"));
        }
    }
    fingerprint
}

/// The listing snapshot a billing or entitlement refusal is recorded against.
/// For API keys it also carries the vault record identity (see
/// [`api_key_refusal_fingerprint_of`]); for sign-ins it is the plain listing.
pub(crate) fn refusal_fingerprint_of(row: &ListedCredential) -> String {
    api_key_refusal_fingerprint_of(row).unwrap_or_else(|| listing_fingerprint_of(row))
}

/// For API keys and company gateway keys: the listing plus the vault record
/// version and incarnation, so replacing the key in the vault ends refusals
/// recorded against the old key. `None` for every other auth method.
pub(crate) fn api_key_refusal_fingerprint_of(row: &ListedCredential) -> Option<String> {
    matches!(row.auth_method.as_deref(), Some("apikey" | "gateway")).then(|| {
        // Such keys don't refresh. Replacing a key can change its credit or
        // entitlement without changing any of the advertised metadata.
        serde_json::json!([
            listing_fingerprint_of(row),
            row.record_version,
            row.incarnation
        ])
        .to_string()
    })
}

/// Wait for the first complete plane publication, not merely a catalog connection.
/// Restored account identities can resolve a serving method before its rates arrive.
pub(crate) async fn wait_for_billing_catalog(
    credentials: &SharedBrocaCredentials,
    bound: std::time::Duration,
) -> bool {
    billing_readiness(credentials, bound).await == BillingReadiness::Loaded
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BillingReadiness {
    Loaded,
    Pending,
    Unknown,
}

pub(crate) async fn billing_readiness(
    credentials: &SharedBrocaCredentials,
    bound: std::time::Duration,
) -> BillingReadiness {
    let Ok(loaded) = credentials
        .lock()
        .map(|guard| Arc::clone(&guard.billing_loaded))
    else {
        return BillingReadiness::Unknown;
    };
    let mut last = BillingReadiness::Unknown;
    let outcome = tokio::time::timeout(bound, async {
        loop {
            let notified = loaded.notified();
            tokio::pin!(notified);
            // Register before checking readiness so publication cannot be missed.
            notified.as_mut().enable();
            last = match credentials.lock() {
                Ok(guard) if guard.billing_catalog.is_loaded() => return,
                Ok(_) => BillingReadiness::Pending,
                Err(_) => BillingReadiness::Unknown,
            };
            notified.await;
        }
    })
    .await;
    if outcome.is_ok() {
        BillingReadiness::Loaded
    } else {
        last
    }
}

impl CredentialData {
    /// Compare published values, not poll times or repeated publication of equal
    /// values. Each copy-on-write snapshot retains its own revision even when a
    /// newer snapshot is published.
    pub(crate) fn serving_generation(&self) -> u64 {
        self.serving_revision
            .current
            .get_or_init(|| {
                let unchanged = self.serving_revision.take_previous().filter(|old| {
                    old.view == self.view
                        && old.listed == self.listed
                        && old.declarations == self.runner_declarations
                        && old.declarations_seen == self.runner_declarations_seen
                        && old.retained_declarations == self.runner_retained_declarations
                        && old.billing == self.billing_catalog
                        && old.wire_apis == self.wire_apis
                        && old.wire_api_models == self.wire_api_models
                        && old.priced_targets == self.priced_targets
                        && old.routed_accounts == self.runner_routed_accounts
                });
                static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
                // Equal inputs keep their generation, but hold the current
                // allocations: keeping the old ones would hold a second whole
                // catalog after every refresh that changed nothing.
                Arc::new(ServingInputs {
                    generation: unchanged.map_or_else(
                        || NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                        |old| old.generation,
                    ),
                    view: self.view.clone(),
                    listed: self.listed.clone(),
                    declarations: self.runner_declarations.clone(),
                    declarations_seen: self.runner_declarations_seen.clone(),
                    retained_declarations: self.runner_retained_declarations.clone(),
                    billing: self.billing_catalog.clone(),
                    wire_apis: self.wire_apis.clone(),
                    wire_api_models: self.wire_api_models.clone(),
                    priced_targets: self.priced_targets.clone(),
                    routed_accounts: self.runner_routed_accounts.clone(),
                })
            })
            .generation
    }
    pub(crate) fn listing_is_fresh(&self, now_ms: u64) -> bool {
        self.view.is_some()
            && (self.watch_confirmed
                || self
                    .reached_at_ms
                    .is_some_and(|at| now_ms.saturating_sub(at) <= MAX_AGE_MS))
    }

    /// Whether new work may be chosen from this listing. This allows an older
    /// one than [`Self::listing_is_fresh`], which guards what must be right now:
    /// the health report, proofs that every login is blocked, and media keys.
    pub(crate) fn listing_serves_selection(&self, now_ms: u64) -> bool {
        self.listing_usable_from()
            .is_some_and(|at| now_ms.saturating_sub(at) < SELECTION_MAX_AGE_MS)
    }

    /// The moment from which the age of this listing counts for new work.
    pub(crate) fn listing_usable_from(&self) -> Option<u64> {
        self.view.as_ref()?;
        self.reached_at_ms.max(self.restored_at_ms)
    }

    /// Whether the vault's list got too old for new work without a failed read.
    /// Routing reads it far more often than it gets that old, so the computer
    /// slept: the age counts on during sleep, and the timers of the reader don't.
    pub(crate) fn vault_list_lapsed(&self, now_ms: u64) -> bool {
        self.view.is_some() && self.last_error.is_none() && !self.listing_serves_selection(now_ms)
    }

    /// The same for media keys, which need a newer list.
    pub(crate) fn media_list_lapsed(&self, now_ms: u64) -> bool {
        self.view.is_some() && self.last_error.is_none() && !self.listing_is_fresh(now_ms)
    }

    /// The same for the lists of what the running runners can run.
    pub(crate) fn runner_list_lapsed(&self, now_ms: u64) -> bool {
        self.runner_describe_connected.iter().any(|module| {
            self.runner_declarations.contains_key(module)
                && self
                    .runner_serves
                    .get(module)
                    .is_some_and(|serves| serves.lapsed(now_ms as i64))
        })
    }

    /// What a choice needs and routing doesn't have, and how long to wait before
    /// asking again. Without it, "no model can do this" isn't known to be true.
    pub(crate) fn unread_for_selection(
        &self,
        now_ms: u64,
    ) -> Option<(
        &'static str,
        u64,
        Option<&'static cortexkit_causes::StaticCauseDefinition>,
    )> {
        if self.view.is_none() {
            Some((
                "Routing just started and hasn't read the vault's list of logins yet. Ask again in a moment.",
                1_000,
                Some(&common::LOGINS_LOADING),
            ))
        } else if self.awaiting_runners {
            Some((
                "Routing just started and hasn't asked every runner yet what it can run. Ask again in a moment.",
                1_000,
                None,
            ))
        } else if self.vault_list_lapsed(now_ms) {
            Some((
                "The vault's list of logins got too old, probably because the computer slept, and routing is reading it again. Ask again in a moment.",
                1_000,
                None,
            ))
        } else if !self.listing_serves_selection(now_ms) {
            Some((
                "The vault hasn't given routing its list of logins for more than a day, so routing starts no new work from the old one. Ask again once the vault answers.",
                60_000,
                (!self.listing_is_fresh(now_ms)).then_some(&common::LOGINS_STALE),
            ))
        } else if self.runner_list_lapsed(now_ms) {
            Some((
                "The lists of what the runners can run got too old, probably because the computer slept, and routing is reading them again. Ask again in a moment.",
                1_000,
                None,
            ))
        } else {
            None
        }
    }

    pub(crate) fn wire_api(&self, fact: &ModelFact, auth_method: &str) -> Option<&str> {
        let provider = self
            .priced_targets
            .get(&fact.provider_id)
            .unwrap_or(&fact.provider_id);
        let model = make_capacity_key(provider, &fact.model_id);
        self.billing_catalog
            .wire_api(&model, auth_method)
            .unwrap_or_else(|| self.wire_apis.get(&model).map(String::as_str))
    }

    pub(crate) fn is_subscription_plane(&self, fact: &ModelFact, auth_method: &str) -> bool {
        let provider = self
            .priced_targets
            .get(&fact.provider_id)
            .unwrap_or(&fact.provider_id);
        self.billing_catalog
            .is_subscription_plane(provider, auth_method)
    }

    #[cfg(test)]
    pub(crate) fn row_serves_wire_api(&self, fact: &ModelFact, auth_method: &str) -> bool {
        let provider = self
            .priced_targets
            .get(&fact.provider_id)
            .unwrap_or(&fact.provider_id);
        let model = format!("{provider}/{}", fact.model_id);
        self.billing_catalog
            .row_serves_wire_api(&model, auth_method)
            .unwrap_or_else(|| self.wire_api_models.contains(&model))
    }
    /// The vault's listed facts, without deriving a credential kind from its id
    /// or refresh adapter. Selection uses these facts to classify account coverage.
    pub(crate) fn listed_credentials(&self) -> &[ListedCredential] {
        &self.listed
    }

    /// The same rows as one shared value. While somebody else holds a copy of it,
    /// a change of the rows makes a new value, so the holder can tell whether a
    /// snapshot still has the same rows. Without another holder, the rows change
    /// in place.
    pub(crate) fn listing(&self) -> &Shared<Vec<ListedCredential>> {
        &self.listed
    }

    /// The routing providers one listed credential belongs to, by the same
    /// mapping the listing join and route admission use.
    pub(crate) fn listed_providers(&self, row: &ListedCredential) -> Vec<String> {
        credential_providers(row, &self.catalog_providers)
    }

    /// Exact API-key vault ids grouped by the providers they serve, using the same
    /// metadata mapping as route admission. Credential names are not provider ids.
    pub(crate) fn api_key_credentials_by_provider(
        &self,
        now_ms: u64,
    ) -> BTreeMap<String, BTreeSet<String>> {
        let mut mapped: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        if !self.listing_is_fresh(now_ms) {
            return mapped;
        }
        for row in self.listed.iter().filter(|row| {
            row.state == "active"
                && row.auth_method.as_deref() == Some("apikey")
                && row
                    .categories
                    .iter()
                    .any(|category| matches!(category.as_str(), "llm-provider" | "llm-gateway"))
        }) {
            for provider in credential_providers(row, &self.catalog_providers) {
                mapped.entry(provider).or_default().insert(row.id.clone());
            }
        }
        mapped
    }

    pub(crate) fn listing_version(&self) -> Option<(&str, u64)> {
        Some((self.view.as_deref()?, self.reached_at_ms?))
    }

    /// Reprices `fact` on the selected account class's method. `pricing` is the
    /// selection's configuration, read as in [`Self::price_facts`]: a configured
    /// subscription multiplier keeps list rates on an uncovered plan.
    pub(crate) fn price_for_method(
        &self,
        fact: &mut ModelFact,
        auth_method: &str,
        pricing: &striatum_core::RoutePricing,
    ) {
        let key = make_capacity_key(&fact.provider_id, &fact.model_id);
        let list_rates = pricing.subscription_multiplier(&key).is_some();
        self.price_plane(fact, auth_method, list_rates);
    }

    /// Like [`Self::price_for_method`], but a plan without prices of its own
    /// takes the list prices that the catalog states for its models.
    pub(crate) fn list_price_for_method(&self, fact: &mut ModelFact, auth_method: &str) {
        self.price_plane(fact, auth_method, true);
        let key = self.catalog_route_key(fact);
        if let (Some(plane), Some(catalog)) = (&mut fact.billing_plane, &self.catalog_snapshot) {
            if plane.rates.is_empty() {
                plane.rates = catalog.stated_rates(&key);
            }
        }
    }

    fn price_plane(&self, fact: &mut ModelFact, auth_method: &str, list_rates: bool) {
        fact.billing_plane = Some(self.billing_catalog.for_route(
            &self.catalog_route_key(fact),
            &ServingMethod {
                auth_method: Some(auth_method.into()),
                reason: "selected account class".into(),
            },
            list_rates,
        ));
    }

    /// The time-of-day price schedules that may cover `fact`'s route, looked
    /// up under the same catalog key [`Self::price_for_method`] prices it by,
    /// so an aliased provider uses its target provider's schedules.
    pub(crate) fn time_windows_for(
        &self,
        fact: &ModelFact,
    ) -> crate::fusiform_catalog::RouteTimeWindows {
        let key = make_capacity_key(&fact.provider_id, &fact.model_id);
        self.billing_catalog
            .time_windows_for(&striatum_core::score_alias::catalog_key(
                &self.priced_targets,
                &key,
            ))
    }

    /// The catalog's rates for one service level of `fact` on `auth_method`,
    /// keyed without the level suffix. They are read under the same catalog
    /// key [`Self::price_for_method`] prices Standard by, so an aliased
    /// provider reads its target provider's published levels.
    pub(crate) fn level_rates(
        &self,
        fact: &ModelFact,
        auth_method: Option<&str>,
        tier: &str,
    ) -> BTreeMap<String, striatum_core::BillingRate> {
        self.billing_catalog
            .mode_rates(&self.catalog_route_key(fact), auth_method, tier)
    }

    /// The catalog key (`provider/model`) whose rates price `fact`'s route.
    pub(crate) fn catalog_route_key(&self, fact: &ModelFact) -> String {
        let key = make_capacity_key(&fact.provider_id, &fact.model_id);
        striatum_core::score_alias::catalog_key(&self.priced_targets, &key)
    }

    /// The catalog provider whose rows `provider` borrows, when it has none of
    /// its own. Such a provider's logins bill their own metered rates and are
    /// never plan-covered through the borrowed rows.
    pub(crate) fn catalog_target(&self, provider: &str) -> Option<&str> {
        striatum_core::score_alias::alias_target(&self.priced_targets, provider)
    }

    /// The vault listing of one credential, reduced to the fields that could
    /// change whether a provider entitles it: the provider ids it is mapped to,
    /// its plan tier and its state. `Unknown` until routing has read a listing.
    pub(crate) fn listing_fingerprint(&self, credential_id: &str) -> ListingLookup {
        self.fingerprint_with(credential_id, listing_fingerprint_of)
    }

    pub(crate) fn refusal_fingerprint(&self, credential_id: &str) -> ListingLookup {
        self.fingerprint_with(credential_id, refusal_fingerprint_of)
    }

    pub(crate) fn pool_billing_fingerprint(&self, credential_id: &str) -> Option<String> {
        self.listed
            .iter()
            .find(|row| row.id == credential_id)
            .and_then(api_key_refusal_fingerprint_of)
    }

    fn fingerprint_with(
        &self,
        credential_id: &str,
        fingerprint: impl FnOnce(&ListedCredential) -> String,
    ) -> ListingLookup {
        if self.view.is_none() {
            return ListingLookup::Unknown;
        }
        self.listed
            .iter()
            .find(|row| row.id == credential_id)
            .map_or(ListingLookup::Absent, |row| {
                ListingLookup::Listed(fingerprint(row))
            })
    }

    /// A new sign-in can replace a token without changing plan or provider
    /// entitlement, so sign-in evidence also watches the vault record version.
    pub(crate) fn signed_out_fingerprint(&self, credential_id: &str) -> ListingLookup {
        self.fingerprint_with(credential_id, |row| {
            serde_json::json!([listing_fingerprint_of(row), row.record_version]).to_string()
        })
    }

    /// The credentials a launch on `fact` may run on, in listing order: the
    /// serving identities provider-reset and entitlement fences are judged
    /// against, and the only credentials routing may pin a launch to.
    ///
    /// Only credentials of the route's serving method count: the method
    /// pricing and Broca's account selection use (for `openai`, the ChatGPT
    /// logins of the billing roster). A provider can also have metered API
    /// keys mapped to it (`apikey:openai`); those are not how the route is
    /// served, so a fence on one subscription login must move the launch to
    /// another login, never to a key billed per token. When the serving method
    /// is ambiguous, API keys are left out for the same reason. A provider
    /// served by API keys alone keeps them (its serving method is `apikey`).
    pub(crate) fn serving_identities(&self, fact: &ModelFact) -> Vec<(String, Option<String>)> {
        if !self.listing_is_fresh(crate::now_ms()) {
            return Vec::new();
        }
        let serving = self
            .serving_method(fact, &self.catalog_providers)
            .auth_method;
        self.listed
            .iter()
            .filter(|row| credential_serves_fact(row, fact, &self.catalog_providers, self))
            .filter(|row| match serving.as_deref() {
                Some(serving) => row.auth_method.as_deref() == Some(serving),
                None => row.auth_method.as_deref() != Some("apikey"),
            })
            .map(|row| (row.id.clone(), row.account_id.clone()))
            .collect()
    }

    /// The method a route is served and priced under: the one the last
    /// refresh resolved, or before any refresh the single method of the
    /// credentials listed for it (the same fallback pricing uses).
    fn serving_method(&self, fact: &ModelFact, catalog: &AuthCatalog) -> ServingMethod {
        let route = fact.route_id();
        self.serving
            .get(route.capacity() as &dyn CapacityLookup)
            .filter(|serving| {
                match serving.auth_method.as_deref() {
                    Some(method) => catalog.allows(fact, Some(method)),
                    // Removing the provider's last listing for a sign-in lets that
                    // sign-in reach unlisted models again. Recompute unresolved
                    // methods when coverage changes before the next roster refresh.
                    None => {
                        self.catalog_providers.signins.get(&fact.provider_id)
                            == catalog.signins.get(&fact.provider_id)
                    }
                }
            })
            .cloned()
            .unwrap_or_else(|| {
                choose_method(
                    BTreeSet::new(),
                    self.listed
                        .iter()
                        .filter(|row| credential_serves_fact(row, fact, catalog, self))
                        .filter_map(|row| row.auth_method.clone())
                        .collect(),
                )
            })
    }
    pub(crate) fn publish_billing_catalog(
        &mut self,
        catalog: crate::fusiform_catalog::PlaneCatalog,
    ) {
        self.billing_catalog = catalog;
        self.billing_loaded.notify_waiters();
    }

    /// Every published plan counts, including unpriced or refused plan rows.
    /// Unknown membership must not be confused with a successfully empty list.
    pub(crate) fn publish_plan_prices(&mut self, prices: &serde_json::Value) {
        let now_ms = crate::now_ms() as i64;
        self.concurrency_caps.publish_catalog(prices, now_ms);
        crate::service_tiers::warn_malformed_model_rates(prices, now_ms);
        // The call date, not a catalog refresh, activates a scheduled rule.
        let timeline: Option<Vec<_>> = prices
            .get("credit_billing")
            .and_then(|rows| serde::Deserialize::deserialize(rows).ok());
        self.credit_billing = timeline.map(Arc::from).unwrap_or_default();
        self.plan_prices = prices.clone();
        self.subscription_plan_providers = prices
            .get("prices")
            .and_then(serde_json::Value::as_array)
            .and_then(|rows| {
                rows.iter()
                    .map(|row| {
                        row.get("provider_id")?
                            .as_str()
                            .filter(|id| !id.is_empty())
                            .map(str::to_owned)
                    })
                    .collect()
            });
    }

    pub(crate) fn subscription_plan_providers(&self) -> Option<HashSet<String>> {
        let mut providers = self.subscription_plan_providers.clone()?;
        providers.extend(self.billing_catalog.subscription_plan_providers());
        Some(providers)
    }

    #[cfg(test)]
    pub(crate) fn api_test_credentials(facts: &[ModelFact]) -> Self {
        let mut credentials = Self::default();
        if !facts.is_empty() {
            credentials.apply_listing(
                &ScopedCredentialListing {
                    view: "test-catalog-credentials".into(),
                    credentials: facts
                        .iter()
                        .map(|fact| {
                            let method = fact
                                .billing_plane
                                .as_ref()
                                .map(|plane| plane.auth_method.clone())
                                .or_else(|| {
                                    fact.auth_methods
                                        .as_ref()
                                        .and_then(|methods| methods.first().cloned())
                                })
                                .unwrap_or_else(|| "apikey".into());
                            (
                                (fact.provider_id.clone(), method.clone()),
                                ListedCredential {
                                    id: format!("catalog-credential-{}-{method}", fact.provider_id),
                                    account_id: Some(format!(
                                        "catalog-account-{}-{method}",
                                        fact.provider_id
                                    )),
                                    state: "active".into(),
                                    categories: vec!["llm-provider".into()],
                                    provider_ids: vec![fact.provider_id.clone()],
                                    credential_type: if method == "apikey" {
                                        "apikey"
                                    } else {
                                        "oauth"
                                    }
                                    .into(),
                                    auth_method: Some(method),
                                    ..Default::default()
                                },
                            )
                        })
                        .collect::<BTreeMap<_, _>>()
                        .into_values()
                        .collect(),
                    ..Default::default()
                },
                crate::now_ms(),
            );
        }
        credentials.serving = facts
            .iter()
            .map(|fact| {
                (
                    fact.route_id().capacity().to_owned_id(),
                    ServingMethod {
                        auth_method: Some(
                            fact.billing_plane
                                .as_ref()
                                .map_or("apikey", |plane| plane.auth_method.as_str())
                                .into(),
                        ),
                        reason: "single listed method".into(),
                    },
                )
            })
            .collect();
        credentials.billing_catalog =
            crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(facts);
        credentials.publish_plan_prices(&serde_json::json!({"prices": []}));
        credentials
    }

    /// The listing in use comes from a snapshot that an older version saved
    /// without everything this one reads. The vault's next answer then counts as
    /// new even when its view is the same.
    pub(crate) fn reread_listing(&mut self) {
        self.listing_incomplete = true;
    }

    /// The listing in use is the one the previous process saved.
    pub(crate) fn note_restored(&mut self, at_ms: u64) {
        self.restored_at_ms = Some(at_ms);
    }

    /// Every successful poll renews freshness. Only a changed view rebuilds the
    /// join, even if tokens refreshed or the previous call failed.
    /// The groups of keys that routing may not list, by the vault's name for them.
    pub(crate) fn withheld_groups(&self) -> &[&'static str] {
        &self.withheld_groups
    }

    /// Those of them that a chat could use.
    pub(crate) fn withheld_chat_groups(&self) -> Vec<&'static str> {
        self.withheld_groups
            .iter()
            .copied()
            .filter(|group| *group != MEDIA_KEYS)
            .collect()
    }

    fn login_listing_is_current_and_readable(&self, now_ms: u64) -> bool {
        self.listing_is_fresh(now_ms)
            && self.last_error.is_none()
            && !self.listing_incomplete
            && self.unreadable == 0
            && !self.grants_unreadable
    }

    pub(crate) fn can_confirm_missing_login(&self, now_ms: u64) -> bool {
        // Older vaults never name grants. Keep using their readable lists,
        // but named grants must allow listing both provider and gateway keys.
        self.login_listing_is_current_and_readable(now_ms)
            && (self.model_list_granted || !self.permissions_named)
    }

    pub(crate) fn confirmed_empty_model_listing(&self, now_ms: u64) -> bool {
        self.can_confirm_missing_login(now_ms) && self.model_list_granted && self.listed.is_empty()
    }

    /// Ask the runners for their lists again, because somebody looks at a picker
    /// without models and may just have installed the program. The reader asks
    /// several times over half a minute, so a page that stays open doesn't start
    /// it anew before that.
    pub(crate) fn ask_for_first_models(&self, at_ms: u64) {
        use std::sync::atomic::Ordering;

        const ROUND_MS: u64 = 30_000;
        let last = self.empty_picker_at_ms.load(Ordering::Relaxed);
        // A clock that was set back must not keep the reader asleep.
        if last != 0 && last.abs_diff(at_ms) < ROUND_MS {
            return;
        }
        self.empty_picker_at_ms.store(at_ms, Ordering::Relaxed);
        self.runner_logins_wake.notify_one();
    }

    /// Whether the vault holds a login for language models that nobody has to
    /// renew first, whatever provider it's for.
    pub(crate) fn has_working_model_login(&self) -> bool {
        self.listed.iter().any(|row| {
            row.state == "active"
                && row.condition.is_none()
                && row
                    .categories
                    .iter()
                    .any(|category| matches!(category.as_str(), "llm-provider" | "llm-gateway"))
        })
    }

    pub fn apply_listing(&mut self, listing: &ScopedCredentialListing, at_ms: u64) -> bool {
        self.reached_at_ms = Some(at_ms);
        self.last_error = None;
        self.list_reads.send_replace(());
        *self.listing_loaded.0.lock().unwrap() = true;
        self.listing_loaded.1.notify_all();
        if !self.gateway_grant_warned && !may_list(listing, GATEWAY_KEYS) {
            // list_scoped returns the granted view without category parameters;
            // an absent gateway grant must not discard the other credentials.
            tracing::warn!(
                "reserved:striatum needs list on category llm-gateway to discover company gateways; continuing with the scoped credential listing"
            );
            self.gateway_grant_warned = true;
        }
        self.media_list_granted = may_list(listing, MEDIA_KEYS);
        self.grants_unreadable = !listing.undecodable_grants.is_empty();
        self.model_list_granted = !self.grants_unreadable
            && may_list(listing, MODEL_KEYS)
            && may_list(listing, GATEWAY_KEYS);
        self.permissions_named |= !listing.grant_tuples.is_empty();
        // A list that never named a permission says nothing about them, and nor
        // does one with a permission that couldn't be read.
        self.withheld_groups.clear();
        if self.permissions_named && !self.grants_unreadable {
            self.withheld_groups.extend(
                KEY_GROUPS
                    .into_iter()
                    .filter(|group| !may_list(listing, group)),
            );
        }
        let incomplete = std::mem::take(&mut self.listing_incomplete);
        if !incomplete && self.view.as_deref() == Some(&listing.view) {
            return false;
        }
        // Derive seat keys before any account join reads the rows.
        let (listing, seats) = crate::seat_accounts::derive(listing);
        let listing = &listing;
        self.seat_accounts = Arc::new(seats);
        self.watch_confirmed = false;
        self.view = Some(listing.view.clone());
        self.listed = listing.credentials.clone().into();
        self.serving.clear();
        self.providers.clear();
        self.active = 0;
        self.unmapped = 0;
        self.unmapped_ids.clear();
        self.unreadable = listing.undecodable_credentials.len();
        for credential in &listing.credentials {
            if credential.state != "active"
                || !credential
                    .categories
                    .iter()
                    .any(|category| matches!(category.as_str(), "llm-provider" | "llm-gateway"))
            {
                continue;
            }
            self.active += 1;
            let providers = credential_providers(credential, &self.catalog_providers);
            if providers.is_empty() {
                self.unmapped += 1;
                self.unmapped_ids.push(credential.id.clone());
            }
            self.providers.extend(providers);
        }
        // The normal poll can load prices for a new sign-in method or import
        // a newly reachable provider without refetching the whole catalog.
        self.catalog_rebind_wake.notify_one();
        self.runner_logins_wake.notify_one();
        true
    }

    pub(crate) fn media_listing_ready(&self, at_ms: u64) -> bool {
        self.media_list_granted && self.last_error.is_none() && self.listing_is_fresh(at_ms)
    }

    /// Why no media key can be used for the moment, and how long to wait before
    /// asking again. `None` when the keys are known, or when the vault doesn't
    /// let routing list them, which waiting doesn't change.
    pub(crate) fn media_keys_unread(&self, at_ms: u64) -> Option<(&'static str, u64)> {
        if self.view.is_none() || self.media_list_lapsed(at_ms) {
            Some((
                "Routing hasn't read the vault's current list of media keys yet. Ask again in a moment.",
                1_000,
            ))
        } else if self.media_list_granted && self.last_error.is_some() {
            Some((
                "Routing couldn't read the vault's list of media keys just now and tries again by itself. Ask again in a few seconds.",
                5_000,
            ))
        } else {
            None
        }
    }

    pub(crate) fn mapped_providers(&self) -> HashSet<String> {
        self.providers.clone()
    }

    /// Keep a bare API key's vault id as its account id. For other credentials,
    /// resolve missing account ids from unambiguous producer links without
    /// modifying the vault view.
    pub(crate) fn quota_account_ids(
        &self,
        quota: &crate::account_quota::AccountQuotaState,
    ) -> CredentialAccounts {
        self.listed
            .iter()
            .map(|row| {
                if let Some(account) = &row.account_id {
                    return (row.id.clone(), Some(account.clone()));
                }
                if is_credential_keyed_api_key(row) {
                    return (row.id.clone(), Some(row.id.clone()));
                }
                if let Some(account) = quota.inferred_account(row) {
                    return (row.id.clone(), account.map(str::to_owned));
                }
                let providers = credential_providers(row, &self.catalog_providers);
                let accounts: BTreeSet<_> = quota
                    .readings
                    .readings
                    .values()
                    .filter(|reading| {
                        reading.tombstoned_at_ms.is_none()
                            && reading
                                .entry
                                .get("credentialRef")
                                .and_then(serde_json::Value::as_str)
                                == Some(row.id.as_str())
                            && reading.routing_provider().is_some_and(|provider| {
                                providers.iter().any(|listed| listed == provider)
                            })
                    })
                    .map(|reading| reading.account_id.clone())
                    .collect();
                let account = if accounts.len() == 1 {
                    accounts.into_iter().next()
                } else {
                    None
                };
                (row.id.clone(), account)
            })
            .collect()
    }

    /// The providers that a listed login serves, each with the login's account
    /// there.
    pub(crate) fn login_accounts(
        &self,
        credential_id: &str,
        quota: &crate::account_quota::AccountQuotaState,
    ) -> Vec<(String, String)> {
        let Some(row) = self.listed.iter().find(|row| row.id == credential_id) else {
            return Vec::new();
        };
        let account = crate::credential_fences::credential_account_id(
            &self.quota_account_ids(quota),
            credential_id,
        )
        .unwrap_or_else(|| credential_id.to_owned());
        credential_providers(row, &self.catalog_providers)
            .into_iter()
            .map(|provider| (provider, account.clone()))
            .collect()
    }

    pub(crate) fn credential_keyed_api_key_providers(
        &self,
    ) -> impl Iterator<Item = (&str, Vec<String>)> {
        self.listed
            .iter()
            .filter(|row| is_credential_keyed_api_key(row))
            .map(|row| {
                (
                    row.id.as_str(),
                    credential_providers(row, &self.catalog_providers),
                )
            })
    }

    pub(crate) fn credential_conditions(
        &self,
        provider: &str,
        account_id: &str,
        quota: Option<&crate::account_quota::AccountQuotaState>,
    ) -> Vec<serde_json::Value> {
        let mut rows = self
            .listed
            .iter()
            .filter_map(|row| Some((row, row.condition.as_ref()?)))
            .filter(|(row, _)| {
                credential_providers(row, &self.catalog_providers)
                    .iter()
                    .any(|id| id == provider)
            })
            .peekable();
        if rows.peek().is_none() {
            return Vec::new();
        }
        let joined = quota.map(|quota| self.quota_account_ids(quota));
        let mut entries = BTreeMap::new();
        for (row, condition) in rows {
            let id = row
                .account_id
                .as_deref()
                .or_else(|| joined.as_ref()?.get(&row.id)?.as_deref())
                .unwrap_or(&row.id);
            if id == account_id {
                entries.insert(
                    &row.id,
                    serde_json::json!({
                        "credential_id": row.id,
                        "condition": crate::account_quota::condition_json(condition),
                    }),
                );
            }
        }
        entries.into_values().collect()
    }

    /// Only metered consumers learn vault payment methods in admission-only
    /// copies. Other consumers keep the catalog facts, as do availability and billing.
    pub(crate) fn admission_facts(
        &self,
        facts: &[ModelFact],
        priced_per_token: bool,
        now_ms: u64,
    ) -> Vec<ModelFact> {
        if !priced_per_token || self.fallback_reason(now_ms).is_some() {
            return facts.to_vec();
        }
        let mut methods_by_provider: std::collections::HashMap<_, BTreeSet<_>> =
            std::collections::HashMap::new();
        for row in self.listed.iter() {
            if row.state != "active"
                || !row
                    .categories
                    .iter()
                    .any(|value| matches!(value.as_str(), "llm-provider" | "llm-gateway"))
            {
                continue;
            }
            let Some(method) = row.auth_method.as_ref().filter(|method| !method.is_empty()) else {
                continue;
            };
            for provider in &row.provider_ids {
                methods_by_provider
                    .entry(provider)
                    .or_default()
                    .insert(method.clone());
            }
        }
        facts
            .iter()
            .cloned()
            .map(|mut fact| {
                if let Some(methods) = methods_by_provider.get(&fact.provider_id) {
                    let auth = fact.auth_methods.get_or_insert_with(Vec::new);
                    for method in methods {
                        if !auth.contains(method) {
                            auth.push(method.clone());
                        }
                    }
                }
                fact
            })
            .collect()
    }

    /// Resolve every provider the listing maps credentials to but that has no
    /// rows in `facts` (the stored catalog rows, before any borrowed rows are
    /// appended): it borrows the rows of the one catalog provider that a
    /// `serves` vendor of its active credentials names. With no such vendor,
    /// or more than one, the provider stays unresolved and gets no rows, so it
    /// has no scores and no prices and is never selected.
    pub(crate) fn catalog_resolution(
        &self,
        facts: &[ModelFact],
    ) -> striatum_core::score_alias::CatalogResolution {
        let catalog: BTreeSet<String> = facts.iter().map(|fact| fact.provider_id.clone()).collect();
        self.catalog_resolution_for_providers(&catalog)
    }

    pub(crate) fn catalog_resolution_for_providers(
        &self,
        catalog: &BTreeSet<String>,
    ) -> striatum_core::score_alias::CatalogResolution {
        striatum_core::score_alias::resolve_catalog_targets(
            catalog,
            self.listed
                .iter()
                .filter(|row| {
                    row.state == "active"
                        && row.categories.iter().any(|category| {
                            matches!(category.as_str(), "llm-provider" | "llm-gateway")
                        })
                })
                .map(|row| striatum_core::score_alias::CredentialVendors {
                    provider_ids: &row.provider_ids,
                    serves: &row.serves,
                }),
        )
    }

    /// [`Self::catalog_resolution`]'s map from each resolved provider to the
    /// catalog provider whose rows it borrows.
    pub(crate) fn catalog_targets(&self, facts: &[ModelFact]) -> BTreeMap<String, String> {
        self.catalog_resolution(facts).targets
    }

    pub(crate) fn refresh_serving_methods_if_changed(
        &mut self,
        state: &crate::account_quota::AccountQuotaState,
        catalog: &striatum_store::CatalogFactsSnapshot,
        at_ms: i64,
        model_pools: &[striatum_core::quota_extract::ModelPool],
    ) {
        let inputs = ServingRefreshInputs::read(self, state, catalog.generation);
        if self.serving_refresh_inputs.as_ref() == Some(&inputs) {
            // Which credentials and accounts can serve each model is unchanged,
            // but concurrency caps read live quota values, so republish them.
            self.concurrency_caps.publish_roster(state);
            // Equal, but possibly read from a newer catalog: hold that one's
            // shared maps, not the replaced catalog's.
            self.serving_refresh_inputs = Some(inputs);
            return;
        }
        self.refresh_serving_methods(state, &catalog.facts, at_ms, model_pools);
        self.serving_refresh_inputs = Some(inputs);
    }

    pub(crate) fn refresh_serving_methods(
        &mut self,
        state: &crate::account_quota::AccountQuotaState,
        facts: &[ModelFact],
        at_ms: i64,
        model_pools: &[striatum_core::quota_extract::ModelPool],
    ) {
        self.serving_refresh_inputs = None;
        #[cfg(test)]
        {
            self.serving_refresh_builds += 1;
        }
        self.concurrency_caps.publish_roster(state);
        self.catalog_providers = facts.iter().collect();
        self.providers.clear();
        self.unmapped_ids.clear();
        for row in self.listed.iter().filter(|row| {
            row.state == "active"
                && row
                    .categories
                    .iter()
                    .any(|category| matches!(category.as_str(), "llm-provider" | "llm-gateway"))
        }) {
            let providers = credential_providers(row, &self.catalog_providers);
            if providers.is_empty() {
                self.unmapped_ids.push(row.id.clone());
            }
            self.providers.extend(providers);
        }
        self.unmapped = self.unmapped_ids.len();
        // Resolved providers have no stored rows; serve them the borrowed rows
        // selection will see so their credential method is known.
        self.priced_targets = self.catalog_targets(facts);
        let mut facts = facts.to_vec();
        striatum_core::score_alias::append_alias_rows(&mut facts, &self.priced_targets);
        self.concurrency_caps.publish_models(&facts);
        let mut catalog: AuthCatalog = facts.iter().collect();
        catalog.providers = self.catalog_providers.providers.clone();
        self.catalog_providers = catalog;
        self.serving = facts
            .iter()
            .map(|fact| {
                let roster = crate::account_selection::roster::billing_roster(
                    state,
                    &fact.provider_id,
                    &fact.model_id,
                    at_ms,
                    model_pools,
                );
                let methods = roster
                    .iter()
                    .flat_map(|account| {
                        account.credentials.iter().filter_map(|record| {
                            let listed = self
                                .listed
                                .iter()
                                .find(|row| row.id == record.credential_id);
                            // A quota identity cannot supply an absent vault auth method.
                            listed
                                .filter(|row| {
                                    credential_serves_fact(row, fact, &self.catalog_providers, self)
                                })
                                .and_then(|row| row.auth_method.clone())
                        })
                    })
                    .collect();
                let listed = self
                    .listed
                    .iter()
                    .filter(|row| credential_serves_fact(row, fact, &self.catalog_providers, self))
                    .filter_map(|row| row.auth_method.clone())
                    .collect();
                (
                    fact.route_id().capacity().to_owned_id(),
                    choose_method(methods, listed),
                )
            })
            .collect();
    }

    pub(crate) fn plane_keys(&self) -> BTreeSet<(String, String)> {
        self.plane_keys_with_targets(&BTreeMap::new())
    }

    pub(crate) fn plane_keys_for_catalog(
        &self,
        snapshot: &crate::fusiform_catalog::CatalogSnapshot,
    ) -> BTreeSet<(String, String)> {
        let (_, providers) = snapshot.provider_index();
        let targets = self.catalog_resolution_for_providers(&providers).targets;
        self.plane_keys_with_targets(&targets)
    }

    fn plane_keys_with_targets(
        &self,
        catalog_targets: &BTreeMap<String, String>,
    ) -> BTreeSet<(String, String)> {
        // Billing loads before the incoming catalog's rows have reached the
        // store and the serving cache, so a new alias may only be known there.
        let target = |provider: &str| {
            striatum_core::score_alias::alias_target(&self.priced_targets, provider)
                .or_else(|| striatum_core::score_alias::alias_target(catalog_targets, provider))
                .unwrap_or(provider)
                .to_owned()
        };
        let mut keys: BTreeSet<_> = self
            .serving
            .iter()
            .filter_map(|(capacity, method)| {
                // A resolved provider is priced on its catalog provider's plane,
                // the only one Fusiform knows, under its own credential method.
                Some((target(capacity.provider()), method.auth_method.clone()?))
            })
            .collect();
        // Selecting a subscription account can resolve a method that is
        // ambiguous across a model's listed credentials. Request those planes
        // even when another method already serves a model on the same provider.
        for row in self.listed.iter() {
            if row.state == "active"
                && row
                    .categories
                    .iter()
                    .any(|category| matches!(category.as_str(), "llm-provider" | "llm-gateway"))
            {
                for provider in &row.provider_ids {
                    if row
                        .auth_method
                        .as_deref()
                        .is_some_and(striatum_core::billing::is_api_metered_auth_method)
                        && self
                            .serving
                            .keys()
                            .any(|capacity| capacity.provider() == provider)
                    {
                        continue;
                    }
                    if let Some(method) = &row.auth_method {
                        keys.insert((target(provider), method.clone()));
                    }
                }
            }
        }
        keys
    }

    /// Only cached data is read here; a selection cannot trigger a catalog call.
    /// `pricing` is the selection's own configuration: a route whose provider
    /// has an operator-configured subscription multiplier keeps the catalog's
    /// base list rates when Fusiform does not cover its plan (see
    /// [`crate::fusiform_catalog::PlaneCatalog::for_route`]).
    pub(crate) fn price_facts(
        &self,
        facts: &mut [ModelFact],
        pricing: &striatum_core::RoutePricing,
    ) {
        // The ignored live replay can run the pre-plane scorer on the same
        // copied database. This switch does not exist in production builds.
        #[cfg(test)]
        if self.legacy_pricing_baseline {
            return;
        }
        let catalog = facts.iter().collect();
        for fact in facts {
            let key = make_capacity_key(&fact.provider_id, &fact.model_id);
            let method = self.serving_method(fact, &catalog);
            let catalog_key = striatum_core::score_alias::catalog_key(&self.priced_targets, &key);
            let multiplier_configured = pricing.subscription_multiplier(&key).is_some();
            fact.billing_plane = Some(self.billing_catalog.for_route(
                &catalog_key,
                &method,
                multiplier_configured,
            ));
        }
    }

    /// The key pool of a routing provider that exists only as vault credential
    /// mappings: every llm-provider API key whose `provider_ids` names it, in
    /// any lifecycle state (a key the vault marks unusable is reported as such,
    /// not dropped). The workspace is the row's `account_id`. An unknown or stale
    /// listing, or no mapped credential, refuses by name: guessing a key would
    /// send on the wrong account or on the subscription logins.
    pub(crate) fn pool_keys(
        &self,
        provider: &str,
        now_ms: u64,
    ) -> Result<Vec<striatum_core::key_pool::PoolKey>, (String, String)> {
        let unresolved = |detail: &str| {
            Err((
                EXPLICIT_PROVIDER_CREDENTIAL_UNRESOLVED.to_string(),
                format!("no vault credential resolves provider {provider}: {detail}"),
            ))
        };
        if self.reached_at_ms.is_none() {
            return unresolved("the credential listing has not been read");
        }
        if !self.listing_serves_selection(now_ms) {
            return unresolved("the credential listing is over a day old");
        }
        let keys: Vec<_> = self
            .listed
            .iter()
            .filter(|row| {
                row.categories
                    .iter()
                    .any(|category| matches!(category.as_str(), "llm-provider" | "llm-gateway"))
                    && row.provider_ids.iter().any(|id| id == provider)
                    // A key pool holds API keys only. A login can share a label
                    // with a key (`oauth:anthropic:ysample` beside
                    // `apikey:anthropic:ysample`); even a mis-mapped login must
                    // never be pinned as a pool key.
                    && row.id.starts_with("apikey:")
            })
            .map(|row| {
                striatum_core::key_pool::PoolKey::new(
                    &row.id,
                    row.account_id.as_deref(),
                    &row.state,
                )
            })
            .collect();
        if keys.is_empty() {
            return unresolved("no llm-provider credential lists it in provider_ids");
        }
        Ok(keys)
    }

    pub fn note_failure(&mut self, error: impl ToString) {
        self.last_error = Some(error.to_string());
        self.list_reads.send_replace(());
    }

    /// Why the listing doesn't tell which providers have a login.
    fn fallback_reason(&self, now_ms: u64) -> Option<(Concern, Vec<Option<Cause>>)> {
        let mut additional_causes = Vec::new();
        let (reason, summary, cause) = if self.reached_at_ms.is_none() {
            (
                NOT_LISTED,
                "AI Model Routing hasn't received the list of your logins from the Credential Vault yet; it keeps asking by itself and until then uses the last list it knows, if there is one.",
                causes::local_cause(&common::LOGINS_LOADING, []),
            )
        } else if !self.listing_is_fresh(now_ms) {
            // Health flags the delay before routing stops using the old list.
            let definition = if self.listing_serves_selection(now_ms) {
                &causes::health::LOGINS_REFRESH_DELAYED
            } else {
                &common::LOGINS_STALE
            };
            (
                "credential listing stale (over 15 minutes)",
                "AI Model Routing has had no answer from the Credential Vault about your logins for over 15 minutes; it uses the last list for up to a day and keeps asking by itself.",
                causes::local_cause(definition, []),
            )
        } else if self.providers.is_empty() {
            let cause = if self.unreadable > 0 {
                causes::local_cause(&causes::health::LOGINS_UNREADABLE, [])
            } else if self.can_confirm_missing_login(now_ms) {
                causes::local_cause(&common::LOGINS_MISSING, [])
            } else if self.login_listing_is_current_and_readable(now_ms) {
                let mut withheld = self
                    .withheld_chat_groups()
                    .into_iter()
                    .map(common::keys_withheld);
                let first = withheld.next().flatten();
                additional_causes.extend(withheld);
                first
            } else {
                None
            };
            (
                "no credentials map to catalog providers",
                "AI Model Routing finds no login for an AI provider in the Credential Vault that it can use; if this stays, sign in with `ck auth login`.",
                cause,
            )
        } else {
            return None;
        };
        Some((unknown_reach(reason, summary, cause), additional_causes))
    }

    #[cfg(test)]
    pub(crate) fn health(&self, now_ms: u64) -> (Health, serde_json::Value) {
        self.health_since_start(now_ms, std::time::Duration::from_secs(61))
    }

    pub(crate) fn health_since_start(
        &self,
        now_ms: u64,
        elapsed: std::time::Duration,
    ) -> (Health, serde_json::Value) {
        let mut health = Health::default();
        // A fresh computer has no sign-ins yet: the vault answered and listed
        // nothing. That is the normal first start, not a fault, so it stays
        // ok and only says why nothing is routable yet. Logins that exist but
        // map to no catalog provider still degrade health below.
        if self.listing_is_fresh(now_ms) && self.listed.is_empty() && self.unreadable == 0 {
            health.note("no model sign-ins in the vault yet");
        } else if let Some((concern, additional_causes)) = self.fallback_reason(now_ms) {
            if self.reached_at_ms.is_none() {
                health.add_pending(concern, elapsed);
            } else {
                health.add_with_additional_causes(concern, additional_causes);
            }
        } else if self.unreadable > 0 {
            health.add(Concern {
                area: Area::Logins,
                note: format!(
                    "{} reachability: {} unreadable credential rows skipped",
                    crate::legacy_wire::BROCA,
                    self.unreadable
                ),
                summary: "AI Model Routing couldn't read some entries of the Credential Vault and leaves them out; it works with your other logins.",
                cause: causes::local_cause(&causes::health::LOGINS_UNREADABLE, []),
            });
        }
        (health, self.health_metrics())
    }

    fn health_metrics(&self) -> serde_json::Value {
        serde_json::json!({
            "activeCredentials": self.active,
            "unmappedCredentials": self.unmapped,
            "unmappedCredentialIds": self.unmapped_ids,
            "unreadableCredentials": self.unreadable,
            "lastReachedAtMs": self.reached_at_ms,
            "lastError": self.last_error,
            "view": self.view,
        })
    }

    #[cfg(test)]
    pub(crate) fn health_report(&self, now_ms: u64) -> subc_protocol::session::HealthReport {
        let (health, metrics) = self.health(now_ms);
        health.report(metrics).into_parts().0
    }

    #[cfg(test)]
    pub(crate) fn statically_served_routes(&self, facts: &[ModelFact]) -> HashSet<String> {
        let catalog = facts.iter().collect();
        facts
            .iter()
            .filter(|fact| {
                self.listed
                    .iter()
                    .any(|row| credential_serves_fact(row, fact, &catalog, self))
            })
            .map(|fact| make_route_key(&fact.provider_id, &fact.model_id, fact.variant.as_deref()))
            .collect()
    }

    /// Rows arrive already filtered for catalog withdrawals. When the vault
    /// listing is unknown, stale, or has no mapped providers, unrestricted models
    /// fall back to that served catalog, never the caller's host list. A fresh
    /// listing also resolves membership through uniquely matching `serves` vendors.
    /// Restricted models cannot use the catalog fallback: an active credential
    /// in a fresh listing must join the provider and satisfy the login allowlist.
    #[cfg(test)]
    pub fn served_routes(&self, facts: &[ModelFact], now_ms: u64) -> (Vec<String>, Option<String>) {
        let fallback = self.fallback_reason(now_ms);
        let catalog = facts.iter().collect();
        let routes = facts
            .iter()
            .filter(|fact| {
                (fallback.is_some() && fact.auth_methods.is_none())
                    || (self.listing_is_fresh(now_ms)
                        && self
                            .listed
                            .iter()
                            .any(|row| credential_serves_fact(row, fact, &catalog, self)))
            })
            .map(|fact| make_route_key(&fact.provider_id, &fact.model_id, fact.variant.as_deref()))
            .collect();
        (routes, fallback.map(|(concern, _)| concern.note))
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn withheld_groups_follow_the_permissions_that_the_vault_names() {
        let mut cache = BrocaCredentials::default();
        let mut now = 1_000;
        let mut withheld = |change: &dyn Fn(&mut ScopedCredentialListing)| {
            let mut rows = listing(vec![]);
            rows.grant_tuples = every_permission();
            change(&mut rows);
            now += 1;
            cache.apply_listing(&rows, now);
            (
                cache.withheld_groups().to_vec(),
                cache.withheld_chat_groups(),
            )
        };
        let nothing = (vec![], vec![]);
        // Nobody can tell yet whether this vault names permissions at all.
        assert_eq!(withheld(&|rows| rows.grant_tuples.clear()), nothing);
        assert_eq!(withheld(&|_| {}), nothing);
        assert_eq!(
            withheld(&|rows| rows
                .grant_tuples
                .retain(|grant| grant.selector != GATEWAY_KEYS)),
            (vec![GATEWAY_KEYS], vec![GATEWAY_KEYS])
        );
        // Permission to read keys isn't permission to list them.
        assert_eq!(
            withheld(&|rows| rows.grant_tuples[2].operation = "read".into()),
            (vec![MEDIA_KEYS], vec![])
        );
        assert_eq!(
            withheld(&|rows| rows.grant_tuples.clear()),
            (
                vec![MODEL_KEYS, GATEWAY_KEYS, MEDIA_KEYS],
                vec![MODEL_KEYS, GATEWAY_KEYS]
            )
        );
        assert_eq!(
            withheld(&|rows| {
                rows.grant_tuples.pop();
                rows.undecodable_grants.push("example".into());
            }),
            nothing
        );
        assert_eq!(withheld(&|_| {}), nothing);
    }

    #[test]
    fn quiet_confirmed_watch_keeps_every_listing_age_gate_open() {
        let mut cache = BrocaCredentials::default();
        let mut login = credential("oauth:anthropic:login", &["anthropic"]);
        login.auth_method = Some("claude-code".into());
        let mut key = credential("apikey:metered:key", &["metered"]);
        key.auth_method = Some("apikey".into());
        key.credential_type = "apikey".into();
        let mut rows = listing(vec![login, key]);
        rows.grant_tuples
            .push(cortexkit_claustrum_client::ListedGrant {
                selector_kind: "category".into(),
                selector: "media-provider".into(),
                operation: "list".into(),
            });
        let now = crate::now_ms();
        cache.apply_listing(&rows, now - MAX_AGE_MS - 1);
        assert!(!cache.listing_is_fresh(now));
        cache.set_watch_confirmed(Some("unapplied-view"));
        assert!(!cache.listing_is_fresh(now));
        cache.set_watch_confirmed(Some(&rows.view));
        assert!(cache.listing_is_fresh(now));
        assert!(!cache.api_key_credentials_by_provider(now).is_empty());
        assert!(!cache
            .serving_identities(&crate::tests::fact("anthropic", "sonnet"))
            .is_empty());
        assert!(cache.media_listing_ready(now));
        assert!(cache.pool_keys("metered", now).is_ok());
        assert!(cache.fallback_reason(now).is_none());
        cache.set_watch_confirmed(None);
        assert!(!cache.listing_is_fresh(now));
        assert!(cache.api_key_credentials_by_provider(now).is_empty());
        assert!(cache
            .serving_identities(&crate::tests::fact("anthropic", "sonnet"))
            .is_empty());
        assert!(!cache.media_listing_ready(now));
        assert!(cache.fallback_reason(now).is_some());
        // Choices keep using the list for a day, so a key pool does as well.
        assert!(cache.listing_serves_selection(now));
        assert!(cache.pool_keys("metered", now).is_ok());
        let next_day = now - MAX_AGE_MS - 1 + SELECTION_MAX_AGE_MS;
        assert!(!cache.listing_serves_selection(next_day));
        assert!(cache.pool_keys("metered", next_day).is_err());
    }

    #[test]
    fn positive_listing_keeps_a_still_allowed_roster_method() {
        let mut credentials = super::BrocaCredentials::default();
        let mut fact = crate::tests::fact("vendor", "listed");
        credentials.catalog_providers = [&fact].into_iter().collect();
        credentials.serving.insert(
            fact.route_id().capacity().to_owned_id(),
            super::ServingMethod {
                auth_method: Some("custom-signin".into()),
                reason: "roster".into(),
            },
        );
        fact.auth_methods = Some(vec!["apikey".into(), "custom-signin".into()]);
        fact.login_methods_documented = true;
        let catalog = [&fact].into_iter().collect();
        assert_eq!(
            credentials.serving_method(&fact, &catalog).reason,
            "roster",
            "new positive coverage must not discard a valid quota roster choice"
        );

        let mut other = crate::tests::fact("other-vendor", "listed");
        other.auth_methods = Some(vec!["another-signin".into()]);
        other.login_methods_documented = true;
        let catalog = [&fact, &other].into_iter().collect();
        assert_eq!(
            credentials.serving_method(&fact, &catalog).reason,
            "roster",
            "a different provider's coverage must not affect this model's pricing"
        );
    }

    #[test]
    fn last_fact_for_a_capacity_wins_when_refreshing_serving_methods() {
        let mut credentials = BrocaCredentials::default();
        let mut row = credential("vendor-key", &["vendor"]);
        row.credential_type = "apikey".into();
        row.auth_method = Some("apikey".into());
        credentials.apply_listing(&listing(vec![row]), 1);

        let model = "Team/Model:Preview";
        let mut allowed = crate::tests::fact("vendor", model);
        allowed.auth_methods = Some(vec!["apikey".into()]);
        let mut denied = allowed.clone();
        denied.variant = Some("large".into());
        denied.auth_methods = Some(Vec::new());

        let capacity = CapacityId::from_parts("vendor", model);
        for (facts, expected) in [
            ([allowed.clone(), denied.clone()], None),
            ([denied, allowed], Some("apikey")),
        ] {
            credentials.refresh_serving_methods(&Default::default(), &facts, 1, &[]);
            assert_eq!(
                credentials.serving[&capacity as &dyn CapacityLookup]
                    .auth_method
                    .as_deref(),
                expected
            );
        }
    }

    #[test]
    fn serving_generation_compares_values_and_preserves_old_snapshots() {
        let mut credentials = super::BrocaCredentials::api_test_credentials(&facts());
        let original = credentials.snapshot();
        let initial = credentials.serving_generation();
        assert_eq!(initial, original.serving_generation());
        let listing = cortexkit_claustrum_client::ScopedCredentialListing {
            view: credentials.view.clone().unwrap(),
            credentials: credentials.listed_credentials().to_vec(),
            ..Default::default()
        };
        credentials.apply_listing(&listing, 999);
        assert_eq!(
            initial,
            credentials.serving_generation(),
            "reached_at_ms is not serving data"
        );
        let catalog = credentials.billing_catalog.clone();
        credentials.publish_billing_catalog(catalog);
        assert_eq!(initial, credentials.serving_generation());
        let declarations = credentials.runner_declarations.clone();
        credentials.runner_declarations = declarations;
        assert_eq!(initial, credentials.serving_generation());
        credentials.refresh_serving_methods(&Default::default(), &facts(), 999, &[]);
        let refreshed = credentials.serving_generation();
        credentials.refresh_serving_methods(&Default::default(), &facts(), 1000, &[]);
        assert_eq!(refreshed, credentials.serving_generation());
        let mut previous = refreshed;
        macro_rules! changes {
            ($change:expr) => {{
                $change;
                let next = credentials.serving_generation();
                assert_ne!(previous, next);
                previous = next;
            }};
        }
        changes!(credentials.view = Some("different-view".into()));
        changes!(credentials.listed[0].state = "disabled".into());
        changes!(credentials
            .wire_apis
            .insert("provider/model".into(), "messages".into()));
        changes!(credentials.wire_api_models.insert("provider/model".into()));
        changes!(credentials
            .priced_targets
            .insert("pool".into(), "provider".into()));
        changes!(credentials
            .runner_routed_accounts
            .insert("runner".into(), vec!["oauth".into()]));
        changes!(credentials.billing_catalog = Default::default());
        let declaration = crate::routing_v1::runners::parse_declaration(&serde_json::json!({
            "runner": {"follows_account_choice":true}
        }))
        .unwrap()
        .unwrap();
        changes!(credentials
            .runner_declarations
            .insert("generation-runner".into(), declaration));
        assert_ne!(previous, initial);
        assert_eq!(
            original.serving_generation(),
            initial,
            "an old request keeps its own generation"
        );
    }

    fn serving_refresh_case(
        change: impl FnOnce(
            &striatum_store::SqliteRouteStateStore,
            &mut BrocaCredentials,
            &mut crate::account_quota::AccountQuotaState,
        ),
        rebuilds: usize,
    ) {
        use crate::account_quota::{RosterIdentity, StoredReading, VaultRoster};
        use crate::routing_v1::request_cpu_bench as bench;
        let fixture = bench::representative_fixture(bench::FixtureCounts {
            subscription_rules: 1,
            exclusion_rules: 1,
            runner_route_rules: 0,
            catalog_facts: 3,
            listed_credentials: 2,
        });
        let mut credentials = fixture.credentials().lock().unwrap().snapshot();
        let mut state = crate::account_quota::AccountQuotaState {
            roster: Some(VaultRoster {
                view: "roster".into(),
                fetched_at_ms: 1,
                grants: vec![],
                identities: vec![RosterIdentity {
                    refresh_adapter: "adapter".into(),
                    account_id: "account".into(),
                    credential_ids: vec![credentials.listed[0].id.clone()],
                    active_credential_ids: vec![],
                    first_seen_ms: 1,
                    plan_tier: None,
                }],
            }),
            ..Default::default()
        };
        state.readings.readings.insert(
            ("adapter".into(), "account".into()),
            StoredReading {
                provider: "adapter".into(),
                account_id: "account".into(),
                entry: serde_json::json!({"apiProvider":"cpu-provider-0"}),
                received_at_ms: 1,
                tombstoned_at_ms: None,
            },
        );
        let catalog = fixture.store().get_selection_catalog().unwrap();
        let initial = credentials.serving_refresh_builds;
        credentials.refresh_serving_methods_if_changed(&state, &catalog, 1, &[]);
        assert_eq!(credentials.serving_refresh_builds, initial + 1);
        change(fixture.store(), &mut credentials, &mut state);
        let catalog = fixture.store().get_selection_catalog().unwrap();
        credentials.refresh_serving_methods_if_changed(&state, &catalog, 100_000_000, &[]);
        assert_eq!(credentials.serving_refresh_builds, initial + rebuilds);
    }

    #[test]
    fn serving_refresh_unchanged_second_pass_does_not_rebuild() {
        serving_refresh_case(|_, _, _| {}, 1);
    }

    #[test]
    fn serving_refresh_catalog_generation_change_rebuilds() {
        serving_refresh_case(
            |store, _, _| {
                store
                    .with_writer_for_test(|connection| {
                        connection.execute(
                            "UPDATE model_facts SET auth_methods_json='[\"apikey\"]'",
                            [],
                        )
                    })
                    .unwrap();
            },
            2,
        );
    }

    #[test]
    fn serving_refresh_credential_listing_change_rebuilds() {
        serving_refresh_case(
            |_, credentials, _| {
                let mut rows = credentials.listed.to_vec();
                rows[0].state = "disabled".into();
                credentials.apply_listing(
                    &ScopedCredentialListing {
                        view: "changed-listing".into(),
                        credentials: rows,
                        ..Default::default()
                    },
                    2,
                );
            },
            2,
        );
    }

    #[test]
    fn serving_refresh_equal_listing_with_new_view_rebuilds() {
        serving_refresh_case(
            |_, credentials, _| {
                let rows = credentials.listed.to_vec();
                credentials.apply_listing(
                    &ScopedCredentialListing {
                        view: "new-view".into(),
                        credentials: rows,
                        ..Default::default()
                    },
                    2,
                );
            },
            2,
        );
    }

    #[test]
    fn serving_refresh_runner_declarations_change_rebuilds() {
        serving_refresh_case(
            |_, credentials, _| {
                let declaration =
                    crate::routing_v1::runners::parse_declaration(&serde_json::json!({
                        "runner":{"follows_account_choice":true}
                    }))
                    .unwrap()
                    .unwrap();
                credentials
                    .runner_declarations
                    .insert("changed-runner".into(), declaration);
            },
            2,
        );
    }

    #[test]
    fn serving_refresh_billing_catalog_change_rebuilds() {
        serving_refresh_case(
            |_, credentials, _| {
                assert_ne!(credentials.billing_catalog, Default::default());
                credentials.publish_billing_catalog(Default::default());
            },
            2,
        );
    }

    #[test]
    fn serving_refresh_wire_apis_change_rebuilds() {
        serving_refresh_case(
            |_, credentials, _| {
                credentials
                    .wire_apis
                    .insert("cpu-provider-0/model-0".into(), "messages".into());
            },
            2,
        );
    }

    #[test]
    fn serving_refresh_roster_identity_change_rebuilds() {
        serving_refresh_case(
            |_, _, state| {
                state.roster.as_mut().unwrap().identities[0]
                    .credential_ids
                    .push("another-credential".into());
            },
            2,
        );
    }

    #[test]
    fn serving_refresh_account_provider_link_change_rebuilds() {
        serving_refresh_case(
            |_, _, state| {
                state.readings.readings.values_mut().next().unwrap().entry["apiProvider"] =
                    serde_json::json!("another-provider");
            },
            2,
        );
    }

    #[test]
    fn serving_refresh_quota_value_only_change_does_not_rebuild() {
        serving_refresh_case(
            |_, _, state| {
                let reading = state.readings.readings.values_mut().next().unwrap();
                reading.entry["usage"] = serde_json::json!({"primary":{"used_percent":90}});
                reading.received_at_ms += 60_000;
                state.roster.as_mut().unwrap().fetched_at_ms += 60_000;
            },
            1,
        );
    }

    #[test]
    fn api_key_provider_mapping_uses_active_metadata_and_expires() {
        let mut explicit = credential("opaque-key", &["opencode-go", "another-provider"]);
        explicit.auth_method = Some("apikey".into());
        let mut inferred = credential("unrelated-name", &[]);
        inferred.auth_method = Some("apikey".into());
        inferred.serves = vec!["kimi-for-coding".into()];
        let mut inactive = explicit.clone();
        inactive.id = "inactive".into();
        inactive.state = "disabled".into();
        let mut other_category = explicit.clone();
        other_category.id = "other-category".into();
        other_category.categories = vec!["storage".into()];
        let mut oauth = explicit.clone();
        oauth.id = "oauth-record".into();
        oauth.auth_method = Some("oauth".into());
        let mut unmapped = inferred.clone();
        unmapped.id = "unmapped".into();
        unmapped.serves = vec!["unknown".into()];
        let mut cache = BrocaCredentials::default();
        cache.catalog_providers.providers = ["kimi-for-coding".into()].into();
        cache.apply_listing(
            &listing(vec![
                explicit,
                inferred,
                inactive,
                other_category,
                oauth,
                unmapped,
            ]),
            100,
        );
        assert_eq!(
            cache.api_key_credentials_by_provider(100),
            BTreeMap::from([
                ("opencode-go".into(), ["opaque-key".into()].into()),
                ("another-provider".into(), ["opaque-key".into()].into()),
                ("kimi-for-coding".into(), ["unrelated-name".into()].into()),
            ])
        );
        assert!(cache
            .api_key_credentials_by_provider(100 + MAX_AGE_MS + 1)
            .is_empty());
    }

    #[test]
    fn listed_credentials_preserve_the_vault_type_without_adapter_inference() {
        let mut credentials = super::BrocaCredentials::default();
        credentials.apply_listing(
            &cortexkit_claustrum_client::ScopedCredentialListing {
                view: "type-facts".into(),
                credentials: vec![cortexkit_claustrum_client::ListedCredential {
                    id: "opaque-id".into(),
                    credential_type: "apikey".into(),
                    refresh_adapter: Some("chatgpt".into()),
                    ..Default::default()
                }],
                ..Default::default()
            },
            1,
        );
        assert_eq!(
            credentials.listed_credentials()[0].credential_type,
            "apikey"
        );
        assert_eq!(credentials.listed_credentials()[0].id, "opaque-id");
    }

    use super::*;
    use cortexkit_claustrum_client::{
        ClaustrumCredentialResolver, CredentialGetTarget, CredentialResolver,
        CredentialResolverError, CredentialResolverFuture, ListedCredential,
    };
    use serde_json::{json, Value};
    use subc_protocol::session::HealthStatus;

    #[test]
    fn serving_method_prefers_roster_and_marks_mixed_rosters_ambiguous() {
        let listed = BTreeSet::from(["apikey".into(), "chatgpt".into()]);
        let choice = choose_method(BTreeSet::from(["chatgpt".into()]), listed.clone());
        assert_eq!(choice.auth_method.as_deref(), Some("chatgpt"));
        assert_eq!(choice.reason, "roster");
        let mixed = choose_method(
            BTreeSet::from(["oauth".into(), "antigravity".into()]),
            listed,
        );
        assert_eq!(mixed.auth_method, None);
        assert!(mixed.reason.starts_with("ambiguous (roster:"));
    }

    #[test]
    fn empty_roster_uses_only_a_single_distinct_listed_method() {
        let single = choose_method(BTreeSet::new(), BTreeSet::from(["apikey".into()]));
        assert_eq!(single.auth_method.as_deref(), Some("apikey"));
        assert_eq!(single.reason, "single listed method");
        let mixed = choose_method(
            BTreeSet::new(),
            BTreeSet::from(["apikey".into(), "oauth".into()]),
        );
        assert_eq!(mixed.auth_method, None);
        assert!(mixed.reason.starts_with("ambiguous"));
    }

    #[test]
    fn plane_keys_include_selected_account_methods_when_provider_serving_is_ambiguous() {
        let mut credentials = BrocaCredentials::default();
        credentials.listed = ["apikey", "antigravity"]
            .into_iter()
            .map(|method| ListedCredential {
                id: format!("{method}:google"),
                state: "active".into(),
                categories: vec!["llm-provider".into()],
                provider_ids: vec!["google".into()],
                auth_method: Some(method.into()),
                ..Default::default()
            })
            .collect();
        credentials.serving = [
            (
                CapacityId::from_parts("google".into(), "gemini-4-carbon".into()),
                ServingMethod {
                    auth_method: Some("apikey".into()),
                    reason: "roster".into(),
                },
            ),
            (
                CapacityId::from_parts("google".into(), "antigravity-gemini-4-carbon".into()),
                choose_method(
                    BTreeSet::new(),
                    BTreeSet::from(["apikey".into(), "antigravity".into()]),
                ),
            ),
        ]
        .into();
        assert_eq!(
            credentials.plane_keys(),
            BTreeSet::from([
                ("google".into(), "apikey".into()),
                ("google".into(), "antigravity".into()),
            ])
        );
    }

    #[test]
    fn gateway_category_resolves_its_own_provider_to_the_anthropic_plane() {
        let mut row = credential("company-gateway", &["anthropic-gw-acme"]);
        row.categories = vec!["llm-gateway".into()];
        row.serves = vec!["anthropic".into()];
        row.auth_method = Some("gateway".into());
        let facts = vec![crate::tests::fact("anthropic", "claude")];
        let mut cache = BrocaCredentials::default();
        cache.apply_listing(&listing(vec![row.clone()]), 1);
        cache.refresh_serving_methods(&Default::default(), &facts, 1, &[]);
        assert_eq!(
            cache.catalog_targets(&facts),
            BTreeMap::from([("anthropic-gw-acme".into(), "anthropic".into())])
        );
        assert_eq!(
            cache.serving
                [&CapacityId::from_parts("anthropic-gw-acme", "claude") as &dyn CapacityLookup]
                .auth_method
                .as_deref(),
            Some("gateway")
        );
        assert_eq!(
            cache.plane_keys(),
            BTreeSet::from([("anthropic".into(), "gateway".into())])
        );
        assert_eq!(cache.health_report(1).status, HealthStatus::Ok);
        assert_eq!(
            cache.health_report(1).metrics.unwrap()["activeCredentials"],
            1
        );

        for state in ["disabled", "revoked"] {
            row.state = state.into();
            cache.apply_listing(
                &ScopedCredentialListing {
                    view: state.into(),
                    credentials: vec![row.clone()],
                    ..Default::default()
                },
                2,
            );
            cache.refresh_serving_methods(&Default::default(), &facts, 2, &[]);
            assert!(cache.catalog_targets(&facts).is_empty());
            assert!(cache.plane_keys().is_empty());
        }
    }

    #[test]
    fn missing_gateway_grant_keeps_provider_listing_and_warns_once() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Warnings(Arc<AtomicUsize>);
        impl tracing::Subscriber for Warnings {
            fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
                *metadata.level() == tracing::Level::WARN
            }
            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }
            fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
            fn event(&self, _: &tracing::Event<'_>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
            fn enter(&self, _: &tracing::span::Id) {}
            fn exit(&self, _: &tracing::span::Id) {}
        }
        let warnings = Arc::new(AtomicUsize::new(0));
        let _subscriber = tracing::subscriber::set_default(Warnings(warnings.clone()));
        let mut cache = BrocaCredentials::default();
        let provider_listing = listing(vec![credential("direct-key", &["anthropic"])]);
        let facts = vec![crate::tests::fact("anthropic", "claude")];
        assert!(cache.apply_listing(&provider_listing, 1));
        assert!(!cache.apply_listing(&provider_listing, 2));
        cache.refresh_serving_methods(&Default::default(), &facts, 2, &[]);
        assert_eq!(warnings.load(Ordering::SeqCst), 1);
        assert_eq!(cache.listed_credentials().len(), 1);
        assert_eq!(cache.health_report(2).status, HealthStatus::Ok);
        assert!(!cache
            .plane_keys()
            .iter()
            .any(|(_, method)| method == "gateway"));

        let mut granted = provider_listing;
        granted
            .grant_tuples
            .push(cortexkit_claustrum_client::ListedGrant {
                selector_kind: "category".into(),
                selector: "llm-gateway".into(),
                operation: "list".into(),
            });
        let mut granted_cache = BrocaCredentials::default();
        granted_cache.apply_listing(&granted, 3);
        assert_eq!(warnings.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn methods_come_from_metadata_never_credential_ids() {
        let mut row = credential("chatgpt:openai:misleading", &["openai"]);
        row.credential_type = "apikey".into();
        row.auth_method = Some("apikey".into());
        row.refresh_adapter = Some("chatgpt".into());
        let mut credentials = BrocaCredentials::default();
        credentials.apply_listing(&listing(vec![row]), 1);
        credentials.refresh_serving_methods(
            &crate::account_quota::AccountQuotaState::default(),
            &[crate::tests::fact("openai", "example")],
            1,
            &[],
        );
        assert_eq!(
            credentials.serving
                [&CapacityId::from_parts("openai", "example") as &dyn CapacityLookup]
                .auth_method
                .as_deref(),
            Some("apikey")
        );
    }

    fn metered_fact() -> ModelFact {
        let mut fact = crate::tests::fact("mapped", "metered");
        fact.billing_plane = Some(striatum_core::billing::BillingPlane {
            provider_id: "mapped".into(),
            auth_method: "apikey".into(),
            kind: "upstream".into(),
            selection_reason: "test credential".into(),
            rates: std::collections::BTreeMap::from([(
                "rate.output".into(),
                striatum_core::billing::BillingRate::Priced { rate: 0.75 },
            )]),
        });
        fact
    }

    fn admission_refusals(
        cache: &BrocaCredentials,
        facts: &[ModelFact],
        consumer: crate::select_policy::Consumer,
    ) -> std::collections::HashMap<String, String> {
        crate::select_policy::candidate_rejections_priced(
            &cache.admission_facts(facts, true, 1),
            Some(consumer),
            true,
            None,
            cache.subscription_plan_providers().as_ref(),
            None,
        )
        .into_iter()
        .map(|(route, reason)| (route.legacy_route_key(), reason))
        .collect()
    }

    #[test]
    fn active_apikey_mapping_admits_metered_routes_without_changing_catalog_policy() {
        let consumer = true;
        let mut row = credential("oauth:misleading", &["mapped"]);
        row.credential_type = "apikey".into();
        row.auth_method = Some("apikey".into());
        let mut cache = BrocaCredentials::default();
        cache.apply_listing(&listing(vec![row]), 1);
        cache.publish_plan_prices(&json!({"prices": []}));
        let mut facts = vec![metered_fact(), metered_fact()];
        facts[1].model_id = "other".into();
        facts[1].auth_methods = Some(vec!["oauth".into()]);
        for consumer in [
            crate::select_policy::Consumer::Codemode,
            crate::select_policy::Consumer::Flow,
        ] {
            assert!(admission_refusals(&cache, &facts, consumer).is_empty());
        }
        let enriched = cache.admission_facts(&facts, consumer, 1);
        assert_eq!(enriched[0].auth_methods, Some(vec!["apikey".into()]));
        assert_eq!(
            enriched[1].auth_methods,
            Some(vec!["oauth".into(), "apikey".into()])
        );
        assert_eq!(facts[0].auth_methods, None);
        assert_eq!(facts[1].auth_methods, Some(vec!["oauth".into()]));
        assert!(!cache
            .served_routes(&facts, 1)
            .0
            .contains(&"mapped/other".into()));
        assert_eq!(cache.admission_facts(&enriched, consumer, 1), enriched);
        assert_eq!(
            cache.admission_facts(&facts, consumer, MAX_AGE_MS + 2),
            facts
        );
        cache.apply_listing(
            &ScopedCredentialListing {
                view: "removed".into(),
                ..Default::default()
            },
            2,
        );
        assert_eq!(cache.admission_facts(&facts, consumer, 2), facts);
    }

    #[test]
    fn oauth_and_chatgpt_credentials_do_not_admit_metered_consumers() {
        for (kind, method) in [
            ("oauth", "oauth"),
            ("chatgpt", "chatgpt"),
            ("apikey", "chatgpt"),
            ("apikey", "oauth"),
        ] {
            let mut row = credential("apikey:misleading", &["mapped"]);
            row.credential_type = kind.into();
            row.auth_method = Some(method.into());
            let mut cache = BrocaCredentials::default();
            cache.apply_listing(&listing(vec![row]), 1);
            cache.publish_plan_prices(&json!({"prices": []}));
            for consumer in [
                crate::select_policy::Consumer::Codemode,
                crate::select_policy::Consumer::Flow,
            ] {
                assert!(
                    admission_refusals(&cache, &[metered_fact()], consumer)
                        .contains_key("mapped/metered"),
                    "{kind} / {method}"
                );
            }
        }
    }

    #[test]
    fn inactive_unmapped_and_unknown_credentials_do_not_supply_apikey_auth() {
        let consumer = true;
        let mut inactive = credential("apikey:inactive", &["mapped"]);
        inactive.credential_type = "apikey".into();
        inactive.state = "dead".into();
        let mut unmapped = credential("apikey:mapped", &["elsewhere"]);
        unmapped.credential_type = "apikey".into();
        let unknown = credential("apikey:unknown", &["mapped"]);
        let mut other_category = inactive.clone();
        other_category.state = "active".into();
        other_category.categories = vec!["web-search".into()];
        let mut cache = BrocaCredentials::default();
        cache.apply_listing(
            &listing(vec![inactive, unmapped, unknown, other_category]),
            1,
        );
        cache.publish_plan_prices(&json!({"prices": []}));
        let facts = [metered_fact()];
        assert_eq!(
            cache.admission_facts(&facts, consumer, 1)[0].auth_methods,
            None
        );
        assert!(
            admission_refusals(&cache, &facts, crate::select_policy::Consumer::Codemode)
                .contains_key("mapped/metered")
        );
        cache.apply_listing(
            &ScopedCredentialListing {
                view: "removed".into(),
                ..Default::default()
            },
            2,
        );
        assert_eq!(
            cache.admission_facts(&facts, consumer, 2)[0].auth_methods,
            None
        );
    }

    #[test]
    fn ordinary_consumers_keep_catalog_admission_facts_with_or_without_vault_apikeys() {
        use crate::select_policy::{candidate_rejections, Consumer};
        let mut facts = vec![metered_fact(), metered_fact(), metered_fact()];
        for (fact, provider) in facts
            .iter_mut()
            .zip(["openai", "openrouter", "fireworks-ai"])
        {
            fact.provider_id = provider.into();
            fact.billing_plane.as_mut().unwrap().provider_id = provider.into();
        }
        facts[1].auth_methods = Some(vec!["oauth".into()]);
        facts[2].auth_methods = Some(vec![]);
        let mut row = credential("opaque", &["openai", "openrouter", "fireworks-ai"]);
        row.credential_type = "apikey".into();
        let mut cache = BrocaCredentials::default();
        cache.apply_listing(&listing(vec![row]), 1);
        let absent = BrocaCredentials::default();
        let plans = HashSet::new();
        let allowed_providers = ["openai".into()];
        for consumer in [
            Some(Consumer::Mason),
            Some(Consumer::Sidekick),
            Some(Consumer::Athena),
            Some(Consumer::Core),
            Some(Consumer::Lab),
            None,
        ] {
            let with_vault = cache.admission_facts(&facts, false, 1);
            let without_vault = absent.admission_facts(&facts, false, 1);
            assert_eq!(with_vault, facts, "{consumer:?}");
            assert_eq!(with_vault, without_vault, "{consumer:?}");
            for allowed in [None, Some(allowed_providers.as_slice())] {
                assert_eq!(
                    candidate_rejections(&with_vault, consumer, allowed, Some(&plans)),
                    candidate_rejections(&without_vault, consumer, allowed, Some(&plans)),
                    "{consumer:?}"
                );
            }
        }
    }

    #[test]
    fn vault_apikey_does_not_bypass_plan_membership_or_output_price_requirements() {
        let mut row = credential("opaque", &["mapped"]);
        row.credential_type = "apikey".into();
        row.auth_method = Some("apikey".into());
        let mut cache = BrocaCredentials::default();
        cache.apply_listing(&listing(vec![row]), 1);
        let fact = metered_fact();
        for plans in [json!({"prices": [{"provider_id": "mapped"}]}), json!({})] {
            cache.publish_plan_prices(&plans);
            assert!(admission_refusals(
                &cache,
                &[fact.clone()],
                crate::select_policy::Consumer::Codemode
            )
            .contains_key("mapped/metered"));
        }
        cache.publish_plan_prices(&json!({"prices": []}));
        let mut unpriced = fact;
        unpriced.billing_plane.as_mut().unwrap().rates.clear();
        assert!(admission_refusals(
            &cache,
            &[unpriced],
            crate::select_policy::Consumer::Codemode
        )
        .contains_key("mapped/metered"));
    }

    /// The credentials a launch may be pinned to are those of the route's
    /// serving method. `openai` is served through its ChatGPT logins (the
    /// roster's method); its metered API keys, listed first, are never among
    /// them, whether the method came from the roster or is ambiguous. A
    /// provider served by API keys alone keeps its keys.
    #[test]
    fn serving_identities_are_the_serving_methods_credentials_only() {
        let row = |id: &str, provider: &str| {
            let login = id.starts_with("chatgpt:");
            let mut row = credential(id, &[provider]);
            row.credential_type = if login { "oauth" } else { "apikey" }.into();
            row.auth_method = Some(if login { "chatgpt" } else { "apikey" }.into());
            row.refresh_adapter = login.then(|| "openai".into());
            row
        };
        let mut cache = BrocaCredentials::default();
        cache.apply_listing(
            &listing(vec![
                row("apikey:openai", "openai"),
                row("apikey:openai:second", "openai"),
                row("chatgpt:openai", "openai"),
                row("chatgpt:openai:second", "openai"),
                row("apikey:metered", "metered"),
            ]),
            crate::now_ms(),
        );
        let sol = crate::tests::fact("openai", "gpt-6.1-sol");
        let ids = |cache: &BrocaCredentials, fact: &ModelFact| {
            cache
                .serving_identities(fact)
                .into_iter()
                .map(|(id, _)| id)
                .collect::<Vec<_>>()
        };
        let logins = ["chatgpt:openai", "chatgpt:openai:second"];
        // No roster yet: the listed methods are mixed, so the method is
        // ambiguous, and an API key is still never a serving identity.
        assert_eq!(ids(&cache, &sol), logins);
        // The roster resolves the method to chatgpt, as it did live.
        cache.serving.insert(
            sol.route_id().capacity().to_owned_id(),
            ServingMethod {
                auth_method: Some("chatgpt".into()),
                reason: "roster".into(),
            },
        );
        assert_eq!(ids(&cache, &sol), logins);
        assert_eq!(
            ids(&cache, &crate::tests::fact("metered", "m")),
            ["apikey:metered"]
        );
    }

    struct FixtureTarget(Value);

    impl CredentialGetTarget for FixtureTarget {
        fn credential_get<'a>(
            &'a self,
            _: &'a str,
            _: Option<u64>,
            _: bool,
        ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
            panic!("reachability must never request secret material")
        }

        fn credential_list_scoped(
            &self,
        ) -> CredentialResolverFuture<'_, Result<Value, CredentialResolverError>> {
            Box::pin(async { Ok(self.0.clone()) })
        }
    }

    async fn decode(reply: Value) -> ScopedCredentialListing {
        ClaustrumCredentialResolver::with_target(Arc::new(FixtureTarget(reply)), 0)
            .list_scoped()
            .await
            .expect("fixture decodes through the live client")
    }

    fn fixture() -> Value {
        serde_json::from_str(include_str!("../fixtures/claustrum-list-scoped.json")).unwrap()
    }

    fn credential(id: &str, providers: &[&str]) -> ListedCredential {
        ListedCredential {
            id: id.into(),
            categories: vec!["llm-provider".into()],
            state: "active".into(),
            provider_ids: providers.iter().map(|s| (*s).into()).collect(),
            // The credential's vendor list names a different provider than its
            // operator-set provider ids, to prove the join reads only the ids.
            serves: vec!["uncredentialed".into()],
            ..Default::default()
        }
    }

    fn listing(credentials: Vec<ListedCredential>) -> ScopedCredentialListing {
        ScopedCredentialListing {
            credentials,
            view: "first-view".into(),
            ..Default::default()
        }
    }

    fn facts() -> Vec<ModelFact> {
        vec![
            crate::tests::fact("anthropic", "m1"),
            crate::tests::fact("uncredentialed", "m2"),
        ]
    }

    #[test]
    fn quota_account_join_preserves_vault_ids_and_filters_producer_linkages() {
        let mut credentials = BrocaCredentials::default();
        let mut fixed = credential("fixed", &["anthropic"]);
        fixed.account_id = Some("vault-account".into());
        let mut inferred = credential("inferred", &[]);
        inferred.serves = vec!["anthropic".into()];
        credentials.apply_listing(
            &listing(vec![
                fixed,
                inferred,
                credential("joined", &["anthropic"]),
                credential("ambiguous", &["anthropic"]),
                credential("wrong", &["anthropic"]),
                credential("gone", &["anthropic"]),
            ]),
            1,
        );
        credentials.refresh_serving_methods(&Default::default(), &facts(), 1, &[]);
        let mut quota = crate::account_quota::AccountQuotaState::default();
        for (n, (id, account, provider, tombstoned)) in [
            ("fixed", "producer-account", "anthropic", false),
            ("inferred", "inferred-account", "anthropic", false),
            ("joined", "joined-account", "anthropic", false),
            ("joined", "joined-account", "anthropic", false),
            ("ambiguous", "a", "anthropic", false),
            ("ambiguous", "b", "anthropic", false),
            ("wrong", "wrong-account", "uncredentialed", false),
            ("gone", "gone-account", "anthropic", true),
        ]
        .into_iter()
        .enumerate()
        {
            quota.readings.readings.insert(
                (format!("source-{n}"), account.into()),
                crate::account_quota::StoredReading {
                    provider: format!("source-{n}"),
                    account_id: account.into(),
                    entry: serde_json::json!({"credentialRef":id,"apiProvider":provider}),
                    received_at_ms: 1,
                    tombstoned_at_ms: tombstoned.then_some(1),
                },
            );
        }
        let accounts = credentials.quota_account_ids(&quota);
        assert_eq!(accounts["fixed"].as_deref(), Some("vault-account"));
        assert_eq!(accounts["inferred"].as_deref(), Some("inferred-account"));
        assert_eq!(accounts["joined"].as_deref(), Some("joined-account"));
        for id in ["ambiguous", "wrong", "gone"] {
            assert!(accounts[id].is_none());
        }
        assert!(credentials
            .listed_credentials()
            .iter()
            .find(|r| r.id == "joined")
            .unwrap()
            .account_id
            .is_none());
    }

    #[test]
    fn request_snapshot_shares_catalog_and_is_immutable_across_refresh() {
        let mut credentials = BrocaCredentials::api_test_credentials(&facts());
        let snapshot = credentials.snapshot();
        assert!(Arc::ptr_eq(&credentials.inner, &snapshot.inner));
        credentials.apply_listing(&listing(vec![credential("new", &["anthropic"])]), 2);
        assert!(!Arc::ptr_eq(&credentials.inner, &snapshot.inner));
        assert_ne!(
            credentials.listed_credentials()[0].id,
            snapshot.listed_credentials()[0].id
        );
    }

    #[tokio::test]
    async fn producer_fixture_list_only_and_all_auth_method_rows_decode() {
        let fixture = fixture();
        assert_eq!(
            fixture["source"]["commit"],
            "04fe143076fd95b2e8abbf3817a507e3a6f81141"
        );
        let list_only = decode(fixture["list_only_reply"].clone()).await;
        assert!(list_only.undecodable_credentials.is_empty());
        assert_eq!(
            list_only.view,
            "Oj5KK0yt7FvfNQByawwRHX8Omd0BYj6GEu2L1haq4AA="
        );
        assert_eq!(list_only.grant_tuples[0].operation, "list");
        let row = &list_only.credentials[0];
        assert_eq!(row.id, "oauth:anthropic");
        assert_eq!(row.credential_type, "oauth");
        assert_eq!(row.state, "active");
        assert_eq!(row.categories, ["llm-provider"]);
        assert_eq!(row.operations, ["list"]);
        assert_eq!(row.provider_ids, ["anthropic"]);
        assert_eq!(row.serves, ["anthropic"]);
        assert_eq!(
            row.account_id.as_deref(),
            Some("00000000-0000-4000-8000-000000000000")
        );
        assert_eq!(row.email.as_deref(), Some("consumer@example.invalid"));
        assert_eq!(row.org_name.as_deref(), Some("Example Org"));
        assert_eq!(row.refresh_adapter.as_deref(), Some("anthropic"));
        assert_eq!(row.record_version, 232);

        let all = decode(fixture["reply"].clone()).await;
        assert!(all.undecodable_credentials.is_empty());
        assert_eq!(all.credentials.len(), 5);
        assert_eq!(
            all.credentials
                .iter()
                .map(|row| row.auth_method.as_deref())
                .collect::<Vec<_>>(),
            [
                Some("antigravity"),
                Some("apikey"),
                Some("chatgpt"),
                None,
                Some("oauth")
            ]
        );
        assert_eq!(all.credentials[0].provider_ids, ["google-antigravity"]);
        assert_eq!(all.credentials[0].serves, ["google", "anthropic", "openai"]);
        assert_eq!(all.credentials[1].provider_ids, ["openrouter"]);
        assert_eq!(all.credentials[1].refresh_adapter, None);
        assert_eq!(all.credentials[1].account_id, None);
        assert_eq!(all.credentials[1].org_name, None);
        assert!(all.credentials[2].provider_ids.is_empty());
        assert_eq!(
            all.credentials[4].provider_ids,
            ["anthropic", "claude-code"]
        );
    }

    #[test]
    fn mapped_credentials_join_exact_provider_ids_for_routes() {
        let mut cache = BrocaCredentials::default();
        let mut inactive = credential("revoked", &["uncredentialed"]);
        inactive.state = "needs_reauth".into();
        let mut unrelated = credential("not-an-llm", &[]);
        unrelated.categories.clear();
        let mut inactive_unmapped = credential("inactive-unmapped", &[]);
        inactive_unmapped.state = "revoked".into();
        cache.apply_listing(
            &listing(vec![
                credential("mapped", &["anthropic"]),
                inactive,
                unrelated,
                inactive_unmapped,
            ]),
            crate::now_ms(),
        );
        assert_eq!(
            cache.health_report(crate::now_ms()).status,
            HealthStatus::Ok
        );
        assert!(cache.health_report(crate::now_ms()).detail.is_none());
        let shared = Arc::new(Mutex::new(cache));
        let facts = facts();
        let selection = crate::select_availability(
            Some("broca"),
            vec!["uncredentialed/m2".into()],
            &facts,
            &shared,
        );
        assert_eq!(selection.models, ["anthropic/m1"]);
        assert!(!selection.note.unwrap().contains("unknown"));
    }

    #[tokio::test]
    async fn unmapped_active_credentials_are_reported_without_widening_mapped_routes() {
        for missing in [false, true] {
            let mut reply = fixture()["list_only_reply"].clone();
            let mut unmapped = reply["result"]["credentials"][0].clone();
            unmapped["id"] = json!("legacy-or-unmapped");
            if missing {
                unmapped.as_object_mut().unwrap().remove("provider_ids");
                unmapped.as_object_mut().unwrap().remove("auth_method");
            } else {
                unmapped["provider_ids"] = json!([]);
            }
            reply["result"]["credentials"]
                .as_array_mut()
                .unwrap()
                .push(unmapped);
            let listing = decode(reply).await;
            assert_eq!(listing.credentials.len(), 2);
            let mut cache = BrocaCredentials::default();
            cache.apply_listing(&listing, crate::now_ms());
            let health = cache.health_report(crate::now_ms());
            assert_eq!(health.status, HealthStatus::Ok);
            assert_eq!(health.detail, None);
            assert_eq!(
                health.metrics.as_ref().unwrap()["unmappedCredentialIds"],
                json!(["legacy-or-unmapped"])
            );
            let shared = Arc::new(Mutex::new(cache));
            let facts = facts();
            let selection = crate::select_availability(Some("broca"), Vec::new(), &facts, &shared);
            assert_eq!(selection.models, ["anthropic/m1"]);
            assert!(!selection.note.unwrap().contains("unmapped"));

            // The unmapped row remains visible, but it cannot widen the routes
            // past providers whose IDs are explicitly mapped.
            let mut mapped = listing;
            mapped.view = "mapped-view".into();
            mapped.credentials[1].provider_ids = vec!["anthropic".into()];
            let mut cache = shared.lock().unwrap();
            cache.apply_listing(&mapped, crate::now_ms());
            assert_eq!(
                cache.health_report(crate::now_ms()).status,
                HealthStatus::Ok
            );
            assert!(cache.health_report(crate::now_ms()).detail.is_none());
            assert_eq!(
                cache.served_routes(&facts, crate::now_ms()).0,
                ["anthropic/m1"]
            );
        }
    }

    #[test]
    fn unmapped_credentials_are_informational_when_other_providers_are_mapped() {
        let mut credentials = (0..19)
            .map(|index| credential(&format!("mapped-{index}"), &["anthropic"]))
            .collect::<Vec<_>>();
        for id in ["apikey:typesafe", "oauth:cursor"] {
            let mut row = credential(id, &[]);
            row.serves.clear();
            credentials.push(row);
        }

        let mut cache = BrocaCredentials::default();
        cache.apply_listing(&listing(credentials), crate::now_ms());
        let report = cache.health_report(crate::now_ms());
        assert_eq!(report.status, HealthStatus::Ok);
        assert_eq!(report.detail, None);
        let metrics = report.metrics.unwrap();
        assert_eq!(metrics["activeCredentials"], 21);
        assert_eq!(metrics["unmappedCredentials"], 2);
        assert_eq!(
            metrics["unmappedCredentialIds"],
            serde_json::json!(["apikey:typesafe", "oauth:cursor"])
        );
        assert_eq!(
            cache.served_routes(&facts(), crate::now_ms()).0,
            ["anthropic/m1"]
        );
    }

    #[test]
    fn fresh_vault_with_no_sign_ins_reports_ok() {
        // A first start on a new computer: the vault answers with no rows.
        let mut cache = BrocaCredentials::default();
        cache.apply_listing(&listing(vec![]), crate::now_ms());

        let report = cache.health_report(crate::now_ms());
        assert_eq!(report.status, HealthStatus::Ok);
        assert_eq!(
            report.detail.as_deref(),
            Some("no model sign-ins in the vault yet")
        );
        // Before the vault has answered at all, health still says so.
        let unanswered = BrocaCredentials::default().health_report(crate::now_ms());
        assert_eq!(unanswered.status, HealthStatus::Degraded);
        assert_eq!(
            unanswered.detail.as_deref(),
            Some("broca reachability unknown: credential listing unavailable")
        );
    }

    #[test]
    fn no_mapped_credentials_degrades_health_and_falls_back_to_catalog() {
        let mut cache = BrocaCredentials::default();
        cache.apply_listing(
            &listing(vec![
                credential("apikey:typesafe", &[]),
                credential("oauth:cursor", &[]),
            ]),
            crate::now_ms(),
        );

        let report = cache.health_report(crate::now_ms());
        assert_eq!(report.status, HealthStatus::Degraded);
        assert_eq!(
            report.detail.as_deref(),
            Some("broca reachability unknown: no credentials map to catalog providers")
        );
        assert_eq!(
            cache.served_routes(&facts(), crate::now_ms()).0,
            ["anthropic/m1", "uncredentialed/m2"]
        );
    }

    #[test]
    fn failed_listing_retains_join_for_fifteen_minutes_then_falls_back() {
        let mut cache = BrocaCredentials::default();
        cache.apply_listing(&listing(vec![credential("mapped", &["anthropic"])]), 1_000);
        cache.note_failure("daemon unavailable");
        assert_eq!(
            cache.served_routes(&facts(), 1_000 + MAX_AGE_MS).0,
            ["anthropic/m1"]
        );
        assert_eq!(
            cache.health_report(1_000 + MAX_AGE_MS).status,
            HealthStatus::Ok
        );
        let (routes, reason) = cache.served_routes(&facts(), 1_001 + MAX_AGE_MS);
        assert_eq!(routes, ["anthropic/m1", "uncredentialed/m2"]);
        assert!(reason.unwrap().contains("stale (over 15 minutes)"));
        assert_eq!(
            cache.health_report(1_001 + MAX_AGE_MS).status,
            HealthStatus::Degraded
        );
        assert_eq!(
            cache.health_report(1_001 + MAX_AGE_MS).detail.as_deref(),
            Some("broca reachability unknown: credential listing stale (over 15 minutes)")
        );
    }

    #[test]
    fn unchanged_view_skips_join_rebuild_but_renews_freshness() {
        let mut cache = BrocaCredentials::default();
        let original = listing(vec![credential("mapped", &["anthropic"])]);
        assert!(cache.apply_listing(&original, 0));
        cache.note_failure("temporary error");
        // The vault's hash of the listing decides whether anything changed. With
        // the same digest the cache keeps its provider set, even if a reply row differs.
        let mut unchanged = original.clone();
        unchanged.credentials.clear();
        assert!(!cache.apply_listing(&unchanged, MAX_AGE_MS + 1));
        assert_eq!(
            cache.served_routes(&facts(), MAX_AGE_MS + 2).0,
            ["anthropic/m1"]
        );
        assert_eq!(cache.last_error, None);
        unchanged.view = "new-view".into();
        assert!(cache.apply_listing(&unchanged, MAX_AGE_MS + 3));
        assert_eq!(
            cache.served_routes(&facts(), MAX_AGE_MS + 4).0,
            ["anthropic/m1", "uncredentialed/m2"]
        );
        // The new view lists no sign-ins at all, which health reports as the
        // normal no-sign-ins state rather than a fault.
        let report = cache.health_report(MAX_AGE_MS + 4);
        assert_eq!(report.status, HealthStatus::Ok);
        assert_eq!(
            report.detail.as_deref(),
            Some("no model sign-ins in the vault yet")
        );
    }

    #[tokio::test]
    async fn unreadable_row_degrades_only_itself_and_keeps_healthy_join() {
        let mut reply = fixture()["list_only_reply"].clone();
        let mut bad = reply["result"]["credentials"][0].clone();
        bad["id"] = json!("bad-provider-ids");
        bad["provider_ids"] = json!([42]);
        reply["result"]["credentials"]
            .as_array_mut()
            .unwrap()
            .push(bad);
        let listing = decode(reply).await;
        assert_eq!(listing.credentials.len(), 1);
        assert_eq!(
            listing.undecodable_credentials,
            ["bad-provider-ids: provider_ids contains a non-string"]
        );
        let mut cache = BrocaCredentials::default();
        cache.apply_listing(&listing, 0);
        assert_eq!(cache.served_routes(&facts(), 1).0, ["anthropic/m1"]);
        let health = cache.health_report(1);
        assert_eq!(health.status, HealthStatus::Degraded);
        assert_eq!(
            health.detail.as_deref(),
            Some("broca reachability: 1 unreadable credential rows skipped")
        );
    }
}
