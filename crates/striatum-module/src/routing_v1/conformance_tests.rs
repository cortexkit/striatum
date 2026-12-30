//! The `routing/v1` conformance kit, run against this module.
//!
//! [`Harness`] drives the module's own frame handler, [`crate::handle_frame`],
//! the function the module's read loop calls for every frame the daemon
//! sends. Each route is bound with a `route.bind` control frame that carries
//! the principal and scope stamp the kit names, exactly as the daemon binds
//! one, and every request then travels as a frame on that route. Nothing
//! calls the v1 handlers directly, so the provider reads its caller and
//! scope from the route as it does in production. The subc daemon itself is
//! not started here; `tests/it/real_daemon_e2e.rs` runs a select and a report
//! through a real daemon.
//!
//! [`KitSubject`] maps the kit's configuration hooks onto routing's own
//! state: consumers, runners, project pins and the subscription list are
//! written to the routing configuration file, models are written to the
//! route-state store's catalog, cooldowns to its route state, and
//! subscription accounts to the account allocator's vault roster and quota
//! readings.

#[path = "../../tests/support/store_pair_tests.rs"]
mod store_pair_tests;
#[path = "conformance_tests/whole_writer/tests.rs"]
mod whole_writer;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use cortexkit_role_routing_conformance::{
    fixture, run_suite, Catalog, CatalogModule, ConsumerConfig, ConsumerMode, HoldLimits, Reply,
    RouteFailure, RouteStamp, RoutingRoute, RoutingSubject, CHECKS,
};
use serde_json::{json, Value};
use striatum_core::model_facts::{Confidence, ModelScores, ScoreProvenance};
use striatum_core::route_state_store::FactSource;
use striatum_core::{ModelFact, RouteStateStore, RouteStateUpdate};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use tokio::sync::mpsc;

use crate::account_quota::{self, AccountQuotaState};
use crate::broca_credentials::BrocaCredentials;
use crate::fusiform_catalog::CatalogReachHealth;
use crate::request_settings::RequestSettings;
use crate::route_binding::BoundRoutes;
use crate::{
    account_selection, QuotaCache, SharedBrocaCredentials, SharedQuotaCache, SharedStore,
    DEFAULT_MODULE_ID,
};

static NEXT_HARNESS: AtomicU64 = AtomicU64::new(0);

mod admission_cost_tests;
mod billing_kit_tests;
mod broca_complete_tests;
pub(in crate::routing_v1) mod budget_tests;
pub(super) use budget_tests::bind_with_unsettled_tracker;
#[path = "conformance_tests/case_shards/tests.rs"]
pub(super) mod case_shards;
mod catalog_trust_tests;
pub(super) mod continuation_tests;
mod first_release_pending_tests;
#[path = "media_conformance.rs"]
mod media_conformance;
mod new_customer_tests;
mod nothing_extra_frames_tests;
mod nothing_extra_kit_tests;
mod pinned_platform_key_tests;
mod plans_before_keys_tests;
mod pool_reset_kit_tests;
mod pool_reset_reachability_tests;
mod pool_reset_samples_tests;
mod project_provider_tests;
mod project_runner_tests;
mod quota_binding_tests;
mod runner_enrollment_tests;
mod saved_reset_tests;
mod warm_credential_tests;
mod workload_marks_tests;
mod zero_config_tests;

/// The provider id the account allocator's quota readings are filed under
/// for the kit's subscription accounts; any id other than the routing
/// provider's own name works.
const QUOTA_SOURCE: &str = "example-quota-source";

/// One fresh routing module state: a store, a routing configuration file and
/// the module's in-process caches, served through its frame handler.
pub(super) struct Harness {
    dir: PathBuf,
    store: SharedStore,
    quota_cache: SharedQuotaCache,
    broca_credentials: Mutex<SharedBrocaCredentials>,
    catalog_health: crate::SharedCatalogHealth,
    /// The routing configuration file requests read. Every change is written
    /// to a new file so no cached reading of an older one is ever served.
    config_path: Mutex<PathBuf>,
    config: Mutex<Value>,
    config_generation: AtomicU64,
    routes: BoundRoutes,
    next_channel: AtomicU16,
    selection_profiles: Arc<Mutex<striatum_core::model_router::RouteTaskProfiles>>,
    subscription_pools: Mutex<Option<Box<dyn Send + Sync>>>,
    settings_connection: Mutex<Option<crate::managed_settings::test_daemon::Connection>>,
    kit_template: Option<Arc<cortexkit_test_support::ScratchDir>>,
    kit_spend: Arc<budget_tests::spend_kit_tests::Fixture>,
    kit_paid_overage: Mutex<BTreeMap<String, Value>>,
    kit_restarted: tokio::sync::RwLock<bool>,
    kit_request_now_ms: Mutex<Option<u64>>,
    kit_selection_probes: Mutex<Option<account_selection::ClassContext>>,
    // Keep the test directory until the SQLite connections above are dropped.
    _scratch: Arc<cortexkit_test_support::ScratchDir>,
}

impl Harness {
    pub(super) fn new(label: &str) -> Arc<Self> {
        Self::new_at_version(label, None)
    }

    pub(super) fn new_at_version(label: &str, version: Option<u32>) -> Arc<Self> {
        Self::new_with_template(label, version, None, true)
    }

    fn without_settings(label: &str) -> Arc<Self> {
        Self::new_with_template(label, None, None, false)
    }

    /// Copy a migrated scratch database, but start with fresh in-process state.
    pub(super) fn from_template(label: &str, template: &std::path::Path) -> Arc<Self> {
        Self::new_with_template(label, None, Some(template), true)
    }

    fn new_kit(label: &str) -> Arc<Self> {
        let mut harness = Self::new(label);
        // A reset needs an empty, fully migrated state/archive pair, not the
        // preceding case's rows. Snapshot both files before the first case.
        let template = cortexkit_test_support::ScratchDir::new("routing-kit-template");
        for file in ["store.db", "history.db"] {
            rusqlite::Connection::open(harness.dir.join(file))
                .unwrap()
                .execute("VACUUM INTO ?1", [template.join(file).to_str().unwrap()])
                .unwrap();
        }
        Arc::get_mut(&mut harness).unwrap().kit_template = Some(Arc::new(template));
        harness
    }

    fn fresh_kit_case(&self) -> Arc<Self> {
        let Some(template) = &self.kit_template else {
            return Self::new("kit");
        };
        let mut harness = Self::from_template("kit", &template.join("store.db"));
        Arc::get_mut(&mut harness).unwrap().kit_template = Some(Arc::clone(template));
        harness
    }

    fn new_with_template(
        label: &str,
        version: Option<u32>,
        template: Option<&std::path::Path>,
        write_settings: bool,
    ) -> Arc<Self> {
        super::consumers::replace_catalog(&json!([]));
        // Windows may reuse a PID while a previous test's scratch still exists.
        let scratch = cortexkit_test_support::ScratchDir::new(&format!("striatum-v1-{label}"));
        let dir = scratch.path().to_owned();
        if let Some(template) = template {
            store_pair_tests::copy_store_pair(template, &dir).unwrap();
        }
        let descriptor = striatum_store::dev_descriptor(
            DEFAULT_MODULE_ID,
            dir.join("store.db").to_string_lossy().into_owned(),
        );
        let store = Arc::new(
            match version {
                Some(version) => striatum_store::SqliteRouteStateStore::open_at_version_for_test(
                    &descriptor,
                    version,
                ),
                None => striatum_store::SqliteRouteStateStore::open(&descriptor),
            }
            .unwrap(),
        );
        if let Some(inputs) = striatum_store::replay::current() {
            // Catalog migrations stamp their initial route-state rows with
            // SQLite's wall clock. This is a fresh scratch store, before any
            // request: give those seed rows the replay's creation time too.
            // Request-time updates still go through the real effect writers.
            rusqlite::Connection::open(dir.join("store.db"))
                .unwrap()
                .execute(
                    "UPDATE model_route_state SET updated_at=?1 WHERE updated_at<>0",
                    [inputs.now_ms],
                )
                .unwrap();
        }
        let harness = Arc::new(Self::with_store(scratch, store));
        if write_settings {
            harness.edit_config(|config| {
                for policy in config["consumers"].as_object_mut().unwrap().values_mut() {
                    policy["owner"] = json!(fixture::CONSUMER.trim_start_matches("reserved:"));
                }
            });
        }
        // The allocator reads the process-wide account state the module's
        // vault and quota loops keep; a fresh harness starts it empty.
        *crate::ACCOUNT_QUOTA
            .get_or_init(|| Arc::new(Mutex::new(AccountQuotaState::default())))
            .lock()
            .unwrap() = AccountQuotaState::default();
        harness
    }

    fn with_store(scratch: cortexkit_test_support::ScratchDir, store: SharedStore) -> Self {
        let dir = scratch.path().to_owned();
        Self {
            store,
            quota_cache: Arc::new(Mutex::new(QuotaCache::default())),
            broca_credentials: Mutex::new(Arc::new(Mutex::new(
                BrocaCredentials::api_test_credentials(&[]),
            ))),
            catalog_health: Arc::new(Mutex::new(CatalogReachHealth::new(600_000))),
            config_path: Mutex::new(dir.join("routing-0.jsonc")),
            config: Mutex::new(with_recorded_defaults(crate::test_config::standard())),
            config_generation: AtomicU64::new(0),
            routes: BoundRoutes::default(),
            next_channel: AtomicU16::new(100),
            selection_profiles: Default::default(),
            subscription_pools: Default::default(),
            settings_connection: Default::default(),
            kit_template: None,
            kit_spend: Default::default(),
            kit_paid_overage: Default::default(),
            kit_restarted: Default::default(),
            kit_request_now_ms: Default::default(),
            kit_selection_probes: Default::default(),
            dir,
            _scratch: Arc::new(scratch),
        }
    }

    pub(super) fn store(&self) -> &SharedStore {
        &self.store
    }

    pub(super) fn quota_cache_for_test(&self) -> &crate::SharedQuotaCache {
        &self.quota_cache
    }

    pub(super) fn set_quota_cache_for_test(&self, cache: crate::QuotaCache) {
        crate::ACCOUNT_QUOTA
            .get()
            .unwrap()
            .lock()
            .unwrap()
            .source
            .clone_from(&cache.source);
        *self.quota_cache.lock().unwrap() = cache;
    }

    /// The store's database file, for tests that read a table directly.
    pub(super) fn store_path(&self) -> PathBuf {
        self.dir.join("store.db")
    }

    pub(super) fn config_path_for_test(&self) -> PathBuf {
        self.config_path.lock().unwrap().clone()
    }

    pub(super) fn operator_config(&self) -> Arc<crate::config_overrides::LiveConfig> {
        crate::config_overrides::live_config(&self.config_path.lock().unwrap())
    }

    pub(super) fn attach_reasoning_catalog(&self, catalog: striatum_store::ReasoningCatalog) {
        crate::config_overrides::attach_reasoning_catalog(
            &self.config_path.lock().unwrap(),
            Arc::new(move || Ok(catalog.clone())),
        )
        .unwrap();
    }

    pub(crate) async fn project_daemon(&self) -> crate::managed_settings::test_daemon::Daemon {
        self.project_daemon_advertising(crate::managed_settings::test_daemon::Advertise::Hello)
            .await
    }

    pub(super) async fn project_daemon_advertising(
        &self,
        advertise: crate::managed_settings::test_daemon::Advertise,
    ) -> crate::managed_settings::test_daemon::Daemon {
        use crate::managed_settings::test_daemon::Daemon;
        let user = self.config.lock().unwrap().clone();
        let (daemon, connection) =
            Daemon::connect(&self.config_path_for_test(), user, advertise).await;
        *self.settings_connection.lock().unwrap() = Some(connection);
        daemon
    }

    /// Change the routing configuration and publish it as a new file.
    pub(super) fn edit_config(&self, edit: impl FnOnce(&mut Value)) {
        let mut config = self.config.lock().unwrap();
        edit(&mut config);
        let generation = self.config_generation.fetch_add(1, Ordering::Relaxed) + 1;
        let path = self.dir.join(format!("routing-{generation}.jsonc"));
        let written = |config: &Value| {
            crate::test_config::document(&serde_json::to_string_pretty(config).unwrap())
        };
        note_settings(&config, written);
        crate::test_config::write(&path, serde_json::to_vec_pretty(&*config).unwrap()).unwrap();
        // Reading it once here refuses an invalid document before any
        // request does.
        crate::config_overrides::initialize_config(&path).unwrap();
        *self.config_path.lock().unwrap() = path;
    }

    /// Replace the settings that requests read, as a saved change does while
    /// requests are running: later reads of the same path get the new ones.
    pub(super) fn replace_settings(&self, edit: impl FnOnce(&mut Value)) {
        let mut settings = self.config.lock().unwrap().clone();
        edit(&mut settings);
        crate::config_overrides::apply_managed(&self.config_path_for_test(), &settings).unwrap();
    }

    /// Write `facts` to the catalog and make Broca's billing view serve them.
    pub(super) fn install_facts(&self, facts: &[ModelFact]) {
        self.install_facts_with(facts, |fact| {
            self.store.upsert_fact(fact, FactSource::Override).unwrap();
        });
    }

    fn install_facts_with(&self, facts: &[ModelFact], persist: impl FnMut(&ModelFact)) {
        // These fixtures exercise selection mechanics with metered candidates.
        // Opt their providers in explicitly; no-file safety tests remove this
        // settings file before requesting the built-in policy.
        self.edit_config(|config| {
            for fact in facts {
                let policy = &mut config["providers"][&fact.provider_id]["pin_only"];
                if policy.is_null() {
                    *policy = json!(false);
                }
            }
        });
        facts.iter().for_each(persist);
        let mut credentials = BrocaCredentials::api_test_credentials(facts);
        // This fixture owns both the catalog and the synthetic runners that
        // consume it. A harness named only in settings still needs a real
        // test declaration from the caller.
        let route_keys: Vec<_> = facts
            .iter()
            .map(|fact| format!("{}/{}", fact.provider_id, fact.model_id))
            .collect();
        for policy in self
            .operator_config()
            .v1_runners()
            .into_iter()
            .filter(|policy| policy.harness.is_none())
        {
            let slot = json!({"runner":{
                "follows_account_choice":policy.via_vault, "tool_capabilities":policy.tool_capabilities
            }});
            let declaration = super::runners::parse_declaration(&slot).unwrap().unwrap();
            credentials
                .runner_declarations
                .insert(policy.module.clone(), declaration);
            declare_fixture_decision_accounts(&mut credentials, &policy.module);
            publish_runner_serves(
                &mut credentials,
                &policy.module,
                &test_serves(&route_keys, None, "test-catalog"),
            );
        }
        self.replace_credentials(credentials);
    }

    /// Serve requests with `credentials` as Broca's credential and billing
    /// view.
    pub(super) fn set_credentials(&self, credentials: BrocaCredentials) {
        self.replace_credentials(credentials);
    }

    fn replace_credentials(&self, mut credentials: BrocaCredentials) {
        let mut shared = self.broca_credentials.lock().unwrap();
        let mut listed = shared.lock().unwrap().modules_without_runner.clone();
        listed.retain(|module| !credentials.runner_declarations.contains_key(module));
        credentials.modules_without_runner.extend(listed);
        *shared = Arc::new(Mutex::new(credentials));
    }

    /// The daemon lists every module that can bind a route. Unless a fixture
    /// makes it a runner, routing has read that it declares no such role.
    fn list_running_module(&self, principal: &Value) {
        let Some(module) = principal["module_id"].as_str() else {
            return;
        };
        let settings = self.operator_config().v1_runners();
        let shared = self.credentials();
        let mut credentials = shared.lock().unwrap();
        if !settings.iter().any(|runner| runner.module == module)
            && !credentials.runner_declarations.contains_key(module)
        {
            credentials.modules_without_runner.insert(module.into());
        }
    }

    pub(super) fn credentials(&self) -> crate::SharedBrocaCredentials {
        self.broca_credentials.lock().unwrap().clone()
    }

    pub(super) fn fact_handler(&self) -> crate::route_facts::Handler {
        crate::route_facts::Handler {
            quota_cache: Arc::clone(&self.quota_cache),
            store: Arc::clone(&self.store),
            credentials: self.credentials(),
            config_path: self.config_path_for_test(),
        }
    }

    pub(super) fn publish_runner_serves(&self, module: &str, list: &Value) {
        let shared = self.credentials();
        publish_runner_serves(&mut shared.lock().unwrap(), module, list);
    }

    pub(super) fn refresh_catalog_fixture_serves(&self, catalog: &Catalog) {
        for runner in &catalog.runners {
            self.publish_runner_serves(&runner.module, &fixture_serves(runner));
        }
    }

    /// Bind a new route as `principal`, scoped to `project_id` when given,
    /// with the control frame the daemon sends.
    pub(super) async fn bind(
        self: &Arc<Self>,
        principal: Value,
        project_id: Option<&str>,
    ) -> Route {
        self.bind_with_capabilities(principal, project_id, None)
            .await
    }

    async fn bind_with_capabilities(
        self: &Arc<Self>,
        principal: Value,
        project_id: Option<&str>,
        capabilities: Option<&[&str]>,
    ) -> Route {
        let channel = self.next_channel.fetch_add(1, Ordering::Relaxed);
        let epoch = 1;
        self.list_running_module(&principal);
        let mut bind = json!({
            "op": "route.bind",
            "route_channel": channel,
            "epoch": epoch,
            "target": { "kind": "management_surface", "module_id": DEFAULT_MODULE_ID },
            "identity": {
                "project_root": cortexkit_test_support::scratch_root(),
                "harness": "routing-v1-conformance",
                "session": format!("session-{channel}"),
            },
            "principal": principal,
        });
        if let Some(capabilities) = capabilities {
            bind["consumer_capabilities"] = json!(capabilities);
        }
        if let Some(project_id) = project_id {
            bind["scope"] = json!({
                "owner": { "kind": "reserved", "module_id": "prefrontal-core" },
                "ref": format!("scope-{project_id}"),
                "scope_epoch": 1,
                "kind": "head",
                "project_id": project_id,
                "owner_authorized": true,
            });
        }
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            u64::from(channel),
            serde_json::to_vec(&bind).unwrap(),
        )
        .unwrap();
        let reply = self.handle(frame).await;
        assert_eq!(
            reply.header.ty,
            FrameType::Response,
            "route.bind was refused: {}",
            String::from_utf8_lossy(&reply.body)
        );
        Route {
            harness: Arc::clone(self),
            channel,
            epoch,
            next_corr: AtomicU64::new(1),
        }
    }

    /// The next unused route channel for a bind on this harness.
    pub(super) fn reserve_channel(&self) -> u16 {
        self.next_channel.fetch_add(1, Ordering::Relaxed)
    }

    /// Send `bind` as the control frame for `channel` under `epoch` and return
    /// the route it bound. A test that needs a stamp shape `bind` builds its
    /// own frame; this one answers the daemon's `route.bind` acknowledgement.
    pub(super) async fn bind_frame(
        self: &Arc<Self>,
        bind: Value,
        channel: u16,
        epoch: u32,
    ) -> Route {
        self.list_running_module(&bind["principal"]);
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            u64::from(channel),
            serde_json::to_vec(&bind).unwrap(),
        )
        .unwrap();
        let reply = self.handle(frame).await;
        assert_eq!(
            reply.header.ty,
            FrameType::Response,
            "route.bind was refused: {}",
            String::from_utf8_lossy(&reply.body)
        );
        Route {
            harness: Arc::clone(self),
            channel,
            epoch,
            next_corr: AtomicU64::new(1),
        }
    }

    /// Hand one frame to the module's frame handler and wait for its reply.
    pub(super) async fn handle(&self, frame: Frame) -> Frame {
        let mut replies = self.dispatch(frame).await;
        let reply = replies.recv().await.expect("every request gets a reply");
        assert_no_pending_refusal(&reply, || self.enforced());
        crate::causes::coverage_tests::record_reply(&reply.body);
        reply
    }

    /// Also used for Goodbye and stale frames, which must not send a reply.
    pub(super) async fn dispatch(&self, frame: Frame) -> mpsc::Receiver<Frame> {
        self.dispatch_on(frame, &self.routes).await
    }

    async fn dispatch_on(&self, frame: Frame, routes: &BoundRoutes) -> mpsc::Receiver<Frame> {
        let (writer, replies) = mpsc::channel(4);
        let config_path = self.config_path.lock().unwrap().clone();
        let broca_credentials = Arc::clone(&self.broca_credentials.lock().unwrap());
        let serving = crate::handle_frame(
            frame,
            &writer,
            &self.quota_cache,
            &self.store,
            routes,
            &Arc::new(Mutex::new(None)),
            &config_path,
            &broca_credentials,
            &self.catalog_health,
        )
        .await
        .unwrap();
        assert!(serving, "the frame loop must keep serving");
        replies
    }

    fn enforced(&self) -> bool {
        self.operator_config()
            .concurrency_caps()
            .enforcement_enabled
    }

    /// The routes bound on this harness's connection.
    pub(super) fn routes(&self) -> &BoundRoutes {
        &self.routes
    }

    /// The caller that the frame loop would capture for `frame` now.
    pub(super) fn caller_of(&self, frame: &Frame) -> super::Caller {
        super::Caller::for_route(&self.routes, frame.header.channel, frame.header.epoch).unwrap()
    }

    /// Run a request frame through the v1 handler on this thread.
    pub(super) async fn finish_dispatched(&self, frame: Frame) -> (FrameType, Value) {
        let caller = self.caller_of(&frame);
        self.finish_dispatched_as(frame, caller).await
    }

    /// The same for a caller that was captured earlier, such as before its
    /// channel was bound again.
    pub(super) async fn finish_dispatched_as(
        &self,
        frame: Frame,
        caller: super::Caller,
    ) -> (FrameType, Value) {
        let (writer, mut replies) = mpsc::channel(4);
        let config_path = self.config_path.lock().unwrap().clone();
        let credentials = Arc::clone(&self.broca_credentials.lock().unwrap());
        let epoch = frame.header.epoch;
        super::serve(
            frame,
            epoch,
            caller,
            &writer,
            &super::Deps {
                quota_cache: &self.quota_cache,
                store: &self.store,
                settings: RequestSettings::read(&config_path),
                broca_credentials: &credentials,
            },
        )
        .await
        .unwrap();
        let reply = replies.recv().await.unwrap();
        assert_no_pending_refusal(&reply, || self.enforced());
        (
            reply.header.ty,
            serde_json::from_slice(&reply.body).unwrap(),
        )
    }
}

/// One bound route to the module.
pub(super) struct Route {
    harness: Arc<Harness>,
    channel: u16,
    epoch: u32,
    next_corr: AtomicU64,
}

impl Route {
    pub(super) async fn what_if_with_profiles(
        &self,
        params: &Value,
        lookup: &super::select::ProfileLookup,
    ) -> Result<Value, cortexkit_role_routing::errors::Refusal> {
        let config_path = self.harness.config_path.lock().unwrap().clone();
        let credentials = Arc::clone(&self.harness.broca_credentials.lock().unwrap());
        super::what_if::what_if_with_profile_lookup(
            params,
            &self.caller_for_test(),
            &super::Deps {
                quota_cache: &self.harness.quota_cache,
                store: &self.harness.store,
                settings: RequestSettings::read(&config_path),
                broca_credentials: &credentials,
            },
            lookup,
        )
        .await
    }

    pub(super) fn caller_for_test(&self) -> super::Caller {
        super::Caller::for_route(&self.harness.routes, self.channel, self.epoch).unwrap()
    }

    pub(super) fn key_search_probe(
        &self,
        params: &Value,
    ) -> Result<Value, cortexkit_role_routing::errors::Refusal> {
        let config_path = self.harness.config_path.lock().unwrap().clone();
        let credentials = Arc::clone(&self.harness.broca_credentials.lock().unwrap());
        let deps = super::Deps {
            quota_cache: &self.harness.quota_cache,
            store: &self.harness.store,
            settings: RequestSettings::read(&config_path),
            broca_credentials: &credentials,
        };
        let caller = self.caller_for_test();
        super::accounts::account_for_pass(
            params,
            &caller,
            &deps,
            Some(super::budget::Pass::key_search_probe()),
            &super::resolved_limits::AccountLimits::new(
                super::operator_config(&deps),
                None,
                &caller,
            ),
            None,
            &Default::default(),
            None,
        )
    }

    /// Preview a task under the live settings, capturing accounts and inputs as
    /// `route.what_if` does.
    pub(super) async fn task_preview(
        &self,
        consumer: &str,
        points: &[super::task_preview::DemandPoint],
        out_of_quota: &[&str],
        cost_at: Option<super::task_preview::DemandPoint>,
    ) -> super::task_preview::TaskPreview {
        let config_path = self.harness.config_path.lock().unwrap().clone();
        let credentials = Arc::clone(&self.harness.broca_credentials.lock().unwrap());
        let deps = super::Deps {
            quota_cache: &self.harness.quota_cache,
            store: &self.harness.store,
            settings: RequestSettings::read(&config_path),
            broca_credentials: &credentials,
        };
        let operator = super::operator_config(&deps);
        let live = Arc::clone(&operator);
        super::task_preview::preview(
            super::task_preview::TaskRequest {
                consumer,
                accounts: &crate::account_selection::Sweep::capture(deps.store).unwrap(),
                inputs: &super::select::RequestInputs::read_with_config(&deps, live, operator)
                    .unwrap(),
                runner: None,
                points,
                out_of_quota: &out_of_quota.iter().map(|id| (*id).to_owned()).collect(),
                cost_at,
            },
            &self.caller_for_test(),
            &deps,
            &super::select::live_profile_lookup,
        )
        .await
        .unwrap()
    }

    /// Exercise the select handler with a fixed refresh snapshot instead of the
    /// process-wide cache, so profile tests cannot change another test's prices.
    pub(super) async fn select_with_profiles(
        &self,
        params: &Value,
        lookup: &super::select::ProfileLookup,
    ) -> Result<Value, cortexkit_role_routing::errors::Refusal> {
        let config_path = self.harness.config_path.lock().unwrap().clone();
        let credentials = Arc::clone(&self.harness.broca_credentials.lock().unwrap());
        super::select::select_with_profile_lookup(
            params,
            &self.caller_for_test(),
            &super::Deps {
                quota_cache: &self.harness.quota_cache,
                store: &self.harness.store,
                settings: RequestSettings::read(&config_path),
                broca_credentials: &credentials,
            },
            lookup,
        )
        .await
    }

    /// Run `route.account_for` through the v1 handler on this thread, without
    /// the frame loop, so a test hook inside it can run a competing request.
    pub(super) fn account_for_direct(
        &self,
        params: &Value,
    ) -> Result<Value, cortexkit_role_routing::errors::Refusal> {
        let config_path = self.harness.config_path.lock().unwrap().clone();
        let credentials = Arc::clone(&self.harness.broca_credentials.lock().unwrap());
        super::accounts::account_for(
            params,
            &self.caller_for_test(),
            &super::Deps {
                quota_cache: &self.harness.quota_cache,
                store: &self.harness.store,
                settings: RequestSettings::read(&config_path),
                broca_credentials: &credentials,
            },
        )
    }

    /// The same through the budget check, with the decision that the request
    /// names as an earlier step read it.
    pub(super) async fn account_for_with_decision(
        &self,
        params: &Value,
        decision: &crate::account_selection::RequestDecision,
    ) -> Result<Value, cortexkit_role_routing::errors::Refusal> {
        let config_path = self.harness.config_path.lock().unwrap().clone();
        let credentials = Arc::clone(&self.harness.broca_credentials.lock().unwrap());
        super::accounts::account_for_with_budget(
            params,
            &self.caller_for_test(),
            &super::Deps {
                quota_cache: &self.harness.quota_cache,
                store: &self.harness.store,
                settings: RequestSettings::read(&config_path),
                broca_credentials: &credentials,
            },
            decision,
        )
        .await
    }

    pub(super) fn request_frame(&self, method: &str, params: &Value) -> Frame {
        self.request_frame_raw_params(method, &serde_json::to_vec(params).unwrap())
    }

    fn request_frame_raw_params(&self, method: &str, params: &[u8]) -> Frame {
        let mut body = b"{\"method\":".to_vec();
        body.extend(serde_json::to_vec(method).unwrap());
        body.extend_from_slice(b",\"params\":");
        body.extend_from_slice(params);
        body.push(b'}');
        self.request_frame_raw_body(body)
    }

    fn request_frame_raw_body(&self, body: Vec<u8>) -> Frame {
        Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            self.channel,
            self.epoch,
            self.next_corr.fetch_add(1, Ordering::Relaxed),
            body,
        )
        .unwrap()
    }

    /// Send `{method, params}` on this route; the reply frame's type and the
    /// body bytes exactly as the module rendered them.
    pub(super) async fn call_raw(&self, method: &str, params: &Value) -> (FrameType, Vec<u8>) {
        let reply = self
            .harness
            .handle(self.request_frame(method, params))
            .await;
        (reply.header.ty, reply.body)
    }

    pub(super) async fn call_raw_params(
        &self,
        method: &str,
        params: &[u8],
    ) -> (FrameType, Vec<u8>) {
        let reply = self
            .harness
            .handle(self.request_frame_raw_params(method, params))
            .await;
        (reply.header.ty, reply.body)
    }

    pub(super) async fn call_raw_request(&self, body: Vec<u8>) -> (FrameType, Vec<u8>) {
        let reply = self.harness.handle(self.request_frame_raw_body(body)).await;
        (reply.header.ty, reply.body)
    }

    /// Send `{method, params}` on this route; the reply frame's type and body.
    pub(super) async fn call(&self, method: &str, params: &Value) -> (FrameType, Value) {
        let frame = self.request_frame(method, params);
        let reply = self.harness.handle(frame).await;
        (
            reply.header.ty,
            serde_json::from_slice(&reply.body).unwrap(),
        )
    }
}

#[async_trait]
impl RoutingRoute for Route {
    async fn request(&self, method: &str, params: &Value) -> Result<Reply, RouteFailure> {
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            self.channel,
            self.epoch,
            self.next_corr.fetch_add(1, Ordering::Relaxed),
            serde_json::to_vec(&json!({ "method": method, "params": params }))
                .map_err(|error| RouteFailure::new(error.to_string()))?,
        )
        .map_err(|error| RouteFailure::new(error.to_string()))?;
        let reply = self.harness.handle(frame).await;
        if method == "route.account_for"
            && params["exhausted"]["limit_window"]
                == cortexkit_role_routing::account_continue::BILLING_EXHAUSTED
            && std::env::var_os("CAPTURE_BILLING_CONTINUATION_SAMPLES").is_some()
        {
            billing_kit_tests::capture(method, params, &reply);
        }
        match reply.header.ty {
            FrameType::Response => String::from_utf8(reply.body)
                .map(Reply::Response)
                .map_err(|error| RouteFailure::new(error.to_string())),
            FrameType::Error => serde_json::from_slice(&reply.body)
                .map(Reply::Error)
                .map_err(|error| RouteFailure::new(format!("undecodable ERROR body: {error}"))),
            other => Err(RouteFailure::new(format!(
                "unexpected reply frame {other:?}"
            ))),
        }
    }
}

/// A route principal the daemon verified as `module`.
/// State the defaults that the recordings and most expected picks were made
/// with, because the built-in ones changed since. Tests of the built-in defaults
/// use [`Harness::without_settings`] or [`without_recorded_defaults`].
pub(super) fn with_recorded_defaults(mut config: Value) -> Value {
    for (name, value) in [
        ("paid_keys", json!("by_price")),
        ("overqualification", json!({"mode": "additive"})),
        ("concurrency", json!({"enforcement_enabled": false})),
    ] {
        assert!(config.get(name).is_none(), "{name} is already stated");
        config[name] = value;
    }
    config
}

thread_local! {
    static SETTINGS_DIGESTS: std::cell::RefCell<BTreeMap<String, String>> =
        const { std::cell::RefCell::new(BTreeMap::new()) };
}

/// Recordings name the digest of settings that didn't have to state the defaults
/// of their time. Remember which recorded digest stands for `config`, given how
/// the settings are written out.
pub(super) fn note_settings(config: &Value, written: impl Fn(&Value) -> String) {
    use sha2::{Digest, Sha256};
    let mut recorded = config.clone();
    without_recorded_defaults(&mut recorded);
    let digest = |config: &Value| format!("sha256:{:x}", Sha256::digest(written(config)));
    SETTINGS_DIGESTS.with(|known| {
        known.borrow_mut().insert(digest(config), digest(&recorded));
    });
}

/// `text` with the settings digests a recording has.
pub(super) fn with_recorded_digests(text: String) -> String {
    SETTINGS_DIGESTS.with(|known| {
        known
            .borrow()
            .iter()
            .fold(text, |text, (now, recorded)| text.replace(now, recorded))
    })
}

pub(super) fn without_recorded_defaults(config: &mut Value) {
    let stated = with_recorded_defaults(json!({}));
    let config = config.as_object_mut().unwrap();
    // A test may have added limits beside the stated switch.
    if let Some(limits) = config
        .get_mut("concurrency")
        .and_then(Value::as_object_mut)
        .filter(|limits| limits.get("enforcement_enabled") == Some(&json!(false)))
    {
        limits.remove("enforcement_enabled");
        if limits.is_empty() {
            config.remove("concurrency");
        }
    }
    config.retain(|name, value| stated.get(name) != Some(value));
}

pub(super) fn reserved(module: &str) -> Value {
    json!({ "kind": "reserved", "module_id": module.trim_start_matches("reserved:") })
}

/// A catalog model as a routing fact. `rank` orders the models by price, so
/// the cheapest is the one routing prefers when nothing else decides.
pub(super) fn catalog_fact(
    model: &cortexkit_role_routing_conformance::CatalogModel,
    rank: usize,
) -> ModelFact {
    ModelFact {
        billing_plane: None,
        auth_methods: None,
        login_methods_documented: false,
        speed_is_fleet_median: false,
        decommissioned: false,
        provider_id: model.provider.clone(),
        model_id: model.model.clone(),
        variant: None,
        family: None,
        // Adequacy is judged against the strongest routable fact, so only the
        // models' relative ability matters; the kit's 0-100 ability is spread
        // onto routing's score scale.
        scores: ModelScores {
            elo: 1000.0 + 10.0 * f64::from(model.iq),
            eq: 1000.0 + 10.0 * f64::from(model.iq),
            speed: 90.0,
        },
        context_window: Some(model.context_window as f64),
        max_output_tokens: Some(model.max_output_tokens),
        cost_tier: Some(1.0 + rank as f64),
        cost_per_m_tok_out: Some(1.0 + rank as f64),
        input_rate: None,
        cache_read_rate: None,
        cache_write_rate: None,
        reasoning_rate: None,
        supports_vision: Some(model.modalities.iter().any(|modality| modality == "image")),
        supports_tool_use: Some(model.tool_calls),
        prompt_defaults: None,
        confidence: Confidence::Curated,
        notes: None,
        speed_multiplier: None,
        subscription_multiplier: None,
        score_provenance: ScoreProvenance::Override,
        eq_source: None,
        upstream_status: None,
        model_type: None,
        model_kind: None,
        mode_of: None,
        named_only: false,
    }
}

/// The account allocator's state for `accounts`: a vault listing of each
/// account's credential and, when requested, a fresh quota reading with headroom.
fn account_state(
    accounts: &[cortexkit_role_routing_conformance::CatalogAccount],
    with_quota_readings: bool,
) -> AccountQuotaState {
    let now = account_selection::now_ms();
    let mut state = AccountQuotaState::default();
    let listing = ScopedCredentialListing {
        credentials: accounts
            .iter()
            .map(|account| ListedCredential {
                id: account.credential_id.clone(),
                categories: vec![if account.method == "gateway" {
                    "llm-gateway".into()
                } else {
                    "llm-provider".into()
                }],
                credential_type: account.method.clone(),
                auth_method: Some(account.method.clone()),
                provider_ids: vec![account.provider.clone()],
                serves: account.serves.clone(),
                refresh_adapter: Some(account.provider.clone()),
                state: "active".into(),
                record_version: 1,
                operations: vec!["list".into()],
                account_id: Some(account.account_id.clone()),
                email: Some(format!("{}@example.test", account.account_id)),
                ..Default::default()
            })
            .collect(),
        grant_tuples: crate::broca_credentials::every_permission(),
        view: "conformance-vault-view".into(),
        ..Default::default()
    };
    account_quota::apply_roster_listing(&mut state, &listing, now);
    if !with_quota_readings {
        return state;
    }
    let readings: Vec<Value> = accounts
        .iter()
        .map(|account| {
            json!({
                "provider": QUOTA_SOURCE,
                "apiProvider": account.provider,
                "account": account.account_id,
                "source": "vault",
                "fetchedAt": account_selection::rfc3339(now - 30_000),
                "usage": {
                    "primary": {
                        "usedPercent": 10.0, "windowMinutes": 300,
                        "resetsAt": account_selection::rfc3339(now + 2 * 3_600_000),
                    },
                    "secondary": {
                        "usedPercent": 20.0, "windowMinutes": 10080,
                        "resetsAt": account_selection::rfc3339(now + 3 * 86_400_000),
                    },
                },
            })
        })
        .collect();
    account_quota::apply_provider_reply(
        &mut state,
        QUOTA_SOURCE,
        &serde_json::to_vec(&json!({ "result": readings, "completeProviders": [QUOTA_SOURCE] }))
            .unwrap(),
        now,
    )
    .unwrap();
    state
}

/// Install the kit's catalog: models in the store, runners and the
/// subscription providers in the routing configuration, accounts in the
/// allocator.
pub(super) fn install_catalog(harness: &Harness, catalog: &Catalog) {
    install_catalog_with(harness, catalog, Harness::install_facts, true);
}

pub(super) fn publish_runner_serves(
    credentials: &mut BrocaCredentials,
    module: &str,
    list: &Value,
) {
    let mut answer = json!({"capabilities": ["serves"], "serves": list});
    if credentials
        .runner_decision_accounts_only
        .contains_key(module)
    {
        answer["capabilities"]
            .as_array_mut()
            .unwrap()
            .push(json!("decision_accounts_only"));
    }
    if let Some(tiers) = credentials.runner_service_tiers.get(module) {
        answer["capabilities"]
            .as_array_mut()
            .unwrap()
            .push(json!("service_tier"));
        answer["service_tiers"] = json!(tiers.legacy);
        if let Some(providers) = &tiers.by_provider {
            answer["service_tiers_by_provider"] = json!(providers);
        }
    }
    if let Some(methods) = credentials.runner_routed_accounts.get(module) {
        answer["capabilities"]
            .as_array_mut()
            .unwrap()
            .push(json!("routed_accounts"));
        answer["routed_accounts"] = json!(methods);
    }
    assert!(super::runners::DescribeCache::default().reply(
        module,
        Some(&answer),
        credentials,
        crate::now_ms() as i64,
    ));
}

/// Synthetic fixtures may start after their verified role.describe was read.
pub(super) fn declare_fixture_decision_accounts(credentials: &mut BrocaCredentials, module: &str) {
    super::runners::fixture_decision_role(credentials, module, crate::now_ms() as i64);
}

/// Test runners for fixtures that own the entire small catalog of these providers.
pub(super) fn publish_fixture_providers(
    credentials: &mut BrocaCredentials,
    module: &str,
    providers: &[&str],
    follows_account_choice: bool,
) {
    let declaration = credentials
        .runner_declarations
        .entry(module.to_owned())
        .or_insert_with(|| {
            super::runners::parse_declaration(
                &json!({"runner":{"follows_account_choice":follows_account_choice}}),
            )
            .unwrap()
            .unwrap()
        });
    let entries: Vec<_> = providers
        .iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|provider| json!({"provider":provider,"models":"all"}))
        .collect();
    let list = match declaration.harnesses.as_deref() {
        Some(harnesses) => json!({"generation":"fixture-providers", "harnesses": harnesses
            .iter().map(|name| (name, &entries)).collect::<BTreeMap<_, _>>()}),
        None => json!({"generation":"fixture-providers", "entries": entries}),
    };
    publish_runner_serves(credentials, module, &list);
}

fn fixture_serves(runner: &cortexkit_role_routing_conformance::CatalogRunner) -> Value {
    test_serves(&runner.route_keys, runner.harnesses.as_deref(), "fixture")
}

pub(super) fn publish_fixture_models(
    credentials: &mut BrocaCredentials,
    module: &str,
    facts: &[ModelFact],
    follows_account_choice: bool,
) {
    use sha2::{Digest, Sha256};
    let declaration = credentials
        .runner_declarations
        .entry(module.to_owned())
        .or_insert_with(|| {
            super::runners::parse_declaration(
                &json!({"runner":{"follows_account_choice":follows_account_choice}}),
            )
            .unwrap()
            .unwrap()
        });
    let keys: Vec<_> = facts
        .iter()
        .map(|fact| format!("{}/{}", fact.provider_id, fact.model_id))
        .collect();
    let generation = format!("{:x}", Sha256::digest(keys.join("\n")));
    let list = test_serves(&keys, declaration.harnesses.as_deref(), &generation);
    publish_runner_serves(credentials, module, &list);
}

pub(super) fn test_serves(
    keys: &[String],
    harnesses: Option<&[String]>,
    generation: &str,
) -> Value {
    let mut by_provider = BTreeMap::<&str, BTreeSet<&str>>::new();
    for key in keys {
        let (provider, model) = key.split_once('/').unwrap();
        by_provider.entry(provider).or_default().insert(model);
    }
    let entries: Vec<_> = by_provider
        .into_iter()
        .map(|(provider, models)| json!({"provider": provider, "models": models}))
        .collect();
    match harnesses {
        Some(harnesses) => json!({"generation":generation, "harnesses": harnesses
            .iter().map(|name| (name, &entries)).collect::<BTreeMap<_, _>>()}),
        None => json!({"generation":generation, "entries": entries}),
    }
}

fn install_catalog_with(
    harness: &Harness,
    catalog: &Catalog,
    install_facts: impl FnOnce(&Harness, &[ModelFact]),
    with_quota_readings: bool,
) {
    // These fixtures replace the runner settings to control exactly which
    // runners can serve. Install their declarations without a second source
    // of enrollment that would add the original runners back.
    install_catalog_inputs(
        harness,
        catalog,
        install_facts,
        with_quota_readings,
        |modules, credentials| {
            credentials.runner_declarations = super::runners::declarations_from_catalog(modules);
        },
    );
}

/// A runner asking about a blocked pool must have been verified by the service.
/// An entry in the person's settings is not evidence of that verification.
fn install_verified_catalog(harness: &Harness, catalog: &Catalog) {
    install_catalog_inputs(
        harness,
        catalog,
        Harness::install_facts,
        true,
        |modules, credentials| {
            super::runners::DescribeCache::default().catalog(
                modules,
                &[],
                credentials,
                crate::now_ms() as i64,
            );
        },
    );
}

fn install_catalog_inputs(
    harness: &Harness,
    catalog: &Catalog,
    install_facts: impl FnOnce(&Harness, &[ModelFact]),
    with_quota_readings: bool,
    install_runners: impl FnOnce(&Value, &mut BrocaCredentials),
) {
    let facts: Vec<ModelFact> = catalog
        .models
        .iter()
        .enumerate()
        .map(|(rank, model)| catalog_fact(model, rank))
        .collect();
    install_facts(harness, &facts);
    let subscription: Vec<String> = catalog
        .models
        .iter()
        .filter(|model| !model.priced_per_token)
        .map(|model| model.route_key())
        .collect();
    let runners: Vec<Value> = catalog
        .runners
        .iter()
        .map(|runner| {
            let mut policy = json!({
                "module": runner.module,
                "tool_capabilities": runner
                    .tool_providers
                    .iter()
                    .flat_map(|provider| provider.capabilities.clone())
                    .collect::<Vec<_>>(),
            });
            if !runner.route_keys.is_empty() {
                policy["routes"] = json!(runner.route_keys);
            }
            policy
        })
        .collect();
    // CatalogRunner supplies runner-owned harness declarations separately from
    // operator route policy. Use declarations_from_catalog to parse them as
    // verified module manifests, rather than adding harnesses to config.
    let declarations = catalog
        .runners
        .iter()
        .zip(&runners)
        .map(|(runner, policy)| {
            // Pass the fixture's tags through unchanged, so an invalid fixture tag
            // fails here rather than being filtered out of the declaration.
            let capabilities = policy["tool_capabilities"].clone();
            json!({
                "module_id": runner.module, "nonce_verified": true,
                "role_declarations": {"routing/v1": {"runner": {
                    "tool_capabilities": capabilities,
                    "harnesses": runner.harnesses,
                    "default_harness": runner.default_harness,
                    "starts_sessions": runner.starts_sessions
                }}}
            })
        })
        .collect::<Vec<_>>();
    {
        let shared = harness.broca_credentials.lock().unwrap().clone();
        let mut credentials = shared.lock().unwrap();
        // Providers with explicit fixture accounts must have exactly those
        // credentials, not the generated API-key stand-ins for catalog routes.
        let mut rows: Vec<_> = credentials
            .listed_credentials()
            .iter()
            .filter(|row| {
                !catalog
                    .accounts
                    .iter()
                    .any(|account| row.provider_ids.contains(&account.provider))
            })
            .cloned()
            .collect();
        rows.extend(catalog.accounts.iter().map(|account| ListedCredential {
            id: account.credential_id.clone(),
            account_id: Some(account.account_id.clone()),
            credential_type: account.method.clone(),
            auth_method: Some(account.method.clone()),
            provider_ids: vec![account.provider.clone()],
            serves: account.serves.clone(),
            categories: vec![if account.method == "gateway" {
                "llm-gateway".into()
            } else {
                "llm-provider".into()
            }],
            state: "active".into(),
            ..Default::default()
        }));
        credentials.apply_listing(
            &ScopedCredentialListing {
                view: "conformance-credentials".into(),
                credentials: rows,
                ..Default::default()
            },
            crate::now_ms(),
        );
        credentials.refresh_serving_methods(
            &Default::default(),
            &facts,
            crate::now_ms() as i64,
            &[],
        );
        // Catalog order supplies the kit's synthetic price order on every
        // serving method, including the OAuth accounts used by hold checks.
        let billing_facts: Vec<_> = facts
            .iter()
            .flat_map(|fact| {
                ["apikey", "oauth"].into_iter().map(move |method| {
                    let mut fact = fact.clone();
                    fact.billing_plane = Some(striatum_core::billing::BillingPlane {
                        provider_id: fact.provider_id.clone(),
                        auth_method: method.into(),
                        kind: "upstream".into(),
                        selection_reason: "conformance fixture price".into(),
                        rates: [(
                            "rate.output".into(),
                            striatum_core::billing::BillingRate::Priced {
                                rate: fact.cost_per_m_tok_out.unwrap(),
                            },
                        )]
                        .into_iter()
                        .collect(),
                    });
                    fact
                })
            })
            .collect();
        install_runners(&json!(declarations), &mut credentials);
        credentials.runner_serves.clear();
        assert_eq!(credentials.runner_declarations.len(), catalog.runners.len());
        for runner in &catalog.runners {
            if !runner.route_keys.is_empty() {
                declare_fixture_decision_accounts(&mut credentials, &runner.module);
                publish_runner_serves(&mut credentials, &runner.module, &fixture_serves(runner));
            }
        }
        credentials.wire_apis = facts
            .iter()
            .map(|fact| {
                (
                    format!("{}/{}", fact.provider_id, fact.model_id),
                    "anthropic.messages".into(),
                )
            })
            .collect();
        let billing_catalog =
            crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&billing_facts)
                .with_wire_apis(&credentials.wire_apis);
        credentials.publish_billing_catalog(billing_catalog);
    }
    harness.edit_config(|config| {
        config["runners"] = json!(runners);
        for key in &subscription {
            config["models"][key] = json!({"subscription": true});
        }
        // The fixture offers its gateway routes for ordinary selection;
        // production otherwise keeps company gateways pin-only by default.
        for account in catalog
            .accounts
            .iter()
            .filter(|account| account.method == "gateway")
        {
            config["providers"][&account.provider]["pin_only"] = json!(false);
        }
    });
    *crate::ACCOUNT_QUOTA
        .get()
        .expect("a harness initializes the account state")
        .lock()
        .unwrap() = account_state(&catalog.accounts, with_quota_readings);
}

pub(super) fn install_panel_families(harness: &Harness, catalog: &Catalog) {
    // Older replay fixtures installed no lineage on synthetic catalog rows.
    // Panel fixtures exercise the public family member and install it explicitly.
    for (rank, model) in catalog.models.iter().enumerate() {
        let mut fact = catalog_fact(model, rank);
        fact.family = model.family.clone();
        harness
            .store
            .upsert_fact(&fact, FactSource::Override)
            .unwrap();
    }
}

/// Public choices require a ready catalog snapshot, unlike selection's fixture
/// billing view. Install it only for checks that need that read surface.
pub(super) fn install_head_snapshot(harness: &Harness) {
    let models: serde_json::Map<_, _> = harness
        .store()
        .get_facts()
        .unwrap()
        .iter()
        .map(|fact| {
            (
                format!("{}/{}", fact.provider_id, fact.model_id),
                json!({"existence":"present", "capability.tool_call":true}),
            )
        })
        .collect();
    let snapshot = crate::fusiform_catalog::decode_catalog_get(
        &serde_json::to_vec(&json!({"catalog_version":1,"resolved_at_ms":123,"models":models}))
            .unwrap(),
    )
    .unwrap();
    harness
        .broca_credentials
        .lock()
        .unwrap()
        .lock()
        .unwrap()
        .catalog_snapshot = Some(snapshot);
}

/// The kit's subject: a fresh [`Harness`] per check.
struct KitSubject {
    harness: Mutex<Arc<Harness>>,
    observe_blocks: Mutex<bool>,
    media: Mutex<media_conformance::Inputs>,
}

struct KitRoute {
    route: Route,
    profiles: Arc<Mutex<striatum_core::model_router::RouteTaskProfiles>>,
}

#[async_trait]
impl RoutingRoute for KitRoute {
    async fn request(&self, method: &str, params: &Value) -> Result<Reply, RouteFailure> {
        let restarted = self.route.harness.kit_restarted.read().await;
        if *restarted {
            return Err(RouteFailure::new("route was closed by a router restart"));
        }
        let _clock = self
            .route
            .harness
            .kit_request_now_ms
            .lock()
            .unwrap()
            .map(crate::InjectedClock::set);
        let profiles = self.profiles.lock().unwrap().clone();
        if method == "route.select" && !profiles.is_empty() {
            let lookup = move |_: &str, _: f64, facts: &[striatum_core::RouteId<&str>]| {
                crate::select::TaskProfileLookup {
                    profiles: facts
                        .iter()
                        .filter_map(|fact| {
                            let key = fact.to_owned_id();
                            profiles.get(&key).cloned().map(|profile| (key, profile))
                        })
                        .collect(),
                    providers_without_cache_write_reports: Default::default(),
                }
            };
            return match self.route.select_with_profiles(params, &lookup).await {
                Ok(answer) => Ok(Reply::Response(json!({"result":answer}).to_string())),
                Err(refusal) => Ok(Reply::Error(
                    serde_json::from_value(serde_json::to_value(refusal).unwrap()).unwrap(),
                )),
            };
        }
        self.route.request(method, params).await
    }
}

/// The kit supplies isolated route estimates, not a shared history of completed
/// tasks from which profiles can be borrowed across models. Convert estimates to
/// tokens once; the serving code must compute prices and reserves.
pub(super) fn selection_facts(
    harness: &Harness,
    input: &cortexkit_role_routing_conformance::SelectionFacts,
) -> striatum_core::model_router::RouteTaskProfiles {
    use striatum_core::task_profile::{ProfileLevel, TaskProfile, TokenVector};
    let mut facts = harness.store().get_facts().unwrap();
    for fact in &mut facts {
        let key = format!("{}/{}", fact.provider_id, fact.model_id);
        if let Some(kind) = input.kinds.get(&key) {
            fact.model_kind = Some(kind.clone());
        }
        if let Some(rates) = input.list_rates.get(&key) {
            fact.input_rate = rates.input.as_f64();
            fact.cost_per_m_tok_out = rates.output.as_f64();
            fact.cache_read_rate = rates
                .cache_read
                .as_ref()
                .and_then(serde_json::Number::as_f64);
            fact.cache_write_rate = rates
                .cache_write
                .as_ref()
                .and_then(serde_json::Number::as_f64);
            let mut plane = striatum_core::BillingPlane {
                provider_id: fact.provider_id.clone(),
                auth_method: "apikey".into(),
                kind: "upstream".into(),
                selection_reason: "selection facts".into(),
                rates: Default::default(),
            };
            for (key, rate) in [
                ("rate.input", Some(&rates.input)),
                ("rate.output", Some(&rates.output)),
                ("rate.cache_read", rates.cache_read.as_ref()),
                ("rate.cache_write", rates.cache_write.as_ref()),
            ] {
                if let Some(rate) = rate {
                    plane.rates.insert(
                        key.into(),
                        striatum_core::billing::BillingRate::Priced {
                            rate: rate.as_f64().unwrap(),
                        },
                    );
                }
            }
            for (ttl, rate) in rates.cache_write_ttl.iter().flatten() {
                plane.rates.insert(
                    format!("rate.cache_write.ttl.{ttl}"),
                    striatum_core::billing::BillingRate::Priced {
                        rate: rate.as_f64().unwrap(),
                    },
                );
            }
            fact.billing_plane = Some(plane);
        }
    }
    for fact in &facts {
        harness
            .store()
            .upsert_fact(fact, FactSource::Override)
            .unwrap();
    }
    harness.edit_config(|config| {
        for (key, multiplier) in &input.multipliers {
            let provider = key.split_once('/').unwrap().0;
            config["providers"][provider]["subscription_multiplier"] = json!(multiplier);
        }
    });
    let billing_facts: Vec<_> = facts
        .iter()
        .filter(|fact| fact.billing_plane.is_some())
        .flat_map(|fact| {
            ["apikey", "oauth"].into_iter().map(move |method| {
                let mut fact = fact.clone();
                fact.billing_plane.as_mut().unwrap().auth_method = method.into();
                fact
            })
        })
        .collect();
    let credentials = harness.credentials();
    let mut credentials = credentials.lock().unwrap();
    let catalog = crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&billing_facts)
        .with_wire_apis(&credentials.wire_apis);
    credentials.publish_billing_catalog(catalog);
    input
        .estimates
        .iter()
        .map(|(key, estimate)| {
            let capacity = striatum_core::CapacityId::from_legacy_key(key).unwrap();
            let output = input.list_rates[key].output.as_f64().unwrap()
                / input
                    .multipliers
                    .get(key)
                    .and_then(serde_json::Number::as_f64)
                    .unwrap_or(1.0);
            (
                striatum_core::RouteId::with_capacity(capacity.to_owned_id(), None),
                TaskProfile {
                    tokens: TokenVector {
                        output_excluding_reasoning: estimate.as_f64().unwrap() * 1_000_000.0
                            / output,
                        ..Default::default()
                    },
                    level: ProfileLevel::OwnCell,
                    task_count: 20,
                    own_task_count: 20,
                    own_weight: 1.0,
                    keeps_tokenizer: true,
                },
            )
        })
        .collect()
}

impl KitSubject {
    fn for_suite(label: &str) -> Self {
        Self {
            observe_blocks: Mutex::new(false),
            media: Mutex::new(Default::default()),
            harness: Mutex::new(Harness::new_kit(label)),
        }
    }

    fn harness(&self) -> Arc<Harness> {
        Arc::clone(&self.harness.lock().unwrap())
    }
}

#[tokio::test]
async fn observe_success_fixture_arms_one_shared_quota_slot() {
    let subject = KitSubject {
        harness: Mutex::new(Harness::new("observe-fixture")),
        observe_blocks: Mutex::new(false),
        media: Mutex::new(Default::default()),
    };
    let mut catalog = fixture::catalog();
    let account = catalog
        .accounts
        .iter()
        .find(|a| a.provider == fixture::SUBSCRIPTION_PROVIDER)
        .unwrap()
        .clone();
    let mut sibling = account.clone();
    sibling.credential_id = "success-sibling".into();
    let mut other = account.clone();
    other.account_id = "success-other-account".into();
    other.credential_id = "success-other-credential".into();
    catalog.accounts = vec![account.clone(), sibling.clone(), other];
    subject.configure_catalog(&catalog).await.unwrap();
    let h = subject.harness();
    let route = h.bind(reserved(fixture::RUNNER_ONE), None).await;
    for (index, account) in [account, sibling].iter().enumerate() {
        if index == 0 {
            subject
                .configure_observe_retest_block(
                    &account.account_id,
                    &account.credential_id,
                    "quota",
                    crate::now_ms() - 1000,
                )
                .await
                .unwrap();
        }
        let before = h.store().fence_rechecks().unwrap();
        let reply = route
            .call(
                "route.account_for",
                &json!({
                "provider":fixture::SUBSCRIPTION_PROVIDER,"model":"model-c",
                "conversation_key":format!("retest-{index}"),"admission_id":format!("retest-{index}"),
                "candidates":{"view_digest":"fixture","accounts":[{
                    "account_id":account.account_id,"credential_id":account.credential_id}]}
                }),
            )
            .await;
        let after = h.store().fence_rechecks().unwrap();
        if index == 1 {
            assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
            assert_eq!(reply.1["code"], "account_pool_exhausted");
            assert_eq!(after[0].last_claimed_at, before[0].last_claimed_at);
            assert_eq!(after[0].next_recheck_at, before[0].next_recheck_at);
            continue;
        }
        assert_eq!(
            reply.0,
            FrameType::Response,
            "reply={} before={before:?} after={after:?}",
            reply.1
        );
        assert!(after.iter().any(|o| o.last_claimed_at.is_some()));
    }
}

#[async_trait]
impl RoutingSubject for KitSubject {
    type Route = KitRoute;

    async fn configure_runner_serves(&self, module: &str, list: &Value) -> Result<bool, String> {
        self.harness().publish_runner_serves(module, list);
        Ok(true)
    }

    async fn reset(&self) -> Result<(), String> {
        let mut harness = self.harness.lock().unwrap();
        *harness = harness.fresh_kit_case();
        // A read-only lookup needs the snapshot normally published at startup.
        // It must not depend on an earlier account request creating one.
        crate::account_state::initialize(harness.store()).map_err(|error| error.to_string())?;
        *self.media.lock().unwrap() = Default::default();
        Ok(())
    }

    async fn configure_selection_facts(
        &self,
        facts: &cortexkit_role_routing_conformance::SelectionFacts,
    ) -> Result<(), String> {
        let harness = self.harness();
        *harness.selection_profiles.lock().unwrap() = selection_facts(&harness, facts);
        let mut media = self.media.lock().unwrap();
        media.facts = facts.clone();
        media.install(&harness)?;
        Ok(())
    }

    async fn configure_consumers(&self, consumers: &[ConsumerConfig]) -> Result<(), String> {
        self.harness().edit_config(|config| {
            config["consumers"] = consumers
                .iter()
                .map(|consumer| {
                    let mut policy = json!({
                        "owner": (consumer.id == fixture::SUMMARY).then_some(fixture::CONSUMER),
                        "pay_per_token": consumer.priced_only,
                        "iq": consumer.requirements.iq,
                        "eq": consumer.requirements.defaults.eq,
                        "context_tokens": consumer.requirements.defaults.context_window,
                        "max_output_tokens": consumer.requirements.defaults.max_output_tokens,
                        "tool_capabilities": consumer.requirements.defaults.tool_capabilities,
                    });
                    policy
                        .as_object_mut()
                        .unwrap()
                        .retain(|_, value| !value.is_null());
                    (consumer.id.clone(), policy)
                })
                .collect::<serde_json::Map<String, Value>>()
                .into();
        });
        Ok(())
    }

    async fn configure_catalog(&self, catalog: &Catalog) -> Result<(), String> {
        let harness = self.harness();
        let spend_connection = harness.kit_spend.active_connection(&harness).await;
        if harness.kit_template.is_some() {
            harness.kit_spend.remember_catalog(catalog);
        }
        let reset_blocks = std::mem::take(&mut *self.observe_blocks.lock().unwrap());
        if reset_blocks {
            // Replacing the fixture catalog resets its blocks, not its admissions:
            // the success checks deliberately replay admissions across replacements.
            let h = harness.clone();
            tokio::task::spawn_blocking(move || {
                rusqlite::Connection::open(h.store_path().with_file_name("history.db"))?
                    .execute_batch(
                        "DELETE FROM account_fence;
                    DELETE FROM credential_entitlement_fences;
                    DELETE FROM account_non_quota_route_fence; DELETE FROM account_route_fence;
                    DELETE FROM fence_recheck; DELETE FROM fence_probe_authorization;",
                    )
            })
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())?;
        }
        install_verified_catalog(&harness, catalog);
        budget_tests::spend_kit_tests::restore_connection(&harness, spend_connection);
        if catalog.accounts.is_empty() {
            harness.credentials().lock().unwrap().apply_listing(
                &ScopedCredentialListing {
                    view: "kit-no-accounts".into(),
                    ..Default::default()
                },
                crate::now_ms(),
            );
        }
        install_panel_families(&harness, catalog);
        install_head_snapshot(&harness);
        Ok(())
    }

    async fn configure_account_concurrency(
        &self,
        account_id: &str,
        cap: u64,
    ) -> Result<(), String> {
        let harness = self.harness();
        let shared = harness.broca_credentials.lock().unwrap().clone();
        let credentials = shared.lock().unwrap();
        let provider = credentials
            .listed_credentials()
            .iter()
            .find(|row| row.account_id.as_deref() == Some(account_id))
            .and_then(|row| row.provider_ids.first())
            .ok_or_else(|| format!("no catalog provider for account {account_id}"))?
            .clone();
        drop(credentials);
        harness.edit_config(|config| {
            config["concurrency"]["enforcement_enabled"] = json!(true);
            config["concurrency"]["accounts"][format!("{provider}/{account_id}")] =
                json!({"limit":cap});
        });
        Ok(())
    }

    async fn prepare_pool_reset(
        &self,
        fixture: &cortexkit_role_routing_conformance::PoolResetFixture,
    ) -> Result<Option<cortexkit_role_routing_conformance::PoolResetBaseline>, String> {
        pool_reset_kit_tests::prepare(self, fixture).await.map(Some)
    }

    async fn configure_paid_overage(&self, credential: &str) -> Result<bool, String> {
        nothing_extra_kit_tests::configure_paid_overage(&self.harness(), credential)?;
        Ok(true)
    }

    async fn restart_for_spending_limits(&self) -> Result<bool, String> {
        nothing_extra_kit_tests::restart(self).await?;
        Ok(true)
    }

    async fn configure_key_search_budget(
        &self,
        budget: &cortexkit_role_routing_conformance::KeySearchBudget,
    ) -> Result<bool, String> {
        if !super::describe::capabilities()
            .contains(&cortexkit_role_routing::capabilities::ACCOUNT_FOR_OTHER_KEY)
        {
            return Ok(false);
        }
        budget_tests::spend_kit_tests::configure_key_search(self, budget).await?;
        Ok(true)
    }

    async fn key_search_budget_trace(
        &self,
    ) -> Result<Option<cortexkit_role_routing_conformance::KeySearchBudgetTrace>, String> {
        Ok(self.harness().kit_spend.key_search_trace())
    }

    async fn configure_continue_credentials(
        &self,
        credentials: &[cortexkit_role_routing_conformance::ContinueCredential],
    ) -> Result<(), String> {
        let harness = self.harness();
        let spend_connection = harness.kit_spend.active_connection(&harness).await;
        let mut catalog = harness
            .kit_spend
            .catalog()
            .unwrap_or_else(fixture::continue_catalog);
        // The supplied roster can remove spares to test sign-in exclusion or
        // add accounts for chained continuations. Install it exactly rather
        // than limiting it to accounts from the static catalog fixture.
        catalog.accounts = credentials
            .iter()
            .map(|credential| credential.account.clone())
            .collect();
        install_verified_catalog(&harness, &catalog);
        nothing_extra_kit_tests::restore_paid_overage(&harness, &catalog)?;
        budget_tests::spend_kit_tests::restore_connection(&harness, spend_connection);
        for credential in credentials {
            for model in catalog.models.iter().filter(|model| {
                model.provider == credential.account.provider
                    && !credential.models.contains(&model.model)
            }) {
                harness
                    .store()
                    .record_account_eligibility(&striatum_store::AccountEligibilityFact {
                        provider: model.provider.clone(),
                        credential_id: credential.account.credential_id.clone(),
                        model: model.model.clone(),
                        listing_fingerprint: None,
                        code: "model_not_on_account".into(),
                        observed_at: account_selection::now_ms(),
                    })
                    .map_err(|error| error.to_string())?;
            }
        }
        if let Some(first) = credentials.first().filter(|first| {
            first.account.method == "apikey"
                && catalog.models.iter().any(|model| {
                    model.priced_per_token
                        && model.provider == first.account.provider
                        && first.models.contains(&model.model)
                })
        }) {
            billing_kit_tests::console_credit(&first.account.credential_id, 0)?;
        }
        Ok(())
    }

    async fn restore_continue_billing_credit(&self, credential_id: &str) -> Result<bool, String> {
        billing_kit_tests::restore_credit(&self.harness(), credential_id)?;
        Ok(true)
    }

    async fn configure_usage_reading(
        &self,
        account_id: &str,
        limit_window: &str,
        used_percent: u8,
        observed_at_ms: u64,
    ) -> Result<bool, String> {
        if limit_window != "five_hour" {
            return Err(format!("no fixture for the window {limit_window}"));
        }
        let harness = self.harness();
        let shared = harness.broca_credentials.lock().unwrap().clone();
        let provider = shared
            .lock()
            .unwrap()
            .listed_credentials()
            .iter()
            .find(|row| row.account_id.as_deref() == Some(account_id))
            .and_then(|row| row.provider_ids.first().cloned())
            .ok_or_else(|| format!("no catalog provider for account {account_id}"))?;
        let at = observed_at_ms as i64;
        let window = |used: f64, minutes: i64| {
            json!({
                "usedPercent": used, "windowMinutes": minutes,
                "resetsAt": account_selection::rfc3339(at + minutes * 60_000 / 2),
            })
        };
        let reply = json!({"result":[{
            "provider": QUOTA_SOURCE, "apiProvider": provider, "account": account_id,
            "source": "vault", "fetchedAt": account_selection::rfc3339(at),
            "usage": {
                "primary": window(f64::from(used_percent), 300),
                "secondary": window(20.0, 10_080),
            },
        }]});
        account_quota::apply_provider_reply(
            &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
            QUOTA_SOURCE,
            &serde_json::to_vec(&reply).unwrap(),
            at,
        )
        .map_err(|error| error.to_string())?;
        Ok(true)
    }

    async fn configure_service_tiers(
        &self,
        plans: &std::collections::BTreeMap<
            String,
            Vec<cortexkit_role_routing::service_tier::ServiceTier>,
        >,
    ) -> Result<(), String> {
        let harness = self.harness();
        let shared = harness.broca_credentials.lock().unwrap().clone();
        let mut credentials = shared.lock().unwrap();
        let mut rows = credentials.listed_credentials().to_vec();
        for row in &mut rows {
            row.plan_tier = row.account_id.clone();
        }
        credentials.apply_listing(
            &ScopedCredentialListing {
                view: format!(
                    "tier-fixture-{}",
                    NEXT_HARNESS.fetch_add(1, Ordering::Relaxed)
                ),
                credentials: rows,
                ..Default::default()
            },
            crate::now_ms(),
        );
        let prices: Vec<Value> = plans
            .iter()
            .map(|(account, tiers)| {
                json!({
                    "provider_id": fixture::SUBSCRIPTION_PROVIDER, "tier": account,
                    "service_tiers": {
                        "state": "established",
                        "tiers": tiers.iter().map(|tier| json!({
                            "tier": tier.as_str(), "included_usage_rate": {"units":1,"exponent":0},
                            "credit_rate": {"units":1,"exponent":0}
                        })).collect::<Vec<_>>()
                    }
                })
            })
            .collect();
        credentials.publish_plan_prices(&json!({"prices": prices}));
        let served: Value = serde_json::from_str(include_str!(
            "../../fixtures/service-tier-v1/fusiform-served-payloads.json"
        ))
        .unwrap();
        let template = &served["catalog.get — provider default endpoint"]["response"]["models"]
            ["openai/gpt-6.1-sol"];
        let models: serde_json::Map<String, Value> = harness
            .store()
            .get_facts()
            .map_err(|e| e.to_string())?
            .iter()
            .map(|fact| {
                (
                    format!("{}/{}", fact.provider_id, fact.model_id),
                    template.clone(),
                )
            })
            .collect();
        let mut tier_catalog =
            served["catalog.get — provider default endpoint"]["response"].clone();
        tier_catalog["models"] = json!(models);
        let catalog = credentials
            .billing_catalog
            .clone()
            .with_test_catalog(&serde_json::to_vec(&tier_catalog).unwrap());
        credentials.publish_billing_catalog(catalog);
        for declaration in credentials.runner_declarations.values_mut() {
            declaration.follows_account_choice = true;
        }
        for module in credentials
            .runner_declarations
            .keys()
            .cloned()
            .collect::<Vec<_>>()
        {
            let tiers = super::runners::service_tiers_from_describe(&json!({
                "capabilities": ["service_tier"],
                "service_tiers": {"anthropic.messages": {"levels":["fast","ultrafast"],"served":"reported"}}
            })).unwrap();
            credentials.runner_service_tiers.insert(module, tiers);
        }
        Ok(())
    }

    async fn configure_catalog_declarations(
        &self,
        modules: &[CatalogModule],
    ) -> Result<(), String> {
        let catalog = Value::Array(
            modules
                .iter()
                .map(|module| {
                    json!({
                        "module_id": module.principal.trim_start_matches("reserved:"),
                        "nonce_verified": module.nonce_verified,
                        "role_declarations": module.role_declarations,
                    })
                })
                .collect(),
        );
        super::consumers::replace_catalog(&catalog);
        // Engine fixtures need a metadata-only media key as well as the kit's
        // LLM accounts. Synthetic ids deliberately carry no auth-method prefix.
        let harness = self.harness();
        let policies = harness.operator_config().v1_runners();
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        for (module, declaration) in super::runners::declarations_from_catalog(&catalog) {
            let served = policies
                .iter()
                .find(|policy| policy.module == module)
                .and_then(|policy| policy.routes.as_deref())
                .map(|keys| {
                    test_serves(
                        keys,
                        declaration.harnesses.as_deref(),
                        "catalog-declaration",
                    )
                });
            credentials
                .runner_declarations
                .insert(module.clone(), declaration);
            if let Some(served) = served {
                publish_runner_serves(&mut credentials, &module, &served);
            }
        }
        let mut rows = credentials.listed_credentials().to_vec();
        rows.retain(|row| !row.id.starts_with("synthetic-media-"));
        let providers: std::collections::BTreeSet<_> = super::consumers::engine_declarations()
            .values()
            .flat_map(|slot| slot.engines.iter().map(|engine| engine.provider.clone()))
            .collect();
        // A media key for a catalog provider belongs to that provider's fixture
        // account, so media and LLM admissions share its real concurrency cap.
        let account_ids: std::collections::BTreeMap<_, _> = rows
            .iter()
            .filter_map(|row| Some((row.provider_ids.first()?.clone(), row.account_id.clone()?)))
            .collect();
        rows.extend(providers.into_iter().map(|provider| ListedCredential {
            account_id: account_ids.get(&provider).cloned(),
            id: format!("synthetic-media-{provider}"),
            categories: vec!["media-provider".into()],
            credential_type: "apikey".into(),
            auth_method: Some("apikey".into()),
            provider_ids: vec![provider],
            state: "active".into(),
            ..Default::default()
        }));
        credentials.apply_listing(
            &ScopedCredentialListing {
                view: format!(
                    "media-fixture-{}",
                    serde_json::to_string(&rows.iter().map(|row| &row.id).collect::<Vec<_>>())
                        .unwrap()
                ),
                credentials: rows,
                grant_tuples: crate::broca_credentials::every_permission(),
                ..Default::default()
            },
            crate::now_ms(),
        );
        drop(credentials);
        self.media.lock().unwrap().install(&self.harness())?;
        Ok(())
    }

    async fn configure_engine_facts(
        &self,
        facts: &[cortexkit_role_routing_conformance::EngineFacts],
    ) -> Result<(), String> {
        self.harness()
            .broca_credentials
            .lock()
            .unwrap()
            .lock()
            .unwrap()
            .engine_test_facts = facts
            .iter()
            .map(|fact| {
                (
                    (
                        format!("{}/{}", fact.provider, fact.model),
                        fact.kind.as_str().to_owned(),
                    ),
                    (
                        fact.accuracy.map(|value| value as f64),
                        fact.cost.map(|value| value as f64),
                    ),
                )
            })
            .collect();
        let mut media = self.media.lock().unwrap();
        media.costs = facts.to_vec();
        media.install(&self.harness())?;
        Ok(())
    }

    async fn advance_clock(&self, ms: u64) -> Result<(), String> {
        self.harness()
            .broca_credentials
            .lock()
            .unwrap()
            .lock()
            .unwrap()
            .engine_clock_offset_ms += ms;
        Ok(())
    }

    async fn pin_for_project(
        &self,
        project_id: &str,
        consumer: &str,
        pin: &str,
    ) -> Result<(), String> {
        self.harness().edit_config(|config| {
            config["consumers"][consumer]["projects"][project_id] = json!({"pin": pin});
        });
        Ok(())
    }

    async fn configure_pin_slot(&self, slot: &str, route_key: &str) -> Result<(), String> {
        self.harness().edit_config(|config| {
            config["consumers"][slot]["pin"] = json!({"model":route_key});
        });
        Ok(())
    }

    async fn configure_pin_origin_reserve(
        &self,
        provider: &str,
        enrolled_principals: &[String],
    ) -> Result<(), String> {
        let harness = self.harness();
        harness.edit_config(|config| {
            config["providers"][provider]["keep_free_percent"] = json!(30);
            config["pin_origin_callers"] = json!(enrolled_principals);
        });
        let now = account_selection::now_ms();
        let mut state = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
        let readings: Vec<_> = state
            .roster
            .as_ref()
            .ok_or("pin origin fixture needs a credential roster")?
            .identities
            .iter()
            .filter(|identity| identity.refresh_adapter == provider)
            .map(|identity| {
                json!({
                    "provider":QUOTA_SOURCE,"apiProvider":provider,
                    "account":identity.account_id,"source":"vault",
                    "fetchedAt":account_selection::rfc3339(now),
                    "usage":{
                        "primary":{"usedPercent":80.0,"windowMinutes":300},
                        "secondary":{"usedPercent":80.0,"windowMinutes":10080}
                    }
                })
            })
            .collect();
        account_quota::apply_provider_reply(
            &mut state,
            QUOTA_SOURCE,
            &serde_json::to_vec(&json!({"result":readings})).map_err(|e| e.to_string())?,
            now,
        )?;
        let account_count = readings.len();
        if account_count == 0 {
            return Err(format!("no fixture accounts for {provider}"));
        }
        drop(state);
        // Match the quota readings in the subscription pricing cache as well
        // as the allocator. Retain the guard until this harness is discarded.
        *harness.subscription_pools.lock().unwrap() = Some(Box::new(
            crate::subscription_economics::test_pools(std::collections::HashMap::from([(
                provider.into(),
                striatum_core::subscription::SubscriptionPool {
                    provider: provider.into(),
                    now_ms: now,
                    plans: vec![striatum_core::subscription::SubscriptionPlan {
                        tier: None,
                        plan: None,
                        measured: None,
                        fee_usd: 200.0,
                        accounts: vec![
                            striatum_core::subscription::QuotaAccount {
                                weekly_used: 80.0,
                                weekly_remaining_fraction: 1.0,
                                hours_to_reset: 24.0,
                                short_walled: false,
                                short_windows: vec![],
                                banked_resets: 0,
                                banked_expires_at_ms: None,
                                banked_credit_expiries_ms: vec![],
                                banked_kind_expiries_ms: Vec::new(),
                                scoped_windows: Vec::new(),
                                prepaid_credits: false,
                            };
                            account_count
                        ],
                    }],
                    ..Default::default()
                },
            )])),
        ));
        Ok(())
    }

    async fn configure_panel_class(
        &self,
        class: &str,
        size: u8,
        top: u8,
        extra: u8,
    ) -> Result<(), String> {
        if !(1..=8).contains(&size) || top + extra != size {
            return Err("invalid panel counts".into());
        }
        self.harness().edit_config(|config| {
            let mut policy = json!({"top_k":top,"extra":extra,"by":"iq","floor":0});
            if extra > 0 {
                policy["extra_by"] = json!("random");
            }
            config["panels"][class] = policy;
        });
        Ok(())
    }

    async fn cool_down(&self, route_key: &str, until_ms: u64) -> Result<(), String> {
        self.harness()
            .store()
            .update_route_state(
                route_key,
                route_key,
                &RouteStateUpdate {
                    cooldown_until: Some(until_ms as f64),
                    ..Default::default()
                },
            )
            .map_err(|error| error.to_string())
    }

    async fn configure_consumer_mode(
        &self,
        consumer: &str,
        mode: &ConsumerMode,
    ) -> Result<(), String> {
        let (mode, entries) = match mode {
            ConsumerMode::Demand => ("demand", None),
            ConsumerMode::Ladder { entries } => ("ladder", Some(entries)),
            _ => return Err("unsupported consumer mode".into()),
        };
        self.harness().edit_config(|config| {
            config["consumers"][consumer]["mode"] = json!(mode);
            if let Some(entries) = entries {
                config["consumers"][consumer]["ladder"] = json!(entries);
            } else {
                config["consumers"][consumer]
                    .as_object_mut()
                    .unwrap()
                    .remove("ladder");
            }
        });
        Ok(())
    }

    async fn configure_hold_limits(
        &self,
        provider: &str,
        limits: HoldLimits,
    ) -> Result<(), String> {
        self.harness().edit_config(|config| {
            config["providers"][provider]["accounts"]["max_hold"] =
                json!(format!("{}s", limits.max_hold_s));
            config["providers"][provider]["accounts"]["hold_when_reset_within"] =
                json!(format!("{}s", limits.hold_when_reset_within_s));
        });
        Ok(())
    }

    async fn block_account(
        &self,
        account_id: &str,
        reset_at_ms: Option<u64>,
    ) -> Result<(), String> {
        let reset = reset_at_ms
            .map(|ms| {
                i64::try_from(ms)
                    .map(|ms| {
                        format!(
                            "{}.{:03}Z",
                            account_selection::rfc3339(ms).trim_end_matches('Z'),
                            ms.rem_euclid(1000)
                        )
                    })
                    .map_err(|error| error.to_string())
            })
            .transpose()?;
        let mut quota = crate::ACCOUNT_QUOTA
            .get()
            .ok_or("account state missing")?
            .lock()
            .map_err(|error| error.to_string())?;
        let reading = quota
            .readings
            .readings
            .get_mut(&(QUOTA_SOURCE.to_owned(), account_id.to_owned()))
            .ok_or("account reading missing")?;
        let now = account_selection::now_ms();
        reading.received_at_ms = now;
        reading.entry["fetchedAt"] = json!(account_selection::rfc3339(now));
        for name in ["primary", "secondary"] {
            let window = reading.entry["usage"][name]
                .as_object_mut()
                .ok_or("quota window missing")?;
            window.insert("usedPercent".into(), json!(100.0));
            if let Some(reset) = &reset {
                window.insert("resetsAt".into(), json!(reset));
            } else {
                window.remove("resetsAt");
            }
        }
        let provider = reading.entry["apiProvider"]
            .as_str()
            .ok_or("quota provider missing")?
            .to_owned();
        drop(quota);
        let h = self.harness();
        let scope = striatum_core::accounts::FenceScope::General(
            striatum_core::accounts::GeneralWindow::FiveHour,
        );
        let fence = striatum_core::accounts::Fence {
            account_id: account_id.into(),
            pool: Some(scope.into()),
            recovery_set: Vec::new(),
            observed_at_ms: now,
            reset: reset_at_ms
                .map(|at| striatum_core::accounts::ResetTime::At(at as i64))
                .unwrap_or(striatum_core::accounts::ResetTime::Missing),
            retry_hint_ms: None,
            source: striatum_core::accounts::ConfirmationSource::BrocaAccountLimit,
        };
        static BLOCK_SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let sequence = BLOCK_SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        h.store()
            .account_transaction(|tx| {
                for old in tx
                    .active_fences(&provider)?
                    .into_iter()
                    .filter(|row| row.account_id == account_id)
                {
                    tx.clear_fence(&old.fence_id, now, "fixture_replaced")?;
                }
                tx.insert_fence(&striatum_store::AccountFenceRow {
                    fence_id: format!("kit-block-{sequence}"),
                    provider: provider.clone(),
                    account_id: account_id.into(),
                    scope_json: serde_json::to_string(&scope).unwrap(),
                    fence_json: serde_json::to_string(&fence).unwrap(),
                    source: "broca_limit_exhausted".into(),
                    observed_at: now,
                    principal: "fixture".into(),
                    admission_id: None,
                    observation_id: None,
                    created_at: now,
                    cleared_at: None,
                    cleared_reason: None,
                })
            })
            .map_err(|e| e.to_string())?;
        *self.observe_blocks.lock().unwrap() = true;
        Ok(())
    }

    async fn configure_observe_retest_block(
        &self,
        account_id: &str,
        credential_id: &str,
        kind: &str,
        recorded_at_ms: u64,
    ) -> Result<(), String> {
        let h = self.harness();
        let account = account_id.to_owned();
        let credential = credential_id.to_owned();
        let kind = kind.to_owned();
        let at = i64::try_from(recorded_at_ms).map_err(|e| e.to_string())?;
        if kind == "quota" {
            // Keep healthy quota available after recovery, but do not let a
            // reading newer than the seeded refusal settle the fixture early.
            if let Some(reading) = crate::ACCOUNT_QUOTA
                .get()
                .unwrap()
                .lock()
                .unwrap()
                .readings
                .readings
                .get_mut(&(QUOTA_SOURCE.to_owned(), account.clone()))
            {
                reading.entry["fetchedAt"] = json!(account_selection::rfc3339(at - 60_000));
            }
        }
        let (provider, fingerprint) = {
            let credentials = h.credentials();
            let listing = credentials.lock().unwrap();
            let row = listing
                .listed_credentials()
                .iter()
                .find(|r| r.id == credential)
                .ok_or("fixture credential missing")?;
            let provider = row
                .provider_ids
                .first()
                .ok_or("fixture provider missing")?
                .clone();
            let fingerprint = match listing.listing_fingerprint(&credential) {
                crate::broca_credentials::ListingLookup::Listed(value) => Some(value),
                _ => None,
            };
            (provider, fingerprint)
        };
        *self.observe_blocks.lock().unwrap() = true;
        tokio::task::spawn_blocking(move || {
            h.store().account_transaction(|tx| {
                if matches!(kind.as_str(), "quota" | "transient_backoff") {
                    let fence = striatum_store::AccountRouteFence {
                        provider: provider.clone(),
                        credential_id: credential.clone(),
                        model: "model-c".into(),
                        until_ms: at + 3_600_000,
                        decision_id: "kit-success".into(),
                        recorded_at: at,
                    };
                    if kind == "quota" {
                        tx.record_account_route_fence(&fence)?;
                    } else {
                        tx.record_transient_account_route_fence(&fence)?;
                    }
                } else {
                    tx.record_credential_refusal(
                        &striatum_core::route_state_store::CredentialRefusal {
                            provider_id: provider.clone(),
                            credential_id: credential.clone(),
                            code: match kind.as_str() {
                                "credential_refused" => "credential_refused",
                                "credit" => "billing_exhausted",
                                _ => return Err(
                                    striatum_core::route_state_store::RouteStateStoreError::other(
                                        "unknown fixture block",
                                    ),
                                ),
                            }
                            .into(),
                        },
                        fingerprint.as_deref(),
                        None,
                        at,
                    )?;
                }
                tx.arm_observe_retest_for_test(&provider, &account, &credential)
            })
        })
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())
    }

    async fn route(&self, stamp: &RouteStamp) -> Result<KitRoute, String> {
        self.open_route(stamp, None).await
    }

    async fn route_with_consumer_capabilities(
        &self,
        stamp: &RouteStamp,
        capabilities: &[&str],
    ) -> Result<Option<KitRoute>, String> {
        let harness = self.harness();
        if capabilities.contains(&cortexkit_role_routing::SPEND_CHECK_WAIT_CONSUMER) {
            harness.kit_spend.start_owner(&harness).await?;
        }
        self.open_route(stamp, Some(capabilities)).await.map(Some)
    }

    async fn configure_spend_check_outage(&self, away: bool) -> Result<bool, String> {
        Ok(self.harness().kit_spend.set_away(away).await)
    }

    async fn configure_spend_check_denial(&self, deny: bool) -> Result<bool, String> {
        Ok(self.harness().kit_spend.set_denial(deny).await)
    }

    async fn configure_spending_unsettled(&self, delay: Option<i64>) -> Result<bool, String> {
        Ok(self.harness().kit_spend.set_wait(delay).await)
    }

    async fn spending_unsettled_checks(
        &self,
    ) -> Result<Option<Vec<cortexkit_role_routing_conformance::SpendingQuestion>>, String> {
        Ok(self.harness().kit_spend.questions().await)
    }

    async fn spend_check_effects(
        &self,
    ) -> Result<Option<cortexkit_role_routing_conformance::SpendCheckEffects>, String> {
        let harness = self.harness();
        tokio::task::spawn_blocking(move || budget_tests::spend_kit_tests::effects(&harness))
            .await
            .map_err(|error| error.to_string())?
            .map(Some)
    }
}

impl KitSubject {
    async fn open_route(
        &self,
        stamp: &RouteStamp,
        capabilities: Option<&[&str]>,
    ) -> Result<KitRoute, String> {
        // The kit identifies the caller but not who opened the connection.
        // Mark these direct bindings as opened by the module itself, not
        // by a helper or relay. The runner still needs catalog enrollment.
        if matches!(
            stamp.principal.as_str(),
            "reserved:prefrontal" | fixture::RUNNER_ONE
        ) && stamp.scope.is_none()
            && stamp.project_id.is_none()
        {
            let harness = self.harness();
            return Ok(KitRoute {
                route: super::pool_block_tests::bound_as_with_capabilities(
                    &harness,
                    &stamp.principal,
                    "own",
                    false,
                    capabilities,
                )
                .await,
                profiles: harness.selection_profiles.clone(),
            });
        }
        if stamp.principal == "reserved:prefrontal-core" {
            // The routing conformance suite sends pin_origin checks from
            // reserved:prefrontal-core instead of its usual example-consumer.
            // Make example_summary accessible to that fixture caller before
            // reserve setup; ordinary fixture routes retain ownership checks.
            self.harness().edit_config(|config| {
                config["consumers"][fixture::SUMMARY]
                    .as_object_mut()
                    .unwrap()
                    .remove("owner");
            });
        }
        if let Some(scope) = &stamp.scope {
            let harness = self.harness();
            let channel = harness.reserve_channel();
            let mut bind = json!({
                "op": "route.bind", "route_channel": channel, "epoch": 1,
                "target": { "kind": "management_surface", "module_id": DEFAULT_MODULE_ID },
                "identity": { "project_root": cortexkit_test_support::scratch_root(), "harness": "routing-kit", "session": format!("session-{channel}") },
                "principal": reserved(&stamp.principal),
                "scope": { "owner": reserved(&scope.owner), "ref": scope.scope_ref, "scope_epoch": scope.scope_epoch, "kind": "ephemeral", "project_id": stamp.project_id, "owner_authorized": true },
            });
            if let Some(capabilities) = capabilities {
                bind["consumer_capabilities"] = json!(capabilities);
            }
            return Ok(KitRoute {
                route: harness.bind_frame(bind, channel, 1).await,
                profiles: harness.selection_profiles.clone(),
            });
        }
        Ok(KitRoute {
            route: self
                .harness()
                .bind_with_capabilities(
                    reserved(&stamp.principal),
                    stamp.project_id.as_deref(),
                    capabilities,
                )
                .await,
            profiles: self.harness().selection_profiles.clone(),
        })
    }
}

/// Checks gated off by group declarations or optional fixture hooks. The
/// model-input hook is absent here; classifier handler tests cover question
/// limits and input-spend caps against the catalog and provider description.
const NOT_APPLICABLE: &[&str] = &[
    "fork_of_undeclared_refused",
    "account_observe_success_undeclared",
    "undeclared_pin_slot_refused",
    "undeclared_available_routes_refused",
    "undeclared_prefer_prompt_cache_refused",
    "undeclared_settings_refused",
    "undeclared_observe_decision_id_refused",
    "undeclared_observe_retry_at_ms_refused",
    "undeclared_observe_provider_code_refused",
    "account_for_tier_undeclared",
    "warm_credential_undeclared_refused",
    "continue_undeclared_group_refuses_mode",
    "continue_signed_out_undeclared_refuses_window",
    // The local undeclared-billing test removes the group on its own route.
    "continue_billing_undeclared_refuses_window",
    "undeclared_harness_group_refuses_member",
    "undeclared_prefer_group_refuses_member",
    "undeclared_exclude_providers_group_refuses_member",
    "questions_requirement_honoured",
    "max_cost_usd_requirement_honoured",
    "declared_consumer_conflict_refused",
    // Serving decision_harness means routing names a harness rather than
    // omitting an ambiguous one, so the kit skips the omission case.
    "unrequested_harness_uses_declaration",
    // Routing advertises select_harness_capabilities, so the kit's case for a
    // router that has not declared the group does not apply.
    "undeclared_select_harness_capabilities_refused",
    // The conformance fixture leaves ordinary key search disabled. These cases
    // need the fixture's search hook, though their requests do not use other_key.
    "key_search_admits_second",
    "key_search_another_key_limit",
    "key_search_exhaustion",
    "key_search_lost_answer",
    "key_search_older_owner",
    "key_search_pinned",
    "key_search_wider_limit",
];

// Runner key search is not declared. Media alternate-key admission is a
// separate capability and does not implement these runner replay cases.
const PENDING_READERS: &[(&str, &[&str])] = &[(
    cortexkit_role_routing::capabilities::ACCOUNT_FOR_OTHER_KEY,
    &[
        "key_search_full_list",
        "key_search_provisional",
        "key_search_repeat_after_prior_end",
        "key_search_unknown_or_foreign_admission",
    ],
)];
const PENDING_REFUSAL_REASONS: &[&str] = &[];

fn assert_no_pending_refusal(reply: &Frame, enforced: impl FnOnce() -> bool) {
    if reply.header.ty == FrameType::Error {
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        if body["code"] == "no_route" {
            let reason = body["detail"]["reason"].as_str().unwrap_or_default();
            assert!(
                !PENDING_REFUSAL_REASONS.contains(&reason),
                "served refusal {reason} still marked pending: {body}"
            );
            // Enforcement defaults off, and off it must answer as before:
            // no request, kit case or burst over a cap is refused for it.
            assert!(
                reason != "concurrency_full"
                    || body["detail"]["waiting_for"] == "saved_reset"
                    || enforced(),
                "concurrency_full served with enforcement off: {body}"
            );
        }
    }
}

// Capabilities routing advertises that the contract crate's list of known
// groups doesn't define: tier settings in operator configuration, and resuming
// an account session that already moved.
const ROUTING_EXTENSIONS: &[&str] = &["service_tier_settings", "account_continue_resume"];

#[tokio::test]
async fn routing_kit_reset_copies_a_pristine_migrated_pair() {
    let subject = KitSubject::for_suite("kit-template-check");
    let initial = subject.harness();
    let pair = [
        ("store.db", "history_layout"),
        ("history.db", "history_binding"),
    ];
    let split_identity = |conn: &rusqlite::Connection, table| -> String {
        conn.query_row(&format!("SELECT split_identity FROM {table}"), [], |row| {
            row.get(0)
        })
        .unwrap()
    };
    let expected = split_identity(
        &rusqlite::Connection::open(initial.store_path()).unwrap(),
        "history_layout",
    );
    for (filename, _) in pair {
        rusqlite::Connection::open(initial.dir.join(filename))
            .unwrap()
            .execute_batch("CREATE TABLE case_marker (id INTEGER)")
            .unwrap();
    }

    subject.reset().await.unwrap();

    let reset = subject.harness();
    assert_ne!(initial.store_path(), reset.store_path());
    for (filename, table) in pair {
        let conn = rusqlite::Connection::open(reset.dir.join(filename)).unwrap();
        assert_eq!(split_identity(&conn, table), expected, "{filename}");
        let has_marker: bool = conn
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name='case_marker')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(!has_marker, "the prior case wrote a marker to {filename}");
    }
}

/// Every kit check that applies to routing passes; the checks that don't apply
/// are pinned explicitly in `NOT_APPLICABLE`.
/// A failing check names the contract rule it holds the provider to.
#[tokio::test]
async fn routing_v1_conformance_kit_matches_served_checks() {
    let advertised: std::collections::BTreeSet<_> =
        super::describe::CAPABILITIES.iter().copied().collect();
    let known: std::collections::BTreeSet<_> = cortexkit_role_routing::capabilities::KNOWN
        .iter()
        .copied()
        .collect();
    // Reader readiness is checked at runtime, not in the static serving list.
    let stream = cortexkit_role_routing::capabilities::ROUTE_FACT_STREAM;
    assert!(
        known.contains(stream),
        "the bus capability must be a known role group"
    );
    assert!(
        !advertised.contains(stream),
        "the bus capability must never be advertised statically"
    );
    let expected: std::collections::BTreeSet<_> = known
        .iter()
        .copied()
        .filter(|group| *group != stream)
        .filter(|group| !PENDING_READERS.iter().any(|(pending, _)| pending == group))
        .chain(ROUTING_EXTENSIONS.iter().copied())
        .collect();
    assert_eq!(
        advertised, expected,
        "only the named pending readers and runtime-gated bus capability may be absent from the static list"
    );
    for group in ROUTING_EXTENSIONS {
        assert!(
            !known.contains(group),
            "extension {group} is now a contract group"
        );
    }
    for (group, _) in PENDING_READERS {
        assert!(known.contains(group), "unknown pending group {group}");
        assert!(
            !advertised.contains(group),
            "served group {group} still marked pending"
        );
    }
    let subject = KitSubject::for_suite("kit");
    for reason in PENDING_REFUSAL_REASONS {
        assert!(cortexkit_role_routing::errors::NoRouteReason::parse(reason).is_known());
        assert!(
            !known.contains(reason),
            "refusal {reason} became a capability"
        );
        assert!(
            !advertised.contains(reason),
            "pending refusal advertised as a group"
        );
    }
    let report = run_suite(&subject).await;
    eprintln!("{}", report.render());
    assert_eq!(report.checks.len(), CHECKS.len());
    for check in [
        "select_harness_capabilities_matched",
        "select_pin_origin_enrolled",
        "select_pin_origin_unenrolled",
        "select_pin_origin_unknown",
        "select_pin_origin_without_pin",
        "select_search_advertisement",
        "select_search_declarations",
        "select_search_nonce",
        "select_search_requirements",
        "select_search_privacy",
        "select_search_allowance",
        "select_search_ranking",
        "select_search_reports",
        "select_search_key_reports",
        "observe_credential_refused_requires_backoff",
        "credential_refused_blocks_credential",
        "credential_refused_retry_at_ms_refused",
        "model_retired_blocks_route",
        "model_retired_mismatched_route",
        "model_retired_unbound",
        "model_retired_duplicate",
        "model_retired_missing_admission_id",
        "model_retired_missing_provider",
        "model_retired_missing_model",
        "model_retired_missing_provider_code",
        "model_retired_retry_at_ms_refused",
        "model_retired_decision_owner_refused",
        "account_observe_credit_without_reset_accepted",
        "runner_serves_absent_harness",
        "runner_serves_empty_harness",
        "runner_serves_except",
        "runner_serves_login_none",
        "runner_gateway_credential",
        "warm_credential_fresh_honoured",
        "warm_credential_hard_filter_ignored",
        "warm_credential_unknown_ignored",
        "warm_credential_existing_affinity",
        "warm_credential_admission_conflict",
        "warm_credential_non_admit_refused",
        "placement_eligible_routes",
        "placement_consumer_declarations",
        "continue_offer_after_usage_reset",
        "continue_account_decision_preserves_route",
        "continue_account_decision_wrong_admission_refused",
        "continue_account_decision_chain",
        "continue_billing",
        "continue_billing_chain",
        "continue_billing_never_returns",
        "continue_billing_asks_for_the_new_key",
        "continue_billing_without_another_key",
        "pool_reset_distinct_accounts",
        "pool_reset_earliest_account",
        "pool_reset_hold_keeps_recheck",
        "pool_reset_last_window",
        "pool_reset_provider_time_only",
        "pool_reset_quota_only",
        "pool_reset_refusal_keeps_recheck",
        "pool_reset_time_needs_window",
        "pool_reset_unknown_count",
        "pool_reset_working_sign_ins",
        "account_head_turn_runner",
        "account_head_turn_non_runner",
        "pool_block_empty_roster_no_proof",
        "pool_block_invalid_params_refused",
        "pool_block_unbound_callers_refused",
        "pool_block_runner_no_proof",
        "account_release_unknown",
        "account_release_unstarted",
        "account_release_started",
        "account_release_twice",
        "select_media_preferred_first",
        "select_media_local_bias_last",
        "head_choices_absent_program",
        "fork_of_parent_account",
        "fork_of_blocked_parent",
        "fork_of_unknown_retry",
        "fork_of_private_parent",
        "fork_of_excludes_requested_account",
        "fork_of_excludes_warm_credential",
        "fork_of_excludes_parent_conversation_key",
        "fork_of_excludes_candidates",
        "fork_of_non_admit_refused",
        "fork_of_admission_conflict",
        "spend_check_only_opted_in",
        "spend_check_admission_not_recorded",
        "spend_check_continuation_not_recorded",
        "spending_unsettled_opt_in",
        "spending_unsettled_admission",
        "spending_unsettled_continuation",
        "spending_unsettled_changed_choice",
        "spending_unsettled_unanswered_choice",
    ] {
        assert_eq!(
            report.outcome(check),
            Some(&cortexkit_role_routing_conformance::CheckOutcome::Passed),
            "{}",
            report.render()
        );
    }
    assert!(report.failing().is_empty(), "{}", report.render());
    let expected_not_applicable: Vec<_> = NOT_APPLICABLE
        .iter()
        .copied()
        .chain(
            PENDING_READERS
                .iter()
                .flat_map(|(_, cases)| cases.iter().copied()),
        )
        .collect();
    let actual: std::collections::BTreeSet<_> = report.not_applicable().into_iter().collect();
    let expected: std::collections::BTreeSet<_> = expected_not_applicable.into_iter().collect();
    assert_eq!(actual, expected, "{}", report.render());
}

#[tokio::test]
async fn worker_model_lookup_matches_the_contract() {
    let subject = KitSubject::for_suite("kit-pinnable");
    let report = run_suite(&subject).await;
    for check in [
        "pinnable_models_valid",
        "pinnable_models_unknown_consumer",
        "pinnable_models_unknown_member_refused",
        "pinnable_models_bad_query_refused",
        "pinnable_models_bad_limit_refused",
        "pinnable_models_query_matches",
        "pinnable_models_without_query",
        "pinnable_models_paging",
        "pinnable_models_cursor_query_refused",
        "pinnable_models_select_agreement",
        "pinnable_models_read_only",
    ] {
        assert_eq!(
            report.outcome(check),
            Some(&cortexkit_role_routing_conformance::CheckOutcome::Passed),
            "{check}: {}",
            report.render()
        );
    }
}

#[tokio::test]
async fn routing_v1_explicit_harness_needs_conformance_case() {
    let subject = KitSubject::for_suite("kit-harness-capabilities");
    let report = super::describe::with_candidate_capabilities(
        &[cortexkit_role_routing::capabilities::SELECT_HARNESS_CAPABILITIES],
        run_suite(&subject),
    )
    .await;
    assert_eq!(
        report.outcome("select_harness_capabilities_matched"),
        Some(&cortexkit_role_routing_conformance::CheckOutcome::Passed),
        "{}",
        report.render()
    );
    assert!(report.failing().is_empty(), "{}", report.render());
}

#[tokio::test]
async fn routing_v1_fork_of_undeclared_conformance_case() {
    let subject = KitSubject::for_suite("kit-fork-undeclared");
    let report = super::describe::without_capability(
        cortexkit_role_routing::capabilities::ACCOUNT_FORK_OF,
        run_suite(&subject),
    )
    .await;
    assert_eq!(
        report.outcome("fork_of_undeclared_refused"),
        Some(&cortexkit_role_routing_conformance::CheckOutcome::Passed),
        "{}",
        report.render()
    );
}

#[tokio::test]
async fn candidate_capabilities_reach_readers_without_leaking_to_production_calls() {
    use cortexkit_role_routing::capabilities::{
        CONSUMER_DECLARATIONS, REPORT_ATTEMPT_OUTCOMES, SELECT_KIND,
    };
    let groups = [SELECT_KIND, REPORT_ATTEMPT_OUTCOMES];
    let harness = Harness::new("candidate-capabilities");
    let slot = json!({
        "consumers": [{"name":"example-consumer.task", "iq":40}],
        "runner": {}
    });
    let catalog = json!([{
        "module_id":"example-consumer", "nonce_verified":true,
        "role_declarations":{"routing/v1":slot}
    }]);
    let select =
        json!({"consumer":"example-consumer.task", "requirements":{"iq":40}, "kind":"llm"});
    let report = json!({"decision_id":"missing", "outcome":"cancelled", "attempt_outcome":{"status":"rejected"}});
    let production = || {
        assert_eq!(
            super::describe::capabilities().as_ref(),
            super::describe::CAPABILITIES
        );
        assert!(super::describe::capabilities().contains(&CONSUMER_DECLARATIONS));
        assert!(super::consumers::Catalog::from_catalog(&catalog)
            .effective(&harness.operator_config())
            .knows("example-consumer.task"));
        assert!(super::runners::parse_declaration(&slot).unwrap().is_some());
        assert!(
            cortexkit_role_routing::select::parse_select_request_serving(
                &select,
                &super::describe::capabilities()
            )
            .is_ok()
        );
        assert!(
            cortexkit_role_routing::report::parse_report_request_serving(
                &report,
                &super::describe::capabilities()
            )
            .is_ok()
        );
    };
    production();
    super::describe::with_candidate_capabilities(&groups, async {
        assert!(super::consumers::Catalog::from_catalog(&catalog)
            .effective(&harness.operator_config())
            .knows("example-consumer.task"));
        // Live runner catalogs and route.what_if's runner_declarations overlay
        // use this same slot decoder to read a proposed runner declaration.
        assert!(super::runners::parse_declaration(&slot).unwrap().is_some());
        assert!(
            cortexkit_role_routing::select::parse_select_request_serving(
                &select,
                &super::describe::capabilities()
            )
            .is_ok()
        );
        assert!(
            cortexkit_role_routing::report::parse_report_request_serving(
                &report,
                &super::describe::capabilities()
            )
            .is_ok()
        );
        let candidate_route = harness.bind(reserved("example-consumer"), None).await;
        let candidate = candidate_route.call("role.describe", &json!({})).await;
        assert_eq!(candidate.0, FrameType::Response, "{candidate:?}");
        for group in groups {
            assert!(candidate.1["result"]["capabilities"]
                .as_array()
                .unwrap()
                .contains(&json!(group)));
        }
        let harness = harness.clone();
        let served = tokio::spawn(async move {
            assert_eq!(
                super::describe::capabilities().as_ref(),
                super::describe::CAPABILITIES
            );
            let route = harness.bind(reserved("example-consumer"), None).await;
            route.call("role.describe", &json!({})).await
        })
        .await
        .unwrap();
        assert_eq!(served.0, FrameType::Response, "{served:?}");
        let advertised = served.1["result"]["capabilities"].as_array().unwrap();
        for group in groups {
            assert_eq!(
                advertised.contains(&json!(group)),
                super::describe::CAPABILITIES.contains(&group),
                "{served:?}"
            );
        }
    })
    .await;
    production();
}

#[tokio::test]
async fn migration_065_restarts_replays_and_binds_preupgrade_admissions() {
    use striatum_store::{dev_descriptor, SqliteRouteStateStore};
    let now = 1_800_000_000_000;
    let _clock = crate::InjectedClock::set(now as u64);
    let harness = Harness::new_at_version("upgrade-062-admission", Some(62));
    let request = json!({
        "provider": fixture::SUBSCRIPTION_PROVIDER,
        "model": "model-c",
        "conversation_key": "upgrade-conversation",
        "admission_id": "preupgrade-v1",
    });
    let first = (
        FrameType::Response,
        seed_062_admission(&harness, &request, true, now),
    );
    assert!(first.1["result"]["account"].is_object(), "{}", first.1);
    let mut legacy = request.clone();
    legacy["admission_id"] = json!("preupgrade-legacy");
    legacy["conversation_key"] = json!("legacy-upgrade-conversation");
    legacy["caller"] = json!({"runner": fixture::RUNNER_ONE});
    let legacy_expected = (
        FrameType::Response,
        seed_062_admission(&harness, &legacy, false, now),
    );

    // Release the old store's writer lease before reopening the same file.
    // The placeholder is a separate scratch database, never an upgrade input.
    let mut state = Arc::try_unwrap(harness).ok().unwrap();
    let descriptor = dev_descriptor(
        DEFAULT_MODULE_ID,
        state.dir.join("store.db").to_string_lossy(),
    );
    let placeholder = Arc::new(
        SqliteRouteStateStore::open(&dev_descriptor(
            "routing-upgrade-placeholder",
            state.dir.join("placeholder/store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    drop(std::mem::replace(&mut state.store, placeholder));
    state.store = Arc::new(SqliteRouteStateStore::open(&descriptor).unwrap());
    state.routes = BoundRoutes::default();
    *crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap() = AccountQuotaState::default();
    let harness = Arc::new(state);
    install_catalog(&harness, &fixture::catalog());
    let runner = harness.bind(reserved(fixture::RUNNER_ONE), None).await;
    assert_eq!(runner.call("route.account_for", &request).await, first);
    assert_eq!(
        runner.call("route.account_for", &legacy).await,
        legacy_expected
    );
    for mut conflicting in [request.clone(), legacy.clone()] {
        conflicting["model"] = json!("different-model");
        let conflict = runner.call("route.account_for", &conflicting).await;
        assert_eq!(conflict.0, FrameType::Error, "{}", conflict.1);
        assert_eq!(conflict.1["code"], "admission_conflict", "{}", conflict.1);
    }
    let observed = runner
        .call(
            "route.account_observe",
            &json!({
                "event_id": "postupgrade-start", "kind": "admission_started",
                "admission_id": "preupgrade-v1", "run_id": "upgraded-run",
            }),
        )
        .await;
    assert_eq!(observed.0, FrameType::Response, "{}", observed.1);
    assert_eq!(
        observed.1["result"]["observation"]["bound"], true,
        "{}",
        observed.1
    );
    harness
        .store()
        .account_transaction(|tx| {
            let principal = format!(
                "reserved:{}",
                fixture::RUNNER_ONE.trim_start_matches("reserved:")
            );
            let row = tx.admission(&principal, "preupgrade-v1")?.unwrap();
            assert_eq!(row.state, "started");
            assert_eq!(row.run_id.as_deref(), Some("upgraded-run"));
            Ok(())
        })
        .unwrap();
    let principal = format!(
        "reserved:{}",
        fixture::RUNNER_ONE.trim_start_matches("reserved:")
    );
    let reservation = harness
        .store()
        .account_transaction(|tx| tx.admission(&principal, "preupgrade-legacy"))
        .unwrap()
        .unwrap();
    let policy = striatum_core::accounts::AllocatorPolicy::default();
    let ctx = account_selection::Ctx {
        store: harness.store(),
        accounts: crate::ACCOUNT_QUOTA.get(),
        flags: harness.operator_config().account_flags(),
        policy: &policy,
        now_ms: reservation.admission_valid_until + 1,
        classes: None,
    };
    let request = json!({"method":"route.account_for", "params": legacy});
    let answer = account_selection::handle(
        "route.account_for",
        &serde_json::to_vec(&request).unwrap(),
        &principal,
        &ctx,
    );
    assert!(
        matches!(answer, account_selection::OpReply::Result(_)),
        "{answer:?}"
    );
    harness
        .store()
        .account_transaction(|tx| {
            assert_eq!(
                tx.admission(&principal, "preupgrade-legacy")?
                    .unwrap()
                    .state,
                "expired"
            );
            assert_eq!(
                tx.admission(&principal, "preupgrade-v1")?.unwrap().state,
                "started"
            );
            Ok(())
        })
        .unwrap();
}

// Historical admissions were written by the schema-62 binary. Seed its rows
// directly: its model_facts table lacks columns today's fact readers require.
fn seed_062_admission(harness: &Harness, request: &Value, v1: bool, now: i64) -> Value {
    use cortexkit_role_routing::account::{
        parse_account_for_request_serving, Account, AccountForAnswer, AccountMode, AccountPin,
        AccountReason, AccountReasonCode, Admission,
    };
    use sha2::{Digest, Sha256};
    let provider = request["provider"].as_str().unwrap();
    let model = request["model"].as_str().unwrap();
    let conversation = request["conversation_key"].as_str().unwrap();
    let id = request["admission_id"].as_str().unwrap();
    let principal = format!(
        "reserved:{}",
        fixture::RUNNER_ONE.trim_start_matches("reserved:")
    );
    let pin = format!("pin-{id}");
    let decision = format!("decision-{id}");
    let conversation_hash = format!("{:x}", Sha256::digest(conversation.as_bytes()));
    assert_ne!(fixture::RUNNER_ONE, crate::legacy_wire::BROCA);
    // Fixed-order identity encoding used by the historical plugin admission.
    let identity = format!(
        r#"{{"provider":{},"model":{},"affinity_model":{},"conversation_key":{},"caller":"plugin","mode":"admit","expected_pin":null,"requested_account":null,"preferred_existing_account":null}}"#,
        request["provider"], request["model"], request["model"], request["conversation_key"]
    );
    let fingerprint = format!("{:x}", Sha256::digest(identity.as_bytes()));
    let valid_until = now + 60_000;
    let lease_until = now + 120_000;
    let affinity_until = now + 3_600_000;
    let legacy_reply = json!({
        "admission":{"id":id,"state":"reserved"},
        "account":{"provider":provider,"account_id":"historical-account",
            "credential_id":"historical-credential","method":"oauth"},
        "pin":{"id":pin,"generation":1,"mode":"conversation_lease",
            "affinity_expires_at":account_selection::rfc3339(affinity_until),
            "admission_valid_until":account_selection::rfc3339(valid_until),
            "lease_valid_until":account_selection::rfc3339(lease_until)},
        "reason":{"code":"cold_scored","decision_id":decision,"policy_version":2,
            "quota_fetched_at":account_selection::rfc3339(now),"quota_age_band":"fresh"}
    });
    let connection = rusqlite::Connection::open(harness.store_path()).unwrap();
    connection.execute(
        "INSERT INTO account_pin (pin_id,principal,conversation_hash,provider,pin_generation,
          affinity_model,account_id,credential_id,pin_mode,decision_id,created_at)
         VALUES (?1,?2,?3,?4,1,?5,'historical-account','historical-credential','conversation_lease',?6,?7)",
        rusqlite::params![pin,principal,conversation_hash,provider,model,decision,now]).unwrap();
    connection
        .execute(
            "INSERT INTO account_affinity (principal,conversation_hash,provider,affinity_model,
          pin_id,pin_generation,account_id,credential_id,credential_binding_revision,policy_version,
          initial_demand_bytes,created_at,last_used_at,expires_at,lease_valid_until)
         VALUES (?1,?2,?3,?4,?5,1,'historical-account','historical-credential',1,2,0,?6,?6,?7,?8)",
            rusqlite::params![
                principal,
                conversation_hash,
                provider,
                model,
                pin,
                now,
                affinity_until,
                lease_until
            ],
        )
        .unwrap();
    connection.execute(
        "INSERT INTO account_admission (principal,admission_id,request_fingerprint,request_mode,
          decision_id,conversation_hash,provider,model,account_id,credential_id,pin_id,pin_generation,
          state,charged,request_bytes,request_bytes_estimated,committed_at,admission_valid_until,
          lease_valid_until,reply_json)
         VALUES (?1,?2,?3,'admit',?4,?5,?6,?7,'historical-account','historical-credential',?8,1,
          'reserved',1,0,0,?9,?10,?11,?12)",
        rusqlite::params![principal,id,fingerprint,decision,conversation_hash,provider,model,pin,
            now,valid_until,lease_until,legacy_reply.to_string()]).unwrap();
    // Both request shapes now expect the same public reply; the historical
    // allocator row above still stores its original JSON without limits.
    let v1_request = v1.then(|| {
        parse_account_for_request_serving(request, super::describe::CAPABILITIES).unwrap()
    });
    let answer = serde_json::to_value(AccountForAnswer::new(
        Admission {
            id: id.into(),
            state: "reserved".into(),
        },
        Account {
            provider: provider.into(),
            account_id: "historical-account".into(),
            credential_id: "historical-credential".into(),
            method: "oauth".into(),
        },
        AccountPin::new(
            &pin,
            1,
            affinity_until as u64,
            valid_until as u64,
            lease_until as u64,
            v1_request
                .as_ref()
                .map_or(AccountMode::Admit, |parsed| parsed.mode()),
        ),
        AccountReason {
            code: AccountReasonCode::parse("cold_scored"),
            decision_id: decision,
            policy_version: "2".into(),
            quota_fetched_at_ms: Some(now as u64),
            quota_age_band: "fresh".into(),
        },
    ))
    .unwrap();
    if let Some(parsed) = v1_request {
        connection
            .execute(
                "INSERT INTO routing_v1_admission VALUES (?1,?2,?3,?4,?5)",
                rusqlite::params![
                    principal,
                    id,
                    serde_json::to_string(&parsed.normalized()).unwrap(),
                    answer.to_string(),
                    now
                ],
            )
            .unwrap();
    }
    json!({"result":answer})
}

/// Reopen a released writer so migration tests exercise the real upgrade path.
pub(super) fn upgrade_harness(harness: Arc<Harness>) -> Arc<Harness> {
    let mut state = Arc::try_unwrap(harness)
        .ok()
        .expect("all test routes were dropped");
    let descriptor = striatum_store::dev_descriptor(
        DEFAULT_MODULE_ID,
        state.dir.join("store.db").to_string_lossy(),
    );
    let placeholder = Arc::new(
        striatum_store::SqliteRouteStateStore::open(&striatum_store::dev_descriptor(
            "routing-class-upgrade-placeholder",
            state.dir.join("placeholder/store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    drop(std::mem::replace(&mut state.store, placeholder));
    state.store = Arc::new(striatum_store::SqliteRouteStateStore::open(&descriptor).unwrap());
    state.routes = BoundRoutes::default();
    Arc::new(state)
}

#[cfg(unix)]
fn seed_097_facts(harness: &Harness, facts: &[ModelFact]) {
    // Schema 97 keeps route state and history in one file and predates the
    // catalog columns the current writer requires. Insert the old shape directly.
    let connection = rusqlite::Connection::open(harness.store_path()).unwrap();
    harness.install_facts_with(facts, |fact| {
        assert!(fact.variant.is_none());
        let route = striatum_core::make_route_key(&fact.provider_id, &fact.model_id, None);
        connection
            .execute(
                "INSERT INTO model_facts (
                    route_key, capacity_key, provider_id, model_id, scores_json,
                    context_window, max_output_tokens, cost_tier, cost_per_mtok_out,
                    supports_vision, supports_tool_use, confidence, source, updated_at, family_source
                 ) VALUES (?1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'curated', 'override', ?11, 'absent')",
                rusqlite::params![
                    route,
                    fact.provider_id,
                    fact.model_id,
                    serde_json::to_string(&fact.scores).unwrap(),
                    fact.context_window,
                    fact.max_output_tokens.map(|value| i64::try_from(value).unwrap()),
                    fact.cost_tier,
                    fact.cost_per_m_tok_out,
                    fact.supports_vision,
                    fact.supports_tool_use,
                    i64::try_from(crate::now_ms()).unwrap(),
                ],
            )
            .unwrap();
    });
}

#[cfg(unix)]
fn seed_097_completion(harness: &Harness, now: i64) {
    // Seed the finished admission and its receipts in the combined state/history
    // store. The stored reply must still replay after history moves to its own file.
    let connection = rusqlite::Connection::open(harness.store_path()).unwrap();
    let runner = fixture::RUNNER_ONE.trim_start_matches("reserved:");
    let principal = format!("reserved:{runner}");
    assert_eq!(
        connection
            .execute(
                "UPDATE account_admission SET state = 'finished', run_id = 'split-run',
                started_at = ?2, finished_at = ?2, last_observed_at = ?2
             WHERE principal = ?1 AND admission_id = 'split-admission' AND state = 'reserved'",
                rusqlite::params![principal, now],
            )
            .unwrap(),
        1
    );
    assert_eq!(
        connection
            .execute(
                "UPDATE account_affinity SET lease_valid_until = ?2
             WHERE principal = ?1 AND pin_id = 'pin-split-admission'",
                rusqlite::params![principal, now],
            )
            .unwrap(),
        1
    );
    for (kind, event, effects) in [
        (
            "admission_started",
            "split-start",
            json!([{"effect":"admission_started","late":false}]),
        ),
        (
            "run_finished",
            "split-finish",
            json!([{"effect":"admission_finished"}, {"effect":"lease_ended","lease_ended":true}]),
        ),
    ] {
        let observation = json!({"kind":kind, "event_id":event, "admission_id":"split-admission",
            "run_id":"split-run", "caller":{"runner":runner}});
        let id = format!("aco_{event}");
        let effects = effects.to_string();
        connection.execute(
            "INSERT INTO account_observation (observation_id, principal, runner, event_id, kind,
                admission_id, bound, observation_json, effects_json, received_at)
             VALUES (?1, ?2, ?3, ?4, ?5, 'split-admission', 1, ?6, ?7, ?8)",
            rusqlite::params![id, principal, runner, event, kind, observation.to_string(), effects, now],
        ).unwrap();
        let receipt: (String, bool, String, i64) = connection.query_row(
            "SELECT observation_id, bound, effects_json, received_at FROM account_observation_event
             WHERE principal = ?1 AND runner = ?2 AND event_id = ?3",
            rusqlite::params![principal, runner, event],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        ).unwrap();
        assert_eq!(receipt, (id, true, effects, now));
    }
    let finished: (String, String, i64, i64, i64, i64) = connection.query_row(
        "SELECT a.state, a.run_id, a.started_at, a.finished_at, a.last_observed_at, f.lease_valid_until
         FROM account_admission a JOIN account_affinity f ON a.pin_id = f.pin_id
         WHERE a.principal = ?1 AND a.admission_id = 'split-admission'",
        [&principal],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?)),
    ).unwrap();
    assert_eq!(
        finished,
        ("finished".into(), "split-run".into(), now, now, now, now)
    );
}

// Migrated stores predate the history split; the first open migrates them in place.
#[cfg(unix)]
#[tokio::test]
async fn split_restart_replays_a_completed_admission_before_and_after_moving_history() {
    use striatum_core::{route_state_store::QuotaReadingLogRow, RouteStateStore};
    use striatum_store::{dev_descriptor, SqliteRouteStateStore};
    let now = 1_800_000_000_000i64;
    let _clock = crate::InjectedClock::set(now as u64);
    let harness = Harness::new_at_version("split-replay", Some(97));
    let request = json!({"provider":fixture::SUBSCRIPTION_PROVIDER,"model":"model-c",
        "conversation_key":"split-conversation","admission_id":"split-admission"});
    let expected = seed_062_admission(&harness, &request, true, now);
    install_catalog_with(&harness, &fixture::catalog(), seed_097_facts, true);
    seed_097_completion(&harness, now);
    let mut harness = Arc::try_unwrap(harness).ok().unwrap();
    let descriptor = dev_descriptor(DEFAULT_MODULE_ID, harness.store_path().to_string_lossy());
    let placeholder = SqliteRouteStateStore::open(&dev_descriptor(
        "split-placeholder",
        harness.dir.join("placeholder/store.db").to_string_lossy(),
    ))
    .unwrap();
    drop(std::mem::replace(&mut harness.store, Arc::new(placeholder)));
    harness.store = Arc::new(SqliteRouteStateStore::open(&descriptor).unwrap());
    harness.routes = BoundRoutes::default();
    let harness = Arc::new(harness);
    let runner = harness.bind(reserved(fixture::RUNNER_ONE), None).await;
    let replay = runner.call("route.account_for", &request).await;
    assert_eq!(replay.0, FrameType::Response, "{}", replay.1);
    assert_eq!(replay.1, expected);
    let reading = QuotaReadingLogRow {
        account_key: "p/acct".into(),
        window_key: "w".into(),
        observed_at: now - 7_200_000,
        used_percent: 10.0,
        raw_used_percent: None,
        resets_at: None,
        window_minutes: None,
        banked_credit_count: None,
        fetched_at: None,
        stale: None,
    };
    assert_eq!(
        harness.store().append_quota_readings(&[reading]).unwrap(),
        1
    );
    assert_eq!(harness.store().move_history_batch(now).unwrap(), 1);
    let replay = runner.call("route.account_for", &request).await;
    assert_eq!(replay.0, FrameType::Response, "{}", replay.1);
    assert_eq!(replay.1, expected);
}
