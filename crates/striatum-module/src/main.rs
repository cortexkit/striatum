#![forbid(unsafe_code)]

//! The striatum subc module.
//!
//! Lifecycle (mirrors the canonical module handshake, same shape as quota-module):
//!   1. adopt the inherited registration stream, or dial the connection-file
//!      endpoint on older launches; use the file's key to HMAC-authenticate;
//!   2. send `HELLO { manifest }` (with any launch nonce only on the legacy
//!      path), await `HELLO_ACK`, and install the claim minter if adopted;
//!   3. load the saved state, wait for the first settings and start the
//!      background loops, answering binds, pings and health checks meanwhile;
//!   4. serve channel-0 control (`route.bind` → ack, `PING` → `PONG`) and
//!      route-channel data requests (`route.select` → `SelectedModelRoute`).
//!
//! The module OWNS the model catalog (currently the curated seed; the route-state
//! SQLite store + module-to-module quota consumption land in later slices). The
//! caller passes the task's requirements + the set of available routes; the
//! module runs the pure `striatum-core` scorer and returns the selection.

mod account_quota;
mod account_refusal_log;
mod account_selection;
mod account_state;
mod account_writer;
mod background;
#[cfg(test)]
mod background_loop_supervision_tests;
#[cfg(test)]
mod baseline_tests;
mod broca_credentials;
mod catalog_targets;
mod catalog_trust;
mod causes;
mod cli_output;
mod clock_watch;
mod concurrency_caps;
mod config_overrides;
mod config_policy;
mod credential_fences;
mod diagnostics_findings;
mod doctor;
mod engram_catalog;
mod fusiform_catalog;
mod head_choices;
mod health_report;
mod key_pool;
mod legacy_wire;
#[cfg(test)]
mod literal_census_tests;
mod logging;
mod managed_settings;
mod unscored_reachable;
pub(crate) use logging::{info_operator, warn_operator};
#[cfg(test)]
pub(crate) use logging::{
    take_operator_infos, take_operator_warnings, OperatorWarnings, OPERATOR_INFOS,
    OPERATOR_WARNINGS,
};
#[cfg(all(test, feature = "heap-measure"))]
mod memory_measurements;
mod memory_trim;
mod operator_commands;
mod panel_policy;
mod plan_coverage;
mod preferences_changed;
mod project_settings;
mod quota_bus;
mod quota_cache;
mod quota_consumer;
mod quota_events;
mod registration_session;
mod repeated_failures;
mod request_order;
mod request_settings;
mod retention;
mod route_access;
mod route_binding;
mod route_facts;
mod route_operator;
mod route_outcomes;
mod route_transport;
mod routing_cli;
mod routing_clock;
mod routing_v1;
mod runtime_lag;
mod saved_resets;
mod seat_accounts;
mod select;
mod select_concurrency;
mod select_policy;
mod service_tiers;
mod serving_index;
mod settings_page;
mod shared;
mod shutdown;
#[cfg(test)]
mod slow_route_select_timing_tests;
mod stage_timing;
mod startup_settings;
mod startup_wait;
mod storage_answers;
mod subscription_economics;
mod supply_changed;
mod task_profile_refresh;
#[cfg(test)]
mod test_config;
#[cfg(test)]
#[path = "test_daemon_tests.rs"]
mod test_daemon;
#[cfg(test)]
#[path = "test_exe/tests.rs"]
mod test_exe;
#[cfg(test)]
mod tests;
mod tier_settings;
mod usage_facts;
mod variant_policy;
mod vault;
mod work_model_pin;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    error::Error,
    fmt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use background::next_frame_or_loop_stop;
#[cfg(test)]
use background::BackgroundLoops;
#[cfg(test)]
use select::price_selection_inputs;
use select::{
    decision_input_for, policy_sources_line, prepare_selection_inputs, provider_auth_types,
    serving_identity, DecisionProvenance, PreparedSelectionInputs, SelectParams,
    SelectionPolicySources,
};
#[cfg(test)]
use select::{handle_legacy_request, quota_signal_json, select_availability, QuotaSignalView};

use broca_credentials::{BrocaCredentials, SharedBrocaCredentials};
use cortexkit_cli_output::errln;
use cortexkit_store_types::StorageDescriptor;
use fusiform_catalog::{CatalogReachHealth, SharedCatalogHealth};
use quota_cache::*;
use route_binding::{BoundRoute, BoundRoutes, DecisionScope};
use route_operator::*;
use route_outcomes::*;
use route_transport::*;
use routing_clock::now_ms;
#[cfg(test)]
pub(crate) use routing_clock::InjectedClock;
#[cfg(test)]
use routing_clock::INJECTED_NOW_MS;
use serde::{Deserialize, Serialize};
use serde_json::json;
use startup_settings::{check_config_at, ModuleConfig};
#[cfg(test)]
use striatum_core::model_facts::RoutePricing;
#[cfg(test)]
use striatum_core::model_facts::ScoreProvenance;
use striatum_core::model_router::{ModelRouteStateSnapshot, NoRouteError, SelectedModelRoute};
use striatum_core::quota::ProviderUsage;
use striatum_core::routing_config::ANCHOR_VERSION;
use striatum_core::{
    derive_provider_key, DecisionInput, ModelFact, ModelRequirements, ModelRoutingPolicyInput,
    RouteOutcome, RouteStateStore, RouteWallClass,
};
use striatum_store::SqliteRouteStateStore;
use subc_client_rs::config::{CONFIG_GATE_CAPABILITY, CONFIG_REVIEW_OP};
use subc_protocol::manifest::Concurrency;
#[cfg(test)]
use subc_protocol::session::HealthStatus;
use subc_protocol::{
    manifest::{
        Bindings, BuildGitShaSource, GitTreeState, IdentityBinding, LaunchNonceSource,
        ManagementOperation, ManagementOperationKind, ManifestProvenance, ModuleManifest,
        ProviderRole, StorageBinding, StorageKind, StorageScope, TrustTier,
    },
    session::{ModuleControlRequest, ModuleControlResponse, MODULE_CONTROL_OP_HEALTH_CHECK},
    ErrorBody, Flags, Frame, FrameType, ModuleHelloAckBody, ModuleHelloBody, Priority,
    PROTOCOL_VERSION,
};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufWriter},
    net::TcpStream,
    sync::mpsc,
};

const DEFAULT_MODULE_ID: &str = "striatum";
const ROUTE_SELECT_OP: &str = "route.select";
const ROUTE_SELECT_PANEL_OP: &str = "route.select_panel";
/// Render one retained routing decision without requiring local SQLite access.
const ROUTE_EXPLAIN_OP: &str = "route.explain";
const ROUTE_CATALOG_TARGETS_OP: &str = "route.catalog_targets";
const ROUTE_HEAD_CHOICES_OP: &str = "route.head_choices";
/// The accounts routing ranks for each provider, named by the ids
/// `accounts.order` takes, for the desktop's account order picker.
const ROUTE_ACCOUNT_CHOICES_OP: &str = "route.account_choices";
const ROUTE_LADDER_CHOICES_OP: &str = "route.ladder_choices";
const ROUTE_SETTINGS_PAGE_OP: &str = "route.settings_page";
/// Which model would take one job under settings that may not be saved yet, for
/// the settings page's Simulation tab. It records nothing.
const ROUTE_SETTINGS_SIMULATE_OP: &str = "route.settings_simulate";
/// Set a recorded decision's terminal outcome (idempotent UPDATE by id).
const ROUTE_SET_DECISION_OUTCOME_OP: &str = "route.set_decision_outcome";
/// Record one observed-TPS usage sample (idempotent by message id).
const ROUTE_RECORD_USAGE_OP: &str = "route.record_usage";
/// Record a route cooldown / quota-error increment (best-effort soft state).
const ROUTE_RECORD_COOLDOWN_OP: &str = "route.record_cooldown";
/// Lift a route-local cooldown and quota wall without resetting failure backoff.
const ROUTE_CLEAR_COOLDOWN_OP: &str = "route.clear_cooldown";
/// Lift every credential entitlement fence on one named vault credential at
/// once, for use right after topping it up. Operator-only: only the `direct`
/// and `reserved:callosum` principals may call it.
const ROUTE_CLEAR_CREDENTIAL_FENCES_OP: &str = "route.clear_credential_fences";
const ROUTE_WHAT_IF_OP: &str = "route.what_if";
const HELLO_CORR: u64 = 1;
const EGRESS_BUFFER: usize = 64;
/// Retry bus attachment and failed fallback snapshots promptly during startup
/// or an outage, without making quota availability a prerequisite for selection.
const QUOTA_RETRY_INTERVAL: Duration = Duration::from_secs(3);

/// The route-state store, shared by the select handler (reader). Single-writer:
/// this module holds the store's lease for its lifetime.
type SharedStore = Arc<SqliteRouteStateStore>;
/// Shared read of `min_best_effort_adequacy` from config. Written once at boot;
/// read on every `route.select`.
type SharedMinBand = Arc<std::sync::Mutex<Option<f64>>>;

#[cfg(test)]
#[path = "test_thread_state/tests.rs"]
mod test_thread_state;
#[cfg(test)]
use test_thread_state::TestThreadState;

/// The database the CortexKit service named in `HELLO_ACK.storage`.
///
/// Without one routing stops. Any path it chose itself could be empty, or belong
/// to another user or service, and every block and usage record would be missing
/// without a word.
fn storage_descriptor(
    ack_storage: Option<serde_json::Value>,
) -> Result<StorageDescriptor, ModuleError> {
    let storage = ack_storage.ok_or_else(|| {
        ModuleError::Message(
            "the CortexKit service named no place for routing's database; add \
             \"storage\": {\"backend\": \"sqlite\"} to its settings file subc.jsonc"
                .into(),
        )
    })?;
    serde_json::from_value(storage).map_err(ModuleError::Json)
}

fn main() -> std::process::ExitCode {
    // `ck` decides whether `ck striatum ...` is a command domain by running
    // `ck-striatum --ck-domain` once: one headline line and exit 0. The
    // domain and cause-list probes need no logging, settings or connection.
    let mut args = std::env::args_os().skip(1);
    let result = match args.next().as_deref().and_then(std::ffi::OsStr::to_str) {
        Some("--ck-domain") => cli_output::required(
            b"AI Model Routing: lift a block on a key or a model and preview model picks\n",
        ),
        Some("--causes") => causes::published_json()
            .map_err(ModuleError::Message)
            .and_then(|list| cli_output::required(list.as_bytes())),
        Some("doctor") => return doctor::run(&args.collect::<Vec<_>>()),
        _ => {
            initialize_logging();
            logging::startup_phase("entered main");
            shutdown::run_main()
        }
    };
    // Print startup and option errors as plain text (Display), never as Rust
    // `Debug`: returning `Result` from `main` would render each error as
    // `Error: Message("...")` instead of the message itself. The exit
    // code stays non-zero.
    if let Err(error) = result {
        errln!("{error}");
        return std::process::ExitCode::FAILURE;
    }
    std::process::ExitCode::SUCCESS
}

fn initialize_logging() {
    logging::install();
}

async fn run(
    config: ModuleConfig,
    registration: Option<Box<dyn subc_client_rs::ModuleStream>>,
    shutdown: &shutdown::Shutdown,
    store: &mut Option<SharedStore>,
) -> Result<(), ModuleError> {
    runtime_lag::RuntimeLagProbe::default().start("routing runtime");
    let registered = registration.is_some();
    let stream = if let Some(mut stream) = registration {
        let conn = connection_file::read(&config.connection_file_path).map_err(|error| {
            ModuleError::Message(format!(
                "read connection file for registration channel: {error}"
            ))
        })?;
        authenticate_client(&mut stream, &conn, Duration::from_secs(2))
            .await
            .map_err(|error| {
                ModuleError::Message(format!("authenticate registration channel: {error}"))
            })?;
        stream
    } else {
        Box::new(connect_to_subc(&config.connection_file_path).await?)
    };
    logging::startup_phase("supervisor authenticated");
    let (mut read_half, write_half) = tokio::io::split(stream);
    let (tx, rx) = mpsc::channel::<Frame>(EGRESS_BUFFER);
    let writer = tokio::spawn(async move {
        let _active = shutdown::ActiveWork::task("supervisor writer");
        drain_writer(write_half, rx).await
    });

    // Quota delivery runs off the selection hot path. Bus notices fetch bodies
    // over independent outbound insula connections; route.select only reads the
    // cache. Without a subscription to quota events, refresh from `usage.get`
    // every 60 seconds, even if the SDK waits for a replacement connection
    // without returning an error.
    let quota_cache: SharedQuotaCache = Arc::new(Mutex::new(QuotaCache::default()));
    let catalog_health: SharedCatalogHealth = Arc::new(Mutex::new(CatalogReachHealth::new(
        config_overrides::DEFAULT_CATALOG_POLL_MS,
    )));

    let loop_result = module_loop(
        &mut read_half,
        tx.clone(),
        &config,
        registered,
        quota_cache,
        catalog_health,
        shutdown,
        store,
    )
    .await;
    shutdown.begin();
    shutdown.waiting_for("supervisor writer drain");
    drop(read_half);
    drop(tx);

    let writer_result = writer
        .await
        .map_err(|e| ModuleError::Message(e.to_string()));
    // The writer closes only after the in-flight request handlers have dropped
    // their reply senders. Flush their final diagnostic increments together.
    if let Some(store) = store {
        shutdown.waiting_for("final routing call count flush");
        background::flush_call_counts(Arc::clone(store)).await;
    }
    match (loop_result, writer_result) {
        (Err(loop_err), _) => Err(loop_err),
        (Ok(()), Ok(Ok(()))) => Ok(()),
        (Ok(()), Ok(Err(writer_err))) => Err(ModuleError::Message(writer_err.to_string())),
        (Ok(()), Err(join_err)) => Err(join_err),
    }
}

async fn connect_to_subc(connection_file_path: &PathBuf) -> Result<TcpStream, ModuleError> {
    let conn = connection_file::read(connection_file_path)
        .map_err(|e| ModuleError::Message(format!("reading connection file: {e}")))?;
    logging::startup_phase("connection file read");
    let endpoint = conn
        .endpoints
        .first()
        .ok_or_else(|| ModuleError::Message("connection file has no endpoints".into()))?;
    let addr = format!("{}:{}", endpoint.host, endpoint.port);
    let mut stream = TcpStream::connect(&addr)
        .await
        .map_err(|e| ModuleError::Message(format!("connect {addr}: {e}")))?;
    logging::startup_phase("TCP connected");
    authenticate_client(&mut stream, &conn, std::time::Duration::from_secs(2))
        .await
        .map_err(|e| ModuleError::Message(format!("authenticate: {e}")))?;
    Ok(stream)
}

async fn module_loop<R>(
    mut read_half: R,
    writer: mpsc::Sender<Frame>,
    config: &ModuleConfig,
    registered: bool,
    quota_cache: SharedQuotaCache,
    catalog_health: SharedCatalogHealth,
    shutdown: &shutdown::Shutdown,
    store: &mut Option<SharedStore>,
) -> Result<(), ModuleError>
where
    R: AsyncRead + Unpin + Send,
{
    send_hello(&writer, config, registered).await?;
    logging::startup_phase("HELLO queued");
    let ack = tokio::select! {
        () = writer.closed() => return Ok(()),
        ack = expect_hello_ack(&mut read_half) => ack,
    }
    .map_err(|error| {
        if registered {
            ModuleError::Message(format!("registration channel HELLO_ACK: {error}"))
        } else {
            error
        }
    })?;
    logging::startup_phase("HELLO_ACK received");
    let claims = registered
        .then(|| registration_session::ClaimSession::install(&writer, ack.negotiated_ver))
        .transpose()?;
    let daemon_has_config_gate = ack
        .subc_capabilities
        .iter()
        .any(|capability| capability == CONFIG_GATE_CAPABILITY);
    let config_path = &config.config_path;
    if !daemon_has_config_gate {
        info_operator(
            "[striatum] project settings disabled: managed settings are unavailable".into(),
        );
        info_operator(
            "[striatum] settings source: file (daemon did not advertise config.gate)".into(),
        );
        check_config_at(config_path)?;
        settings_page::hold_nothing(config_path);
        logging::startup_phase("file settings loaded");
    }

    let descriptor = storage_descriptor(ack.storage.clone())?;
    let mut wait = startup_wait::StartupWait::new(
        read_half,
        &writer,
        claims.as_ref(),
        daemon_has_config_gate,
        &catalog_health,
        &quota_cache,
    );
    // HELLO_ACK names the database, so the load cannot start before it. Do not
    // start background tasks or dispatch requests until account state is
    // published; early requests wait, not fail.
    let load = || {
        let (descriptor, config_path) = (descriptor.clone(), config_path.clone());
        let quota_cache = Arc::clone(&quota_cache);
        let load =
            shutdown.spawn_load(move || load_saved_state(&descriptor, &config_path, &quota_cache));
        async {
            load.await.map_err(|error| {
                ModuleError::Message(format!("load routing's saved state: {error}"))
            })?
        }
    };
    let loaded = match wait.until_storage_works(None, load).await {
        Ok(Some(loaded)) => loaded,
        Ok(None) => return Ok(()),
        Err(ModuleError::StartupStateDamaged(failure)) => return wait.damaged(failure).await,
        Err(error) => return Err(error),
    };
    let store_slot = store;
    let store = &*store_slot.insert(loaded);
    let (wake, publisher, bus_slot) = preferences_changed::channel();
    let mut settings = if daemon_has_config_gate {
        Some(managed_settings::Session::start(
            &config.module_id,
            config_path,
            &config.connection_file_path,
            ack.negotiated_ver,
            &writer,
            ack.subc_capabilities
                .iter()
                .any(|capability| capability == managed_settings::PROJECTS_CAPABILITY),
            wake.clone(),
        )?)
    } else {
        None
    };
    if let Some(session) = &mut settings {
        if !wait.until_settings(session).await? {
            return Ok(());
        }
    }
    // Starting the loops reads the whole stored catalog, which is slow from a
    // cold disk, so frames are answered during this step too.
    logging::startup_phase("background startup entered");
    let restore = || background::restore(store);
    let restored = match wait.until_storage_works(settings.as_ref(), restore).await {
        Ok(Some(restored)) => restored,
        Ok(None) => {
            store.stop_recorded_demand_reads();
            return Ok(());
        }
        Err(ModuleError::StartupStateDamaged(failure)) => {
            drop(settings.take());
            let damaged = store_slot.take().expect("startup holds the open store");
            damaged.close_damaged_startup();
            drop(damaged);
            return wait.damaged(failure).await;
        }
        Err(error) => return Err(error),
    };
    let start = background::start(
        config,
        store,
        restored,
        &quota_cache,
        &catalog_health,
        wake,
        publisher,
        bus_slot,
    );
    let Some(started) = wait.until(start, settings.as_ref()).await? else {
        store.stop_recorded_demand_reads();
        return Ok(());
    };
    let background::BackgroundState {
        mut loops,
        broca_credentials,
        override_path,
    } = started?;
    logging::startup_phase("background startup finished");
    let startup_wait::Ready {
        next,
        mut held,
        routes,
    } = wait.finish();
    let mut pending_frame = Some(next);
    let mut read_half = None;

    let min_band: SharedMinBand = Arc::new(std::sync::Mutex::new(
        config_overrides::live_config(&override_path).min_band(),
    ));

    let mut profiles_started = false;
    let result = loop {
        // Dispatch requests read while routing started before reading more
        // traffic, even if the preserved stream read is still incomplete.
        let next = if let Some(frame) = held.pop_front() {
            Ok(Some(frame))
        } else if let Some(frame) = pending_frame.take() {
            background::frame_or_loop_stop(
                async {
                    let (reader, result) = frame.await;
                    read_half = Some(reader);
                    result
                },
                &mut loops,
                Some(&writer),
            )
            .await
        } else {
            next_frame_or_loop_stop(read_half.as_mut().unwrap(), &mut loops, Some(&writer)).await
        };
        let frame = match next {
            Ok(Some(frame)) => frame,
            // The writer task has the error that ended it.
            Ok(None) if writer.is_closed() => break Ok(()),
            Ok(None) => break Err(background::closed_without_goodbye()),
            Err(error) => break Err(error),
        };
        let frame = if let Some(claims) = &claims {
            match claims.dispatch(frame) {
                Some(frame) => frame,
                None => continue,
            }
        } else {
            frame
        };
        if settings
            .as_ref()
            .is_some_and(|session| session.dispatch(&frame))
        {
            continue;
        }
        match handle_frame(
            frame,
            &writer,
            &quota_cache,
            store,
            &routes,
            &min_band,
            &override_path,
            &broca_credentials,
            &catalog_health,
        )
        .await
        {
            Ok(true) => {}
            Ok(false) => break Ok(()),
            Err(error) => break Err(error),
        }
        if !profiles_started && !routes.is_empty() {
            // Start only after the first bind ACK is queued, never during store open.
            loops.spawn(
                "task profile refresh",
                task_profile_refresh::refresh_loop(
                    task_profile_refresh::cache(),
                    Arc::clone(store),
                    override_path.clone(),
                    Arc::clone(&broca_credentials),
                ),
            );
            profiles_started = true;
        }
    };
    drop(claims);
    drop(settings);
    shutdown.waiting_for("background loop joins and final quota snapshot flush");
    store.stop_recorded_demand_reads();
    shutdown.begin();
    let flushed = quota_events::finish_clean_exit(loops, quota_cache, Arc::clone(store))
        .await
        .map_err(ModuleError::Message);
    result.and(flushed)
}

/// Open the store and restore what it saved. Runs on the blocking pool: every
/// step reads the disk, and a large store takes many seconds.
fn load_saved_state(
    descriptor: &StorageDescriptor,
    config_path: &Path,
    quota_cache: &SharedQuotaCache,
) -> Result<SharedStore, ModuleError> {
    // Opening acquires the single-writer lease and runs migrations. The store
    // backs route.select's facts and runtime snapshot.
    let store = engram_catalog::open_route_state_store(descriptor)?;
    logging::startup_phase("route state store and backup catalog opened");
    // Apart from damage, the account writer stays up across failed loads and
    // retries on each account request or maintenance tick.
    match account_state::initialize(store.as_ref()) {
        // A large load frees all the rows it read.
        Ok(()) => memory_trim::schedule(),
        Err(error)
            if striatum_store::StorageFault::sqlite_reported_damage(
                error.kind,
                error.cause.as_deref(),
            ) =>
        {
            store.close_damaged_startup();
            return Err(ModuleError::StartupStateDamaged(
                storage_answers::StoreFailure::from(error).within("load account state"),
            ));
        }
        Err(error) => tracing::error!(
            %error,
            "account state did not load; account requests retry the load"
        ),
    }
    logging::startup_phase("account state load finished");
    // Pinned selects check a pinned variant against the reasoning efforts the
    // stored catalog publishes; give the settings layer that catalog now that
    // the store is open.
    config_overrides::attach_store_catalog(config_path, &store)
        .map_err(|error| ModuleError::Message(format!("{}: {error}", config_path.display())))?;
    // Seed the cache from the last persisted snapshot before anything can serve a
    // selection, so a restart does not select with no quota reading until the
    // first live quota update lands. Read first and lock after: health checks
    // are answered from this cache while the snapshot is read.
    let quota_read =
        match storage_answers::check_startup_read(store.quota_snapshot(), "restore quota snapshot")
        {
            Ok(read) => read,
            Err(failure) => {
                store.close_damaged_startup();
                return Err(failure.at_startup());
            }
        };
    let restored = quota_cache::restore_quota_cache_from(quota_read);
    if let Ok(mut cache) = quota_cache.lock() {
        *cache = restored;
    }
    logging::startup_phase("reasoning catalog attached and quota cache restored");
    Ok(store)
}

async fn drain_writer<W>(write_half: W, mut rx: mpsc::Receiver<Frame>) -> Result<(), ModuleError>
where
    W: AsyncWrite + Unpin,
{
    let mut writer = BufWriter::new(write_half);
    while let Some(frame) = rx.recv().await {
        write_frame(&mut writer, &frame)
            .await
            .map_err(|e| ModuleError::Message(e.to_string()))?;
        while let Ok(frame) = rx.try_recv() {
            write_frame(&mut writer, &frame)
                .await
                .map_err(|e| ModuleError::Message(e.to_string()))?;
        }
        writer
            .flush()
            .await
            .map_err(|e| ModuleError::Message(e.to_string()))?;
    }
    writer
        .flush()
        .await
        .map_err(|e| ModuleError::Message(e.to_string()))?;
    Ok(())
}

async fn send_hello(
    writer: &mpsc::Sender<Frame>,
    config: &ModuleConfig,
    registered: bool,
) -> Result<(), ModuleError> {
    let body = serde_json::to_vec(&ModuleHelloBody {
        manifest: manifest(&config.module_id),
        protocol_ver: PROTOCOL_VERSION,
        // Advertise health.check: the daemon's prober is capability-gated and only probes
        // modules that DECLARE the op: answering it (handle_control_request) is not enough.
        // The daemon likewise requires config.review to be advertised before it can ask
        // for a review. The module advertises config.review here and sends
        // config.declare only if the daemon advertises config.gate in HELLO_ACK.
        control_ops: Some(vec![
            MODULE_CONTROL_OP_HEALTH_CHECK.to_owned(),
            CONFIG_REVIEW_OP.to_owned(),
        ]),
        launch_nonce: if registered {
            None
        } else {
            hello_launch_nonce()?
        },
        // Keep the initial handshake: this loop does not resume a session or offer
        // optional capabilities on the control connection.
        module_capabilities: None,
        resume_token: None,
    })
    .map_err(ModuleError::Json)?;
    let frame = Frame::build(FrameType::Hello, control_flags(), 0, 0, HELLO_CORR, body)
        .map_err(|e| ModuleError::Message(e.to_string()))?;
    send(writer, frame).await
}

/// The launch nonce HELLO presents, from the process-wide accessor. A
/// descriptor the daemon named but that cannot be read fails HELLO by name, as
/// the SDK's HELLO does, rather than connecting without the module's identity.
fn hello_launch_nonce() -> Result<Option<String>, ModuleError> {
    subc_os::launch_nonce()
        .map(|nonce| nonce.map(|nonce| nonce.value().to_owned()))
        .map_err(|error| ModuleError::Message(format!("read the launch nonce: {error}")))
}

async fn expect_hello_ack<R>(reader: &mut R) -> Result<ModuleHelloAckBody, ModuleError>
where
    R: AsyncRead + Unpin,
{
    let frame = read_frame(reader)
        .await
        .map_err(|e| ModuleError::Message(e.to_string()))?
        .ok_or_else(|| ModuleError::Message("connection closed before HELLO_ACK".into()))?;
    match frame.header.ty {
        FrameType::HelloAck => serde_json::from_slice(&frame.body).map_err(ModuleError::Json),
        FrameType::Error => {
            let body =
                serde_json::from_slice::<ErrorBody>(&frame.body).map_err(ModuleError::Json)?;
            Err(ModuleError::Message(format!(
                "subc rejected HELLO: {}: {}",
                body.code, body.message
            )))
        }
        ty => Err(ModuleError::Message(format!(
            "unexpected frame {ty:?} awaiting HELLO_ACK"
        ))),
    }
}

pub(crate) fn handles(method: &str) -> bool {
    matches!(
        method,
        ROUTE_SELECT_OP
            | ROUTE_CATALOG_TARGETS_OP
            | ROUTE_HEAD_CHOICES_OP
            | ROUTE_ACCOUNT_CHOICES_OP
            | ROUTE_LADDER_CHOICES_OP
            | ROUTE_SETTINGS_PAGE_OP
            | ROUTE_SETTINGS_SIMULATE_OP
            | ROUTE_SELECT_PANEL_OP
            | ROUTE_SET_DECISION_OUTCOME_OP
            | ROUTE_RECORD_USAGE_OP
            | ROUTE_RECORD_COOLDOWN_OP
            | ROUTE_CLEAR_COOLDOWN_OP
            | ROUTE_CLEAR_CREDENTIAL_FENCES_OP
            | ROUTE_WHAT_IF_OP
            | ROUTE_EXPLAIN_OP
            | diagnostics_findings::OP
            | account_selection::ACCOUNT_FOR_OP
            | account_selection::ACCOUNT_STATUS_OP
            | account_selection::ACCOUNT_OBSERVE_OP
            | account_selection::ACCOUNT_RELEASE_OP
    ) || routing_v1::V1_ONLY_OPS.contains(&method)
}

/// Operations registered in HELLO and exposed by `--print-manifest`.
pub(crate) fn served_operations() -> Vec<ManagementOperation> {
    vec![
        ManagementOperation {
            name: cortexkit_role_routing::ops::ROUTE_SELECT_ENGINE.to_string(),
            kind: ManagementOperationKind::Mutate,
            description: Some("Choose the engine for one media job (transcription, synthesis, image, video, realtime) and record the decision: privacy and reachability filters first, then measured accuracy, then cost from Fusiform's prices.".to_string()),
        },
        ManagementOperation {
            name: cortexkit_role_routing::ops::ROUTE_ENGINE_REPORT.to_string(),
            kind: ManagementOperationKind::Mutate,
            description: Some("Report how a selected media engine served a job".to_string()),
        },
        ManagementOperation {
            name: cortexkit_role_routing::ops::ROUTE_ENGINE_EVAL.to_string(),
            kind: ManagementOperationKind::Mutate,
            description: Some("Record measured accuracy for a media engine".to_string()),
        },
        // `route.select` records the routing decision it returns.
        ManagementOperation {
            name: ROUTE_SELECT_OP.to_string(),
            kind: ManagementOperationKind::Mutate,
            description: Some(
                "One selection pass for the older route.select body and routing/v1 select: route, runner, variant, limits, decision id and expiry"
                    .to_string(),
            ),
        },
        ManagementOperation {
            name: ROUTE_CATALOG_TARGETS_OP.to_string(),
            kind: ManagementOperationKind::Query,
            description: None,
        },
        ManagementOperation {
            name: ROUTE_HEAD_CHOICES_OP.to_string(),
            kind: ManagementOperationKind::Query,
            description: None,
        },
        ManagementOperation {
            name: ROUTE_LADDER_CHOICES_OP.to_string(),
            kind: ManagementOperationKind::Query,
            description: Some("List model and effort choices for a task's preference order".into()),
        },
        ManagementOperation {
            name: ROUTE_SETTINGS_PAGE_OP.to_string(),
            kind: ManagementOperationKind::Query,
            description: Some("Show every task, model and plan with the settings that apply and what they pick, for the saved settings or a draft of edits (this computer only)".into()),
        },
        ManagementOperation {
            name: ROUTE_SETTINGS_SIMULATE_OP.to_string(),
            kind: ManagementOperationKind::Query,
            description: Some(
                "Show which model would take one job under the saved or edited settings, without recording anything (this computer only)"
                    .to_string(),
            ),
        },
        ManagementOperation {
            name: ROUTE_ACCOUNT_CHOICES_OP.to_string(),
            kind: ManagementOperationKind::Query,
            description: Some(
                "List the accounts routing ranks for each provider, by the ids accounts.order takes, with display-safe sign-in details (this computer and paired apps only)"
                    .to_string(),
            ),
        },
        ManagementOperation {
            name: ROUTE_SELECT_PANEL_OP.to_string(),
            kind: ManagementOperationKind::Mutate,
            description: None,
        },
        ManagementOperation {
            name: ROUTE_SET_DECISION_OUTCOME_OP.to_string(),
            kind: ManagementOperationKind::Mutate,
            description: None,
        },
        ManagementOperation {
            name: ROUTE_RECORD_USAGE_OP.to_string(),
            kind: ManagementOperationKind::Mutate,
            description: None,
        },
        ManagementOperation {
            name: ROUTE_RECORD_COOLDOWN_OP.to_string(),
            kind: ManagementOperationKind::Mutate,
            description: None,
        },
        ManagementOperation {
            name: ROUTE_CLEAR_COOLDOWN_OP.to_string(),
            kind: ManagementOperationKind::Mutate,
            description: Some("Clear one route's cooldown and quota wall without changing failure backoff".to_string()),
        },
        ManagementOperation {
            name: ROUTE_CLEAR_CREDENTIAL_FENCES_OP.to_string(),
            kind: ManagementOperationKind::Mutate,
            description: Some(
                "Lift every credential entitlement fence on one vault credential, for use right after topping it up (operator-only: direct and reserved:callosum routes)"
                    .to_string(),
            ),
        },
        ManagementOperation {
            name: ROUTE_WHAT_IF_OP.to_string(),
            kind: ManagementOperationKind::Query,
            description: Some("Evaluate routing with call-local model policy changes, without recording anything (operator-only: direct and reserved:callosum routes)".to_string()),
        },
        ManagementOperation {
            name: ROUTE_EXPLAIN_OP.to_string(),
            kind: ManagementOperationKind::Query,
            description: None,
        },
        ManagementOperation {
            name: diagnostics_findings::OP.to_string(),
            kind: ManagementOperationKind::Query,
            description: Some(
                "Routing self-diagnosis: credential fences, route and account blocks, refusal-heavy consumers and one-model candidate sets (head routes and flow scopes only)"
                    .to_string(),
            ),
        },
        // Account-selection operations serve even before quota readings arrive.
        ManagementOperation {
            name: account_selection::ACCOUNT_FOR_OP.to_string(),
            kind: ManagementOperationKind::Mutate,
            description: Some(
                "Choose the subscription account for one admission, renewal or reassignment"
                    .to_string(),
            ),
        },
        ManagementOperation {
            name: account_selection::ACCOUNT_OBSERVE_OP.to_string(),
            kind: ManagementOperationKind::Mutate,
            description: Some(
                "Report account-bound admission, dispatch and failure evidence".to_string(),
            ),
        },
        ManagementOperation {
            name: account_selection::ACCOUNT_STATUS_OP.to_string(),
            kind: ManagementOperationKind::Query,
            description: Some(
                "Read account quota headroom for prompt-cache warming without reserving quota"
                    .to_string(),
            ),
        },
        ManagementOperation {
            name: account_selection::ACCOUNT_RELEASE_OP.to_string(),
            kind: ManagementOperationKind::Mutate,
            description: Some(
                "Release an unstarted admission or end a conversation lease".to_string(),
            ),
        },
        // Operations exclusive to the routing/v1 surface.
        ManagementOperation {
            name: cortexkit_role_routing::ops::ROUTE_POOL_BLOCK.to_string(),
            kind: ManagementOperationKind::Query,
            description: Some("Check whether all accounts for a model have confirmed quota blocks".into()),
        },
        ManagementOperation {
            name: cortexkit_role_routing::ops::ROUTE_CONSUMER_MODELS.to_string(),
            kind: ManagementOperationKind::Query,
            description: Some("Stored model judgments for an admitted consumer".to_string()),
        },
        ManagementOperation {
            name: cortexkit_role_routing::ops::ROUTE_MEDIA_CHOICES.to_string(),
            kind: ManagementOperationKind::Query,
            description: Some("Available media engines and their catalog facts".to_string()),
        },
        ManagementOperation {
            name: cortexkit_role_routing::ops::ROUTE_PINNABLE_MODELS.to_string(),
            kind: ManagementOperationKind::Query,
            description: Some("Search exact model pins and their current eligibility".to_string()),
        },
        ManagementOperation {
            name: cortexkit_role_routing::ops::ROUTE_BUDGET_QUOTE.to_string(),
            kind: ManagementOperationKind::Query,
            description: Some("Quote the retained selection-time capacities".to_string()),
        },
        ManagementOperation {
            name: cortexkit_role_routing::ops::ROLE_DESCRIBE.to_string(),
            kind: ManagementOperationKind::Query,
            description: Some(
                "routing/v1: the role, its ops, the configured consumers and requirement fields"
                    .to_string(),
            ),
        },
        ManagementOperation {
            name: cortexkit_role_routing::ops::ROUTE_REPORT.to_string(),
            kind: ManagementOperationKind::Mutate,
            description: Some("routing/v1: how running on a decision went".to_string()),
        },
    ]
}

#[derive(Serialize)]
struct PrintedManifestOperation {
    name: String,
    kind: &'static str,
}

/// `--print-manifest` output, the same shape the core module prints: the whole
/// manifest this build declares in HELLO, including the build provenance that
/// `script/deploy-module.sh` reads to find the installed commit, plus the
/// operation kinds the op-kinds generator reads.
#[derive(Serialize)]
struct PrintedManifest {
    manifest: ModuleManifest,
    operation_kinds: Vec<PrintedManifestOperation>,
}

fn print_manifest() -> Result<(), ModuleError> {
    let output = printed_manifest_json(&startup_settings::module_id_from_env())?;
    cli_output::required_line(output)
}

/// `--manifest` output: exactly the `ModuleManifest` HELLO registers, so
/// `ck daemon lint` can check it offline without a connection file.
fn print_manifest_bare() -> Result<(), ModuleError> {
    let output = serde_json::to_string(&manifest(&startup_settings::module_id_from_env()))
        .map_err(ModuleError::Json)?;
    cli_output::required_line(output)
}

fn printed_manifest_json(module_id: &str) -> Result<String, ModuleError> {
    serde_json::to_string(&PrintedManifest {
        manifest: manifest(module_id),
        operation_kinds: printed_operation_kinds(),
    })
    .map_err(ModuleError::Json)
}

fn printed_operation_kinds() -> Vec<PrintedManifestOperation> {
    let mut operations = served_operations()
        .into_iter()
        .map(|operation| {
            let kind = match operation.kind {
                ManagementOperationKind::Query => "query",
                ManagementOperationKind::Mutate => "mutate",
            };
            PrintedManifestOperation {
                name: operation.name,
                kind,
            }
        })
        .collect::<Vec<_>>();
    operations.sort_by(|left, right| left.name.cmp(&right.name));
    operations
}

/// The person-facing module name, from the fleet's approved list of plain names.
pub(crate) const DISPLAY_NAME: &str = "AI Model Routing";

/// Connected Devices opens the model picker to paired apps and to paired phones
/// running a release build (one that proved itself with App Attest). The
/// account list behind the desktop's account order setting is open to paired
/// apps only. Model selection and the dictation and voice engine choice remain
/// phone-only.
/// Connected Devices owns this entry's shape; the daemon only checks its size.
fn phone_declaration() -> serde_json::Map<String, serde_json::Value> {
    // The title and description are what the person reads on the page that
    // switches off what a paired device may do.
    let operations = [
        json!({
            "surface": "management", "name": ROUTE_HEAD_CHOICES_OP, "audience": ["app", "phone"],
            "title": "See which models a chat can use",
            "description": "The models on this computer that a chat can use, and how each one is paid.",
        }),
        json!({
            "surface": "management", "name": ROUTE_ACCOUNT_CHOICES_OP, "audience": ["app"],
            "title": "See your accounts for each AI service",
            "description": "The accounts that models can run on, by name and plan. Never a key or a password.",
        }),
        json!({
            "surface": "management", "name": ROUTE_SELECT_OP, "audience": ["phone"],
            "title": "Pick a model for a job",
            "description": "Picks the model and the account, by your settings, the difficulty and the price.",
        }),
        json!({
            "surface": "management", "name": cortexkit_role_routing::ops::ROUTE_SELECT_ENGINE, "audience": ["phone"],
            "title": "Pick a service for voice",
            "description": "Picks the service that writes down what you say or speaks a text.",
        }),
    ];
    let mut entry = serde_json::Map::new();
    entry.insert("version".to_owned(), json!(1));
    entry.insert("phone_operations".to_owned(), json!(operations));
    entry
}

/// What the vault lets routing do on every computer: list the logins and keys for
/// language models, never read one. Without it no chat has a model, whoever
/// removed the permission that Setup gave.
///
/// The other groups that Setup allows, company gateways and media, aren't
/// declared. A person can take those away to keep routing off the keys, and a
/// declared permission would come back at every start.
fn vault_declaration() -> serde_json::Map<String, serde_json::Value> {
    let grant = json!({"category": broca_credentials::MODEL_KEYS, "operation": "list"});
    let mut entry = serde_json::Map::new();
    entry.insert("v".to_owned(), json!(1));
    entry.insert("grants".to_owned(), json!([grant]));
    entry
}

/// Each entry is meant for the module that it names, which owns its shape.
fn provider_declarations() -> subc_protocol::provider_declarations::ProviderDeclarations {
    std::collections::BTreeMap::from([
        ("callosum".to_owned(), phone_declaration()),
        ("claustrum".to_owned(), vault_declaration()),
    ])
}

/// The module's capability manifest: a ManagementSurface exposing routing operations.
///
/// The catalog and route-state tables are machine-global, so `identity_scope` is
/// empty and the identity binding requires nothing. The routing module owns this
/// schema and is the sole writer for its provider and route cooldown state.
pub(crate) fn manifest(module_id: &str) -> ModuleManifest {
    // `ModuleManifest` is `#[non_exhaustive]`, so this module constructs it
    // with the builder.
    // Build provenance comes from the module's build script.
    ModuleManifest::builder(module_id, env!("CARGO_PKG_VERSION"))
        // The name `ck`, the desktop app and the phone show for this module.
        .display_name(Some(DISPLAY_NAME.into()))
        .expect("the display name constant is valid plain text")
        .module_name(Some("Striatum".into()))
        .expect("the module name is valid plain text")
        // The Lucide icon the desktop app's Settings shows beside the module.
        .icon("route")
        .expect("the icon name is a valid Lucide name")
        .trust_tier(Some(TrustTier::FirstParty))
        // Routing runs no third-party code in its own process. Without this
        // explicit `false`, Connected Devices ignores the phone declarations
        // below and offers a phone only what the daemon's configuration gate
        // approved, which is nothing on an install the gate hasn't stamped.
        .hosts_third_party_code(false)
        .provider_declarations(Some(provider_declarations()))
        .provenance(declared_provenance())
        .bindings(Some(Bindings {
            storage: StorageBinding {
                kind: StorageKind::Sqlite,
                scope: StorageScope::Project,
                owns_schema: true,
            },
            vault_grants: Vec::new(),
            identity: IdentityBinding {
                requires: Vec::new(),
                optional: Vec::new(),
            },
        }))
        .protocol_ver(PROTOCOL_VERSION)
        // The catalog finds the routing provider by this capability. It also
        // provides `scope-workdir/v1`, which obliges it to accept the extra
        // scope-stamp fields the daemon sends with it: the session folder and
        // the Entorhinal project id, recorded on every decision the route's
        // caller selects. Without the declaration the daemon strips both and a
        // scoped select records no project.
        //
        // It provides `flow-scopes/v1` so flows can call `diagnostics.findings`:
        // the daemon binds a flow-scoped route only to a module declaring it,
        // and Basal checks the declared flow operations at install. Routing
        // also refuses every op outside the same allowlist on a flow-scoped
        // route (see `diagnostics_findings::flow_route_refusal`).
        // `operator-app/v1` lets consumer selectors use the app id stamped
        // by the daemon without treating the app as a reserved module.
        // Agent identities on delegated scopes, agent runs and worker runs
        // are recorded with decisions, not used to authorize the caller.
        .capabilities(Some(subc_protocol::manifest::CapabilityDeclarations {
            provides: vec![
                routing_v1::PROVIDES.to_string(),
                subc_protocol::scope::SCOPE_WORKDIR_CAPABILITY.to_string(),
                subc_protocol::scope::FLOW_SCOPES_CAPABILITY.to_string(),
                subc_protocol::peer::OPERATOR_APP_CAPABILITY.to_string(),
                subc_protocol::peer::CALLER_ATTESTATION_CAPABILITY.to_string(),
                subc_protocol::scope::SCOPE_ON_BEHALF_OF_CAPABILITY.to_string(),
                subc_protocol::scope::WORKER_RUNS_CAPABILITY.to_string(),
                subc_protocol::scope::AGENT_RUN_SCOPES_CAPABILITY.to_string(),
                "doctor/v1".to_string(),
                // The desktop app shows its routing page only where this is
                // announced, and the plain settings list otherwise.
                "route-settings-page/v1".to_string(),
            ],
            requires: Vec::new(),
            must_never_reach: Vec::new(),
        }))
        .flow_operations(Some(
            diagnostics_findings::FLOW_SCOPE_OPS
                .iter()
                .map(|operation| (*operation).to_owned())
                .collect(),
        ))
        .provides(vec![ProviderRole::ManagementSurface {
            // Deliberate lane, not a default: routing serves concurrent
            // selection reads; Serial would put every route decision in
            // one queue.
            concurrency: Concurrency::ModuleManaged,
            operations: served_operations(),
            config_schema: json!({ "type": "object" }),
            observability: Vec::new(),
            identity_scope: Vec::new(),
        }])
        .build()
}

/// Records this binary's build revision and, when available, where this process
/// read its launch nonce from.
fn declared_provenance() -> Option<ManifestProvenance> {
    let dirty = env!("PREFRONTAL_BUILD_GIT_DIRTY") == "true";
    let revision = env!("PREFRONTAL_BUILD_GIT_SHA");
    let source = if revision == "unknown" {
        BuildGitShaSource::NeverDerived
    } else {
        BuildGitShaSource::Git {
            revision,
            tree_state: if dirty {
                GitTreeState::Dirty
            } else {
                GitTreeState::Clean
            },
        }
    };
    let mut provenance = subc_protocol::manifest::build_provenance_from_source(
        source,
        Some(env!("PREFRONTAL_BUILD_LOCK_DIGEST")),
        None,
    )
    .expect("build script emits a canonical git revision");
    let launch_nonce_source = subc_os::launch_nonce()
        .ok()
        .flatten()
        .map(|nonce| LaunchNonceSource::from_wire_name(nonce.source().as_str()));
    provenance = provenance.with_launch_nonce_source(launch_nonce_source);
    Some(provenance)
}

#[derive(Debug)]
enum ModuleError {
    Message(String),
    Store(storage_answers::StoreFailure),
    StartupStateDamaged(storage_answers::StoreFailure),
    Json(serde_json::Error),
}

impl fmt::Display for ModuleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Message(m) => write!(f, "{m}"),
            Self::Store(failure) | Self::StartupStateDamaged(failure) => write!(f, "{failure}"),
            Self::Json(e) => write!(f, "json: {e}"),
        }
    }
}

impl Error for ModuleError {}
