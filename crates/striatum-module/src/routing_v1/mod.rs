//! The `routing/v1` role, served beside the routing module's older ops.
//!
//! The contract is `CONTRACT.md` in the `cortexkit-role-routing` crate, whose
//! types and validators this module uses for every request and answer. It
//! serves selection, reporting, account operations and public reads. Several
//! names also have older shapes that core and Broca still send, so [`claims`]
//! uses the per-operation table in `shapes` to choose their surface.
//!
//! Every v1 op reads its caller from the route: the principal the daemon
//! attested when it bound the route, and the project the route's scope stamp
//! names. No request member is ever read as the caller or the scope.
//!
//! Credential-refusal observations block the credential for a documented
//! recheck horizon of at most one hour. A later refusal renews that horizon without
//! shortening an existing block. An operator can clear it early with
//! `route.clear_cooldown`.

use std::sync::Arc;

use cortexkit_role_routing::errors::{Refusal, RefusalCode};
use cortexkit_role_routing::ops;
use serde_json::{json, Map, Value};
use subc_protocol::{ErrorBody, Flags, Frame, FrameType, Priority};
use tokio::sync::mpsc;

use crate::account_selection::RequestDecision;
use crate::request_settings::RequestSettings;
use crate::route_binding::{AttributedAgent, BoundRoute, BoundRoutes};
use crate::storage_answers::StoreFailure;
use crate::{
    account_selection, send, storage_answers, ModuleError, SharedBrocaCredentials,
    SharedQuotaCache, SharedStore,
};

mod account_choices;
#[cfg(test)]
mod account_choices_tests;
pub(crate) mod accounts;
pub(crate) mod budget;
pub(crate) mod classifier;
#[cfg(test)]
mod classifier_tests;
#[cfg(test)]
mod consumer_descriptions_tests;
#[cfg(test)]
mod consumer_titles_tests;
pub(crate) mod consumers;
mod context_fit;
pub(crate) mod describe;
pub(crate) mod efforts;
#[cfg(test)]
mod ladder_choices_tests;
pub(crate) mod lapsed_lists;
mod pool_block;
#[cfg(test)]
mod pool_block_tests;
pub(crate) mod spending_choice;
#[cfg(test)]
mod storage_fault_tests;
#[cfg(test)]
pub(crate) use describe::inherit_capabilities;
mod decision_probes;
mod engines;
#[cfg(test)]
mod engines_tests;
mod media_choices;
#[cfg(test)]
mod media_choices_tests;
#[cfg(test)]
#[path = "native_fixture_sources/tests.rs"]
mod native_fixture_sources;
mod panels;
#[cfg(test)]
mod panels_estimate_tests;
#[cfg(test)]
mod panels_tests;
pub(crate) mod personal_model;
#[cfg(test)]
mod personal_route_tests;
#[cfg(test)]
pub(crate) mod pin_search_trace;
mod pinnable_models;
mod pinnable_models_wire;
#[cfg(test)]
mod project_providers_samples_tests;
#[cfg(test)]
mod readiness_tests;
mod reads;
pub(crate) mod report;
#[cfg(all(test, any(target_os = "linux", target_os = "macos", windows)))]
pub(crate) mod request_cpu_bench;
pub(crate) mod resolved_limits;
#[cfg(test)]
mod resolved_limits_samples_tests;
mod row_details;
pub(crate) mod runners;
#[cfg(test)]
mod search_tests;
mod select;
#[cfg(test)]
mod service_level_samples_tests;
#[cfg(test)]
mod service_tier_tests;
#[cfg(test)]
mod settings_consumer_samples_tests;
mod settings_page;
pub(crate) use select::purchased_credit::withheld_sentence as withheld_credit_sentence;
pub(crate) use settings_page::keep_recorded_demands_warm;
#[cfg(test)]
mod settings_samples_tests;
mod settings_simulate;
#[cfg(test)]
mod settings_simulate_tests;
mod shapes;
mod source_inventory;
#[cfg(test)]
mod subscription_incident_tests;
mod task_preview;
#[cfg(test)]
mod task_preview_settings_tests;
#[cfg(test)]
mod task_preview_tests;
mod what_if;
#[cfg(test)]
mod what_if_tests;

/// Quota headroom can return before a provider reset. A known reset schedules
/// an extra check, but must not postpone the regular quota recheck.
fn quota_retry_hint(reset: Option<u64>, now: u64) -> Option<u64> {
    reset.map(|reset| {
        reset.min(now.saturating_add(striatum_core::fence_lifetimes::QUOTA_FENCE_RECHECK_MS as u64))
    })
}

#[cfg(test)]
mod account_classes_tests;
#[cfg(test)]
mod account_ops_tests;
#[cfg(test)]
mod account_refusal_codes_tests;
#[cfg(test)]
mod account_weekly_reserve_tests;
#[cfg(test)]
mod add_shapes_tests;
#[cfg(test)]
mod broca_one_harness_1203_tests;
#[cfg(test)]
mod broca_output_cap_harness_1124_tests;
#[cfg(test)]
mod concurrency_samples_tests;
#[cfg(test)]
mod conformance_tests;
#[cfg(test)]
mod consumers_tests;
#[cfg(test)]
mod core_wire_fixture_tests;
#[cfg(test)]
mod credential_startup_tests;
#[cfg(test)]
mod diagnostics_tests;
#[cfg(test)]
mod dispatch_tests;
#[cfg(test)]
mod gateway_tests;
#[cfg(test)]
#[path = "../head_choices_tests.rs"]
mod head_choices_tests;
#[cfg(test)]
mod kept_decision_tests;
#[cfg(test)]
mod key_pool_tests;
#[cfg(test)]
mod limit_window_tests;
#[cfg(test)]
mod metered_tests;
#[cfg(test)]
mod model_case_tests;
#[cfg(test)]
mod named_only_tests;
#[cfg(test)]
mod order_tests;
#[cfg(test)]
mod profile_tests;
#[cfg(test)]
pub(crate) mod replay_tests;
#[cfg(test)]
mod report_delivery_tests;

/// Reuse real-handler contract tests in a child process with production logging.
#[cfg(test)]
pub(crate) fn exercise_normal_traffic_for_logging() {
    account_ops_tests::session_ids_and_affinity_are_scoped_by_owner_and_ref_and_parent_use_is_shared_only_within_owner();
    report_delivery_tests::report_run_repeat_returns_first_answer_and_usage_but_new_runs_count();
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos", windows)))]
mod refusal_recovery_tests;
#[cfg(test)]
mod report_fence_tests;
#[cfg(test)]
mod route_fence_pool_tests;
#[cfg(test)]
mod runners_tests;
#[cfg(test)]
mod scope_attribution_tests;
#[cfg(test)]
mod select_availability_tests;
#[cfg(test)]
mod select_engine_vectors_tests;
#[cfg(test)]
mod select_options_tests;
#[cfg(test)]
mod task_ref_tests;
#[cfg(test)]
mod wire_pair_tests;

#[cfg(test)]
mod route_access_tests;
#[cfg(test)]
mod route_fact_tests;

/// The `routing/v1` capability a routing provider lists in its manifest.
pub(crate) const PROVIDES: &str = cortexkit_role_routing::PROVIDES;

/// Operations exclusive to `routing/v1`; shared names are registered with
/// the older operations in the module manifest.
pub(crate) const V1_ONLY_OPS: &[&str] = &[
    ops::ROUTE_POOL_BLOCK,
    ops::ROLE_DESCRIBE,
    ops::ROUTE_SELECT_ENGINE,
    ops::ROUTE_ENGINE_REPORT,
    ops::ROUTE_ENGINE_EVAL,
    ops::ROUTE_REPORT,
    ops::ROUTE_BUDGET_QUOTE,
    ops::ROUTE_CONSUMER_MODELS,
    ops::ROUTE_MEDIA_CHOICES,
    ops::ROUTE_PINNABLE_MODELS,
];

/// Whether the `routing/v1` surface answers this request body.
pub(crate) fn parse_route_body(body: &[u8]) -> serde_json::Result<Value> {
    #[cfg(test)]
    crate::test_thread_state::lifecycle_probe(|probe| {
        probe
            .parses
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    });
    serde_json::from_slice(body)
}

#[cfg(test)]
pub(crate) fn claims(body: &[u8]) -> bool {
    parse_route_body(body).as_ref().is_ok_and(claims_request)
}

/// When v1 claims a method and parameter shape, its parser can name invalid
/// members instead of letting the legacy decoder silently ignore them.
pub(crate) fn claims_request(request: &Value) -> bool {
    let Some(method) = request.get("method").and_then(Value::as_str) else {
        return false;
    };
    method == crate::ROUTE_WHAT_IF_OP
        || shapes::claims(method, request.get("params").unwrap_or(&Value::Null))
}

/// Prove request shape before extending refusals that precede normal dispatch.
pub(crate) fn early_cause_allowed(method: &str, params: &Value) -> bool {
    match method {
        ops::ROUTE_ACCOUNT_FOR => accounts::early_shape_is_valid(params),
        ops::ROUTE_SELECT => select::early_shape_is_valid(params),
        _ => false,
    }
}

/// Everything a v1 op reads besides its request and its caller.
pub(crate) struct Deps<'a> {
    pub quota_cache: &'a SharedQuotaCache,
    pub store: &'a SharedStore,
    pub settings: RequestSettings,
    pub broca_credentials: &'a SharedBrocaCredentials,
}

impl<'a> Deps<'a> {
    /// The same request started again under `settings`.
    fn under(&self, settings: RequestSettings) -> Deps<'a> {
        Deps {
            quota_cache: self.quota_cache,
            store: self.store,
            settings,
            broca_credentials: self.broca_credentials,
        }
    }
}

/// [`Deps`] for work that outlives the borrow, on a thread of its own.
#[derive(Clone)]
pub(crate) struct OwnedDeps {
    quota_cache: SharedQuotaCache,
    store: SharedStore,
    settings: RequestSettings,
    broca_credentials: SharedBrocaCredentials,
}

impl From<&Deps<'_>> for OwnedDeps {
    fn from(deps: &Deps<'_>) -> Self {
        Self {
            quota_cache: Arc::clone(deps.quota_cache),
            store: Arc::clone(deps.store),
            settings: deps.settings.clone(),
            broca_credentials: Arc::clone(deps.broca_credentials),
        }
    }
}

impl OwnedDeps {
    fn borrow(&self) -> Deps<'_> {
        Deps {
            quota_cache: &self.quota_cache,
            store: &self.store,
            settings: self.settings.clone(),
            broca_credentials: &self.broca_credentials,
        }
    }
}

/// The caller of one request: the binding of its route, captured before the
/// request waits for anything.
#[derive(Debug, Clone)]
pub(crate) struct Caller {
    bound: Arc<BoundRoute>,
    source: CallerSource,
}

#[derive(Debug, Clone)]
enum CallerSource {
    /// Whether the route is still bound the same way is checked again at
    /// admission, after any queued work.
    Route { channel: u16, routes: BoundRoutes },
    /// A module authenticated by the bus's publisher subject permissions.
    Event,
    /// A principal that nothing vouches for.
    #[cfg(test)]
    Unverified,
}

impl std::ops::Deref for Caller {
    type Target = BoundRoute;

    fn deref(&self) -> &BoundRoute {
        &self.bound
    }
}

impl Caller {
    pub(crate) fn attributed_agent(&self) -> Option<&AttributedAgent> {
        self.scope.as_ref()?.attributed_agent.as_ref()
    }

    fn attributed_alfonso(&self) -> Option<&str> {
        self.attributed_agent().map(|agent| match agent {
            AttributedAgent::AgentId(id) | AttributedAgent::OnBehalfOfAgent(id) => id.as_str(),
        })
    }

    pub(crate) fn stamped_project(&self) -> Option<&str> {
        self.scope_authority
            .as_ref()
            .and_then(|scope| scope.project_id.as_deref())
            .or_else(|| {
                self.scope
                    .as_ref()
                    .and_then(|scope| scope.project_id.as_deref())
            })
    }

    /// `None` when `channel` isn't bound under `epoch`.
    pub(crate) fn for_route(routes: &BoundRoutes, channel: u16, epoch: u32) -> Option<Self> {
        #[cfg(test)]
        crate::test_thread_state::lifecycle_probe(|probe| {
            probe
                .callers
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        });
        Some(Self {
            bound: routes.get(channel, epoch)?,
            source: CallerSource::Route {
                channel,
                routes: routes.clone(),
            },
        })
    }

    pub(crate) fn for_event(module: &str) -> Self {
        Self {
            bound: Arc::new(BoundRoute::without_route(format!("reserved:{module}"))),
            source: CallerSource::Event,
        }
    }

    #[cfg(test)]
    pub(crate) fn unverified(principal: &str) -> Self {
        Self {
            bound: Arc::new(BoundRoute::without_route(principal.into())),
            source: CallerSource::Unverified,
        }
    }

    fn module_identity_is_current(&self) -> bool {
        matches!(self.source, CallerSource::Event) || self.binding_is_current()
    }

    /// Whether the route is still bound the way it was when the request came.
    pub(crate) fn binding_is_current(&self) -> bool {
        match &self.source {
            CallerSource::Route { channel, routes } => {
                routes.get(*channel, self.bound.epoch).as_ref() == Some(&self.bound)
            }
            _ => false,
        }
    }

    /// Whether the request comes from the person at this computer or on one of
    /// their paired devices.
    pub(crate) fn is_person(&self) -> bool {
        self.is_person && self.binding_is_current()
    }

    /// The module the daemon verified this caller to be, if it did.
    pub(crate) fn attested_module(&self) -> Option<&str> {
        self.principal
            .strip_prefix("reserved:")
            .filter(|module| !module.is_empty())
    }
}

async fn scoped_settings(
    settings: Option<&cortexkit_role_routing::select::SelectSettings>,
    caller: &Caller,
    deps: &Deps<'_>,
    config: &crate::config_overrides::LiveConfig,
    request_views: Option<&crate::managed_settings::RequestViews>,
) -> Result<
    (
        crate::tier_settings::Layers,
        Option<cortexkit_role_routing::select::ProjectSettings>,
    ),
    Refusal,
> {
    let stamped_project = caller.stamped_project();
    if let Some(settings) = settings {
        settings.check_project_stamp(stamped_project)?;
    }
    let requested_project = settings.and_then(|settings| settings.project_id.as_deref());
    // The stamp supplies the default tier view; only an explicit lookup
    // gets a project_settings status in the reply.
    let Some(project) = stamped_project.or(requested_project) else {
        return Ok((crate::tier_settings::Layers::default(), None));
    };
    let view = match request_views {
        Some(views) => views.get(deps.settings.path(), project).await,
        None => crate::managed_settings::project_view(deps.settings.path(), project).await,
    };
    scoped_layers(
        view.as_deref(),
        stamped_project,
        requested_project,
        deps,
        config,
    )
}

fn scoped_layers(
    view: Option<&crate::project_settings::Overrides>,
    stamped_project: Option<&str>,
    requested_project: Option<&str>,
    deps: &Deps<'_>,
    config: &crate::config_overrides::LiveConfig,
) -> Result<
    (
        crate::tier_settings::Layers,
        Option<cortexkit_role_routing::select::ProjectSettings>,
    ),
    Refusal,
> {
    use cortexkit_role_routing::select::ProjectSettings;
    let Some(view) = view else {
        return Ok((
            crate::tier_settings::Layers::default(),
            requested_project.map(|_| ProjectSettings::Unresolved),
        ));
    };
    // The wire contract lets an unscoped caller opt into tier settings, but
    // runner placement is operator policy keyed only by the daemon's stamp.
    let enrolled = if stamped_project.is_some()
        && view.consumers.values().any(|entry| entry.runners.is_some())
    {
        Some(runners::enrollment::enrolled(
            &config.v1_runners(),
            &*deps.broca_credentials.lock().map_err(store_refusal)?,
        ))
    } else {
        None
    };
    let mut layers = crate::tier_settings::Layers::new(view.consumers.clone(), enrolled);
    if stamped_project.is_some() {
        layers.model_limits = Some(view.model_limits.clone());
    }
    let status = if view.applied {
        ProjectSettings::Applied
    } else {
        ProjectSettings::None
    };
    Ok((layers, requested_project.map(|_| status)))
}

/// Answer one v1 request on its route and send the reply frame.
#[cfg(test)]
pub(crate) async fn serve(
    frame: Frame,
    route_epoch: u32,
    caller: Caller,
    writer: &mpsc::Sender<Frame>,
    deps: &Deps<'_>,
) -> Result<(), ModuleError> {
    let request = parse_route_body(&frame.body);
    let parsed = request.as_ref().unwrap_or(&Value::Null);
    let decision = RequestDecision::of_request(
        parsed["method"].as_str().unwrap_or_default(),
        &parsed["params"],
        deps.store,
    );
    Box::pin(serve_request(
        frame,
        route_epoch,
        request,
        caller,
        writer,
        deps,
        &decision,
    ))
    .await
}

pub(crate) async fn serve_request(
    frame: Frame,
    route_epoch: u32,
    request: serde_json::Result<Value>,
    caller: Caller,
    writer: &mpsc::Sender<Frame>,
    deps: &Deps<'_>,
    decision: &RequestDecision,
) -> Result<(), ModuleError> {
    let timing = crate::stage_timing::AccountCallTiming::new();
    let (ver, channel, corr) = (frame.header.ver, frame.header.channel, frame.header.corr);
    let mut operation = String::new();
    let mut call_params = Value::Null;
    let mut call_stages = striatum_store::StoreStageTiming::default();
    let reply = match request {
        Ok(mut request) => {
            let method = match request.get_mut("method").map(Value::take) {
                Some(Value::String(method)) => method,
                _ => String::new(),
            };
            let params = request
                .get_mut("params")
                .map(Value::take)
                .unwrap_or(Value::Null);
            #[cfg(test)]
            if method == ops::ROUTE_SELECT {
                crate::test_thread_state::lifecycle_probe(|probe| {
                    if probe.delay_select {
                        std::thread::sleep(std::time::Duration::from_millis(1_050));
                    }
                });
            }
            #[cfg(test)]
            if matches!(
                method.as_str(),
                ops::ROUTE_ACCOUNT_FOR
                    | ops::ROUTE_ACCOUNT_OBSERVE
                    | ops::ROUTE_SELECT_PANEL
                    | ops::ROUTE_HEAD_CHOICES
            ) {
                crate::stage_timing::ACCOUNT_DELAY
                    .with(|delay| std::thread::sleep(delay.replace(std::time::Duration::ZERO)));
            }
            let call = async {
                #[cfg(test)]
                let probe =
                    crate::stage_timing::ACCOUNT_PROBE.with(|probe| probe.borrow_mut().take());
                #[cfg(test)]
                let probe = match probe {
                    Some(probe) => Some(probe.pause().await),
                    None => None,
                };
                #[cfg(test)]
                let before = probe.as_ref().map(|_| deps.store.stage_timing());
                // The pool check must reject repeated keys before a JSON map
                // can silently replace one model or provider with another.
                let reply = if method == ops::ROUTE_POOL_BLOCK {
                    pool_block::read(&frame.body, &caller, deps)
                } else {
                    Box::pin(answer_with(&method, &params, &caller, deps, decision)).await
                };
                #[cfg(test)]
                if let (Some((injected, expected)), Some(before)) = (probe, before) {
                    // Account handlers are synchronous. These store-wide deltas
                    // cover only the uninterrupted handler, not the injected await.
                    let after = deps.store.stage_timing();
                    expected
                        .send(striatum_store::StoreStageTiming {
                            writer_queue_ns: injected.writer_queue_ns + after.writer_queue_ns
                                - before.writer_queue_ns,
                            sql_ns: injected.sql_ns + after.sql_ns - before.sql_ns,
                            commit_ns: injected.commit_ns + after.commit_ns - before.commit_ns,
                        })
                        .unwrap();
                }
                reply
            };
            // The scope restores thread-local timing after each poll, so an
            // awaiting panel cannot pick up another request's store work.
            let (reply, stages) = if matches!(
                method.as_str(),
                ops::ROUTE_SELECT
                    | ops::ROUTE_ACCOUNT_FOR
                    | ops::ROUTE_ACCOUNT_OBSERVE
                    | ops::ROUTE_SELECT_PANEL
                    | ops::ROUTE_HEAD_CHOICES
            ) {
                striatum_store::scope_stage_timing(call).await
            } else {
                (call.await, striatum_store::StoreStageTiming::default())
            };
            call_stages = stages;
            operation = method;
            call_params = params;
            reply
        }
        Err(error) => Err(Refusal::invalid_request(
            "params",
            format!("the request body is not JSON: {error}"),
        )),
    };
    let panel_counts = if operation == ops::ROUTE_SELECT_PANEL {
        let answer = reply.as_ref().ok();
        (
            answer
                .and_then(|value| value["seats"].as_array())
                .map(|seats| seats.len() as u64),
            answer.and_then(|value| value["policy"]["size"].as_u64()),
        )
    } else {
        (None, None)
    };
    let serialization = std::time::Instant::now();
    let (ty, body) = encoded(reply)?;
    let serialization = crate::stage_timing::record_serialization(serialization);
    let total = timing.elapsed();
    if matches!(
        operation.as_str(),
        ops::ROUTE_ACCOUNT_FOR | ops::ROUTE_ACCOUNT_OBSERVE
    ) && total > crate::stage_timing::SLOW_ACCOUNT_CALL
    {
        let provider = accounts::slow_call_provider(&operation, &call_params, &caller, deps);
        timing.emit(
            total,
            &operation,
            call_params["mode"].as_str().unwrap_or("admit"),
            &provider,
            &caller.principal,
            serialization,
            call_stages,
        );
    } else if operation == ops::ROUTE_SELECT_PANEL {
        timing.emit_panel(
            total,
            &call_params,
            panel_counts,
            serialization,
            call_stages,
        );
    } else if operation == ops::ROUTE_HEAD_CHOICES {
        timing.emit_head_choices(total, serialization, call_stages);
    } else if operation == ops::ROUTE_SELECT {
        crate::stage_timing::emit_select(total, serialization, call_stages);
    }
    let reply = reply_frame(ver, ty, channel, route_epoch, corr, body)?;
    send(writer, reply).await
}

/// The type and body of the frame that carries `reply`.
fn encoded(reply: Result<Value, Refusal>) -> Result<(FrameType, Vec<u8>), ModuleError> {
    Ok(match reply {
        Ok(answer) => (
            FrameType::Response,
            cortexkit_role_routing::wire::reply_body(&answer).map_err(ModuleError::Json)?,
        ),
        Err(refusal) => (
            FrameType::Error,
            serde_json::to_vec(&refusal_body(refusal)).map_err(ModuleError::Json)?,
        ),
    })
}

pub(crate) fn refusal_body(refusal: Refusal) -> ErrorBody {
    ErrorBody {
        code: refusal.code.as_str().to_owned(),
        message: refusal.message,
        detail: (refusal.code != RefusalCode::SpendCheckUnavailable || !refusal.detail.is_empty())
            .then_some(Value::Object(refusal.detail)),
    }
}

pub(crate) fn reply_frame(
    ver: u8,
    ty: FrameType,
    channel: u16,
    route_epoch: u32,
    corr: u64,
    body: Vec<u8>,
) -> Result<Frame, ModuleError> {
    Frame::build_with_version(
        ver,
        ty,
        Flags::new(false, Priority::Interactive, false),
        channel,
        route_epoch,
        corr,
        body,
    )
    .map_err(|error| ModuleError::Message(error.to_string()))
}

/// A request of the settings screen that passed the checks every request gets.
///
/// Its evaluation waits for its turn and for several threads. It therefore runs
/// as async code that uses blocking threads only for single steps. Waiting on a
/// blocking thread instead would leave none for the work waited for, once such
/// requests hold them all.
pub(crate) struct SettingsRequest {
    ver: u8,
    channel: u16,
    corr: u64,
    route_epoch: u32,
    operation: &'static str,
    params: Value,
    caller: Caller,
    deps: OwnedDeps,
}

impl SettingsRequest {
    /// `None` for every request that isn't one of the settings screen's.
    pub(crate) fn new(
        frame: &Frame,
        route_epoch: u32,
        request: &Value,
        caller: &Caller,
        deps: &Deps<'_>,
    ) -> Option<Self> {
        let method = request.get("method").and_then(Value::as_str)?;
        let operation = [
            crate::ROUTE_SETTINGS_PAGE_OP,
            crate::ROUTE_SETTINGS_SIMULATE_OP,
        ]
        .into_iter()
        .find(|operation| *operation == method)?;
        Some(Self {
            ver: frame.header.ver,
            channel: frame.header.channel,
            corr: frame.header.corr,
            route_epoch,
            operation,
            params: request.get("params").cloned().unwrap_or(Value::Null),
            caller: caller.clone(),
            deps: OwnedDeps::from(deps),
        })
    }

    /// Answer on `writer`. This must not be driven by a blocking thread.
    pub(crate) async fn serve(self, writer: &mpsc::Sender<Frame>) -> Result<(), ModuleError> {
        let Self {
            ver,
            channel,
            corr,
            route_epoch,
            operation,
            params,
            caller,
            deps,
        } = self;
        // The page and the preview read the lists several times on their way.
        lapsed_lists::read_again(&deps.broca_credentials).await;
        let answer = if operation == crate::ROUTE_SETTINGS_PAGE_OP {
            settings_page::serve(params, caller, deps).await
        } else {
            settings_simulate::simulate(params, caller, deps).await
        };
        let reply = match answer {
            Ok(answer) => Ok(answer),
            Err(Unanswered::Refused(refusal)) => Err(name_storage_fault(operation, refusal)),
            Err(Unanswered::Stopped(error)) => return Err(error),
        };
        // The page of a large catalog is long enough to hold up a runtime worker.
        let reply = crate::run_route_handler_off_async_workers(async move {
            let (ty, body) = encoded(reply)?;
            reply_frame(ver, ty, channel, route_epoch, corr, body)
        })
        .await?;
        send(writer, reply).await
    }
}

/// Why a settings request has no answer.
#[derive(Debug)]
enum Unanswered {
    Refused(Refusal),
    /// A thread working on it panicked or never ran.
    Stopped(ModuleError),
}

impl From<Refusal> for Unanswered {
    fn from(refusal: Refusal) -> Self {
        Self::Refused(refusal)
    }
}

impl From<ModuleError> for Unanswered {
    fn from(error: ModuleError) -> Self {
        Self::Stopped(error)
    }
}

/// Run one step of a settings request on a blocking thread. The step must not
/// wait for another thread.
async fn on_blocking_thread<T: Send + 'static>(
    step: impl FnOnce() -> Result<T, Refusal> + Send + 'static,
) -> Result<T, Unanswered> {
    Ok(crate::run_route_handler_off_async_workers(async move { Ok(step()) }).await??)
}

/// The name that calls to operations routing doesn't serve are counted under.
/// The caller chooses the text it sends, so counting that text would let it add
/// a stored row, of any length, with every call.
const UNSERVED_CALL: &str = "unserved";

pub(crate) fn record_call(
    request: &Value,
    caller: &Caller,
    store: &striatum_store::SqliteRouteStateStore,
) -> Result<(), ModuleError> {
    if let Some(method) = request.get("method").and_then(Value::as_str) {
        if matches!(
            method,
            crate::ROUTE_WHAT_IF_OP
                | crate::ROUTE_SETTINGS_PAGE_OP
                | crate::ROUTE_SETTINGS_SIMULATE_OP
                | ops::ROUTE_POOL_BLOCK
                | ops::ROUTE_PINNABLE_MODELS
        ) {
            return Ok(());
        }
        let params = request.get("params").unwrap_or(&Value::Null);
        let (name, shape) = if crate::handles(method) {
            (method, shapes::census_shape(method, params))
        } else {
            (UNSERVED_CALL, "unknown")
        };
        store
            .record_routing_call(name, shape, &caller.principal)
            .map_err(|error| ModuleError::Message(error.to_string()))?;
    }
    Ok(())
}

pub(crate) async fn answer(
    method: &str,
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
) -> Result<Value, Refusal> {
    let decision = RequestDecision::of_request(method, params, deps.store);
    answer_with(method, params, caller, deps, &decision).await
}

/// `decision` is the one that an account request names. It was read before the
/// request's readiness was checked, and nothing reads it again.
async fn answer_with(
    method: &str,
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    decision: &RequestDecision,
) -> Result<Value, Refusal> {
    let answer = answer_inner(method, params, caller, deps, decision)
        .await
        .map_err(|refusal| name_storage_fault(method, refusal));
    if !matches!(
        method,
        ops::ROUTE_ACCOUNT_FOR
            | ops::ROUTE_ACCOUNT_OBSERVE
            | ops::ROUTE_ACCOUNT_STATUS
            | ops::ROUTE_EXPLAIN
    ) {
        return answer;
    }
    // Sign-in plugins accept routing's pick only on the vault's own account
    // id, so a seat key never leaves routing. Replays pass through here too,
    // and `route.explain` repeats a stored admission answer.
    let seats = match deps.broca_credentials.lock() {
        Ok(credentials) => std::sync::Arc::clone(&credentials.seat_accounts),
        Err(_) => return answer,
    };
    match answer {
        Ok(mut value) => {
            seats.to_wire(&mut value);
            Ok(value)
        }
        Err(mut refusal) => {
            let mut detail = Value::Object(std::mem::take(&mut refusal.detail));
            seats.to_wire(&mut detail);
            if let Value::Object(detail) = detail {
                refusal.detail = detail;
            }
            Err(refusal)
        }
    }
}

async fn answer_inner(
    method: &str,
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    decision: &RequestDecision,
) -> Result<Value, Refusal> {
    match method {
        crate::ROUTE_WHAT_IF_OP => what_if::what_if(params, caller, deps).await,
        ops::ROLE_DESCRIBE => describe::describe(deps),
        ops::ROUTE_SELECT => select::select(params, caller, deps).await,
        ops::ROUTE_SELECT_ENGINE => engines::select(params, caller, deps),
        ops::ROUTE_ENGINE_REPORT => engines::report(params, caller, deps),
        ops::ROUTE_ENGINE_EVAL => engines::evaluate(params, caller, deps),
        ops::ROUTE_REPORT => report::report(params, caller, deps).map(|(answer, _)| answer),
        ops::ROUTE_ACCOUNT_FOR => {
            Box::pin(accounts::account_for_with_budget(
                params, caller, deps, decision,
            ))
            .await
        }
        ops::ROUTE_ACCOUNT_OBSERVE => accounts::account_observe(params, caller, deps).await,
        ops::ROUTE_SELECT_PANEL => panels::select_panel(params, caller, deps).await,
        ops::ROUTE_EXPLAIN => reads::explain(params, caller, deps),
        ops::ROUTE_BUDGET_QUOTE => reads::budget_quote(params, caller, deps),
        ops::ROUTE_ACCOUNT_STATUS => reads::account_status(params, caller, deps),
        ops::ROUTE_HEAD_CHOICES => reads::head_choices(params, deps),
        crate::ROUTE_ACCOUNT_CHOICES_OP => account_choices::list(params, caller, deps),
        crate::ROUTE_LADDER_CHOICES_OP => reads::ladder_choices(params, caller, deps),
        ops::ROUTE_CONSUMER_MODELS => reads::consumer_models(params, caller, deps),
        ops::ROUTE_MEDIA_CHOICES => media_choices::list(params, caller, deps),
        ops::ROUTE_PINNABLE_MODELS => pinnable_models_wire::list(params, caller, deps).await,
        other => Err(Refusal::new(
            RefusalCode::parse("unknown_method"),
            format!("unknown method '{other}'"),
        )),
    }
}

/// Refuse a request member the op does not define, naming it. The published
/// validators read only the members they know; v1 refuses the rest so a body
/// shaped for an older op is never half-read.
fn refuse_unknown_members(params: &Value, known: &[&str]) -> Result<(), Refusal> {
    let Value::Object(members) = params else {
        return Err(Refusal::invalid_request(
            "params",
            "the request params must be an object",
        ));
    };
    match members
        .keys()
        .filter(|member| !known.contains(&member.as_str()))
        .min()
    {
        Some(unknown) => Err(Refusal::invalid_request(
            unknown.clone(),
            format!("{unknown} is not a member of this request"),
        )),
        None => Ok(()),
    }
}

/// A refusal under a code the role leaves open: routing's own conditions
/// such as a store failure. A reader treats it as untimed.
fn provider_refusal(code: &str, message: impl Into<String>) -> Refusal {
    Refusal {
        code: RefusalCode::parse(code),
        message: message.into(),
        detail: Map::new(),
    }
}

/// The refusal for something that routing couldn't read or save.
fn store_refusal(error: impl Into<StoreFailure>) -> Refusal {
    let failure: StoreFailure = error.into();
    let mut refusal = match storage_answers::passing(failure.kind) {
        Some(sentence) => passing_refusal(sentence),
        None => provider_refusal("store_error", format!("route-state store: {failure}")),
    };
    crate::causes::attach_to_fields(
        &mut refusal.detail,
        storage_answers::relay(failure.cause().cloned()).as_ref(),
    );
    refusal
}

/// The refusal while a storage fault lasts that can pass by itself.
fn passing_refusal(sentence: &str) -> Refusal {
    Refusal {
        code: RefusalCode::parse("routing_not_ready"),
        message: sentence.into(),
        detail: storage_answers::detail(),
    }
}

/// Give an answer about a passing storage fault the form that callers of
/// `method` read. The refusal says by its cause that it is about one.
fn name_storage_fault(method: &str, mut refusal: Refusal) -> Refusal {
    if refusal.detail.get("cause").and_then(Value::as_str) != Some(storage_answers::CAUSE) {
        return refusal;
    }
    refusal.detail.extend(storage_answers::detail());
    if refusal.code == RefusalCode::AccountSelectionUnavailable
        || matches!(method, ops::ROUTE_ACCOUNT_FOR | ops::ROUTE_ACCOUNT_OBSERVE)
    {
        refusal.code = RefusalCode::AccountSelectionUnavailable;
        refusal.detail.insert(
            "retry_after_s".into(),
            json!(storage_answers::RETRY_AFTER_S),
        );
    }
    refusal
}

/// The account-selection context the runner ops and pin admission read.
fn account_ctx<'a>(
    deps: &'a Deps<'a>,
    flags: crate::config_overrides::AccountSelectionFlags,
    policy: &'a striatum_core::accounts::AllocatorPolicy,
) -> Result<account_selection::Ctx<'a>, Refusal> {
    account_ctx_for(deps, flags, policy, false)
}

fn account_ctx_for<'a>(
    deps: &'a Deps<'a>,
    flags: crate::config_overrides::AccountSelectionFlags,
    policy: &'a striatum_core::accounts::AllocatorPolicy,
    choice_probe: bool,
) -> Result<account_selection::Ctx<'a>, Refusal> {
    let load = if choice_probe {
        account_selection::ClassContext::load_for_choice
    } else {
        account_selection::ClassContext::load
    };
    Ok(account_selection::Ctx {
        store: deps.store.as_ref(),
        accounts: crate::ACCOUNT_QUOTA.get(),
        flags,
        policy,
        now_ms: now_ms() as i64,
        classes: Some(
            load(
                deps.store,
                deps.broca_credentials,
                operator_config(deps),
                crate::ACCOUNT_QUOTA.get(),
                now_ms() as i64,
            )
            .map_err(store_refusal)?,
        ),
    })
}

/// The routing configuration this request runs under.
fn operator_config(deps: &Deps<'_>) -> Arc<crate::config_overrides::LiveConfig> {
    Arc::clone(deps.settings.config())
}

fn now_ms() -> u64 {
    crate::now_ms()
}
