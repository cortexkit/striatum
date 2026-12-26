//! Frame dispatch, daemon-attested route bindings, and response framing.
//! Keep the wire and runtime handoff separate from the operations it dispatches.

use super::*;

pub(super) type RouteEpochs = HashMap<u16, u32>;

/// The caller identity the daemon attested when it bound each route (for
/// example `reserved:broca` for the supervised Broca module), by channel, with
/// the epoch it was bound under. The account-selection operations namespace
/// admissions and affinity by it and accept a report only for an admission
/// they issued to the same identity; consumer admission also reads it. It is a
/// process global so the shared request handler keeps its signature.
static ROUTE_PRINCIPALS: OnceLock<Mutex<HashMap<u16, BoundPrincipal>>> = OnceLock::new();

pub(crate) struct BoundPrincipal {
    pub(crate) epoch: u32,
    pub(crate) label: String,
    // Helpers and relays can have the same reserved principal as their owner.
    pub(crate) own: bool,
}

#[cfg(test)]
pub(crate) fn test_principal(epoch: u32, label: String) -> BoundPrincipal {
    BoundPrincipal {
        epoch,
        label,
        own: false,
    }
}

pub(super) fn route_principals() -> &'static Mutex<HashMap<u16, BoundPrincipal>> {
    ROUTE_PRINCIPALS.get_or_init(|| Mutex::new(HashMap::new()))
}

/// The principal label for a request on `channel` under `epoch`; a route whose
/// bind carried no attestation is `unattested`.
pub(super) fn route_principal(channel: u16, epoch: u32) -> String {
    route_principals()
        .lock()
        .ok()
        .and_then(|map| {
            map.get(&channel)
                .filter(|bound| bound.epoch == epoch)
                .map(|bound| bound.label.clone())
        })
        .unwrap_or_else(|| account_selection::principal_label(None))
}

/// App ids are bound to a route epoch and do not replace the attested principal.
static ROUTE_OPERATOR_APPS: OnceLock<Mutex<HashMap<u16, (u32, String)>>> = OnceLock::new();

fn route_operator_apps() -> &'static Mutex<HashMap<u16, (u32, String)>> {
    ROUTE_OPERATOR_APPS.get_or_init(|| Mutex::new(HashMap::new()))
}

pub(super) fn route_operator_app(channel: u16, epoch: u32) -> Option<String> {
    route_operator_apps().lock().ok().and_then(|map| {
        map.get(&channel)
            .filter(|(bound, _)| *bound == epoch)
            .map(|(_, app)| app.clone())
    })
}

/// The scope stamp of each bind whose route this module records decisions for,
/// by channel, reduced to what the decision ledger keeps: the Entorhinal
/// project id, the session folder and the agent the work is attributed to.
/// `None` for a route opened without a scope. The daemon sends the project id
/// and folder only to a target that provides `scope-workdir/v1`, and a worker's
/// `on_behalf_of_agent` only to one that provides `scope-on-behalf-of/v1` or
/// `worker-runs/v1`; a field the daemon didn't send records nothing.
static ROUTE_SCOPES: OnceLock<Mutex<HashMap<u16, (u32, Option<DecisionScope>)>>> = OnceLock::new();

/// Authorization is kept separately from decision-ledger metadata so a scope
/// without a project id still carries its daemon-attested owner and permission.
static ROUTE_SCOPE_AUTHORITY: OnceLock<
    Mutex<HashMap<u16, (u32, Option<routing_v1::ScopeAuthority>)>>,
> = OnceLock::new();

pub(super) fn route_scope_authority(
    channel: u16,
    epoch: u32,
) -> Option<routing_v1::ScopeAuthority> {
    ROUTE_SCOPE_AUTHORITY
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .ok()
        .and_then(|map| {
            map.get(&channel)
                .filter(|(bound, _)| *bound == epoch)
                .and_then(|(_, scope)| scope.clone())
        })
}

fn route_scopes() -> &'static Mutex<HashMap<u16, (u32, Option<DecisionScope>)>> {
    ROUTE_SCOPES.get_or_init(|| Mutex::new(HashMap::new()))
}

/// The ledger metadata a route's scope was bound to, not caller authority.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct DecisionScope {
    pub(super) project_id: Option<String>,
    pub(super) workdir: Option<String>,
    pub(super) attributed_agent: Option<AttributedAgent>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum AttributedAgent {
    AgentId(String),
    OnBehalfOfAgent(String),
}

impl DecisionScope {
    /// The fields of a bind's scope stamp; `None` when the bind carried no
    /// scope at all. The stamp is the daemon's, read from the control frame,
    /// never from a request.
    fn from_stamp(scope: Option<&subc_protocol::scope::ScopeStamp>) -> Option<Self> {
        scope.map(|stamp| Self {
            project_id: stamp.project_id.clone(),
            workdir: stamp.workdir.clone(),
            attributed_agent: stamp
                .attributes
                .agent_id
                .clone()
                .map(AttributedAgent::AgentId)
                .or_else(|| {
                    stamp
                        .attributes
                        .on_behalf_of_agent
                        .clone()
                        .map(AttributedAgent::OnBehalfOfAgent)
                }),
        })
    }
}

/// Record the scope of the route bound on `channel` under `epoch`.
fn remember_route_scope(channel: u16, epoch: u32, scope: Option<DecisionScope>) {
    if let Ok(mut map) = route_scopes().lock() {
        map.insert(channel, (epoch, scope));
    }
}

pub(super) fn clear_route_scope(channel: u16, epoch: u32) {
    head_choices::forget_bind(channel, epoch);
    if let Ok(mut map) = route_scopes().lock() {
        if map.get(&channel).is_some_and(|(bound, _)| *bound == epoch) {
            map.remove(&channel);
        }
    }
    if let Ok(mut map) = ROUTE_SCOPE_AUTHORITY
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
    {
        if map.get(&channel).is_some_and(|(bound, _)| *bound == epoch) {
            map.remove(&channel);
        }
    }
}

/// The scope the request on `channel` was bound under, when it still holds
/// for `epoch`.
pub(super) fn route_scope(channel: u16, epoch: u32) -> Option<DecisionScope> {
    route_scopes().lock().ok().and_then(|map| {
        map.get(&channel)
            .filter(|(bound, _)| *bound == epoch)
            .and_then(|(_, scope)| scope.clone())
    })
}

pub(super) fn clear_route_epoch(route_epochs: &mut RouteEpochs, channel: u16, epoch: u32) {
    if route_epochs.get(&channel) == Some(&epoch) {
        route_epochs.remove(&channel);
        clear_route_scope(channel, epoch);
        if let Ok(mut apps) = route_operator_apps().lock() {
            if apps.get(&channel).is_some_and(|(bound, _)| *bound == epoch) {
                apps.remove(&channel);
            }
        }
        if let Ok(mut principals) = route_principals().lock() {
            if principals
                .get(&channel)
                .is_some_and(|bound| bound.epoch == epoch)
            {
                principals.remove(&channel);
            }
        }
    }
}

/// Returns `Ok(false)` to stop the loop (graceful goodbye / EOF).
pub(super) async fn handle_frame(
    frame: Frame,
    writer: &mpsc::Sender<Frame>,
    quota_cache: &SharedQuotaCache,
    store: &SharedStore,
    route_epochs: &mut RouteEpochs,
    _min_band: &SharedMinBand,
    routing_config_path: &Path,
    operator_config_path: &Path,
    broca_credentials: &SharedBrocaCredentials,
    catalog_health: &SharedCatalogHealth,
) -> Result<bool, ModuleError> {
    match frame.header.ty {
        FrameType::Ping if frame.header.channel == 0 => {
            send_pong(writer, &frame).await?;
            Ok(true)
        }
        FrameType::Goodbye if frame.header.channel == 0 => Ok(false),
        FrameType::Goodbye => {
            clear_route_epoch(route_epochs, frame.header.channel, frame.header.epoch);
            Ok(true)
        }
        FrameType::Request if frame.header.channel == 0 => {
            handle_control_request(
                frame,
                writer,
                route_epochs,
                catalog_health,
                broca_credentials,
                quota_cache,
                managed_settings::problem(routing_config_path)
                    .map(|problem| problem.while_serving())
                    .into_iter()
                    .chain(store.failed_write().map(storage_answers::while_serving))
                    .collect(),
            )
            .await?;
            Ok(true)
        }
        FrameType::Request => {
            let Some(&route_epoch) = route_epochs.get(&frame.header.channel) else {
                return Ok(true);
            };
            if frame.header.epoch != route_epoch {
                return Ok(true);
            }
            // Data-plane request on a route channel. Spawn so a slow selection
            // never head-of-line-blocks another route, and run the handler on
            // the blocking pool because it calls the SQLite store synchronously
            // (see run_route_handler_off_async_workers). Reading frames,
            // forwarding replies and the waits of a settings request stay on
            // this async task.
            let writer = writer.clone();
            let quota_cache = Arc::clone(quota_cache);
            let store = Arc::clone(store);
            let routing_config_path = routing_config_path.to_path_buf();
            let operator_config_path = operator_config_path.to_path_buf();
            let broca_credentials = Arc::clone(broca_credentials);
            let (ver, channel, corr) = (frame.header.ver, frame.header.channel, frame.header.corr);
            // Bind and Goodbye are dispatched on this loop. Capture authority
            // before either can change the channel while the request is queued.
            let caller = routing_v1::Caller::for_route(channel, route_epoch);
            let handler = async move {
                answer_route_request(&writer, ver, channel, route_epoch, corr, |reply| {
                    // A settings request comes back from the checks it shares
                    // with every other request. It is then answered from this
                    // task, so that it holds no blocking thread while it waits.
                    let settings_reply = reply.clone();
                    let checked = run_route_handler_off_async_workers(async move {
                        let request = routing_v1::parse_route_body(&frame.body);
                        let parsed = request.as_ref().unwrap_or(&serde_json::Value::Null);
                        routing_v1::record_call(parsed, &caller, &store)?;
                        let op = parsed["method"].as_str().unwrap_or_default();
                        // A flow-scoped route reaches only the ops in
                        // diagnostics_findings::FLOW_SCOPE_OPS.
                        if let Some(refusal) = diagnostics_findings::flow_route_refusal(op, &caller)
                        {
                            if matches!(op, "route.account_for" | "route.account_observe") {
                                account_refusal_log::emit(
                                    op,
                                    &caller.principal,
                                    &parsed["params"],
                                    &refusal.code,
                                    "flow_scope",
                                    "",
                                );
                            }
                            return send_route_error_body(
                                &reply,
                                ver,
                                channel,
                                route_epoch,
                                corr,
                                refusal,
                            )
                            .await
                            .map(|()| None);
                        }
                        let deps = routing_v1::Deps {
                            quota_cache: &quota_cache,
                            store: &store,
                            routing_config_path: &routing_config_path,
                            operator_config_path: &operator_config_path,
                            broca_credentials: &broca_credentials,
                        };
                        if let Some(refusal) = route_access::refusal(op, parsed, &caller, &deps) {
                            if matches!(op, "route.account_for" | "route.account_observe") {
                                account_refusal_log::emit(
                                    op,
                                    &caller.principal,
                                    &parsed["params"],
                                    &refusal.code,
                                    "caller_check",
                                    "",
                                );
                            }
                            return send_route_error_body(
                                &reply,
                                ver,
                                channel,
                                route_epoch,
                                corr,
                                refusal,
                            )
                            .await
                            .map(|()| None);
                        }
                        // Both request surfaces choose from the same catalog, so
                        // its trust is checked once, before either handler and
                        // before any runner is asked about the request.
                        if let Err(refusal) =
                            catalog_trust::check(op, &parsed["params"], &broca_credentials).await
                        {
                            let refusal = ErrorBody {
                                code: refusal.code.as_str().to_owned(),
                                message: refusal.message,
                                detail: Some(serde_json::Value::Object(refusal.detail)),
                            };
                            if op == account_selection::ACCOUNT_FOR_OP {
                                account_refusal_log::emit(
                                    op,
                                    &caller.principal,
                                    &parsed["params"],
                                    &refusal.code,
                                    "catalog_trust",
                                    "",
                                );
                            }
                            return send_route_error_body(
                                &reply,
                                ver,
                                channel,
                                route_epoch,
                                corr,
                                refusal,
                            )
                            .await
                            .map(|()| None);
                        }
                        // Before anything reads the lists of the runners or the vault.
                        routing_v1::lapsed_lists::read_again_for(
                            op,
                            &parsed["params"],
                            &broca_credentials,
                        )
                        .await;
                        let decision = account_selection::RequestDecision::of_request(
                            op,
                            &parsed["params"],
                            &store,
                        );
                        routing_v1::runners::refresh_admission_tiers(
                            parsed, &caller, &deps, &decision,
                        )
                        .await;
                        if let Some(settings) = routing_v1::SettingsRequest::new(
                            &frame,
                            route_epoch,
                            parsed,
                            &caller,
                            &deps,
                        ) {
                            return Ok(Some(settings));
                        }
                        if routing_v1::claims_request(parsed) {
                            return routing_v1::serve_request(
                                frame,
                                route_epoch,
                                request,
                                caller,
                                &reply,
                                &deps,
                                &decision,
                            )
                            .await
                            .map(|()| None);
                        }
                        select::handle_legacy_request(
                            frame,
                            route_epoch,
                            parsed,
                            &caller,
                            &reply,
                            &quota_cache,
                            &store,
                            &routing_config_path,
                            &operator_config_path,
                            &broca_credentials,
                            &decision,
                        )
                        .await
                        .map(|()| None)
                    });
                    async move {
                        match checked.await? {
                            Some(settings) => settings.serve(&settings_reply).await,
                            None => Ok(()),
                        }
                    }
                })
                .await;
            };
            #[cfg(test)]
            let handler = routing_v1::inherit_capabilities(Box::pin(handler));
            tokio::spawn(handler);
            Ok(true)
        }
        _ => Ok(true),
    }
}

/// Serve one route-channel request and make sure its caller hears back.
///
/// `handle` replies through the sender it is given, and every frame it sends is
/// forwarded to the connection. When it returns an error, the error is logged.
/// If it had not sent a reply and the connection is still open, the caller is
/// answered with an `internal_error` frame instead of waiting out its own
/// timeout. A handler that fails after replying gets no second frame, so a
/// caller never receives two answers to one request.
pub(super) async fn answer_route_request<F, Fut>(
    writer: &mpsc::Sender<Frame>,
    ver: u8,
    channel: u16,
    epoch: u32,
    corr: u64,
    handle: F,
) where
    F: FnOnce(mpsc::Sender<Frame>) -> Fut,
    Fut: std::future::Future<Output = Result<(), ModuleError>>,
{
    let (reply_tx, mut reply_rx) = mpsc::channel(1);
    let handled = handle(reply_tx);
    tokio::pin!(handled);
    let mut replied = false;
    let mut egress_open = true;
    let result = loop {
        let frame = tokio::select! {
            result = &mut handled => break result,
            Some(frame) = reply_rx.recv() => frame,
        };
        replied = true;
        egress_open = egress_open && send(writer, frame).await.is_ok();
    };
    // A send completes once the frame is queued, so everything the handler sent
    // before returning is already buffered here.
    while let Ok(frame) = reply_rx.try_recv() {
        replied = true;
        egress_open = egress_open && send(writer, frame).await.is_ok();
    }
    let Err(error) = result else {
        return;
    };
    let when = if replied { " after replying" } else { "" };
    warn_operator(format!(
        "[striatum] WARN: route request on channel {channel} (corr {corr}) failed{when}: {error}"
    ));
    if replied || !egress_open {
        return;
    }
    if let Err(send_error) = send_route_error(
        writer,
        ver,
        channel,
        epoch,
        corr,
        "internal_error",
        &format!("routing failed before replying: {error}"),
    )
    .await
    {
        warn_operator(format!(
            "[striatum] WARN: route request on channel {channel} (corr {corr}) got no failure reply: {send_error}"
        ));
    }
}

/// Run one route-channel request handler on Tokio's blocking pool and wait for
/// its result.
///
/// Route handlers call the SQLite route-state store synchronously, and a store
/// call can wait on disk I/O or on another connection's write lock. Run on an
/// async worker, that wait would also stall every other task scheduled on the
/// worker: other routes, the frame loop and the background loops. A blocking
/// thread drives the handler instead, with `Handle::block_on`, so the handler
/// code is unchanged: it awaits its reply sends exactly as before and writes in
/// the same order. `block_in_place` is not an option because it panics on a
/// current-thread runtime.
///
/// A panic is a handler failure, so reply forwarding can still answer the caller.
pub(super) async fn run_route_handler_off_async_workers<F, T>(handler: F) -> Result<T, ModuleError>
where
    F: std::future::Future<Output = Result<T, ModuleError>> + Send + 'static,
    T: Send + 'static,
{
    let runtime = tokio::runtime::Handle::current();
    #[cfg(test)]
    // Several test-only task-local scopes wrap the future before it runs.
    // Keep the request-sized future out of each nested wrapper's stack frame.
    let handler = routing_v1::inherit_capabilities(Box::pin(handler));
    #[cfg(test)]
    let test_thread = TestThreadState::capture();
    let outcome = crate::shutdown::spawn_blocking(move || {
        #[cfg(test)]
        let _test_thread = test_thread.install();
        runtime.block_on(handler)
    })
    .await;
    match outcome {
        Ok(result) => result,
        // Do not return panic payloads to the caller; they may contain store data.
        Err(error) if error.is_panic() => {
            Err(ModuleError::Message("route handler panicked".into()))
        }
        Err(error) => Err(ModuleError::Message(format!(
            "route handler did not run to completion: {error}"
        ))),
    }
}

pub(super) async fn handle_control_request(
    frame: Frame,
    writer: &mpsc::Sender<Frame>,
    route_epochs: &mut RouteEpochs,
    catalog_health: &SharedCatalogHealth,
    broca_credentials: &SharedBrocaCredentials,
    quota_cache: &SharedQuotaCache,
    problems: Vec<String>,
) -> Result<(), ModuleError> {
    handle_control_request_with_readiness(
        frame,
        writer,
        route_epochs,
        catalog_health,
        broca_credentials,
        quota_cache,
        None,
        problems,
    )
    .await
}

pub(super) async fn handle_control_request_with_readiness(
    frame: Frame,
    writer: &mpsc::Sender<Frame>,
    route_epochs: &mut RouteEpochs,
    catalog_health: &SharedCatalogHealth,
    broca_credentials: &SharedBrocaCredentials,
    quota_cache: &SharedQuotaCache,
    not_ready: Option<String>,
    // Faults to report in health even while routing can handle requests.
    problems: Vec<String>,
) -> Result<(), ModuleError> {
    let request = match serde_json::from_slice::<ModuleControlRequest>(&frame.body) {
        Ok(request) => request,
        Err(error) => {
            // A newer daemon may send a control shape this module cannot read.
            // Refuse only that request, without losing existing routes or health.
            tracing::warn!(corr = frame.header.corr, error = %error, "refusing undecodable control request");
            return send_route_error(
                writer,
                frame.header.ver,
                0,
                0,
                frame.header.corr,
                "invalid_request",
                &format!("invalid control request: {error}"),
            )
            .await;
        }
    };
    match request {
        ModuleControlRequest::RouteBind {
            route_channel,
            epoch,
            principal,
            scope,
            identity,
            ..
        } => {
            // The daemon puts optional peer keys beside the bind fields. As
            // in the SDK, malformed peer keys confer no peer attestation.
            let (operator_app, own) = match serde_json::from_slice::<
                subc_protocol::peer::RouteBindPeer,
            >(&frame.body)
            {
                Ok(peer) => (
                    peer.operator_app.map(|stamp| stamp.app),
                    peer.caller
                        .is_some_and(|c| c.claim == subc_protocol::peer::CallerClaim::Own),
                ),
                Err(error) => {
                    tracing::warn!(route_channel, epoch, %error, "ignoring malformed route.bind peer keys");
                    (None, false)
                }
            };
            if let Ok(mut map) = route_operator_apps().lock() {
                if let Some(app) = operator_app {
                    map.insert(route_channel, (epoch, app));
                } else {
                    map.remove(&route_channel);
                }
            }
            head_choices::remember_bind(
                route_channel,
                epoch,
                principal.as_ref(),
                scope.is_some(),
                &identity.harness,
                &identity.session,
            );
            if let Ok(mut map) = route_principals().lock() {
                map.insert(
                    route_channel,
                    BoundPrincipal {
                        epoch,
                        label: account_selection::principal_label(principal.as_ref()),
                        own,
                    },
                );
            }
            remember_route_scope(
                route_channel,
                epoch,
                DecisionScope::from_stamp(scope.as_ref()),
            );
            if let Ok(mut map) = ROUTE_SCOPE_AUTHORITY
                .get_or_init(|| Mutex::new(HashMap::new()))
                .lock()
            {
                map.insert(
                    route_channel,
                    (
                        epoch,
                        scope.as_ref().map(|stamp| routing_v1::ScopeAuthority {
                            owner: account_selection::principal_label(Some(&stamp.owner)),
                            reference: stamp.scope_ref.clone(),
                            kind: stamp.kind.clone(),
                            scope_epoch: stamp.scope_epoch,
                            project_id: stamp.project_id.clone(),
                            owner_authorized: stamp.owner_authorized,
                            flow_id: stamp.attributes.flow_id.clone(),
                            run_id: stamp.attributes.run_id.clone(),
                        }),
                    ),
                );
            }
            // The catalog is machine-global, but the wire identity is binding-specific.
            // Install it only after the accepted bind ACK is queued.
            let body = serde_json::to_vec(&ModuleControlResponse::RouteBindAck {})
                .map_err(ModuleError::Json)?;
            let response = Frame::build_with_version(
                frame.header.ver,
                FrameType::Response,
                control_flags(),
                0,
                0,
                frame.header.corr,
                body,
            )
            .map_err(|e| ModuleError::Message(e.to_string()))?;
            send(writer, response).await?;
            route_epochs.insert(route_channel, epoch);
            Ok(())
        }
        ModuleControlRequest::HealthCheck {} => {
            // Unknown Broca reachability and stale quota snapshots can coexist.
            // Unmapped credential IDs remain in metrics without affecting status.
            let (mut report, pricing_ready, trust) = broca_credentials
                .lock()
                .map(|credentials| {
                    (
                        credentials.health_report(now_ms()),
                        credentials.billing_catalog.is_loaded(),
                        Some((
                            Arc::clone(&credentials.catalog_trust),
                            credentials.loaded_trust(),
                        )),
                    )
                })
                .unwrap_or_else(|_| {
                    (
                        BrocaCredentials::default().health_report(now_ms()),
                        false,
                        None,
                    )
                });
            let (trust, trust_detail) = match trust {
                Some((trust, loaded)) => trust.blocking(move |trust| trust.health(&loaded)).await,
                None => (json!({ "state": "unchecked" }), None),
            };
            let broca_metrics = report.metrics.take();
            let (quota_degraded, quota_detail, quota_metrics) = match quota_cache.lock() {
                Ok(cache) => {
                    let (detail, metrics) = quota_health(&cache, now_ms());
                    if cache.quota_module_absent() {
                        (false, Some("no quota module".to_owned()), metrics)
                    } else {
                        (detail.is_some(), detail, metrics)
                    }
                }
                Err(_) => (
                    true,
                    Some("quota cache lock poisoned".to_string()),
                    json!({ "lastError": "cache poisoned" }),
                ),
            };
            let serving = not_ready.is_none();
            let problems = problems.into_iter().map(|problem| (true, Some(problem)));
            for (degrades, detail) in [
                (
                    true,
                    (!pricing_ready).then(|| {
                        "routing pricing not ready: awaiting first billing-plane load".to_string()
                    }),
                ),
                (true, trust_detail.map(str::to_owned)),
                (quota_degraded, quota_detail),
            ]
            .into_iter()
            .chain(problems)
            .chain([(true, not_ready)])
            {
                let Some(detail) = detail else { continue };
                if degrades {
                    report.status = HealthStatus::Degraded;
                }
                report.detail = Some(match report.detail.take() {
                    Some(existing) => format!("{existing}; {detail}"),
                    None => detail,
                });
            }
            let mut catalog = catalog_health
                .lock()
                .map(|health| health.snapshot(now_ms()))
                .unwrap_or_else(
                    |_| json!({ "reach": "never-reached", "lastError": "health lock poisoned" }),
                );
            catalog["trust"] = trust;
            report.metrics = Some(json!({
                // False while routing still starts: requests are held, not handled.
                "serving": serving,
                "pricingReady": pricing_ready,
                "brocaReachability": broca_metrics,
                "fusiformCatalog": catalog,
                "quota": quota_metrics,
                "consumerDeclarations": routing_v1::consumers::health(),
            }));
            let body = serde_json::to_vec(&ModuleControlResponse::from(report))
                .map_err(ModuleError::Json)?;
            let response = Frame::build_with_version(
                frame.header.ver,
                FrameType::Response,
                control_flags(),
                0,
                0,
                frame.header.corr,
                body,
            )
            .map_err(|e| ModuleError::Message(e.to_string()))?;
            send(writer, response).await
        }
    }
}

pub(super) async fn send_pong(
    writer: &mpsc::Sender<Frame>,
    ping: &Frame,
) -> Result<(), ModuleError> {
    let pong = Frame::build_with_version(
        ping.header.ver,
        FrameType::Pong,
        ping.header.flags,
        0,
        0,
        ping.header.corr,
        Vec::new(),
    )
    .map_err(|error| ModuleError::Message(error.to_string()))?;
    send(writer, pong).await
}

/// The method envelope, decoded first so an unknown method reports `unknown_method`
/// regardless of whether the (method-specific) params are present/valid. Only once
/// the method is confirmed do we decode the typed `SelectParams`.
#[derive(Debug, Deserialize)]
pub(super) struct MethodEnvelope {
    pub(super) method: String,
}

#[derive(Debug, Deserialize)]
pub(super) struct MethodParamsBody<P> {
    pub(super) params: P,
}

/// Send a `{ result: { ok: true } }` ack for a successful write op.
pub(super) async fn send_ok(
    writer: &mpsc::Sender<Frame>,
    ver: u8,
    channel: u16,
    epoch: u32,
    corr: u64,
) -> Result<(), ModuleError> {
    let body =
        serde_json::to_vec(&json!({ "result": { "ok": true } })).map_err(ModuleError::Json)?;
    let response = Frame::build_with_version(
        ver,
        FrameType::Response,
        Flags::new(false, Priority::Interactive, false),
        channel,
        epoch,
        corr,
        body,
    )
    .map_err(|e| ModuleError::Message(e.to_string()))?;
    send(writer, response).await
}

pub(super) async fn send_route_error(
    writer: &mpsc::Sender<Frame>,
    ver: u8,
    channel: u16,
    epoch: u32,
    corr: u64,
    code: &str,
    message: &str,
) -> Result<(), ModuleError> {
    send_route_error_body(
        writer,
        ver,
        channel,
        epoch,
        corr,
        ErrorBody {
            code: code.to_string(),
            message: message.to_string(),
            detail: None,
        },
    )
    .await
}

pub(super) async fn send_route_error_body(
    writer: &mpsc::Sender<Frame>,
    ver: u8,
    channel: u16,
    epoch: u32,
    corr: u64,
    mut error: ErrorBody,
) -> Result<(), ModuleError> {
    if error.code == "store_error" {
        error = crate::storage_answers::body(&error.message).unwrap_or(error);
    }
    let body = serde_json::to_vec(&error).map_err(ModuleError::Json)?;
    let frame = Frame::build_with_version(
        ver,
        FrameType::Error,
        Flags::new(false, Priority::Interactive, false),
        channel,
        epoch,
        corr,
        body,
    )
    .map_err(|e| ModuleError::Message(e.to_string()))?;
    send(writer, frame).await
}

/// Send an account-selection reply: a `{"result": ...}` response, or an error
/// frame whose code is the typed refusal code and whose detail repeats that
/// code with the retry time, decision id and per-account exclusions.
pub(super) async fn send_account_reply(
    writer: &mpsc::Sender<Frame>,
    ver: u8,
    channel: u16,
    epoch: u32,
    corr: u64,
    reply: account_selection::OpReply,
) -> Result<(), ModuleError> {
    let (frame_type, body) = match reply {
        account_selection::OpReply::Result(result) => (
            FrameType::Response,
            serde_json::to_vec(&json!({ "result": result })).map_err(ModuleError::Json)?,
        ),
        account_selection::OpReply::Error {
            code,
            message,
            mut detail,
        } => {
            // The allocator's limit name is for the routing/v1 refusal adapter.
            if let Some(detail) = detail.as_mut().and_then(serde_json::Value::as_object_mut) {
                detail.remove("limit_window");
            }
            (
                FrameType::Error,
                serde_json::to_vec(&ErrorBody {
                    code,
                    message,
                    detail,
                })
                .map_err(ModuleError::Json)?,
            )
        }
    };
    let frame = Frame::build_with_version(
        ver,
        frame_type,
        Flags::new(false, Priority::Interactive, false),
        channel,
        epoch,
        corr,
        body,
    )
    .map_err(|e| ModuleError::Message(e.to_string()))?;
    send(writer, frame).await
}

pub(super) async fn send(writer: &mpsc::Sender<Frame>, frame: Frame) -> Result<(), ModuleError> {
    writer
        .send(frame)
        .await
        .map_err(|_| ModuleError::Message("egress channel closed".into()))
}

pub(super) fn control_flags() -> Flags {
    Flags::new(false, Priority::Passive, false)
}
