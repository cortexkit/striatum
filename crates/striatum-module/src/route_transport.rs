//! Frame dispatch and response framing.
//! Keep the wire and runtime handoff separate from the operations it dispatches.

use super::health_report::{Area, Concern};
use super::*;

#[cfg(test)]
use super::test_thread_state::{hold_request, HeldAt};

/// How far a request got on the blocking thread that read its body.
enum Read<T, J> {
    Served(T),
    /// The rest of the work, which has to wait for an earlier request.
    Waits(Arc<crate::request_order::Arrival>, J),
}

/// Returns `Ok(false)` to stop the loop (graceful goodbye / EOF).
pub(super) async fn handle_frame(
    frame: Frame,
    writer: &mpsc::Sender<Frame>,
    quota_cache: &SharedQuotaCache,
    store: &SharedStore,
    routes: &BoundRoutes,
    _min_band: &SharedMinBand,
    config_path: &Path,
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
            routes.release(frame.header.channel, frame.header.epoch);
            Ok(true)
        }
        FrameType::Request if frame.header.channel == 0 => {
            handle_control_request(
                frame,
                writer,
                routes,
                catalog_health,
                broca_credentials,
                quota_cache,
                managed_settings::problem(config_path)
                    .map(|problem| problem.while_serving())
                    .into_iter()
                    .chain(
                        store
                            .failed_write_evidence()
                            .map(|(fault, cause)| storage_answers::while_serving(fault, cause)),
                    )
                    .collect(),
            )
            .await?;
            Ok(true)
        }
        FrameType::Request => {
            // Bind and Goodbye are dispatched on this loop. Capture who asks
            // before either can change the channel while the request is queued.
            let route_epoch = frame.header.epoch;
            let Some(caller) =
                routing_v1::Caller::for_route(routes, frame.header.channel, route_epoch)
            else {
                return Ok(true);
            };
            // Requests about the same admission can arrive on different
            // routes. Only this loop knows which arrived first, before the
            // admission ordering rules can decide which requests must wait.
            let arrival =
                (!caller.is_personal()).then(|| Arc::new(routes.arrive(&caller.principal)));
            // Data-plane request on a route channel. Spawn so a slow selection
            // never head-of-line-blocks another route, and run the handler on
            // the blocking pool because it calls the SQLite store synchronously
            // (see run_route_handler_off_async_workers). Reading frames,
            // forwarding replies and the waits of a settings request stay on
            // this async task.
            let writer = writer.clone();
            let quota_cache = Arc::clone(quota_cache);
            let store = Arc::clone(store);
            let config_path = config_path.to_path_buf();
            let broca_credentials = Arc::clone(broca_credentials);
            let (ver, channel, corr) = (frame.header.ver, frame.header.channel, frame.header.corr);
            let handler = async move {
                answer_route_request(&writer, ver, channel, route_epoch, corr, |reply| {
                    // A settings request comes back from the checks it shares
                    // with every other request. It is then answered from this
                    // task, so that it holds no blocking thread while it waits.
                    let settings_reply = reply.clone();
                    let started = arrival.clone();
                    let read = run_route_handler_off_async_workers(async move {
                        #[cfg(test)]
                        hold_request(HeldAt::Unread, corr);
                        let request = routing_v1::parse_route_body(&frame.body);
                        let op = request
                            .as_ref()
                            .ok()
                            .and_then(|body| body.get("method"))
                            .and_then(serde_json::Value::as_str);
                        let may_start = started.as_ref().is_none_or(|started| {
                            started.read(request.as_ref().unwrap_or(&serde_json::Value::Null))
                        });
                        let started = match started {
                            Some(started) if op != Some(routing_v1::personal_model::OP) => started,
                            _ => {
                                // Neither a personal caller nor this private method may reach
                                // call recording, credential checks or the managed handlers.
                                serve_personal_request(&frame, &reply, op, &caller, &config_path)
                                    .await?;
                                return Ok(Read::Served(None));
                            }
                        };
                        let turn = Arc::clone(&started);
                        let job = Box::pin(async move {
                            // Whoever waits for this request waits for this work, too,
                            // even if the task that answers it is gone.
                            let _started = started;
                            #[cfg(test)]
                            hold_request(HeldAt::Read, corr);
                            let parsed = request.as_ref().unwrap_or(&serde_json::Value::Null);
                            routing_v1::record_call(parsed, &caller, &store)?;
                            let op = parsed["method"].as_str().unwrap_or_default();
                            // A flow-scoped route reaches only the ops in
                            // diagnostics_findings::FLOW_SCOPE_OPS.
                            if let Some(refusal) =
                                diagnostics_findings::flow_route_refusal(op, &caller)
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
                                settings: request_settings::RequestSettings::read(&config_path),
                                broca_credentials: &broca_credentials,
                            };
                            if let Some(refusal) = route_access::refusal(op, parsed, &caller, &deps)
                            {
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
                                catalog_trust::check(op, &parsed["params"], &broca_credentials)
                                    .await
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
                                &deps,
                                &decision,
                            )
                            .await
                            .map(|()| None)
                        });
                        Ok(if may_start {
                            Read::Served(job.await?)
                        } else {
                            Read::Waits(turn, job)
                        })
                    });
                    async move {
                        let checked = match read.await? {
                            Read::Served(checked) => checked,
                            Read::Waits(turn, job) => {
                                // Waiting here holds no blocking thread: enough
                                // waiting requests would otherwise leave none to
                                // the requests that they wait for.
                                turn.turn().await;
                                run_route_handler_off_async_workers(job).await?
                            }
                        };
                        match checked {
                            Some(settings) => settings.serve(&settings_reply).await,
                            None => Ok(()),
                        }
                    }
                })
                .await;
                // Kept until the answer is on its way, so that the answers leave
                // in the order of the requests as well.
                drop(arrival);
            };
            #[cfg(test)]
            let handler = routing_v1::inherit_capabilities(Box::pin(handler));
            tokio::spawn(handler);
            Ok(true)
        }
        _ => Ok(true),
    }
}

async fn serve_personal_request(
    frame: &Frame,
    writer: &mpsc::Sender<Frame>,
    operation: Option<&str>,
    caller: &routing_v1::Caller,
    config_path: &Path,
) -> Result<(), ModuleError> {
    let header = &frame.header;
    let answer = route_access::personal_project(operation, caller)
        .and_then(|project| routing_v1::personal_model::answer(&frame.body, config_path, project));
    match answer {
        Ok(answer) => {
            let body =
                serde_json::to_vec(&json!({ "result": answer })).map_err(ModuleError::Json)?;
            let response = routing_v1::reply_frame(
                header.ver,
                FrameType::Response,
                header.channel,
                header.epoch,
                header.corr,
                body,
            )?;
            send(writer, response).await
        }
        Err(refusal) => {
            send_route_error_body(
                writer,
                header.ver,
                header.channel,
                header.epoch,
                header.corr,
                refusal,
            )
            .await
        }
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
    routes: &BoundRoutes,
    catalog_health: &SharedCatalogHealth,
    broca_credentials: &SharedBrocaCredentials,
    quota_cache: &SharedQuotaCache,
    problems: Vec<Concern>,
) -> Result<(), ModuleError> {
    handle_control_request_with_readiness(
        frame,
        writer,
        routes,
        catalog_health,
        broca_credentials,
        quota_cache,
        None,
        problems,
    )
    .await
}

pub(super) enum NotReady {
    Starting(Concern),
    Damaged(Concern),
}

pub(super) async fn handle_control_request_with_readiness(
    frame: Frame,
    writer: &mpsc::Sender<Frame>,
    routes: &BoundRoutes,
    catalog_health: &SharedCatalogHealth,
    broca_credentials: &SharedBrocaCredentials,
    quota_cache: &SharedQuotaCache,
    not_ready: Option<NotReady>,
    // Faults to report in health even while routing can handle requests.
    problems: Vec<Concern>,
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
            consumer_capabilities,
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
            let mut bound = BoundRoute::new(
                epoch,
                principal.as_ref(),
                own,
                operator_app,
                scope.as_ref(),
                &identity.harness,
            );
            // A runner can roll back while its old catalog entry is still visible.
            // Only the program that opened this channel knows what it can read.
            let capabilities: Vec<_> = consumer_capabilities
                .iter()
                .flatten()
                .map(String::as_str)
                .collect();
            bound.account_final_on_resume =
                capabilities.contains(&cortexkit_role_routing::ACCOUNT_FINAL_ON_RESUME_CONSUMER);
            bound.spend_check_wait =
                cortexkit_role_routing::accepts_spend_check_wait(&capabilities);
            // Media providers ask their own spending owner after admission.
            bound.spending_unsettled =
                cortexkit_role_routing::accepts_spending_unsettled(&capabilities)
                    && !bound
                        .principal
                        .strip_prefix("reserved:")
                        .is_some_and(crate::routing_v1::consumers::is_media_provider);
            bound.reads_causes = capabilities.contains(&"causes/v1");
            bound.reads_open_spend_limit =
                capabilities.contains(&cortexkit_role_budget::OPEN_SPEND_LIMIT_CONSUMER);
            bound.reads_spend_keys_exhausted = capabilities.contains(&"spend-keys-exhausted/v1");
            routes.bind(route_channel, bound);
            Ok(())
        }
        ModuleControlRequest::HealthCheck {} => {
            let elapsed = if not_ready.is_some() {
                std::time::Duration::ZERO
            } else {
                routes.serving_elapsed()
            };
            // Unknown Broca reachability and stale quota snapshots can coexist.
            // Unmapped credential IDs remain in metrics without affecting status.
            let ((mut health, broca_metrics), pricing_ready, trust) = broca_credentials
                .lock()
                .map(|credentials| {
                    (
                        credentials.health_since_start(now_ms(), elapsed),
                        credentials.billing_catalog.is_loaded(),
                        Some((
                            Arc::clone(&credentials.catalog_trust),
                            credentials.loaded_trust(),
                        )),
                    )
                })
                .unwrap_or_else(|_| (broca_credentials::lost_health(), false, None));
            if !pricing_ready {
                // A poisoned lock hides the billing catalog; it doesn't prove
                // the first load is still pending.
                let definition = if trust.is_some() {
                    &causes::common::PRICES_PENDING
                } else {
                    &causes::health::LOGIN_CHECK_FAILED
                };
                let concern = Concern {
                    area: Area::Prices,
                    note: "routing pricing not ready: awaiting first billing-plane load".into(),
                    summary: "AI Model Routing has no prices from the Model Catalog yet; new requests have to wait until they arrive, and it keeps asking by itself.",
                    cause: causes::local_cause(definition, []),
                };
                if trust.is_some() {
                    health.add_pending(concern, elapsed);
                } else {
                    health.add(concern);
                }
            }
            let (trust, distrust, unchecked) = match trust {
                Some((trust, loaded)) => trust.blocking(move |trust| trust.health(&loaded)).await,
                None => (json!({ "state": "unchecked" }), None, false),
            };
            if let Some(concern) = distrust {
                if unchecked {
                    health.add_pending(concern, elapsed);
                } else {
                    health.add(concern);
                }
            }
            let (usage, quota_metrics, usage_pending) = match quota_cache.lock() {
                Ok(cache) => {
                    if cache.quota_module_absent() {
                        health.note("no quota module");
                    }
                    let (usage, metrics) = quota_health(&cache, now_ms());
                    (
                        usage,
                        metrics,
                        cache.refreshed_at_ms == 0 && !cache.available,
                    )
                }
                Err(_) => (
                    Some(quota_cache::lost_quota()),
                    json!({ "lastError": "cache poisoned" }),
                    false,
                ),
            };
            let serving = not_ready.is_none();
            if let Some(concern) = usage {
                if usage_pending {
                    health.add_pending(concern, elapsed);
                } else {
                    health.add(concern);
                }
            }
            for concern in problems {
                health.add(concern);
            }
            match not_ready {
                Some(NotReady::Starting(concern)) => health.add(concern),
                Some(NotReady::Damaged(concern)) => health.fail(concern),
                None => {}
            }
            let mut catalog = catalog_health
                .lock()
                .map(|health| health.snapshot(now_ms()))
                .unwrap_or_else(
                    |_| json!({ "reach": "never-reached", "lastError": "health lock poisoned" }),
                );
            catalog["trust"] = trust;
            let report = health.report(json!({
                // False while routing still starts: requests are held, not handled.
                "serving": serving,
                "pricingReady": pricing_ready,
                "brocaReachability": broca_metrics,
                "fusiformCatalog": catalog,
                "quota": quota_metrics,
                "consumerDeclarations": routing_v1::consumers::health(),
            }));
            let body = serde_json::to_vec(&report).map_err(ModuleError::Json)?;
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
    error: ErrorBody,
) -> Result<(), ModuleError> {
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
            // These display fields belong to the routing/v1 refusal adapter.
            if let Some(detail) = detail.as_mut().and_then(serde_json::Value::as_object_mut) {
                detail.remove("limit_window");
                detail.remove("pool_reset");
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
