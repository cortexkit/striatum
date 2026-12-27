//! Dispatch tests check the control path, binding epochs, and isolation of blocking work.

use super::*;

#[tokio::test]
async fn undecodable_control_request_is_refused_without_stopping_serving() {
    let rig = Rig::new("undecodable-control-request");
    let store = Arc::new(rig.open_store());
    let quota_cache = Arc::new(Mutex::new(QuotaCache::default()));
    let catalog_health = Arc::new(Mutex::new(CatalogReachHealth::new(600_000)));
    let min_band = Arc::new(Mutex::new(None));
    let broca_credentials = empty_broca_credentials();
    let bind = json!({
        "op": "route.bind",
        "route_channel": 317,
        "epoch": 42,
        "target": { "kind": "management_surface", "module_id": DEFAULT_MODULE_ID },
        "identity": {
            "project_root": cortexkit_test_support::scratch_root(),
            "harness": "control-tolerance-test",
            "session": "session-1"
        }
    });
    let mut unknown_scope_field = bind.clone();
    unknown_scope_field["scope"] = json!({
        "owner": { "kind": "reserved", "module_id": "prefrontal" },
        "ref": "head-scope",
        "scope_epoch": 3,
        "kind": "head",
        "owner_authorized": true,
        "attributes": { "unknown_scope_authority": true }
    });

    for undecodable_body in [
        b"{not-json".to_vec(),
        serde_json::to_vec(&json!({ "op": "unknown.control.operation" })).unwrap(),
        serde_json::to_vec(&unknown_scope_field).unwrap(),
    ] {
        let (writer, mut replies) = mpsc::channel(3);
        let routes = BoundRoutes::for_test(317, 41, "unattested");
        // Exercise the same dispatch and continuation decision as the live
        // read loop: a refusal, a valid bind, then a health request.
        for (corr, body) in [
            (11, undecodable_body),
            (12, serde_json::to_vec(&bind).unwrap()),
            (13, br#"{"op":"health.check"}"#.to_vec()),
        ] {
            let frame =
                Frame::build(FrameType::Request, control_flags(), 0, 0, corr, body).unwrap();
            let ver = frame.header.ver;
            assert!(handle_frame(
                frame,
                &writer,
                &quota_cache,
                &store,
                &routes,
                &min_band,
                &rig.dir.join("routing.jsonc"),
                &broca_credentials,
                &catalog_health,
            )
            .await
            .expect("an undecodable control request must not end the frame loop"));
            let reply = replies.try_recv().expect("each request must get a reply");
            assert_eq!(reply.header.ver, ver);
            assert_eq!(reply.header.channel, 0);
            assert_eq!(reply.header.epoch, 0);
            assert_eq!(reply.header.corr, corr);
            match corr {
                11 => {
                    assert_eq!(reply.header.ty, FrameType::Error);
                    let error: ErrorBody = serde_json::from_slice(&reply.body).unwrap();
                    assert_eq!(error.code, "invalid_request");
                    assert!(error.message.starts_with("invalid control request: "));
                    assert_eq!(routes.bound(), [(317, 41)]);
                }
                12 => {
                    assert_eq!(reply.header.ty, FrameType::Response);
                    assert_eq!(
                        serde_json::from_slice::<ModuleControlResponse>(&reply.body).unwrap(),
                        ModuleControlResponse::RouteBindAck {}
                    );
                    assert_eq!(routes.bound(), [(317, 42)]);
                }
                13 => {
                    assert_eq!(reply.header.ty, FrameType::Response);
                    assert!(matches!(
                        serde_json::from_slice::<ModuleControlResponse>(&reply.body).unwrap(),
                        ModuleControlResponse::HealthCheck { .. }
                    ));
                    assert_eq!(routes.bound(), [(317, 42)]);
                }
                _ => unreachable!(),
            }
            assert!(replies.try_recv().is_err(), "only one reply per request");
        }
    }
}

#[tokio::test]
async fn route_bind_replaces_the_epoch_for_a_reused_channel() {
    let (writer, mut replies) = mpsc::channel(2);
    let routes = BoundRoutes::default();
    let catalog_health = Arc::new(Mutex::new(CatalogReachHealth::new(600_000)));

    for (corr, epoch) in [(1, 41), (2, 42)] {
        let body = serde_json::to_vec(&json!({
            "op": "route.bind",
            "route_channel": 7,
            "epoch": epoch,
            "target": { "kind": "management_surface", "module_id": DEFAULT_MODULE_ID },
            "identity": {
                "project_root": cortexkit_test_support::scratch_root(),
                "harness": "epoch-rebind-test",
                "session": "session-1"
            }
        }))
        .unwrap();
        let frame = Frame::build(FrameType::Request, control_flags(), 0, 0, corr, body).unwrap();

        handle_control_request(
            frame,
            &writer,
            &routes,
            &catalog_health,
            &empty_broca_credentials(),
            &Arc::new(Mutex::new(QuotaCache::default())),
            Vec::new(),
        )
        .await
        .unwrap();
        let ack = replies.recv().await.unwrap();
        assert_eq!(ack.header.channel, 0);
        assert_eq!(ack.header.epoch, 0);
        assert_eq!(routes.bound(), [(7, epoch)]);
    }

    routes.release(7, 41);
    assert_eq!(routes.bound(), [(7, 42)]);
    routes.release(7, 42);
    assert!(routes.is_empty());
}

/// Channel numbers are counted per connection, so two connections to the daemon
/// can use the same one for different callers.
#[tokio::test]
async fn sessions_with_the_same_channel_number_do_not_share_a_binding() {
    let rig = Rig::new("two-sessions");
    let store = Arc::new(rig.open_store());
    let quota = Arc::new(Mutex::new(QuotaCache::default()));
    let health = Arc::new(Mutex::new(CatalogReachHealth::new(600_000)));
    let credentials = empty_broca_credentials();
    let min_band = Arc::new(Mutex::new(None));
    let (writer, mut replies) = mpsc::channel(4);
    let sessions = [BoundRoutes::default(), BoundRoutes::default()];
    let principals = [
        json!({"kind":"direct"}),
        json!({"kind":"reserved", "module_id":"broca"}),
    ];
    let mut frames = Vec::new();
    for (session, principal) in sessions.iter().zip(principals) {
        let bind = json!({
            "op":"route.bind", "route_channel":7, "epoch":1,
            "target":{"kind":"management_surface", "module_id":DEFAULT_MODULE_ID},
            "identity":{"project_root":rig.dir, "harness":"test", "session":"1"},
            "principal":principal,
        });
        let body = serde_json::to_vec(&bind).unwrap();
        frames.push((
            session,
            Frame::build(FrameType::Request, control_flags(), 0, 0, 1, body).unwrap(),
        ));
    }
    let goodbye = Frame::build(FrameType::Goodbye, control_flags(), 7, 1, 0, Vec::new()).unwrap();
    let caller = |session| routing_v1::Caller::for_route(session, 7, 1).unwrap();
    let handle = |session, frame| {
        handle_frame(
            frame,
            &writer,
            &quota,
            &store,
            session,
            &min_band,
            &rig.dir,
            &credentials,
            &health,
        )
    };
    for (session, frame) in frames {
        assert!(handle(session, frame).await.unwrap());
        assert_eq!(replies.recv().await.unwrap().header.ty, FrameType::Response);
    }
    let [person, module] = [caller(&sessions[0]), caller(&sessions[1])];
    assert!(person.is_person() && person.principal == "direct");
    assert!(!module.is_person() && module.principal == "reserved:broca");

    assert!(handle(&sessions[1], goodbye).await.unwrap());
    assert!(!module.binding_is_current());
    assert!(
        person.is_person(),
        "the other session's route is still bound"
    );
}

#[tokio::test]
async fn a_queued_frame_keeps_its_attested_flow_after_goodbye() {
    let rig = Rig::new("queued-flow-goodbye");
    let store = Arc::new(rig.open_store());
    let quota = Arc::new(Mutex::new(QuotaCache::default()));
    let health = Arc::new(Mutex::new(CatalogReachHealth::new(600_000)));
    let credentials = empty_broca_credentials();
    let min_band = Arc::new(Mutex::new(None));
    let (writer, mut replies) = mpsc::channel(4);
    let channel = 338;
    let epoch = 1;
    let routes = BoundRoutes::default();
    let flags = Flags::new(false, Priority::Interactive, false);
    let bind = json!({
        "op":"route.bind", "route_channel":channel, "epoch":epoch,
        "target":{"kind":"management_surface", "module_id":DEFAULT_MODULE_ID},
        "identity":{"project_root":rig.dir, "harness":"test", "session":"1"},
        "principal":{"kind":"reserved", "module_id":"broca"},
        "scope":{"owner":{"kind":"reserved", "module_id":"prefrontal"},
            "ref":"routing-flow", "scope_epoch":1, "kind":"head", "owner_authorized":true,
            "attributes":{"flow_id":"routing-watch"}}
    });
    for frame in [
        Frame::build(
            FrameType::Request,
            control_flags(),
            0,
            0,
            1,
            serde_json::to_vec(&bind).unwrap(),
        )
        .unwrap(),
        Frame::build(
            FrameType::Request,
            flags,
            channel,
            epoch,
            2,
            br#"{"method":"route.explain","params":{}}"#.to_vec(),
        )
        .unwrap(),
        Frame::build(FrameType::Goodbye, flags, channel, epoch, 0, Vec::new()).unwrap(),
    ] {
        // Sending one ACK into an empty queue does not yield, so the spawned
        // request first runs after Goodbye on this current-thread runtime.
        assert!(handle_frame(
            frame,
            &writer,
            &quota,
            &store,
            &routes,
            &min_band,
            &rig.dir.join("routing.jsonc"),
            &credentials,
            &health,
        )
        .await
        .unwrap());
    }
    assert!(routes.is_empty());
    assert_eq!(replies.try_recv().unwrap().header.corr, 1);
    let reply = tokio::time::timeout(Duration::from_secs(5), replies.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply.header.corr, 2);
    assert_eq!(
        reply.header.ty,
        FrameType::Error,
        "{}",
        String::from_utf8_lossy(&reply.body)
    );
    let error: ErrorBody = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(error.code, "flow_scope_not_supported");
    let rows = store.routing_call_counts().unwrap().counts;
    assert!(
        rows.iter().any(|row| row.method == "route.explain"
            && row.principal == "reserved:broca"
            && row.calls == 1),
        "{rows:?}"
    );
}

/// Wire tests for failures that used to be dropped without a reply or a log line.
mod select_wire_error_reporting {
    use super::*;
    use rusqlite::OptionalExtension;

    fn rig_sql(rig: &Rig, sql: &str) {
        rusqlite::Connection::open(rig.dir.join("store.db"))
            .unwrap()
            .execute_batch(sql)
            .unwrap();
    }

    fn route_frame(corr: u64, request: serde_json::Value) -> Frame {
        Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            7,
            1,
            corr,
            serde_json::to_vec(&request).unwrap(),
        )
        .unwrap()
    }

    fn error_body(frame: &Frame) -> ErrorBody {
        assert_eq!(frame.header.ty, FrameType::Error);
        serde_json::from_slice(&frame.body).unwrap()
    }

    /// A route request whose handler fails before replying is answered with
    /// `internal_error` through the live frame dispatch, and the failure is
    /// logged. The handler failure here is real: the decision's remembered
    /// serving identity is unreadable when a `completed` outcome reads it.
    #[tokio::test]
    async fn a_route_handler_failing_before_its_reply_answers_internal_error() {
        let rig = Rig::new("route-handler-error-reply");
        let store = Arc::new(rig.open_store());
        let decision_id = "unreadable-identity";
        store
            .seed_preupgrade_decision_for_test(
                &striatum_store::V1Decision {
                    decision_id: decision_id.into(),
                    principal: "reserved:prefrontal".into(),
                    consumer: "mason".into(),
                    allowed_account_class: Default::default(),
                    project_id: None,
                    provider: "p".into(),
                    model: "m".into(),
                    variant: None,
                    runner_module: "broca".into(),
                    affinity: None,
                    created_at_ms: 1,
                    expires_at_ms: 10_000,
                },
                true,
            )
            .unwrap();
        rig_sql(
                &rig,
                &format!(
                    "UPDATE model_route_decisions SET provider_identity_json = '{{' WHERE id = '{decision_id}'"
                ),
            );
        let (writer, mut replies) = mpsc::channel(4);
        let routes = coordination_route();
        take_operator_warnings();
        assert!(handle_frame(
            route_frame(
                55,
                json!({
                    "method": ROUTE_SET_DECISION_OUTCOME_OP,
                    "params": { "decisionID": decision_id, "outcome": "completed" }
                }),
            ),
            &writer,
            &Arc::new(Mutex::new(QuotaCache::default())),
            &store,
            &routes,
            &Arc::new(Mutex::new(None)),
            &rig.dir.join("routing.jsonc"),
            &empty_broca_credentials(),
            &Arc::new(Mutex::new(CatalogReachHealth::new(600_000))),
        )
        .await
        .unwrap());
        let reply = tokio::time::timeout(Duration::from_secs(10), replies.recv())
            .await
            .expect("a failed route handler must still answer its caller")
            .unwrap();
        assert_eq!(
            (reply.header.channel, reply.header.epoch, reply.header.corr),
            (7, 1, 55)
        );
        let error = error_body(&reply);
        assert_eq!(error.code, "internal_error");
        assert!(
            error
                .message
                .starts_with("routing failed before replying: "),
            "{}",
            error.message
        );
        let warnings = take_operator_warnings();
        assert!(
            warnings
                .iter()
                .any(|line| line.contains("route request on channel 7 (corr 55) failed: ")),
            "{warnings:?}"
        );
        assert!(replies.try_recv().is_err(), "exactly one reply");
    }

    fn reply_frame(corr: u64) -> Frame {
        Frame::build(
            FrameType::Response,
            Flags::new(false, Priority::Interactive, false),
            7,
            1,
            corr,
            br#"{"result":{}}"#.to_vec(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn a_panicking_blocking_handler_answers_internal_error() {
        let (writer, mut replies) = mpsc::channel(4);
        answer_route_request(&writer, 1, 7, 1, 64, |_| {
            run_route_handler_off_async_workers(async { panic!("injected handler panic") })
        })
        .await;
        let frame = replies
            .try_recv()
            .expect("a panicking route handler must still answer");
        assert_eq!(
            (frame.header.channel, frame.header.epoch, frame.header.corr),
            (7, 1, 64)
        );
        assert_eq!(error_body(&frame).code, "internal_error");
        assert!(replies.try_recv().is_err(), "exactly one reply");
    }

    /// A handler that already replied gets no second answer when it then
    /// fails; a handler that succeeds has its reply forwarded unchanged.
    #[tokio::test]
    async fn a_handler_failing_after_its_reply_sends_no_second_frame() {
        let (writer, mut replies) = mpsc::channel(4);
        take_operator_warnings();
        answer_route_request(&writer, 1, 7, 1, 61, |reply| async move {
            send(&reply, reply_frame(61)).await?;
            Err(ModuleError::Message("after the reply".into()))
        })
        .await;
        let forwarded = replies.try_recv().unwrap();
        assert_eq!(
            (forwarded.header.ty, forwarded.header.corr),
            (FrameType::Response, 61)
        );
        assert!(replies.try_recv().is_err(), "no second frame");
        let warnings = take_operator_warnings();
        assert!(
            warnings
                .iter()
                .any(|line| line.contains("failed after replying: after the reply")),
            "{warnings:?}"
        );

        answer_route_request(&writer, 1, 7, 1, 62, |reply| async move {
            send(&reply, reply_frame(62)).await
        })
        .await;
        assert_eq!(replies.try_recv().unwrap().header.corr, 62);
        assert!(replies.try_recv().is_err());
        assert!(take_operator_warnings().is_empty());
    }

    /// With the connection gone no reply can be delivered; the failure is
    /// still logged and serving does not stall on the closed writer.
    #[tokio::test]
    async fn a_failure_with_the_connection_closed_is_only_logged() {
        let (writer, replies) = mpsc::channel(4);
        drop(replies);
        take_operator_warnings();
        answer_route_request(&writer, 1, 7, 1, 63, |_reply| async move {
            Err(ModuleError::Message("egress channel closed".into()))
        })
        .await;
        let warnings = take_operator_warnings();
        assert!(
            warnings
                .iter()
                .any(|line| line.contains("(corr 63) failed: egress channel closed")),
            "{warnings:?}"
        );
        assert!(
            warnings
                .iter()
                .any(|line| line.contains("(corr 63) got no failure reply")),
            "{warnings:?}"
        );
    }

    async fn record_cooldown(store: &SharedStore, params: serde_json::Value) -> Frame {
        run_route_wire_request(
            store,
            json!({ "method": ROUTE_RECORD_COOLDOWN_OP, "params": params }),
        )
        .await
    }

    fn stored_pressure(rig: &Rig, route_key: &str) -> Option<Option<f64>> {
        rusqlite::Connection::open(rig.dir.join("store.db"))
            .unwrap()
            .query_row(
                "SELECT quota_pressure FROM model_route_state WHERE route_key = ?1",
                [route_key],
                |row| row.get(0),
            )
            .optional()
            .unwrap()
    }

    #[tokio::test]
    async fn provider_wide_evidence_requires_one_provider_but_not_one_model() {
        for (capacity, accepted) in [("p", true), ("p/other", true), ("q/m", false), ("", false)] {
            let rig = Rig::new("provider-wide-evidence");
            let store = Arc::new(rig.open_store());
            for provider in ["p", "q"] {
                store
                    .upsert_fact(&fact(provider, "sibling"), FactSource::Override)
                    .unwrap();
            }
            let reply = record_cooldown(
                &store,
                json!({
                    "routeKey": "p/m/high", "capacityKey": capacity,
                    "providerWide": true, "cooldownUntil": 1.0e15, "quotaPressure": 0.6,
                }),
            )
            .await;
            if accepted {
                assert_eq!(reply.header.ty, FrameType::Response);
                assert_eq!(stored_pressure(&rig, "p/sibling"), Some(Some(0.6)));
                assert!(store.get_provider_cooldown("p").unwrap().is_some());
            } else {
                assert_eq!(error_body(&reply).code, "invalid_request");
                assert!(store.get_provider_cooldown("p").unwrap().is_none());
                assert_eq!(stored_pressure(&rig, "p/sibling").flatten(), None);
            }
            assert_eq!(stored_pressure(&rig, "q/sibling").flatten(), None);
            assert!(store.get_provider_cooldown("q").unwrap().is_none());
        }
    }

    /// A route-scoped cooldown names its own capacity and a 0..=1 pressure;
    /// anything else is refused before it reaches the store.
    #[tokio::test]
    async fn record_cooldown_refuses_a_foreign_capacity_and_out_of_range_pressure() {
        let rig = Rig::new("record-cooldown-validation");
        let store = Arc::new(rig.open_store());
        for (route_key, capacity_key, pressure) in [
            ("p/m/high", "q/m", 0.5),
            ("p/m-long/high", "p/m", 0.5),
            ("p/m/high", "", 0.5),
            ("p/m/high", "p/m", 1.5),
            ("p/m/high", "p/m", -0.1),
        ] {
            let reply = record_cooldown(
                &store,
                json!({
                    "routeKey": route_key,
                    "capacityKey": capacity_key,
                    "cooldownUntil": 1.0e15,
                    "quotaPressure": pressure,
                }),
            )
            .await;
            let error = error_body(&reply);
            assert_eq!(
                error.code, "invalid_request",
                "{route_key} {capacity_key} {pressure}: {}",
                error.message
            );
            assert_eq!(stored_pressure(&rig, route_key), None, "{route_key}");
        }
        // Pressure out of range is refused on a provider-wide write too.
        let reply = record_cooldown(
            &store,
            json!({
                "routeKey": "p/m/high",
                "capacityKey": "p/m",
                "providerWide": true,
                "cooldownUntil": 1.0e15,
                "quotaPressure": 2.0,
            }),
        )
        .await;
        assert_eq!(error_body(&reply).code, "invalid_request");
        assert_eq!(stored_pressure(&rig, "p/m/high"), None);

        // The same route with its own capacity and an in-range pressure is
        // stored, for a variant route and for a variantless one.
        for (route_key, capacity_key) in [("p/m/high", "p/m"), ("p/m", "p/m")] {
            let reply = record_cooldown(
                &store,
                json!({
                    "routeKey": route_key,
                    "capacityKey": capacity_key,
                    "cooldownUntil": 1.0e15,
                    "quotaPressure": 0.4,
                }),
            )
            .await;
            assert_eq!(reply.header.ty, FrameType::Response, "{route_key}");
            assert_eq!(stored_pressure(&rig, route_key), Some(Some(0.4)));
        }
    }
}

/// Bind channel 7 to Agent Coordination, the only module that may still report
/// through the older operations.
fn coordination_route() -> BoundRoutes {
    BoundRoutes::for_test(7, 1, "reserved:prefrontal")
}

/// Route handlers call the SQLite store synchronously. While one handler's
/// store write waits on another connection's write lock, the rest of the
/// runtime must keep running.
mod route_handler_isolation {
    use super::*;
    use rusqlite::OptionalExtension;

    struct StoreContention {
        waiting: tokio::sync::oneshot::Sender<()>,
        released: std::sync::mpsc::Receiver<()>,
    }

    static STORE_CONTENTION: Mutex<Option<StoreContention>> = Mutex::new(None);

    fn wait_for_lock_release(_attempt: i32) -> bool {
        let Some(contention) = STORE_CONTENTION.lock().unwrap().take() else {
            return false;
        };
        contention.waiting.send(()).is_ok() && contention.released.recv().is_ok()
    }

    /// On a current-thread runtime, a handler run on the runtime's only
    /// thread would stall every other task until its store call returned.
    /// Progress is shown by message order: the other task answers while the
    /// lock is still held, and the handler can only finish after release.
    #[tokio::test(flavor = "current_thread")]
    async fn a_route_handler_waiting_on_the_store_does_not_stall_other_tasks() {
        let rig = Rig::new("route-handler-store-wait");
        let store = Arc::new(rig.open_store());
        let db = rig.dir.join("store.db");
        // Observe actual SQLite contention, then keep the handler waiting
        // until COMMIT regardless of how long the async runtime is delayed.
        // The production busy timeout must not race the test's lock release.
        let (waiting, waited) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        *STORE_CONTENTION.lock().unwrap() = Some(StoreContention { waiting, released });
        store
            .set_busy_handler_for_test(Some(wait_for_lock_release))
            .unwrap();
        // A second connection holds the database's write lock, so the
        // handler's cooldown write waits inside the store call.
        let lock_holder = rusqlite::Connection::open(&db).unwrap();
        lock_holder.execute_batch("BEGIN EXCLUSIVE").unwrap();

        let (writer, mut replies) = mpsc::channel(4);
        let routes = coordination_route();
        let request = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            7,
            1,
            71,
            serde_json::to_vec(&json!({
                "method": ROUTE_RECORD_COOLDOWN_OP,
                "params": {
                    "routeKey": "p/m",
                    "capacityKey": "p/m",
                    "cooldownUntil": 1.0e15,
                    "quotaPressure": 0.4,
                }
            }))
            .unwrap(),
        )
        .unwrap();
        assert!(handle_frame(
            request,
            &writer,
            &Arc::new(Mutex::new(QuotaCache::default())),
            &store,
            &routes,
            &Arc::new(Mutex::new(None)),
            &rig.dir.join("routing.jsonc"),
            &empty_broca_credentials(),
            &Arc::new(Mutex::new(CatalogReachHealth::new(600_000))),
        )
        .await
        .unwrap());

        tokio::select! {
            waiting = waited => waiting.expect("the handler reaches SQLite's busy wait"),
            reply = replies.recv() => panic!(
                "the handler must wait for the writer, not answer early: {}",
                String::from_utf8_lossy(&reply.unwrap().body)
            ),
        }

        // Only start the ping once the handler is inside the store call.
        // Another task on the same runtime must still be able to answer.
        let (ping, pinged) = tokio::sync::oneshot::channel::<()>();
        let (pong, ponged) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            pinged.await.unwrap();
            pong.send(()).unwrap();
        });
        ping.send(()).unwrap();
        ponged
            .await
            .expect("the other task answers while the handler waits on the store");
        assert!(
            replies.try_recv().is_err(),
            "the handler cannot have finished while the write lock is held"
        );

        lock_holder.execute_batch("COMMIT").unwrap();
        release.send(()).unwrap();
        let reply = replies.recv().await.unwrap();
        assert_eq!(
            (reply.header.ty, reply.header.corr),
            (FrameType::Response, 71),
            "{}",
            String::from_utf8_lossy(&reply.body)
        );
        let pressure: Option<Option<f64>> = rusqlite::Connection::open(&db)
            .unwrap()
            .query_row(
                "SELECT quota_pressure FROM model_route_state WHERE route_key = 'p/m'",
                [],
                |row| row.get(0),
            )
            .optional()
            .unwrap();
        assert_eq!(
            pressure,
            Some(Some(0.4)),
            "the write lands once the lock is free"
        );
    }
}
