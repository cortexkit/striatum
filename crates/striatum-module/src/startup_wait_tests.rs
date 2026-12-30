use super::*;
use crate::health_report::tests::assert_paired;
use crate::storage_answers::StoreFailure;
use cortexkit_role_routing::refusals::{retry_class, RetryClass};
use cortexkit_test_support::ScratchDir;
use serde_json::json;
use striatum_core::{RouteStateStoreError, StoreErrorKind};
use subc_protocol::claim::{Claim, ClaimMintReply, ClaimMintRequest, ClaimPurpose};
use subc_transport::write_frame;
use tokio::{
    io::{AsyncWriteExt, DuplexStream},
    sync::oneshot,
    task::JoinHandle,
    time::advance,
};

const CHANNEL: u16 = 427;
/// Smaller than a frame header. A completed write therefore proves that routing
/// read everything except at most this many bytes.
const WIRE_BYTES: usize = 8;

/// The service's side of one start. The test decides when the load ends and when
/// the background loops have started.
struct Service {
    wire: DuplexStream,
    replies: mpsc::Receiver<Frame>,
    loaded: Option<oneshot::Sender<()>>,
    started: Option<oneshot::Sender<()>>,
    start: JoinHandle<Result<Option<Ready<'static, DuplexStream>>, ModuleError>>,
    scratch: ScratchDir,
}

impl Service {
    /// Run the steps `module_loop` runs, in its order.
    fn new(managed: bool) -> Self {
        let scratch = ScratchDir::new("startup-wait");
        let (settings, connection) = (
            scratch.join("routing.jsonc"),
            scratch.join("connection.json"),
        );
        let (wire, reader) = tokio::io::duplex(WIRE_BYTES);
        let (writer, replies) = mpsc::channel(16);
        let (loaded, load) = oneshot::channel::<()>();
        let (started, background) = oneshot::channel::<()>();
        let start = tokio::spawn(async move {
            let health = Arc::new(Mutex::new(crate::CatalogReachHealth::new(60_000)));
            let quota = Arc::new(Mutex::new(crate::QuotaCache::default()));
            let mut wait = StartupWait::new(reader, &writer, None, managed, &health, &quota);
            let Some(loaded) = wait.until(load, None).await? else {
                return Ok(None);
            };
            loaded.unwrap();
            let mut session = managed.then(|| {
                Session::start(
                    "striatum",
                    &settings,
                    &connection,
                    crate::PROTOCOL_VERSION,
                    &writer,
                    true,
                    Default::default(),
                )
                .unwrap()
            });
            if let Some(session) = &mut session {
                if !wait.until_settings(session).await? {
                    return Ok(None);
                }
            }
            let Some(started) = wait.until(background, session.as_ref()).await? else {
                return Ok(None);
            };
            started.unwrap();
            Ok(Some(wait.finish()))
        });
        Self {
            wire,
            replies,
            loaded: Some(loaded),
            started: Some(started),
            start,
            scratch,
        }
    }

    fn finish_load(&mut self) {
        self.loaded.take().unwrap().send(()).unwrap();
    }

    fn finish_background(&mut self) {
        self.started.take().unwrap().send(()).unwrap();
    }

    async fn ended(&mut self) -> Option<Ready<'static, DuplexStream>> {
        within(&mut self.start).await.unwrap().unwrap()
    }

    async fn send(&mut self, ty: FrameType, channel: u16, epoch: u32, corr: u64, body: Value) {
        let frame = frame(ty, channel, epoch, corr, &body);
        within(write_frame(&mut self.wire, &frame)).await.unwrap();
    }

    async fn recv(&mut self) -> Frame {
        within(self.replies.recv()).await.expect("routing closed")
    }

    async fn bind(&mut self, channel: u16, epoch: u32) {
        let project_root = self.scratch.path().to_owned();
        self.send(
            FrameType::Request,
            0,
            0,
            70,
            json!({"op":"route.bind", "route_channel":channel, "epoch":epoch,
                "target":{"kind":"management_surface", "module_id":"striatum"},
                "identity":{"project_root":project_root, "harness":"test", "session":"start"}
            }),
        )
        .await;
        let ack = self.recv().await;
        assert_eq!((ack.header.ty, ack.header.corr), (FrameType::Response, 70));
    }

    async fn ping(&mut self) {
        self.send(FrameType::Ping, 0, 0, 71, Value::Null).await;
        let pong = self.recv().await;
        assert_eq!((pong.header.ty, pong.header.corr), (FrameType::Pong, 71));
    }

    async fn health(&mut self) -> Value {
        self.send(FrameType::Request, 0, 0, 72, json!({"op":"health.check"}))
            .await;
        let reply = self.recv().await;
        assert_eq!(
            (reply.header.ty, reply.header.corr),
            (FrameType::Response, 72)
        );
        body(&reply)
    }

    async fn assert_loading(&mut self) {
        let health = self.health().await;
        assert_eq!(health["metrics"]["serving"], false, "{health}");
        assert_eq!(health["status"], "degraded", "{health}");
        assert!(
            health["detail"]
                .as_str()
                .unwrap()
                .contains("loading routing's saved state"),
            "{health}"
        );
    }

    async fn account_for(&mut self, channel: u16, epoch: u32, corr: u64) {
        self.send(FrameType::Request, channel, epoch, corr, account_for())
            .await;
    }

    async fn request(&mut self, op: &str) -> Frame {
        let request = self.recv().await;
        assert_eq!(request.header.ty, FrameType::Request);
        assert_eq!(body(&request)["op"], op);
        request
    }

    async fn reply(&mut self, request: &Frame, body: Value) {
        let corr = request.header.corr;
        self.send(FrameType::Response, 0, 0, corr, body).await;
    }

    async fn approve(&mut self, get: &Frame) {
        self.reply(
            get,
            json!({"op":"config.get", "active":{
                "generation":4, "effective":{}, "sources":{}, "layers":[], "status":"active"
            }, "pending":null}),
        )
        .await;
    }
}

/// A deadline only against a hang.
async fn within<T>(work: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(60), work)
        .await
        .expect("the start hangs")
}

fn frame(ty: FrameType, channel: u16, epoch: u32, corr: u64, body: &Value) -> Frame {
    let bytes = if body.is_null() {
        Vec::new()
    } else {
        serde_json::to_vec(body).unwrap()
    };
    Frame::build(ty, crate::control_flags(), channel, epoch, corr, bytes).unwrap()
}

fn body(frame: &Frame) -> Value {
    let reply = serde_json::from_slice(&frame.body).unwrap();
    crate::causes::coverage_tests::record_document(&reply);
    reply
}

fn account_for() -> Value {
    json!({"method":"route.account_for", "params":{
        "provider":"deepseek", "model":"model", "conversation_key":"conversation",
        "admission_id":"admission", "decision_id":"decision",
        "candidates":{"view_digest":"view", "accounts":[{"account_id":"candidate", "credential_id":"key"}]}
    }})
}

fn review_request() -> Value {
    serde_json::from_str(include_str!(
        "../tests/fixtures/config_gate/config_review_request.json"
    ))
    .unwrap()
}

#[tokio::test(start_paused = true)]
async fn an_echo_does_not_change_the_startup_refusal_or_its_typed_causes() {
    let mut service = Service::new(false);
    service.bind(CHANNEL, 1).await;
    for caller_bearing in [false, true] {
        let mut request = account_for();
        if caller_bearing {
            request["params"]["caller"] = json!({"runner":"fixture-runner"});
        }
        service
            .send(FrameType::Request, CHANNEL, 1, 200, request.clone())
            .await;
        request["params"]["choice"] = json!("fixture-echo");
        service
            .send(FrameType::Request, CHANNEL, 1, 201, request)
            .await;
        service.ping().await;
        advance(STARTUP_HOLD_TIME + Duration::from_millis(1)).await;
        let original = service.recv().await;
        let repeated = service.recv().await;
        assert_eq!(
            (original.header.ty, original.header.corr),
            (FrameType::Error, 200)
        );
        assert_eq!(
            (repeated.header.ty, repeated.header.corr),
            (FrameType::Error, 201)
        );
        let reply = body(&original);
        assert_eq!(reply["code"], "account_selection_unavailable", "{reply}");
        assert_eq!(
            reply["detail"]["causes"],
            json!([{"code":"loading_data", "group":"wait"}]),
            "{reply}"
        );
        assert_eq!(body(&repeated), reply);
    }
    service.finish_load();
    service.finish_background();
    assert!(service.ended().await.unwrap().held.is_empty());
}

fn corrs(ready: &Ready<'_, DuplexStream>) -> Vec<u64> {
    ready.held.iter().map(|frame| frame.header.corr).collect()
}

#[tokio::test(start_paused = true)]
async fn the_service_is_answered_during_the_load_and_requests_wait_for_its_end() {
    let mut service = Service::new(false);
    service.bind(CHANNEL, 1).await;
    service.bind(CHANNEL + 1, 1).await;
    service.bind(CHANNEL + 2, 1).await;
    for (channel, corr) in [(CHANNEL, 200), (CHANNEL + 1, 201), (CHANNEL + 2, 202)] {
        service.account_for(channel, 1, corr).await;
    }
    // The callers of these two are gone.
    service
        .send(FrameType::Goodbye, CHANNEL + 1, 1, 0, Value::Null)
        .await;
    service.bind(CHANNEL + 2, 2).await;
    service.account_for(CHANNEL + 2, 2, 203).await;
    service.ping().await;
    service.assert_loading().await;
    assert!(!service.start.is_finished());

    service.finish_load();
    // Starting the loops is part of the same wait.
    service.assert_loading().await;
    service.bind(CHANNEL + 3, 1).await;
    service.account_for(CHANNEL + 3, 1, 204).await;
    service.ping().await;
    service.finish_background();

    let ready = service.ended().await.unwrap();
    assert_eq!(corrs(&ready), [200, 203, 204]);
    assert_eq!(
        ready.routes.bound(),
        [(CHANNEL, 1), (CHANNEL + 2, 2), (CHANNEL + 3, 1)]
    );
    // Nothing but the answers read above was sent, so no request was refused.
    assert!(service.replies.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn a_person_hears_what_the_start_waits_for() {
    async fn assert_says(service: &mut Service, expected: &str) -> Value {
        let health = service.health().await;
        let summary = health["summary"].as_str().unwrap();
        crate::health_report::tests::assert_for_a_person(summary);
        assert!(summary.contains(expected), "{summary}");
        health
    }
    let mut service = Service::new(true);
    assert_paired(
        "health-loading-data",
        &assert_says(&mut service, "loads its saved data").await,
        r#"[{"code":"loading_data","group":"wait"},{"code":"logins_loading","group":"wait"},{"code":"prices_pending","group":"wait"}]"#,
    );
    service.finish_load();
    let declare = service.request("config.declare").await;
    assert_paired(
        "health-loading-settings",
        &assert_says(&mut service, "waits for its settings").await,
        r#"[{"code":"loading_settings","group":"wait"},{"code":"logins_loading","group":"wait"},{"code":"prices_pending","group":"wait"}]"#,
    );
    service
        .reply(&declare, json!({"op":"config.declare"}))
        .await;
    service.request("config.get").await;
    let settings = service.scratch.join("routing.jsonc");
    let withheld = Problem::Withheld {
        reason: "not approved yet".into(),
    };
    crate::managed_settings::set_problem(&settings, Some(withheld));
    assert_paired(
        "health-startup-settings-withheld",
        &assert_says(&mut service, "doesn't give it its settings").await,
        r#"[{"code":"settings_not_delivered","group":"connection","values":{"previous":"none"}},{"code":"logins_loading","group":"wait"},{"code":"prices_pending","group":"wait"}]"#,
    );
    crate::managed_settings::set_problem(
        &settings,
        Some(Problem::rejected(
            &settings,
            &["synthetic invalid settings".into()],
        )),
    );
    assert_paired(
        "health-startup-settings-invalid",
        &assert_says(&mut service, "can't use its settings").await,
        r#"[{"code":"settings_invalid","group":"settings","values":{"previous":"none"}},{"code":"logins_loading","group":"wait"},{"code":"prices_pending","group":"wait"}]"#,
    );
    crate::managed_settings::set_problem(&settings, None);

    let full = WaitingFor::State(Some(StartupStorageFault {
        fault: StorageFault::DiskFull,
        cause: None,
    }))
    .concern();
    assert!(full.summary.starts_with("The disk is full"), "{full:?}");
}

#[tokio::test(start_paused = true)]
async fn a_request_keeps_its_deadline_through_every_step_of_the_start() {
    let mut service = Service::new(true);
    service.bind(CHANNEL, 1).await;
    service.account_for(CHANNEL, 1, 200).await;
    let explain = json!({"method":"route.explain", "params":{"decisionID":"absent"}});
    service
        .send(FrameType::Request, CHANNEL, 1, 201, explain)
        .await;
    service.ping().await;

    advance(Duration::from_secs(1)).await;
    service.finish_load();
    let declare = service.request("config.declare").await;
    service
        .reply(&declare, json!({"op":"config.declare"}))
        .await;
    let get = service.request("config.get").await;
    advance(Duration::from_secs(1)).await;
    service.approve(&get).await;
    // The settings apply on a blocking thread. Routing reports the load again
    // once it is in the last step.
    while !service.health().await["detail"]
        .as_str()
        .unwrap()
        .contains("loading routing's saved state")
    {
        tokio::task::yield_now().await;
    }

    advance(Duration::from_millis(999)).await;
    service.ping().await;
    advance(Duration::from_millis(2)).await;
    let refused = service.recv().await;
    assert_eq!(
        (
            refused.header.ty,
            refused.header.channel,
            refused.header.epoch,
            refused.header.corr
        ),
        (FrameType::Error, CHANNEL, 1, 200)
    );
    use crate::causes::common::tests::{entry, paired};
    let refusal = paired(
        "startup-account",
        body(&refused),
        json!([entry("loading_data", "wait")]),
        false,
    );
    assert_eq!(
        refusal["message"],
        "Routing is loading its saved state; retry shortly."
    );
    assert_eq!(refusal["code"], "account_selection_unavailable");
    assert_eq!(
        refusal["detail"],
        json!({
            "code":"account_selection_unavailable", "retry_after_s":1, "retry_after_ms":1000,
            "cause":"state_not_loaded", "decision_id":"decision",
            "exclusions":[{"account_id":"candidate",
                "reason":"routing just started and is still loading its saved state"}]
        })
    );
    assert_eq!(
        retry_class("account_selection_unavailable", &refusal["detail"]),
        RetryClass::Transient
    );
    let refused = service.recv().await;
    assert_eq!(
        (refused.header.ty, refused.header.corr),
        (FrameType::Error, 201)
    );
    assert_eq!(
        body(&refused),
        json!({
            "code":"routing_not_ready", "message":"loading routing's saved state; retry shortly",
            "detail":{"retryable":true, "retry_after_ms":1000, "cause":"state_not_loaded"}
        })
    );

    service.finish_background();
    assert!(service.ended().await.unwrap().held.is_empty());
}

#[tokio::test(start_paused = true)]
async fn startup_settings_wait_and_two_problems_keep_distinct_remedies() {
    use crate::causes::common::tests::paired;
    let mut service = Service::new(true);
    service.finish_load();
    let declare = service.request("config.declare").await;
    service
        .reply(&declare, json!({"op":"config.declare"}))
        .await;
    service.request("config.get").await;
    service.bind(CHANNEL, 1).await;
    let path = service.scratch.join("routing.jsonc");
    for (problem, expected, message, retry_after_ms, legacy) in [
        (None, json!([{"code":"loading_settings","group":"wait"}]), "waiting for the daemon's settings view; retry shortly", 1000, None),
        (Some(Problem::rejected(&path, &["invalid value".into()])), json!([{"code":"settings_invalid","group":"settings","values":{"previous":"none"}}]),
            "Routing can't use its settings: invalid value. It starts by itself once they are corrected in routing.jsonc.", 5000, Some("settings_not_usable")),
        (Some(Problem::Withheld { reason: "not ready".into() }), json!([{"code":"settings_not_delivered","group":"connection","values":{"previous":"none"}}]),
            "Routing is waiting for its settings: not ready. `ck config status` shows more.", 5000, Some("settings_not_usable")),
    ] {
        crate::managed_settings::set_problem(&path, problem);
        service.send(FrameType::Request, CHANNEL, 1, 200,
            json!({"method":"route.select","params":{"consumer":"fixture","requirements":{"iq":0}}})).await;
        let response = service.recv().await;
        assert_eq!(response.header.ty, FrameType::Error);
        let old = paired("startup-settings", body(&response), expected, false);
        let mut detail = json!({"retryable":true,"retry_after_ms":retry_after_ms});
        if let Some(legacy) = legacy {
            detail["cause"] = json!(legacy);
        }
        assert_eq!(old, json!({"code":"routing_not_ready","message":message,"detail":detail}));
    }
    crate::managed_settings::set_problem(&path, None);
    service.send(FrameType::Goodbye, 0, 0, 0, Value::Null).await;
    assert!(service.ended().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn a_malformed_account_request_during_startup_keeps_the_old_reply() {
    let mut service = Service::new(false);
    service.bind(CHANNEL, 1).await;
    service
        .send(
            FrameType::Request,
            CHANNEL,
            1,
            200,
            json!({"method":"route.account_for","params":{"provider":42}}),
        )
        .await;
    let response = service.recv().await;
    assert_eq!(response.header.ty, FrameType::Error);
    assert_eq!(
        body(&response),
        json!({
            "code":"account_selection_unavailable", "message":"Routing is loading its saved state; retry shortly.",
            "detail":{"code":"account_selection_unavailable", "retry_after_s":1, "retry_after_ms":1000,
                "cause":"state_not_loaded", "decision_id":null, "exclusions":[]}
        })
    );
    service.send(FrameType::Goodbye, 0, 0, 0, Value::Null).await;
    assert!(service.ended().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn a_frame_read_halfway_when_the_start_ends_stays_whole() {
    let mut service = Service::new(false);
    service.bind(CHANNEL, 1).await;
    let mut bytes = Vec::new();
    let sent = frame(FrameType::Request, CHANNEL, 1, 200, &account_for());
    write_frame(&mut bytes, &sent).await.unwrap();
    let (first, rest) = bytes.split_at(bytes.len() / 2);
    assert!(first.len() > 4 * WIRE_BYTES, "the header must be read");
    within(service.wire.write_all(first)).await.unwrap();

    service.finish_load();
    service.finish_background();
    let ready = service.ended().await.unwrap();
    assert!(ready.held.is_empty());
    let (written, (_, read)) =
        within(async { tokio::join!(service.wire.write_all(rest), ready.next) }).await;
    written.unwrap();
    let read = read.unwrap().unwrap();
    assert_eq!((read.header, read.body), (sent.header, sent.body));
}

#[tokio::test(start_paused = true)]
async fn settings_frames_from_before_the_session_reach_it() {
    let mut service = Service::new(true);
    let review = review_request();
    service
        .send(FrameType::Request, 0, 0, 90, review.clone())
        .await;
    service
        .send(
            FrameType::Push,
            0,
            0,
            0,
            json!({"op":"config.changed", "generation":4, "fields":[]}),
        )
        .await;
    // Both frames were read, and neither was refused or answered.
    service.ping().await;

    service.finish_load();
    let (mut declare, mut reviewed) = (None, None);
    while declare.is_none() || reviewed.is_none() {
        let sent = service.recv().await;
        if sent.header.corr == 90 {
            reviewed = Some(sent);
        } else {
            declare = Some(sent);
        }
    }
    let reviewed = reviewed.unwrap();
    assert_eq!(reviewed.header.ty, FrameType::Response);
    assert_eq!(body(&reviewed)["op"], "config.review");
    let declare = declare.unwrap();
    assert_eq!(body(&declare)["op"], "config.declare");
    service
        .reply(&declare, json!({"op":"config.declare"}))
        .await;
    let first = service.request("config.get").await;
    service.approve(&first).await;
    // The early change notice asks for the settings once more, and the session
    // still gets its frames while the background loops start.
    let second = service.request("config.get").await;
    assert_ne!(first.header.corr, second.header.corr);
    service.approve(&second).await;
    service.send(FrameType::Request, 0, 0, 91, review).await;
    assert_eq!(service.recv().await.header.corr, 91);
    service.finish_background();
    assert!(service.ended().await.is_some());
}

#[tokio::test(start_paused = true)]
async fn without_managed_settings_a_review_is_refused_at_once() {
    let mut service = Service::new(false);
    let review = review_request();
    service.send(FrameType::Request, 0, 0, 90, review).await;
    let refused = service.recv().await;
    assert_eq!(
        (refused.header.ty, refused.header.corr),
        (FrameType::Error, 90)
    );
    assert_eq!(body(&refused)["code"], "invalid_request");
}

#[tokio::test(start_paused = true)]
async fn a_goodbye_or_a_closed_connection_ends_the_wait_without_the_load() {
    for goodbye in [true, false] {
        for step in ["load", "settings", "background loops"] {
            let mut service = Service::new(true);
            service.bind(CHANNEL, 1).await;
            service.account_for(CHANNEL, 1, 200).await;
            if step != "load" {
                service.finish_load();
                let declare = service.request("config.declare").await;
                service
                    .reply(&declare, json!({"op":"config.declare"}))
                    .await;
                let get = service.request("config.get").await;
                if step == "background loops" {
                    service.approve(&get).await;
                    while !service.health().await["detail"]
                        .as_str()
                        .unwrap()
                        .contains("loading routing's saved state")
                    {
                        tokio::task::yield_now().await;
                    }
                }
            }
            if goodbye {
                service.send(FrameType::Goodbye, 0, 0, 0, Value::Null).await;
                assert!(service.ended().await.is_none(), "{step}");
            } else {
                service.wire.shutdown().await.unwrap();
                let error = within(&mut service.start).await.unwrap().err();
                let error = error.expect("only a goodbye is a wish to stop").to_string();
                assert!(error.contains("without a goodbye"), "{step}: {error}");
            }
            if step == "load" {
                assert!(service.loaded.unwrap().is_closed(), "the load is let go");
            }
        }
    }
}

/// A step may itself need a frame, such as the reply to a claim for a new
/// connection. It must not wait for a frame that only its end would let in.
#[tokio::test(start_paused = true)]
async fn a_step_that_needs_a_claim_gets_its_reply() {
    let (mut wire, reader) = tokio::io::duplex(WIRE_BYTES);
    let (writer, mut replies) = mpsc::channel(16);
    let start = tokio::spawn(async move {
        let health = Arc::new(Mutex::new(crate::CatalogReachHealth::new(60_000)));
        let quota = Arc::new(Mutex::new(crate::QuotaCache::default()));
        let (claims, minter) = ClaimSession::for_test(&writer, crate::PROTOCOL_VERSION);
        let mut wait = StartupWait::new(reader, &writer, Some(&claims), true, &health, &quota);
        let mint = minter.mint(ClaimMintRequest::new(ClaimPurpose::SelfConnection));
        wait.until(mint, None)
            .await
            .unwrap()
            .expect("the connection stayed open")
            .unwrap()
            .claim
            .expose_secret()
            .to_owned()
    });
    let mint = within(replies.recv()).await.unwrap();
    assert_eq!(mint.header.ty, FrameType::Request);
    // Sixteen zero bytes, in the encoding of a claim.
    let token = "A".repeat(22);
    let reply = serde_json::to_value(ClaimMintReply::new(Claim::new(token.clone()), 0)).unwrap();
    let reply = frame(FrameType::Response, 0, 0, mint.header.corr, &reply);
    within(write_frame(&mut wire, &reply)).await.unwrap();
    assert_eq!(within(start).await.unwrap(), token);
}

/// Every attempt at the load, as the test wants it to end.
struct FailingStart {
    wire: DuplexStream,
    replies: mpsc::Receiver<Frame>,
    attempts: mpsc::UnboundedReceiver<(Instant, oneshot::Sender<Result<(), ModuleError>>)>,
    start: JoinHandle<Result<Option<()>, ModuleError>>,
}

impl FailingStart {
    fn new() -> Self {
        let (wire, reader) = tokio::io::duplex(4096);
        let (writer, replies) = mpsc::channel(16);
        let (tried, attempts) = mpsc::unbounded_channel();
        let start = tokio::spawn(async move {
            let health = Arc::new(Mutex::new(crate::CatalogReachHealth::new(60_000)));
            let quota = Arc::new(Mutex::new(crate::QuotaCache::default()));
            let mut wait = StartupWait::new(reader, &writer, None, false, &health, &quota);
            wait.until_storage_works(None, || {
                let (end, ended) = oneshot::channel();
                tried.send((Instant::now(), end)).unwrap();
                async { ended.await.unwrap() }
            })
            .await
        });
        Self {
            wire,
            replies,
            attempts,
            start,
        }
    }

    async fn fail(&mut self, kind: StoreErrorKind, text: &str) -> Instant {
        self.fail_with(RouteStateStoreError::new(kind, text)).await
    }

    async fn fail_with(&mut self, error: RouteStateStoreError) -> Instant {
        let (at, end) = within(self.attempts.recv()).await.unwrap();
        let failure = StoreFailure::from(error).within("open route-state store");
        end.send(Err(ModuleError::Store(failure))).unwrap();
        at
    }

    async fn ask(&mut self, channel: u16, corr: u64, request: Value) -> Value {
        let epoch = u32::from(channel != 0);
        self.send(&frame(FrameType::Request, channel, epoch, corr, &request))
            .await;
        body(&within(self.replies.recv()).await.unwrap())
    }

    async fn send(&mut self, frame: &Frame) {
        write_frame(&mut self.wire, frame).await.unwrap();
    }
}

const FULL: &str = "/data/striatum/store.db: storage backend: database or disk is full";

#[tokio::test(start_paused = true)]
async fn a_read_that_looks_damaged_is_checked_once_more() {
    let damage = || {
        ModuleError::StartupStateDamaged(StoreFailure::from(RouteStateStoreError::new(
            StoreErrorKind::Damaged,
            "database disk image is malformed",
        )))
    };
    for recovers in [true, false] {
        let mut start = FailingStart::new();
        let (first, end) = within(start.attempts.recv()).await.unwrap();
        end.send(Err(damage())).unwrap();
        let (second, end) = within(start.attempts.recv()).await.unwrap();
        assert!(second > first, "allow a moment for a passing disk fault");
        end.send(if recovers { Ok(()) } else { Err(damage()) })
            .unwrap();
        let result = within(start.start).await.unwrap();
        if recovers {
            assert!(matches!(result, Ok(Some(()))));
        } else {
            assert!(matches!(result, Err(ModuleError::StartupStateDamaged(_))));
        }
        assert!(
            start.attempts.recv().await.is_none(),
            "there is no third attempt"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_start_waits_for_a_fault_to_pass_with_growing_pauses() {
    let mut start = FailingStart::new();
    let mut before = start.fail(StoreErrorKind::Full, FULL).await;
    for pause in [1, 2, 4, 8, 16, 30, 30] {
        let at = start.fail(StoreErrorKind::Full, FULL).await;
        assert_eq!((at - before).as_secs(), pause);
        before = at;
    }
    let (_, end) = within(start.attempts.recv()).await.unwrap();
    end.send(Ok(())).unwrap();
    assert!(within(start.start).await.unwrap().unwrap().is_some());
}

#[tokio::test(start_paused = true)]
async fn a_start_that_waits_for_the_disk_says_so() {
    let mut start = FailingStart::new();
    start.fail(StoreErrorKind::Full, FULL).await;
    let health = start.ask(0, 72, json!({"op":"health.check"})).await;
    assert_eq!(health["status"], "degraded", "{health}");
    assert_eq!(health["metrics"]["serving"], false, "{health}");
    let detail = health["detail"].as_str().unwrap();
    assert!(
        detail.contains("routing can't start yet, because the disk is full"),
        "{detail}"
    );
    assert!(!detail.contains("store.db"), "{detail}");
    assert!(health.get("causes").is_none(), "{health}");

    let bind = json!({"op":"route.bind", "route_channel":CHANNEL, "epoch":1,
        "target":{"kind":"management_surface", "module_id":"striatum"},
        "identity":{"project_root":cortexkit_test_support::scratch_root(), "harness":"test", "session":"start"}});
    start.ask(0, 70, bind).await;
    let message =
        "Routing can't start yet, because the disk is full. It tries again by itself until it can.";
    let explain = json!({"method":"route.explain", "params":{"decisionID":"absent"}});
    for (request, code) in [
        (explain, "routing_not_ready"),
        (account_for(), "account_selection_unavailable"),
    ] {
        let refused = start.ask(CHANNEL, 200, request).await;
        assert_eq!(refused["code"], code);
        assert_eq!(refused["message"], message);
        assert_eq!(refused["detail"]["cause"], "store_unavailable");
        assert_eq!(refused["detail"]["retry_after_ms"], 5000);
        assert!(refused["detail"].get("causes").is_none());
        assert_eq!(retry_class(code, &refused["detail"]), RetryClass::Transient);
    }
    start
        .send(&frame(FrameType::Goodbye, 0, 0, 0, &Value::Null))
        .await;
    assert!(
        within(start.start).await.unwrap().unwrap().is_none(),
        "a goodbye ends the wait"
    );
}

#[tokio::test(start_paused = true)]
async fn startup_health_relays_a_typed_shared_store_fault() {
    let scratch = ScratchDir::new("health-start-storage");
    let path = scratch.join("store.db");
    let store = striatum_store::SqliteRouteStateStore::open(&striatum_store::dev_descriptor(
        "striatum",
        path.to_string_lossy(),
    ))
    .unwrap();
    let error = store
        .with_writer_for_test(|_| {
            Err::<(), _>(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_FULL),
                Some(FULL.into()),
            ))
        })
        .unwrap_err();

    let mut start = FailingStart::new();
    start.fail(StoreErrorKind::Full, &error.text).await;
    let before = start.ask(0, 72, json!({"op":"health.check"})).await;
    assert!(before.get("causes").is_none(), "{before}");

    start.fail_with(error).await;
    let mut after = start.ask(0, 73, json!({"op":"health.check"})).await;
    assert_paired(
        "health-startup-disk-full",
        &after,
        concat!(
            r#"[{"code":"disk_full","group":"disk","module":"cortexkit-store","values":{"module":{"id":"striatum"}}},"#,
            r#"{"code":"logins_loading","group":"wait"},{"code":"prices_pending","group":"wait"}]"#,
        ),
    );
    after.as_object_mut().unwrap().remove("causes");
    assert_eq!(after, before);

    start
        .send(&frame(FrameType::Goodbye, 0, 0, 0, &Value::Null))
        .await;
    assert!(within(start.start).await.unwrap().unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn a_start_ends_for_a_fault_that_cannot_pass() {
    for (kind, error) in [
        (
            StoreErrorKind::Damaged,
            "store.db: storage backend: database disk image is malformed",
        ),
        (StoreErrorKind::Damaged, "store.db: file is not a database"),
        (
            StoreErrorKind::Other,
            "store.db: database ownership mismatch: recorded owner",
        ),
        (
            StoreErrorKind::NewerSchema,
            "store.db was written by a newer build",
        ),
    ] {
        let mut start = FailingStart::new();
        start.fail(kind, error).await;
        let ended = within(start.start).await.unwrap();
        assert_eq!(
            ended.err().unwrap().to_string(),
            format!("open route-state store: route-state store: {error}")
        );
    }
}
