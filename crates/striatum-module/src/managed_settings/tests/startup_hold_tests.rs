use super::*;
use crate::{
    causes::common::tests::{entry, paired},
    startup_wait::{Ready, StartupWait},
    Frame,
};
use cortexkit_role_routing::refusals::{retry_class, RetryClass};
use std::sync::Mutex;
use subc_transport::write_frame;
use tokio::{
    io::DuplexStream,
    sync::mpsc,
    task::JoinHandle,
    time::{advance, Instant},
};

const CHANNEL: u16 = 427;

struct Daemon {
    wire: DuplexStream,
    replies: mpsc::Receiver<Frame>,
    waiting: JoinHandle<Option<Ready<'static, DuplexStream>>>,
    get_corr: u64,
    _scratch: ScratchDir,
}

impl Daemon {
    /// Start routing up to its `config.declare`, and return that request's id.
    async fn declaring() -> (Self, u64) {
        let scratch = ScratchDir::new("settings-startup-hold");
        let (wire, reader) = tokio::io::duplex(128 * 1024);
        let (writer, replies) = mpsc::channel(16);
        let mut session = Session::start(
            "striatum",
            &scratch.join("routing.jsonc"),
            &scratch.join("connection.json"),
            crate::PROTOCOL_VERSION,
            &writer,
            true,
            Default::default(),
        )
        .unwrap();
        let waiting = tokio::spawn(async move {
            let health = Arc::new(Mutex::new(crate::CatalogReachHealth::new(60_000)));
            let quota = Arc::new(Mutex::new(crate::QuotaCache::default()));
            let mut wait = StartupWait::new(reader, &writer, None, true, &health, &quota);
            let ready = wait.until_settings(&mut session).await.unwrap();
            ready.then(|| wait.finish())
        });
        let mut daemon = Self {
            wire,
            replies,
            waiting,
            get_corr: 0,
            _scratch: scratch,
        };
        let declare = daemon.recv().await;
        assert_eq!(body(&declare)["op"], "config.declare");
        (daemon, declare.header.corr)
    }

    async fn start() -> Self {
        let (mut daemon, declare) = Self::declaring().await;
        daemon
            .send(
                FrameType::Response,
                0,
                0,
                declare,
                json!({"op":"config.declare"}),
            )
            .await;
        let get = daemon.recv().await;
        assert_eq!(body(&get)["op"], "config.get");
        daemon.get_corr = get.header.corr;
        daemon.bind(CHANNEL, 1).await;
        daemon
    }

    async fn send(&mut self, ty: FrameType, channel: u16, epoch: u32, corr: u64, body: Value) {
        let bytes = if body.is_null() {
            Vec::new()
        } else {
            serde_json::to_vec(&body).unwrap()
        };
        let frame = Frame::build(ty, crate::control_flags(), channel, epoch, corr, bytes).unwrap();
        write_frame(&mut self.wire, &frame).await.unwrap();
    }

    async fn recv(&mut self) -> Frame {
        tokio::time::timeout(Duration::from_secs(8), self.replies.recv())
            .await
            .expect("settings gate did not answer")
            .expect("settings gate closed")
    }

    async fn recv_now(&mut self) -> Frame {
        // Receiving must not auto-advance the paused clock to a later deadline.
        let now = Instant::now();
        let frame = self.recv().await;
        assert_eq!(Instant::now(), now);
        frame
    }

    async fn bind(&mut self, channel: u16, epoch: u32) {
        self.send(
            FrameType::Request,
            0,
            0,
            70,
            json!({"op":"route.bind", "route_channel":channel, "epoch":epoch,
                "target":{"kind":"management_surface", "module_id":"striatum"},
                "identity":{"project_root":self._scratch.path(), "harness":"test", "session":"settings"}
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

    async fn account_for(&mut self, channel: u16, epoch: u32, corr: u64) {
        self.send(
            FrameType::Request,
            channel,
            epoch,
            corr,
            json!({"method":"route.account_for", "params":{
                "provider":"deepseek", "model":"model", "conversation_key":"conversation",
                "admission_id":format!("admission-{corr}"), "decision_id":"decision",
                "candidates":{"view_digest":"view", "accounts":[{"account_id":"candidate", "credential_id":"key"}]}
            }}),
        )
        .await;
    }

    async fn approve(&mut self) -> Ready<'static, DuplexStream> {
        self.send(
            FrameType::Response,
            0,
            0,
            self.get_corr,
            json!({"op":"config.get", "active":{
                "generation":4, "effective":{}, "sources":{}, "layers":[], "status":"active"
            }, "pending":null}),
        )
        .await;
        tokio::time::timeout(Duration::from_secs(8), &mut self.waiting)
            .await
            .expect("settings did not become ready")
            .unwrap()
            .expect("module ready")
    }
}

fn body(frame: &Frame) -> Value {
    serde_json::from_slice(&frame.body).unwrap()
}

fn assert_settings_refusal(frame: Frame, corr: u64) {
    assert_eq!(
        (
            frame.header.ty,
            frame.header.channel,
            frame.header.epoch,
            frame.header.corr
        ),
        (FrameType::Error, CHANNEL, 1, corr)
    );
    let reply = body(&frame);
    assert_eq!(reply["code"], "account_selection_unavailable", "{reply}");
    assert_eq!(
        reply["detail"],
        json!({
            "code":"account_selection_unavailable", "retry_after_s":1, "retry_after_ms":1000,
            "cause":"settings_not_loaded", "decision_id":"decision",
            "exclusions":[{"account_id":"candidate", "reason":"routing just started and hasn't received its settings yet"}],
            "causes":[{"code":"loading_settings", "group":"wait"}]
        })
    );
    assert_eq!(
        retry_class(reply["code"].as_str().unwrap(), &reply["detail"]),
        RetryClass::Transient
    );
}

#[tokio::test(start_paused = true)]
async fn a_refused_declaration_leaves_nothing_to_wait_for() {
    use crate::settings_page::{held, Refusal};

    let (mut daemon, declare) = Daemon::declaring().await;
    let path = daemon._scratch.join("routing.jsonc");
    assert_eq!(held(&path).err(), Some(Refusal::NotReady));
    daemon
        .send(
            FrameType::Error,
            0,
            0,
            declare,
            json!({"code":"config_gated","message":"configuration store is in recovery"}),
        )
        .await;
    tokio::time::timeout(Duration::from_secs(8), &mut daemon.waiting)
        .await
        .expect("routing serves with its settings file")
        .unwrap()
        .expect("module ready");
    assert_eq!(held(&path).err(), Some(Refusal::NotEditable));
}

#[tokio::test(start_paused = true)]
async fn held_account_requests_expire_three_seconds_from_each_read() {
    let mut daemon = Daemon::start().await;
    daemon.account_for(CHANNEL, 1, 200).await;
    daemon.ping().await;

    advance(Duration::from_secs(2)).await;
    daemon.account_for(CHANNEL, 1, 201).await;
    daemon.ping().await;

    advance(Duration::from_millis(999)).await;
    daemon.ping().await;
    advance(Duration::from_millis(2)).await;
    assert_settings_refusal(daemon.recv_now().await, 200);

    advance(Duration::from_millis(1998)).await;
    daemon.ping().await;
    advance(Duration::from_millis(2)).await;
    assert_settings_refusal(daemon.recv_now().await, 201);
}

#[tokio::test(start_paused = true)]
async fn the_257th_held_account_request_is_refused_without_evicting_older_requests() {
    let mut daemon = Daemon::start().await;
    for corr in 200..=456 {
        daemon.account_for(CHANNEL, 1, corr).await;
    }
    assert_settings_refusal(daemon.recv_now().await, 456);
    daemon.ping().await;
    let ready = daemon.approve().await;
    assert!(ready
        .held
        .iter()
        .map(|frame| frame.header.corr)
        .eq(200..456));
}

#[tokio::test(start_paused = true)]
async fn held_route_select_expires_with_the_original_startup_refusal() {
    let mut daemon = Daemon::start().await;
    daemon
        .send(
            FrameType::Request,
            CHANNEL,
            1,
            200,
            json!({"method":"route.select", "params":{"consumer":"mason", "requirements":{"iq":30}}}),
        )
        .await;
    daemon.ping().await;

    advance(Duration::from_millis(3001)).await;
    let answer = daemon.recv_now().await;
    assert_eq!(
        (answer.header.ty, answer.header.corr),
        (FrameType::Error, 200)
    );
    assert_eq!(
        paired(
            "held-select-settings",
            body(&answer),
            json!([entry("loading_settings", "wait")]),
            false,
        ),
        json!({
            "code":"routing_not_ready", "message":"waiting for the daemon's settings view; retry shortly",
            "detail":{"retryable":true,"retry_after_ms":1000}
        })
    );
}

#[tokio::test(start_paused = true)]
async fn goodbye_and_rebind_drop_held_requests_without_answering() {
    let mut daemon = Daemon::start().await;
    daemon.bind(CHANNEL + 1, 1).await;
    daemon.account_for(CHANNEL, 1, 200).await;
    daemon.account_for(CHANNEL + 1, 1, 201).await;
    daemon
        .send(FrameType::Goodbye, CHANNEL + 1, 1, 0, Value::Null)
        .await;
    daemon.bind(CHANNEL, 2).await;
    daemon.account_for(CHANNEL, 2, 202).await;
    // A goodbye for the old epoch must not drop the new epoch's request.
    daemon
        .send(FrameType::Goodbye, CHANNEL, 1, 0, Value::Null)
        .await;
    daemon.ping().await;

    let ready = daemon.approve().await;
    assert!(ready.held.iter().map(|frame| frame.header.corr).eq([202]));
    assert!(daemon.replies.try_recv().is_err());
}
