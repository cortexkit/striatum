use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Serialize;
use serde_json::{json, Value};
use subc_client_rs::config::{Layer, LayerValue, Schema, ValidationContext};
use subc_protocol::config::{
    ConfigAppliedReply, ConfigAppliedRequest, ConfigChanged, ConfigDeclareReply,
    ConfigDeclareRequest, ConfigGetReply, ConfigGetRequest, ConfigLayer, ConfigLayerSnapshot,
    ConfigStatus, ConfigView, CONFIG_APPLIED_OP, CONFIG_DECLARE_OP, CONFIG_GET_OP,
};
use subc_transport::{authenticate_server, read_frame, write_frame};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};

use super::{Session, PROJECTS_CAPABILITY};
use crate::{Frame, FrameType, DEFAULT_MODULE_ID, PROTOCOL_VERSION};

pub(crate) const ID: &str = "pj-active";
const KEY: [u8; 32] = [7; 32];
const DAEMON_ID: [u8; 16] = [0; 16];
const DAEMON_VERSION: &str = "0.50.32";

#[derive(Default)]
struct State {
    declaration: Option<ConfigDeclareRequest>,
    global: Option<ConfigView>,
    projects: BTreeMap<String, Reply>,
    recorded_gets: BTreeMap<String, Vec<ConfigExchange>>,
    gets: BTreeMap<String, usize>,
    project_get_limit: Option<usize>,
    peak_project_gets: usize,
    busy_refusals: usize,
    busy_replies: BTreeMap<String, usize>,
    reports: Vec<ConfigAppliedRequest>,
    report_bytes: Vec<Vec<u8>>,
    report_attempts: usize,
    report_refusal: Option<String>,
    drop_report_reply: bool,
    global_gets: usize,
    global_refusals: usize,
    describes: usize,
    module_describes: usize,
    consumer_connections: usize,
    advertise: Advertise,
}

enum Reply {
    Layer(Value),
    Global,
    Delivery(ConfigGetReply),
    Delayed,
    Refused,
    Captured(FrameType, &'static [u8]),
}

/// A request and its reply as framed by the simulated Settings service.
pub(crate) struct ConfigExchange {
    pub request: Vec<u8>,
    pub reply_kind: FrameType,
    pub reply: Vec<u8>,
}

#[derive(Clone)]
pub(crate) struct Daemon {
    state: Arc<Mutex<State>>,
    hints: mpsc::UnboundedSender<Frame>,
    replied: watch::Receiver<usize>,
}

pub(crate) struct Connection(JoinHandle<()>, JoinHandle<()>);

impl Drop for Connection {
    fn drop(&mut self) {
        self.0.abort();
        self.1.abort();
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) enum Advertise {
    Hello,
    Describe,
    #[default]
    Neither,
    Refused,
    Failed,
    Slow,
}

impl Daemon {
    pub(crate) async fn connect(
        path: &Path,
        user: Value,
        advertise: Advertise,
    ) -> (Self, Connection) {
        Self::connect_as(DEFAULT_MODULE_ID, path, user, advertise).await
    }

    pub(crate) async fn connect_as(
        module_id: &str,
        path: &Path,
        user: Value,
        advertise: Advertise,
    ) -> (Self, Connection) {
        Self::connect_reporting(module_id, path, user, advertise, Default::default()).await
    }

    pub(crate) async fn connect_reporting(
        module_id: &str,
        path: &Path,
        user: Value,
        advertise: Advertise,
        wake: crate::preferences_changed::Wake,
    ) -> (Self, Connection) {
        let (tx, mut rx) = mpsc::channel(16);
        let (hints, mut pushes) = mpsc::unbounded_channel();
        let state = Arc::new(Mutex::new(State {
            advertise,
            ..State::default()
        }));
        let (connection_file, consumers) = serve_consumers(path, Arc::clone(&state)).await;
        let (replied_tx, replied) = watch::channel(0);
        let mut session = Session::start(
            module_id,
            path,
            &connection_file,
            PROTOCOL_VERSION,
            &tx,
            matches!(advertise, Advertise::Hello),
            wake,
        )
        .unwrap();
        let (ready_tx, ready) = tokio::sync::oneshot::channel();
        let daemon = Self {
            state: state.clone(),
            hints,
            replied,
        };
        let connection = tokio::spawn(async move {
            let mut ready_tx = Some(ready_tx);
            let mut project_replies = JoinSet::new();
            loop {
                let frame = tokio::select! {
                    req = rx.recv() => {
                        let request = req.unwrap();
                        let kind = FrameType::Response;
                        let value: Value = serde_json::from_slice(&request.body).unwrap();
                        let mut state = state.lock().unwrap();
                        match value["op"].as_str().unwrap() {
                            CONFIG_DECLARE_OP => {
                                state.declaration = Some(serde_json::from_value(value).unwrap());
                                response(&request, kind, ConfigDeclareReply::new())
                            }
                            "server.describe" => {
                                assert_eq!((request.header.ty, request.header.channel), (FrameType::Request, 0));
                                state.module_describes += 1;
                                response(&request, FrameType::Error, crate::ErrorBody::new(
                                    "unsupported_control_frame",
                                    "module-originated channel-0 REQUEST is not supported",
                                ))
                            }
                            CONFIG_GET_OP => {
                                let get: ConfigGetRequest = serde_json::from_value(value).unwrap();
                                let Some(project) = get.project_id else {
                                    state.global_gets += 1;
                                    if state.global_refusals > 0 {
                                        state.global_refusals -= 1;
                                        let reply = response(&request, FrameType::Error, crate::ErrorBody::new(
                                            "config_unavailable", "the settings store could not be read",
                                        ));
                                        assert!(session.dispatch(&reply));
                                        replied_tx.send_modify(|count| *count += 1);
                                        continue;
                                    }
                                    let view = state.global.clone().unwrap_or_else(|| active(user.clone(), None));
                                    let reply = response(&request, kind, ConfigGetReply::new(Some(view), None));
                                    assert!(session.dispatch(&reply));
                                    replied_tx.send_modify(|count| *count += 1);
                                    continue;
                                };
                                *state.gets.entry(project.clone()).or_default() += 1;
                                let scripted_busy = state.busy_replies.get_mut(&project)
                                    .filter(|remaining| **remaining > 0);
                                let busy = if let Some(remaining) = scripted_busy {
                                    *remaining -= 1;
                                    true
                                } else {
                                    state.project_get_limit.is_some_and(|limit| project_replies.len() >= limit)
                                };
                                if busy {
                                    state.busy_refusals += 1;
                                    let reply = response(&request, FrameType::Error, crate::ErrorBody::new(
                                        "config_busy", "live project config queue is full",
                                    ));
                                    assert!(session.dispatch(&reply));
                                    replied_tx.send_modify(|count| *count += 1);
                                    continue;
                                }
                                let frame = match state.projects.get(&project) {
                                    Some(Reply::Layer(layer)) => {
                                        response(&request, kind, ConfigGetReply::new(Some(project_view(&user, &project, layer)), None))
                                    }
                                    Some(Reply::Global) => {
                                        let mut view = active(user.clone(), Some(&project));
                                        view.status = ConfigStatus::Active;
                                        view.generation = 1;
                                        response(&request, kind, ConfigGetReply::new(Some(view), None))
                                    }
                                    Some(Reply::Delivery(reply)) => response(&request, kind, reply),
                                    Some(Reply::Delayed) => continue,
                                    Some(Reply::Refused) => response(&request, FrameType::Error, crate::ErrorBody::new("layer_forbidden", "invalid scoped settings")),
                                    Some(Reply::Captured(kind, bytes)) => raw_frame(*kind, request.header.corr, bytes.to_vec()),
                                    None => response(&request, FrameType::Error, crate::ErrorBody::new("unknown_project", "no such project")),
                                };
                                if let Some(recorded) = state.recorded_gets.get_mut(&project) {
                                    recorded.push(ConfigExchange {
                                        request: request.body.to_vec(),
                                        reply_kind: frame.header.ty,
                                        reply: frame.body.to_vec(),
                                    });
                                }
                                if state.project_get_limit.is_some() {
                                    // Keep replies outstanding while the connection accepts more calls.
                                    project_replies.spawn(async move {
                                        tokio::time::sleep(Duration::from_millis(25)).await;
                                        frame
                                    });
                                    state.peak_project_gets = state.peak_project_gets.max(project_replies.len());
                                } else {
                                    assert!(session.dispatch(&frame));
                                    replied_tx.send_modify(|count| *count += 1);
                                }
                                continue;
                            }
                            CONFIG_APPLIED_OP => {
                                state.report_attempts += 1;
                                if let Some(code) = state.report_refusal.clone() {
                                    response(&request, FrameType::Error, crate::ErrorBody::new(&code, "report refused"))
                                } else {
                                state.reports.push(serde_json::from_value(value).unwrap());
                                state.report_bytes.push(request.body.to_vec());
                                if state.drop_report_reply {
                                    continue;
                                }
                                response(&request, kind, ConfigAppliedReply::new())
                                }
                            }
                            op => panic!("unexpected settings request: {op}"),
                        }
                    }
                    Some(hint) = pushes.recv() => hint,
                    Some(reply) = project_replies.join_next(), if !project_replies.is_empty() => {
                        assert!(session.dispatch(&reply.unwrap()));
                        replied_tx.send_modify(|count| *count += 1);
                        continue;
                    }
                    result = session.ready(), if ready_tx.is_some() => {
                        ready_tx.take().unwrap().send(result).unwrap();
                        continue;
                    }
                };
                assert!(session.dispatch(&frame));
            }
        });
        tokio::time::timeout(Duration::from_secs(5), ready)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        (daemon, Connection(connection, consumers))
    }

    pub(crate) fn set(&self, project: &str, layer: Value) {
        self.state
            .lock()
            .unwrap()
            .projects
            .insert(project.into(), Reply::Layer(layer));
    }

    pub(crate) fn deliver(&self, project: &str, reply: ConfigGetReply) {
        self.state
            .lock()
            .unwrap()
            .projects
            .insert(project.into(), Reply::Delivery(reply));
    }

    pub(crate) fn delay(&self, project: &str) {
        self.state
            .lock()
            .unwrap()
            .projects
            .insert(project.into(), Reply::Delayed);
    }

    pub(crate) fn refuse(&self, project: &str) {
        self.state
            .lock()
            .unwrap()
            .projects
            .insert(project.into(), Reply::Refused);
    }

    pub(crate) fn captured_reply(&self, project: &str, kind: FrameType, body: &'static [u8]) {
        self.state
            .lock()
            .unwrap()
            .projects
            .insert(project.into(), Reply::Captured(kind, body));
    }

    pub(crate) fn no_overrides(&self, project: &str) {
        self.state
            .lock()
            .unwrap()
            .projects
            .insert(project.into(), Reply::Global);
    }

    pub(crate) fn gets(&self, project: &str) -> usize {
        self.state
            .lock()
            .unwrap()
            .gets
            .get(project)
            .copied()
            .unwrap_or_default()
    }

    pub(crate) fn limit_project_gets(&self, max_in_flight: usize) {
        self.state.lock().unwrap().project_get_limit = Some(max_in_flight);
    }

    pub(crate) fn record_project_gets(&self, project: &str) {
        self.state
            .lock()
            .unwrap()
            .recorded_gets
            .entry(project.into())
            .or_default();
    }

    pub(crate) fn take_project_gets(&self, project: &str) -> Vec<ConfigExchange> {
        self.state
            .lock()
            .unwrap()
            .recorded_gets
            .remove(project)
            .expect("project get recording enabled")
    }

    pub(crate) fn peak_project_gets(&self) -> usize {
        self.state.lock().unwrap().peak_project_gets
    }

    pub(crate) fn busy_refusals(&self) -> usize {
        self.state.lock().unwrap().busy_refusals
    }

    pub(crate) fn refuse_busy_for(&self, project: &str, count: usize) {
        self.state
            .lock()
            .unwrap()
            .busy_replies
            .insert(project.into(), count);
    }

    pub(crate) fn describes(&self) -> usize {
        self.state.lock().unwrap().describes
    }

    pub(crate) fn module_describes(&self) -> usize {
        self.state.lock().unwrap().module_describes
    }

    pub(crate) fn consumer_connections(&self) -> usize {
        self.state.lock().unwrap().consumer_connections
    }

    pub(crate) fn advertise_on_consumer(&self) {
        self.state.lock().unwrap().advertise = Advertise::Describe;
    }

    pub(crate) fn global_gets(&self) -> usize {
        self.state.lock().unwrap().global_gets
    }

    /// Refuse this many requests for global settings, then answer them again.
    pub(crate) fn refuse_global_gets(&self, count: usize) {
        self.state.lock().unwrap().global_refusals = count;
    }

    pub(crate) fn reports(&self) -> Vec<ConfigAppliedRequest> {
        self.state.lock().unwrap().reports.clone()
    }

    /// Serve this view to global `config.get` requests from now on.
    pub(crate) fn set_global(&self, view: ConfigView) {
        self.state.lock().unwrap().global = Some(view);
    }

    /// Answer every later `config.applied` with this error code, or accept
    /// reports again with `None`.
    pub(crate) fn refuse_reports(&self, code: Option<&str>) {
        self.state.lock().unwrap().report_refusal = code.map(str::to_owned);
    }

    pub(crate) fn report_attempts(&self) -> usize {
        self.state.lock().unwrap().report_attempts
    }

    pub(crate) fn drop_report_replies(&self, drop: bool) {
        self.state.lock().unwrap().drop_report_reply = drop;
    }

    pub(crate) fn remove_project(&self, project: &str) {
        self.state.lock().unwrap().projects.remove(project);
    }

    /// Send a global change notice without waiting for routing to fetch.
    pub(crate) fn notify_global_changed(&self) {
        self.hints
            .send(frame(FrameType::Push, 0, ConfigChanged::new(0, vec![])))
            .unwrap();
    }

    pub(crate) fn report_bytes(&self) -> Vec<Vec<u8>> {
        self.state.lock().unwrap().report_bytes.clone()
    }

    pub(crate) async fn changed(&self, project: &str) {
        self.change(Some(project)).await;
    }

    /// Send a project change notice without waiting for routing to fetch.
    pub(crate) fn notify_changed(&self, project: &str) {
        let mut notice = ConfigChanged::new(0, vec![]);
        notice.project_id = Some(project.into());
        self.hints.send(frame(FrameType::Push, 0, notice)).unwrap();
    }

    pub(crate) async fn global_changed(&self) {
        self.change(None).await;
    }

    pub(crate) async fn reload_user_file(&self, module: &str) -> Result<(), String> {
        let declaration = self.state.lock().unwrap().declaration.clone().unwrap();
        let document = std::fs::read_to_string(&declaration.user_file).unwrap();
        let json = subc_jsonc::jsonc_to_json(&document).unwrap();
        let value = serde_json::from_str(&json).unwrap();
        let schema = Schema::new(declaration.schema).unwrap();
        let tuple = schema
            .review_tuple(
                &[LayerValue::new(Layer::User, value)],
                &ValidationContext::new(module, None),
            )
            .map_err(|error| error.to_string())?;
        let layer = ConfigLayerSnapshot::file(
            module,
            ConfigLayer::User,
            declaration.user_file,
            Some(document.into_bytes()),
        );
        self.state.lock().unwrap().global = Some(ConfigView::new(
            0,
            tuple.effective,
            tuple.sources,
            vec![layer],
            ConfigStatus::Unstamped,
        ));
        self.global_changed().await;
        Ok(())
    }

    async fn change(&self, project: Option<&str>) {
        let mut notice = ConfigChanged::new(0, vec![]);
        notice.project_id = project.map(str::to_owned);
        self.push(frame(FrameType::Push, 0, notice)).await;
    }

    pub(crate) async fn captured_change(&self, body: &[u8]) {
        self.push(raw_frame(FrameType::Push, 0, body.to_vec()))
            .await;
    }

    async fn push(&self, hint: Frame) {
        let mut replied = self.replied.clone();
        replied.borrow_and_update();
        self.hints.send(hint).unwrap();
        tokio::time::timeout(Duration::from_secs(5), replied.changed())
            .await
            .unwrap()
            .unwrap();
    }
}

async fn serve_consumers(
    path: &Path,
    state: Arc<Mutex<State>>,
) -> (std::path::PathBuf, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let connection = path.with_extension("connection.json");
    std::fs::write(&connection, serde_json::to_vec(&json!({
        "schema":1,"endpoints":[{"host":"127.0.0.1","port":listener.local_addr().unwrap().port()}],
        "key":KEY,"daemon_id":DAEMON_ID,"pid":std::process::id(),"daemon_ver":DAEMON_VERSION,
    })).unwrap()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&connection, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let task = tokio::spawn(async move {
        let mut peers = JoinSet::new();
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let (stream, _) = accepted.unwrap();
                    state.lock().unwrap().consumer_connections += 1;
                    peers.spawn(serve_consumer(stream, Arc::clone(&state)));
                }
                done = peers.join_next(), if !peers.is_empty() => done.unwrap().unwrap(),
            }
        }
    });
    (connection, task)
}

async fn serve_consumer(mut stream: TcpStream, state: Arc<Mutex<State>>) {
    authenticate_server(
        &mut stream,
        &KEY,
        &DAEMON_ID,
        DAEMON_VERSION,
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    let request = read_frame(&mut stream).await.unwrap().unwrap();
    assert_eq!(
        (
            request.header.ty,
            request.header.channel,
            request.header.epoch
        ),
        (FrameType::Request, 0, 0)
    );
    let body: Value = serde_json::from_slice(&request.body).unwrap();
    assert_eq!(body["op"], "server.describe");
    let advertise = {
        let mut state = state.lock().unwrap();
        state.describes += 1;
        state.advertise
    };
    let capabilities = match advertise {
        Advertise::Describe => json!([PROJECTS_CAPABILITY]),
        Advertise::Failed => json!("not an array"),
        Advertise::Slow => {
            assert!(read_frame(&mut stream).await.unwrap().is_none());
            return;
        }
        Advertise::Refused => {
            let reply = response(
                &request,
                FrameType::Error,
                crate::ErrorBody::new("unavailable", "describe unavailable"),
            );
            write_frame(&mut stream, &reply).await.unwrap();
            return;
        }
        _ => json!([]),
    };
    let reply = response(
        &request,
        FrameType::Response,
        json!({
            "op":"server.describe", "protocol_ver":PROTOCOL_VERSION, "subc_ops":[],
            "capabilities":capabilities, "connected_clients":1,
        }),
    );
    write_frame(&mut stream, &reply).await.unwrap();
}

pub(crate) fn active(effective: Value, project: Option<&str>) -> ConfigView {
    let mut view = ConfigView::new(
        0,
        effective,
        BTreeMap::new(),
        vec![],
        ConfigStatus::Unstamped,
    );
    view.project_id = project.map(str::to_owned);
    view
}

pub(crate) fn project_view(user: &Value, project: &str, layer: &Value) -> ConfigView {
    fn merge(merged: &mut Value, overlay: &Value) {
        if let (Some(dst), Some(src)) = (merged.as_object_mut(), overlay.as_object()) {
            for (key, value) in src {
                merge(dst.entry(key).or_insert(Value::Null), value);
            }
        } else {
            *merged = overlay.clone();
        }
    }
    // The daemon names the layer that supplied each leaf: object keys merge
    // one by one, while a list or scalar belongs wholly to the last layer.
    fn sources(into: &mut BTreeMap<String, Layer>, at: String, value: &Value, layer: Layer) {
        match value.as_object() {
            Some(object) => {
                for (key, value) in object {
                    let key = key.replace('~', "~0").replace('/', "~1");
                    sources(into, format!("{at}/{key}"), value, layer);
                }
            }
            None => {
                into.insert(at, layer);
            }
        }
    }
    let mut view = active(user.clone(), Some(project));
    merge(&mut view.effective, layer);
    sources(&mut view.sources, String::new(), user, Layer::User);
    sources(&mut view.sources, String::new(), layer, Layer::Project);
    let mut snapshot = ConfigLayerSnapshot::file(
        DEFAULT_MODULE_ID,
        ConfigLayer::Project,
        "/ignored/project/striatum.jsonc",
        Some(serde_json::to_vec(layer).unwrap()),
    );
    snapshot.project_id = Some(project.into());
    view.layers.push(snapshot);
    view
}

fn response(request: &Frame, kind: FrameType, body: impl Serialize) -> Frame {
    frame(kind, request.header.corr, body)
}

fn frame(kind: FrameType, corr: u64, body: impl Serialize) -> Frame {
    raw_frame(kind, corr, serde_json::to_vec(&body).unwrap())
}

fn raw_frame(kind: FrameType, corr: u64, body: Vec<u8>) -> Frame {
    Frame::build(kind, crate::control_flags(), 0, 0, corr, body).unwrap()
}
