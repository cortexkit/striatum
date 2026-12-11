use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cortexkit_role_budget::{ReleaseRequest, Verdict, VerdictRequest};
use serde_json::{json, Value};
use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, Flags, Frame, FrameType, Priority, RouteTarget};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};
use tokio::time::{timeout, Instant};

const DEADLINE: Duration = Duration::from_millis(300);

#[derive(Clone, Default)]
pub(super) struct Transport(Arc<Mutex<State>>);

impl std::fmt::Debug for Transport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BudgetTransport").finish_non_exhaustive()
    }
}

#[derive(Default)]
struct State {
    outage: bool,
    cached: Option<(Instant, Option<Endpoint>)>,
}

#[derive(Clone)]
pub(super) struct Endpoint {
    consumer: Arc<SubcConsumer>,
    module: String,
}

impl Endpoint {
    async fn call(&self, method: &str, params: impl serde::Serialize) -> Option<Value> {
        let body = serde_json::to_vec(&json!({"method":method,"params":params})).ok()?;
        let reply = self
            .consumer
            .call(
                RouteTarget::ManagementSurface {
                    module_id: self.module.clone(),
                },
                BindIdentity::new(crate::DEFAULT_MODULE_ID, "spending-limit"),
                body,
                CallOptions {
                    timeout: DEADLINE,
                    ..Default::default()
                },
            )
            .await
            .ok()?;
        let mut reply: Value = serde_json::from_slice(&reply).ok()?;
        if let Some(result) = reply.get_mut("result") {
            Some(result.take())
        } else {
            Some(reply)
        }
    }
}

fn running_owner(modules: &Value) -> Option<String> {
    modules.as_array()?.iter().find_map(|module| {
        (module.get("state").is_none_or(|state| state == "running")
            && module["capabilities"]["provides"]
                .as_array()
                .is_some_and(|roles| roles.iter().any(|role| role == "budget/v1")))
        .then(|| module["module_id"].as_str().map(str::to_owned))
        .flatten()
    })
}

async fn catalog(path: &Path) -> Option<Value> {
    // The SDK's typed catalog drops the daemon's `state` member. Keep the
    // original reply so a stopped owner is never treated as an older entry
    // that did not publish state.
    let connection = connection_file::read(path).ok()?;
    let endpoint = connection.endpoints.first()?;
    let mut stream = tokio::net::TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .ok()?;
    authenticate_client(&mut stream, &connection, DEADLINE)
        .await
        .ok()?;
    let request = Frame::build(
        FrameType::Request,
        Flags::new(false, Priority::Interactive, false),
        0,
        0,
        1,
        br#"{"op":"catalog.list"}"#.to_vec(),
    )
    .ok()?;
    write_frame(&mut stream, &request).await.ok()?;
    let response = read_frame(&mut stream).await.ok()??;
    if response.header.ty != FrameType::Response
        || response.header.channel != 0
        || response.header.corr != 1
    {
        return None;
    }
    serde_json::from_slice(&response.body).ok()
}

impl Transport {
    async fn discover(&self, path: &Path) -> Option<Endpoint> {
        let cached = self.0.lock().unwrap().cached.clone();
        if let Some((at, endpoint)) = &cached {
            // A healthy owner is likely to be the same on the next request;
            // absent owners are checked more often so they can recover promptly.
            let ttl = Duration::from_secs(if endpoint.is_some() { 5 } else { 1 });
            if at.elapsed() < ttl {
                return endpoint.clone();
            }
        }
        let modules = catalog(path).await?;
        let endpoint = if let Some(module) = running_owner(&modules["modules"]) {
            let consumer = match cached.and_then(|(_, endpoint)| endpoint) {
                Some(endpoint) => endpoint.consumer,
                None => Arc::new(
                    SubcConsumer::connect(path, ConsumerOptions::default())
                        .await
                        .ok()?,
                ),
            };
            Some(Endpoint { consumer, module })
        } else {
            None
        };
        self.0.lock().unwrap().cached = Some((Instant::now(), endpoint.clone()));
        endpoint
    }

    pub(super) async fn verdict(
        &self,
        path: &Path,
        request: &VerdictRequest,
    ) -> (Option<Endpoint>, Option<Verdict>) {
        let answered = timeout(DEADLINE, async {
            let endpoint = self.discover(path).await?;
            let reply = endpoint.call("budget.verdict", request).await?;
            let verdict = serde_json::from_value(reply).ok()?;
            Some((endpoint, verdict))
        })
        .await
        .ok()
        .flatten();
        let mut state = self.0.lock().unwrap();
        match answered {
            Some((endpoint, verdict)) => {
                if std::mem::take(&mut state.outage) {
                    crate::info_operator(
                        "[striatum] INFO: budget/v1 owner is answering again".into(),
                    );
                }
                (Some(endpoint), Some(verdict))
            }
            None => {
                if state
                    .cached
                    .as_ref()
                    .is_some_and(|(_, endpoint)| endpoint.is_some())
                {
                    state.cached = None;
                }
                if !std::mem::replace(&mut state.outage, true) {
                    crate::warn_operator("[striatum] WARN: budget/v1 owner unavailable; proceeding without a spending verdict".into());
                }
                (None, None)
            }
        }
    }

    pub(super) async fn release(&self, endpoint: Endpoint, hold_id: &str) {
        let _ = timeout(
            DEADLINE,
            endpoint.call("budget.release", ReleaseRequest::new(hold_id)),
        )
        .await;
    }
}
