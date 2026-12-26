//! Answers the service from HELLO_ACK until routing can serve requests.
//!
//! Loading the saved state, waiting for the first settings and starting the
//! background loops can each take many seconds. The service gives up on a bind
//! after about twelve seconds, and counts unanswered health checks as a dead
//! module, so frames are read and answered all the way through. Nothing here may
//! use the store: it does not exist yet, and later it may be busy.

use std::{
    collections::VecDeque,
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use serde_json::Value;
use striatum_store::StorageFault;
use tokio::{io::AsyncRead, sync::mpsc, time::Instant};

use crate::{
    background::{closed_without_goodbye, read_next_frame},
    managed_settings::{is_settings_frame, problem, Problem, Session, RETRY_AFTER_S, WAITING},
    registration_session::ClaimSession,
    repeated_failures::RepeatedFailures,
    route_transport::{
        clear_route_epoch, handle_control_request_with_readiness, send_pong, send_route_error_body,
        RouteEpochs,
    },
    storage_answers, BrocaCredentials, ErrorBody, Frame, FrameType, ModuleError,
    SharedBrocaCredentials, SharedCatalogHealth, SharedQuotaCache,
};

type FrameRead<R> = (R, Result<Option<Frame>, ModuleError>);
type NextFrame<'r, R> = Pin<Box<dyn Future<Output = FrameRead<R>> + Send + 'r>>;
type HeldRequest = (Instant, Frame);

const STARTUP_HOLD_TIME: Duration = Duration::from_secs(3);
const STARTUP_HOLD_LIMIT: usize = 256;
const FIRST_PAUSE: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_secs(30);

/// What requests are waiting for, as health checks and refusals name it.
enum WaitingFor {
    /// The saved state, and the fault that keeps routing from loading it.
    State(Option<StorageFault>),
    /// The first settings for this file.
    Settings(PathBuf),
}

/// Why waiting alone may not end the wait.
enum Trouble {
    Storage(StorageFault),
    Settings(Problem),
}

impl Trouble {
    fn cause(&self) -> &'static str {
        match self {
            Self::Storage(_) => storage_answers::CAUSE,
            Self::Settings(_) => "settings_not_usable",
        }
    }

    fn health_detail(&self) -> String {
        match self {
            Self::Storage(fault) => storage_answers::while_starting(*fault),
            Self::Settings(problem) => problem.while_starting(),
        }
    }

    fn refusal(&self) -> String {
        match self {
            Self::Storage(fault) => storage_answers::before_start(*fault),
            Self::Settings(problem) => problem.refusal(),
        }
    }

    fn retry_after_s(&self) -> u64 {
        match self {
            Self::Storage(_) => storage_answers::RETRY_AFTER_S,
            Self::Settings(_) => RETRY_AFTER_S,
        }
    }
}

impl WaitingFor {
    fn trouble(&self) -> Option<Trouble> {
        match self {
            Self::State(fault) => fault.map(Trouble::Storage),
            Self::Settings(path) => problem(path).map(Trouble::Settings),
        }
    }

    fn health_detail(&self) -> String {
        match (self, self.trouble()) {
            (_, Some(trouble)) => trouble.health_detail(),
            (Self::State(_), None) => "loading routing's saved state".into(),
            (Self::Settings(_), None) => WAITING.into(),
        }
    }
}

/// The connection while routing starts. It outlives each step of the start, so
/// a request keeps the deadline it got when it was read, and a frame read
/// halfway when a step ends is finished in the next one.
pub(super) struct StartupWait<'c, 'r, R> {
    next: NextFrame<'r, R>,
    writer: &'c mpsc::Sender<Frame>,
    claims: Option<&'c ClaimSession>,
    managed_settings: bool,
    catalog_health: &'c SharedCatalogHealth,
    quota_cache: &'c SharedQuotaCache,
    credentials: SharedBrocaCredentials,
    waiting_for: WaitingFor,
    storage_fault: Option<StorageFault>,
    epochs: RouteEpochs,
    held: VecDeque<HeldRequest>,
    /// Settings frames that came before the settings session, which starts only
    /// after the load because checking settings needs the stored catalog.
    early_settings: Vec<Frame>,
}

/// What serving takes over: requests in the order they came, then the frame
/// that may be partly read.
pub(super) struct Ready<'r, R> {
    pub(super) next: NextFrame<'r, R>,
    pub(super) held: VecDeque<Frame>,
    pub(super) epochs: RouteEpochs,
}

enum Event<T> {
    Done(T),
    Frame(Frame),
    Closed,
}

async fn read_owned<R: AsyncRead + Unpin>(mut reader: R) -> FrameRead<R> {
    let frame = read_next_frame(&mut reader).await;
    (reader, frame)
}

impl<'c, 'r, R: AsyncRead + Unpin + Send + 'r> StartupWait<'c, 'r, R> {
    pub(super) fn new(
        reader: R,
        writer: &'c mpsc::Sender<Frame>,
        claims: Option<&'c ClaimSession>,
        managed_settings: bool,
        catalog_health: &'c SharedCatalogHealth,
        quota_cache: &'c SharedQuotaCache,
    ) -> Self {
        Self {
            next: Box::pin(read_owned(reader)),
            writer,
            claims,
            managed_settings,
            catalog_health,
            quota_cache,
            credentials: Arc::new(Mutex::new(BrocaCredentials::default())),
            waiting_for: WaitingFor::State(None),
            storage_fault: None,
            epochs: RouteEpochs::new(),
            held: VecDeque::new(),
            early_settings: Vec::new(),
        }
    }

    /// Answer frames until `work` is done. `None` means that the service said
    /// goodbye first, or that nothing can be sent any more; `work` is dropped
    /// then. A connection that ends without a goodbye is an error.
    ///
    /// `work` and the reading of frames take turns in one task, so `work` may
    /// itself wait for a frame, such as the reply to a claim.
    pub(super) async fn until<T>(
        &mut self,
        work: impl Future<Output = T>,
        session: Option<&Session>,
    ) -> Result<Option<T>, ModuleError> {
        self.waiting_for = WaitingFor::State(self.storage_fault);
        tokio::pin!(work);
        loop {
            match self.next_event(work.as_mut()).await? {
                Event::Done(output) => return Ok(Some(output)),
                Event::Frame(frame) => {
                    if !self.answer(frame, session).await? {
                        return Ok(None);
                    }
                }
                Event::Closed => return Ok(None),
            }
        }
    }

    /// [`Self::until`] for a step that reads or writes the store, repeated for
    /// as long as it fails for a reason that can pass, such as a full disk, a
    /// lock, or the lease of a routing process that is still closing.
    ///
    /// The process must not exit for such a reason: the service starts it again
    /// three times within a second or two, and then leaves routing off for ten
    /// minutes and longer.
    pub(super) async fn until_storage_works<T, F>(
        &mut self,
        session: Option<&Session>,
        mut attempt: impl FnMut() -> F,
    ) -> Result<Option<T>, ModuleError>
    where
        F: Future<Output = Result<T, ModuleError>>,
    {
        const JOB: &str = "loading the saved state";
        let failures = RepeatedFailures::default();
        let mut pause = FIRST_PAUSE;
        loop {
            let error = match self.until(attempt(), session).await? {
                None => return Ok(None),
                Some(Ok(output)) => {
                    self.storage_fault = None;
                    failures.worked(JOB);
                    return Ok(Some(output));
                }
                Some(Err(error)) => error,
            };
            let fault = match &error {
                ModuleError::Store(failure) => StorageFault::of(failure.kind),
                _ => None,
            }
            .filter(|fault| fault.can_pass());
            if fault.is_none() {
                return Err(error);
            }
            let text = error.to_string();
            self.storage_fault = fault;
            if failures.is_new(JOB, &text) {
                tracing::warn!(error = %text, "routing can't load its saved state yet; trying again until it can");
            }
            if self
                .until(tokio::time::sleep(pause), session)
                .await?
                .is_none()
            {
                return Ok(None);
            }
            pause = (pause * 2).min(LONGEST_PAUSE);
        }
    }

    /// Answer frames until the first settings apply. `false` means that the
    /// service said goodbye first, or that nothing can be sent any more.
    pub(super) async fn until_settings(
        &mut self,
        session: &mut Session,
    ) -> Result<bool, ModuleError> {
        self.waiting_for = WaitingFor::Settings(session.path().to_owned());
        for frame in std::mem::take(&mut self.early_settings) {
            self.answer(frame, Some(session)).await?;
        }
        loop {
            match self.next_event(session.ready()).await? {
                Event::Done(ready) => return ready.map(|()| true),
                Event::Frame(frame) => {
                    if !self.answer(frame, Some(session)).await? {
                        return Ok(false);
                    }
                }
                Event::Closed => return Ok(false),
            }
        }
    }

    pub(super) fn finish(self) -> Ready<'r, R> {
        Ready {
            next: self.next,
            held: self.held.into_iter().map(|(_, frame)| frame).collect(),
            epochs: self.epochs,
        }
    }

    /// Wait for a frame, the end of `work` or the end of the connection, and
    /// refuse held requests as their time runs out.
    ///
    /// The read stays in `self.next` when `work` ends first. Cancelling a
    /// stream read after consuming its header would corrupt the next frame.
    async fn next_event<T>(
        &mut self,
        work: impl Future<Output = T>,
    ) -> Result<Event<T>, ModuleError> {
        tokio::pin!(work);
        loop {
            let deadline = self.held.front().map(|(deadline, _)| *deadline);
            tokio::select! {
                biased;
                () = self.writer.closed() => return Ok(Event::Closed),
                () = wait_for_hold_deadline(deadline) => {
                    let (_, frame) =
                        self.held.pop_front().expect("only a held request has a deadline");
                    refuse_unready_request(self.writer, frame, &self.waiting_for).await?;
                }
                output = &mut work => return Ok(Event::Done(output)),
                (reader, frame) = &mut self.next => {
                    let Some(frame) = frame? else {
                        return Err(closed_without_goodbye());
                    };
                    self.next = Box::pin(read_owned(reader));
                    return Ok(Event::Frame(frame));
                }
            }
        }
    }

    /// Handle one frame. `false` means the service said goodbye.
    async fn answer(
        &mut self,
        frame: Frame,
        session: Option<&Session>,
    ) -> Result<bool, ModuleError> {
        let frame = match self.claims {
            Some(claims) => match claims.dispatch(frame) {
                Some(frame) => frame,
                None => return Ok(true),
            },
            None => frame,
        };
        match session {
            Some(session) if session.dispatch(&frame) => return Ok(true),
            None if self.managed_settings && is_settings_frame(&frame) => {
                self.early_settings.push(frame);
                return Ok(true);
            }
            _ => {}
        }
        let header = frame.header;
        match header.ty {
            FrameType::Goodbye if header.channel == 0 => return Ok(false),
            FrameType::Goodbye => {
                clear_route_epoch(&mut self.epochs, header.channel, header.epoch);
                self.drop_unbound_requests();
            }
            FrameType::Ping if header.channel == 0 => send_pong(self.writer, &frame).await?,
            FrameType::Request if header.channel == 0 => {
                handle_control_request_with_readiness(
                    frame,
                    self.writer,
                    &mut self.epochs,
                    self.catalog_health,
                    &self.credentials,
                    self.quota_cache,
                    Some(self.waiting_for.health_detail()),
                    Vec::new(),
                )
                .await?;
                self.drop_unbound_requests();
            }
            FrameType::Request if self.epochs.get(&header.channel) == Some(&header.epoch) => {
                if self.held.len() == STARTUP_HOLD_LIMIT {
                    refuse_unready_request(self.writer, frame, &self.waiting_for).await?;
                } else {
                    self.held
                        .push_back((Instant::now() + STARTUP_HOLD_TIME, frame));
                }
            }
            _ => {}
        }
        Ok(true)
    }

    fn drop_unbound_requests(&mut self) {
        let epochs = &self.epochs;
        self.held
            .retain(|(_, frame)| epochs.get(&frame.header.channel) == Some(&frame.header.epoch));
    }
}

async fn wait_for_hold_deadline(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

async fn refuse_unready_request(
    writer: &mpsc::Sender<Frame>,
    frame: Frame,
    waiting_for: &WaitingFor,
) -> Result<(), ModuleError> {
    let trouble = waiting_for.trouble();
    let request = crate::routing_v1::parse_route_body(&frame.body).unwrap_or(Value::Null);
    let body = if request["method"] == crate::account_selection::ACCOUNT_FOR_OP {
        let (cause, message, reason) = match (waiting_for, &trouble) {
            (_, Some(trouble)) => (trouble.cause(), trouble.refusal(), trouble.health_detail()),
            (WaitingFor::State(_), None) => (
                "state_not_loaded",
                "Routing is loading its saved state; retry shortly.".into(),
                "routing just started and is still loading its saved state".into(),
            ),
            (WaitingFor::Settings(_), None) => (
                "settings_not_loaded",
                "Routing is awaiting its first settings view; retry shortly.".into(),
                "routing just started and hasn't received its settings yet".into(),
            ),
        };
        let retry_after_s = trouble.as_ref().map_or(1, Trouble::retry_after_s);
        let params = &request["params"];
        let exclusions: Vec<_> = params["candidates"]["accounts"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|candidate| {
                serde_json::json!({
                    "account_id": candidate["account_id"],
                    "reason": reason
                })
            })
            .collect();
        let code = "account_selection_unavailable";
        ErrorBody {
            code: code.into(),
            message,
            detail: Some(serde_json::json!({
                "code": code, "retry_after_s": retry_after_s,
                "retry_after_ms": retry_after_s * 1000,
                "cause": cause, "decision_id": params["decision_id"],
                "exclusions": exclusions
            })),
        }
    } else if let Some(trouble) = &trouble {
        ErrorBody {
            code: "routing_not_ready".into(),
            message: trouble.refusal(),
            detail: Some(serde_json::json!({
                "retryable": true, "retry_after_ms": trouble.retry_after_s() * 1000,
                "cause": trouble.cause()
            })),
        }
    } else {
        let mut detail = serde_json::json!({"retryable": true, "retry_after_ms": 1000});
        if let WaitingFor::State(_) = waiting_for {
            detail["cause"] = "state_not_loaded".into();
        }
        ErrorBody {
            code: "routing_not_ready".into(),
            message: format!("{}; retry shortly", waiting_for.health_detail()),
            detail: Some(detail),
        }
    };
    let header = frame.header;
    send_route_error_body(
        writer,
        header.ver,
        header.channel,
        header.epoch,
        header.corr,
        body,
    )
    .await
}

#[cfg(test)]
#[path = "startup_wait_tests.rs"]
mod tests;
