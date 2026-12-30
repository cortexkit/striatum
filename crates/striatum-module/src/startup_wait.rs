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
    causes::{self, common},
    health_report::{Area, Concern},
    managed_settings::{is_settings_frame, problem, Problem, Session, RETRY_AFTER_S, WAITING},
    registration_session::ClaimSession,
    repeated_failures::RepeatedFailures,
    route_binding::BoundRoutes,
    route_transport::{
        handle_control_request_with_readiness, send_pong, send_route_error_body, NotReady,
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
const SECOND_LOOK: Duration = Duration::from_millis(200);
const DAMAGED: &str = "AI Model Routing can't choose models or accounts because its database is damaged. Stop it, move `store.db` and the files that belong to it out of its data folder, and start it again. Your settings and logins stay.";

/// What requests are waiting for, as health checks and refusals name it.
enum WaitingFor {
    /// The saved state, and the fault that keeps routing from loading it.
    State(Option<StartupStorageFault>),
    /// The first settings for this file.
    Settings(PathBuf),
    Damaged(Option<Box<cortexkit_causes::Cause>>),
}

/// Why waiting alone may not end the wait.
enum Trouble<'a> {
    Storage(&'a StartupStorageFault),
    Settings(Problem),
}

#[derive(Clone)]
struct StartupStorageFault {
    fault: StorageFault,
    cause: Option<Box<cortexkit_causes::Cause>>,
}

impl Trouble<'_> {
    fn cause(&self) -> &'static str {
        match self {
            Self::Storage(_) => storage_answers::CAUSE,
            Self::Settings(_) => "settings_not_usable",
        }
    }

    fn concern(&self) -> Concern {
        match self {
            Self::Storage(failure) => {
                storage_answers::while_starting(failure.fault, failure.cause.as_deref().cloned())
            }
            Self::Settings(problem) => problem.while_starting(),
        }
    }

    fn refusal(&self) -> String {
        match self {
            Self::Storage(failure) => storage_answers::before_start(failure.fault),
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
    fn trouble(&self) -> Option<Trouble<'_>> {
        match self {
            Self::State(fault) => fault.as_ref().map(Trouble::Storage),
            Self::Settings(path) => problem(path).map(Trouble::Settings),
            Self::Damaged(_) => None,
        }
    }

    fn typed_causes(&self, trouble: Option<&Trouble<'_>>) -> Option<cortexkit_causes::Causes> {
        match (self, trouble) {
            (_, Some(Trouble::Storage(failure))) => {
                storage_answers::relay(failure.cause.as_deref().cloned())
            }
            (_, Some(Trouble::Settings(problem))) => {
                causes::merge(problem.typed_cause(false), None)
            }
            (Self::State(_), None) => common::single(&common::LOADING_DATA),
            (Self::Settings(_), None) => common::single(&common::LOADING_SETTINGS),
            (Self::Damaged(cause), None) => storage_answers::relay(cause.as_deref().cloned()),
        }
    }

    fn concern(&self) -> Concern {
        let (note, summary, definition) = match (self, self.trouble()) {
            (_, Some(trouble)) => return trouble.concern(),
            (Self::Damaged(cause), None) => return Concern {
                area: Area::Storage,
                note: "routing did not load its database because it is damaged".into(),
                summary: DAMAGED,
                cause: cause.as_deref().cloned(),
            },
            (Self::State(_), None) => (
                "loading routing's saved state",
                "AI Model Routing is still starting and loads its saved data; new requests have to wait a moment, and this ends by itself.",
                &common::LOADING_DATA,
            ),
            (Self::Settings(_), None) => (
                WAITING,
                "AI Model Routing is still starting and waits for its settings from the CortexKit service; it goes on by itself as soon as they arrive.",
                &common::LOADING_SETTINGS,
            ),
        };
        Concern {
            area: Area::Start,
            note: note.into(),
            summary,
            cause: causes::local_cause(definition, []),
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
    storage_fault: Option<StartupStorageFault>,
    routes: BoundRoutes,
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
    pub(super) routes: BoundRoutes,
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
            routes: BoundRoutes::default(),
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
        self.waiting_for = WaitingFor::State(self.storage_fault.clone());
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
        let mut saw_damage = false;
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
            if matches!(error, ModuleError::StartupStateDamaged(_)) {
                if saw_damage {
                    return Err(error);
                }
                // A failed disk read can look like damage. Check only once more.
                saw_damage = true;
                if self
                    .until(tokio::time::sleep(SECOND_LOOK), session)
                    .await?
                    .is_none()
                {
                    return Ok(None);
                }
                continue;
            }
            saw_damage = false;
            let fault = match &error {
                ModuleError::Store(failure) => StorageFault::of(failure.kind)
                    .filter(|fault| fault.can_pass())
                    .map(|fault| StartupStorageFault {
                        fault,
                        cause: failure.cause().cloned().map(Box::new),
                    }),
                _ => None,
            };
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

    pub(super) async fn damaged(
        mut self,
        failure: storage_answers::StoreFailure,
    ) -> Result<(), ModuleError> {
        tracing::error!(error = %failure, "routing cannot use its damaged database");
        self.waiting_for = WaitingFor::Damaged(failure.cause().cloned().map(Box::new));
        for (_, frame) in std::mem::take(&mut self.held) {
            refuse_unready_request(self.writer, frame, &self.waiting_for).await?;
        }
        for frame in std::mem::take(&mut self.early_settings) {
            self.answer(frame, None).await?;
        }
        loop {
            match self.next_event(std::future::pending::<()>()).await? {
                Event::Frame(frame) => {
                    if !self.answer(frame, None).await? {
                        return Ok(());
                    }
                }
                Event::Closed => return Ok(()),
                Event::Done(()) => unreachable!("pending work never ends"),
            }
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
            routes: self.routes,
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
        let damaged = matches!(self.waiting_for, WaitingFor::Damaged(_));
        match session {
            Some(session) if session.dispatch(&frame) => return Ok(true),
            None if self.managed_settings && is_settings_frame(&frame) => {
                if damaged {
                    if frame.header.ty == FrameType::Request {
                        refuse_unready_request(self.writer, frame, &self.waiting_for).await?;
                    }
                } else {
                    self.early_settings.push(frame);
                }
                return Ok(true);
            }
            _ => {}
        }
        let header = frame.header;
        match header.ty {
            FrameType::Goodbye if header.channel == 0 => return Ok(false),
            FrameType::Goodbye => {
                self.routes.release(header.channel, header.epoch);
                self.drop_unbound_requests();
            }
            FrameType::Ping if header.channel == 0 => send_pong(self.writer, &frame).await?,
            FrameType::Request if header.channel == 0 => {
                handle_control_request_with_readiness(
                    frame,
                    self.writer,
                    &self.routes,
                    self.catalog_health,
                    &self.credentials,
                    self.quota_cache,
                    Some(if damaged {
                        NotReady::Damaged(self.waiting_for.concern())
                    } else {
                        NotReady::Starting(self.waiting_for.concern())
                    }),
                    Vec::new(),
                )
                .await?;
                self.drop_unbound_requests();
            }
            FrameType::Request if self.routes.is_bound(header.channel, header.epoch) => {
                if damaged || self.held.len() == STARTUP_HOLD_LIMIT {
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
        let routes = &self.routes;
        self.held
            .retain(|(_, frame)| routes.is_bound(frame.header.channel, frame.header.epoch));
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
    let method = request["method"].as_str().unwrap_or_default();
    let damaged = matches!(waiting_for, WaitingFor::Damaged(_));
    let mut body = if method == crate::account_selection::ACCOUNT_FOR_OP {
        let (cause, message, reason) = match (waiting_for, &trouble) {
            (_, Some(trouble)) => (trouble.cause(), trouble.refusal(), trouble.concern().note),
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
            (WaitingFor::Damaged(_), None) => (
                storage_answers::CAUSE,
                DAMAGED.into(),
                "routing's database is damaged".into(),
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
        let mut detail = serde_json::json!({
            "code": code, "cause": cause, "decision_id": params["decision_id"],
            "exclusions": exclusions
        });
        if damaged {
            detail["retryable"] = false.into();
        } else {
            detail["retry_after_s"] = retry_after_s.into();
            detail["retry_after_ms"] = (retry_after_s * 1000).into();
        }
        ErrorBody {
            code: code.into(),
            message,
            detail: Some(detail),
        }
    } else if damaged {
        ErrorBody {
            code: "store_error".into(),
            message: DAMAGED.into(),
            detail: Some(serde_json::json!({"retryable": false, "cause": storage_answers::CAUSE})),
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
            message: format!("{}; retry shortly", waiting_for.concern().note),
            detail: Some(detail),
        }
    };
    let header = frame.header;
    if crate::routing_v1::early_cause_allowed(method, &request["params"]) {
        body.detail = causes::attach_to_detail(
            body.detail,
            waiting_for.typed_causes(trouble.as_ref()).as_ref(),
        );
    }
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
