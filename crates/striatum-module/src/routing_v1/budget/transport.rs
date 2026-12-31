use std::borrow::Cow;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cortexkit_role_budget::{
    decode_verdict_reply_with_approval, decode_verdict_reply_with_limits, ReleaseRequest,
    ReplyDecodeError, UnpricedVerdictRequest, Verdict, VerdictAsk, VerdictReply, VerdictRequest,
    BUDGET_RUN_ESTIMATE_CAPABILITY, BUDGET_STRICT_PLACEMENT_CAPABILITY, BUDGET_UNPRICED_CAPABILITY,
    BUDGET_UNPRICED_EXTEND_CAPABILITY, CONTRACT, LIMITS_KNOWN_CONSUMER, MALFORMED,
    OPEN_SPEND_LIMIT_CONSUMER,
};
use serde_json::{json, Value};
use subc_client_rs::{
    CallError, CallOptions, NotSentCause, OutcomeUnknownCause, RequestBody, SubcConsumer,
};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::time::{timeout, timeout_at, Instant};

use super::model_spend::{self, Learning, ModelSpend, Question};
use super::return_hold::{Exposure, ReturnHold};

mod unsettled_channel;
mod withdrawal;

const DEADLINE: Duration = Duration::from_millis(300);
/// The reason when the owner turns down the strict form of a placement.
pub(super) const CANNOT_READ_STRICT: &str = "owner_cannot_read_strict_placement";
const INCONSISTENT_LIMITS: &str = "owner_limits_require_strict_placement";
const WARM_DEADLINE: Duration = Duration::from_secs(2);

#[inline(always)]
fn reply_timeout() -> Duration {
    #[cfg(test)]
    if !crate::test_thread_state::keeping_real_verdict_deadline() {
        return Duration::from_secs(30);
    }
    DEADLINE
}

/// How long a request that starts asking now may wait for its answers.
pub(super) fn verdict_deadline() -> Instant {
    Instant::now() + reply_timeout()
}

/// Shared by the lookup and paid question, but not by a settings restart.
pub(super) struct VerdictWindow {
    pub(super) deadline: Instant,
    waited_for_record: bool,
}

impl VerdictWindow {
    pub(super) fn start() -> Self {
        Self {
            deadline: verdict_deadline(),
            waited_for_record: false,
        }
    }

    pub(super) async fn save<T>(&mut self, write: impl Future<Output = T>) -> T {
        // The writer must settle even if the remaining time for a verdict runs out.
        self.saved_record();
        write.await
    }

    pub(super) fn saved_record(&mut self) {
        self.waited_for_record = true;
    }

    pub(super) fn failed_after_save(&self, observation: &Observation) -> bool {
        self.waited_for_record
            && observation
                .unavailable
                .as_deref()
                .is_some_and(|reason| observation.question.is_none() || reason == "timed_out")
    }
}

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
    owner: Option<Owner>,
    catalog_complete: bool,
    consumer: Option<Arc<SubcConsumer>>,
    choice_revision: u64,
    warming: bool,
    warm_pending: bool,
    unsettled_warm: unsettled_channel::Warm,
    model_spend: ModelSpend,
    withdrawal_issuers: withdrawal::Issuers,
    #[cfg(test)]
    before_final_send: Option<Box<dyn FnOnce() + Send>>,
    #[cfg(test)]
    before_withdrawal_send: Option<Box<dyn FnOnce() + Send>>,
}

/// The Spending Tracker as the service's module list describes it. An update
/// replaces the whole entry, so a new version never keeps the old one's promises.
#[derive(Clone, PartialEq, Eq)]
struct Owner {
    module: String,
    /// It accepts a request that names no estimate.
    unpriced: bool,
    /// It also accepts such a request for a hold that is already open.
    unpriced_extend: bool,
    run_estimate: bool,
    run_approval_placement: bool,
    /// It compares a repeated placement with the earlier one when asked to.
    strict_placement: bool,
    release_unused: bool,
    limits_known: bool,
}

impl State {
    fn endpoint(&self) -> Result<Endpoint, &'static str> {
        Ok(Endpoint {
            consumer: self.consumer.clone().ok_or("no_daemon_connection_yet")?,
            owner: self.owner.clone().ok_or("no_owner_running_in_catalog")?,
        })
    }

    fn still_routes_to(&self, endpoint: &Endpoint) -> bool {
        self.owner
            .as_ref()
            .is_some_and(|owner| owner.module == endpoint.owner.module)
            && self
                .consumer
                .as_ref()
                .is_some_and(|consumer| Arc::ptr_eq(consumer, &endpoint.consumer))
    }
}

#[derive(Clone)]
pub(super) struct Endpoint {
    consumer: Arc<SubcConsumer>,
    owner: Owner,
}

pub(super) struct ChoiceEndpoint {
    endpoint: Endpoint,
    generation: u64,
    revision: u64,
}

impl ChoiceEndpoint {
    fn matches(&self, state: &State) -> bool {
        self.revision == state.choice_revision
            && Some(self.generation) == state.model_spend.try_generation()
            && state.still_routes_to(&self.endpoint)
            && state.owner.as_ref() == Some(&self.endpoint.owner)
    }
}

impl std::fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BudgetEndpoint").finish_non_exhaustive()
    }
}

/// Kept separately from the request verdict: learning a limits value doesn't grant a hold.
#[derive(Default)]
pub(super) struct Observation {
    pub(super) question: Option<SentQuestion>,
    pub(super) learning: Learning,
    pub(super) superseded_before_send: bool,
    pub(super) unavailable: Option<Cow<'static, str>>,
    pub(super) damage_causes: Option<Value>,
    pub(super) approval: Option<super::approvals::PendingSave>,
    pub(super) resolved_approval: bool,
    pub(super) approval_stamp: Option<super::approval_resolution::Stamp>,
    pub(super) explicit_card: Option<String>,
    expected_generation: Option<u64>,
    placement_run: Option<PlacementRunGuard>,
}

#[derive(Clone, Copy)]
pub(super) struct VerdictHooks<'a> {
    pub(super) spending_unsettled: bool,
    pub(super) reconstructing_placement: bool,
    pub(super) search_run_is_bound: bool,
    pub(super) before_send: Option<&'a SaveQuestion<'a>>,
    pub(super) check_choice: Option<&'a ChoiceGuard<'a>>,
    pub(super) can_send: &'a (dyn Fn(&str, &VerdictRequest) -> bool + Sync),
    pub(super) stamp_approval:
        &'a (dyn Fn(&str, &str) -> Option<super::approval_resolution::Stamp> + Sync),
    pub(super) read_reply: &'a (dyn Fn(
        &str,
        &VerdictRequest,
        &VerdictReply,
    ) -> Result<Option<super::approvals::PendingSave>, ()>
             + Sync),
}

pub(super) type SaveQuestion<'a> = dyn Fn(
        Endpoint,
        VerdictAsk,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<(), &'static str>> + Send + 'a>>
    + Sync
    + 'a;

type ChoiceGuard<'a> =
    dyn Fn(&Endpoint, &VerdictRequest, &VerdictAsk) -> Result<(), &'static str> + Sync + 'a;

pub(super) const CHOICE_CHANGED: &str = "choice_terms_changed";
pub(super) const PLACEMENT_DESCRIPTION_CHANGED: &str = "placement_description_changed";

enum QuestionGuard<'a> {
    Choice(&'a VerdictRequest, bool),
    KeySearch(&'a VerdictRequest, bool),
}

#[derive(Clone, Copy)]
enum PlacementRunGuard {
    New,
    Reconstructed { named: Option<bool> },
}

/// A question may have reached the owner even when Routing has no readable answer.
pub(super) struct SentQuestion {
    pub(super) stamp: Question,
    pub(super) ask: VerdictAsk,
}

impl Observation {
    pub(super) fn requires_tracker_update(&self) -> bool {
        self.unavailable.as_deref() == Some(INCONSISTENT_LIMITS)
    }

    pub(super) async fn wait_for_final_save(&mut self, deadline: Instant) {
        if self.learning.tightening {
            if let Some(save) = self.learning.save.take() {
                let _ = timeout_at(deadline, save.settled()).await;
            }
        }
    }
}

/// Why there is no verdict.
struct Refused {
    reason: Cow<'static, str>,
    /// The Spending Tracker objected to the estimate, or to its absence.
    estimate: bool,
    damage_causes: Option<Value>,
}

impl Refused {
    fn new(reason: impl Into<Cow<'static, str>>) -> Self {
        Self {
            reason: reason.into(),
            estimate: false,
            damage_causes: None,
        }
    }

    fn by_owner(code: String, detail: Option<&Value>) -> Self {
        if code == MALFORMED && detail.is_some_and(|detail| detail["field"] == "strict_placement") {
            return Self::new(CANNOT_READ_STRICT);
        }
        Self {
            estimate: code == MALFORMED
                && detail.is_some_and(|detail| detail["field"] == "est_cost_nanos"),
            damage_causes: super::tracker_damage::causes(&code, detail),
            reason: code.into(),
        }
    }
}

/// The same request without its estimate.
fn without_estimate(request: &VerdictRequest) -> UnpricedVerdictRequest {
    let mut unpriced = UnpricedVerdictRequest::new(&request.request_id, request.kind);
    unpriced.agent_id.clone_from(&request.agent_id);
    unpriced.project_id.clone_from(&request.project_id);
    unpriced.credential_id.clone_from(&request.credential_id);
    unpriced.decision_id.clone_from(&request.decision_id);
    unpriced.hold_id.clone_from(&request.hold_id);
    unpriced.card = request.card;
    unpriced.strict_placement = request.strict_placement;
    unpriced.run.clone_from(&request.run);
    unpriced
}

/// `request` in the form in which it is sent.
pub(super) fn as_sent(request: &VerdictRequest, unpriced: bool) -> VerdictAsk {
    if unpriced {
        VerdictAsk::Unpriced(without_estimate(request))
    } else {
        VerdictAsk::Priced(request.clone())
    }
}

impl Endpoint {
    pub(super) fn module(&self) -> &str {
        &self.owner.module
    }

    /// The version that takes a run's estimate also returns a hold by its request
    /// id alone, so a search for the hold can't change what the id stands for.
    pub(super) fn accepts_run_estimate(&self) -> bool {
        self.owner.run_estimate
    }

    pub(super) fn accepts_placement_run(&self) -> bool {
        self.owner.run_approval_placement
    }

    pub(super) fn accepts_strict_placement(&self) -> bool {
        self.owner.strict_placement
    }

    pub(super) fn inconsistent_limits(&self) -> bool {
        self.owner.limits_known && !self.accepts_strict_placement()
    }

    /// Whether this Spending Tracker can read an earlier question exactly as it
    /// was sent. `unpriced` says that it went out without its estimate.
    pub(super) fn accepts_unchanged(&self, request: &VerdictRequest, unpriced: bool) -> bool {
        (request.strict_placement.is_none() || self.accepts_strict_placement())
            && (request.est_covers.is_none() || self.accepts_run_estimate())
            && (!unpriced || self.accepts_without_estimate(request))
    }

    async fn call(
        &self,
        transport: &Transport,
        method: &str,
        params: impl serde::Serialize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CallError> {
        let body = call_body(method, params);
        self.send(body, timeout, transport.limits_known(self)).await
    }

    async fn send(
        &self,
        body: Vec<u8>,
        timeout: Duration,
        declares_limits: bool,
    ) -> Result<Vec<u8>, CallError> {
        #[cfg(test)]
        crate::routing_v1::pin_search_trace::count(
            crate::routing_v1::pin_search_trace::Event::SpendingCall,
        );
        let options = Self::call_options(timeout, declares_limits);
        self.consumer
            .call(
                RouteTarget::ManagementSurface {
                    module_id: self.owner.module.clone(),
                },
                BindIdentity::new(crate::DEFAULT_MODULE_ID, "spending-limit"),
                body,
                options,
            )
            .await
    }

    fn call_options(timeout: Duration, declares_limits: bool) -> CallOptions {
        let mut options = CallOptions {
            timeout,
            ..Default::default()
        }
        .with_consumer_capability(OPEN_SPEND_LIMIT_CONSUMER)
        .expect("the spending contract declares a valid capability");
        if declares_limits {
            options = options
                .with_consumer_capability(LIMITS_KNOWN_CONSUMER)
                .expect("the spending contract declares a valid capability");
        }
        options
    }

    pub(super) fn omits_estimate_for_all_placements(&self) -> bool {
        self.owner.unpriced && self.owner.unpriced_extend
    }

    /// Whether this Spending Tracker accepts `request` without its estimate.
    /// The contract demands one beside a maximum cost and for media.
    fn accepts_without_estimate(&self, request: &VerdictRequest) -> bool {
        self.owner.unpriced
            && (request.hold_id.is_none() || self.owner.unpriced_extend)
            && request.max_cost_nanos.is_none()
            && request.media.is_none()
            && request.est_covers.is_none()
    }

    /// Ask for a verdict. `unpriced` says to leave the estimate out, and is
    /// changed to say what was sent last.
    async fn verdict(
        &self,
        transport: &Transport,
        request: &VerdictRequest,
        unpriced: &mut bool,
        deadline: Instant,
        unchanged: bool,
        observation: &mut Observation,
        hooks: VerdictHooks<'_>,
    ) -> Result<VerdictReply, Refused> {
        if request.est_covers.is_some() && !self.accepts_run_estimate() {
            return Err(Refused::new("owner_cannot_read_run_estimate"));
        }
        if unchanged {
            // The card of an extension or a strict placement answers the exact
            // body that opened it, including whether the estimate was omitted.
            return self
                .ask(transport, request, *unpriced, deadline, observation, hooks)
                .await
                .map_err(|refused| {
                    if hooks.check_choice.is_some() && refused.estimate {
                        Refused::new(CHOICE_CHANGED)
                    } else {
                        refused
                    }
                });
        }
        let accepted = self.accepts_without_estimate(request);
        *unpriced &= accepted;
        let mut answer = self
            .ask(transport, request, *unpriced, deadline, observation, hooks)
            .await;
        // A request id that was first asked without an estimate has to stay
        // so. Routing can't always know that it was: a run may be renewed after
        // a restart, when its model has a price again. The refusal says so.
        if accepted && answer.as_ref().is_err_and(|refused| refused.estimate) {
            *unpriced = !*unpriced;
            answer = self
                .ask(transport, request, *unpriced, deadline, observation, hooks)
                .await;
        }
        answer
    }

    async fn ask(
        &self,
        transport: &Transport,
        request: &VerdictRequest,
        unpriced: bool,
        deadline: Instant,
        observation: &mut Observation,
        hooks: VerdictHooks<'_>,
    ) -> Result<VerdictReply, Refused> {
        // A fallback for a rejected estimate is a new send. An unsent fallback
        // must not inherit evidence from the form the owner already rejected.
        observation.question = None;
        observation.approval_stamp = None;
        let (body, ask) = if unpriced {
            let params = without_estimate(request);
            (
                call_body("budget.verdict", &params),
                VerdictAsk::Unpriced(params),
            )
        } else {
            (
                call_body("budget.verdict", request),
                VerdictAsk::Priced(request.clone()),
            )
        };
        if let Some(save) = hooks.before_send {
            if !(hooks.can_send)(self.module(), request) {
                return Err(Refused::new("approval_issuer_changed"));
            }
            timeout_at(deadline, save(self.clone(), ask.clone()))
                .await
                .map_err(|_| Refused::new("timed_out"))?
                .map_err(Refused::new)?;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(Refused::new("timed_out"));
        }
        let reply = if hooks.spending_unsettled {
            self.dispatch_opted_in(transport, request, body, ask, deadline, observation, hooks)
                .await?
        } else {
            let stamp = self.stamp_send(transport, request, ask, observation, hooks)?;
            self.send(body, left, stamp.declares_limits).await
        };
        if reply.as_ref().is_err_and(never_forwarded) {
            observation.question = None;
        }
        let reply = reply.map_err(|error| match error {
            CallError::Module(body) => Refused::by_owner(body.code, body.detail.as_ref()),
            error => Refused::new(call_failure_reason(&error)),
        })?;
        let decoded = decode_verdict_reply_with_approval(&reply).map_err(|error| match error {
            ReplyDecodeError::Refused { code, detail, .. } => {
                Refused::by_owner(code, detail.as_ref())
            }
            _ => Refused::new("unreadable_answer"),
        })?;
        observation.approval =
            (hooks.read_reply)(self.module(), request, &decoded).map_err(|()| {
                observation.resolved_approval = true;
                Refused::new("resolved_approval")
            })?;
        // The verdict decoder has accepted the answer. Card metadata on a
        // definitive reply, when supplied, names its card rather than guessing
        // from the request ID. Invalid metadata can't resolve any card.
        if matches!(
            decoded.verdict,
            Verdict::Allow { .. } | Verdict::Refuse { .. }
        ) {
            let body = serde_json::from_slice::<Value>(&reply).ok();
            if let Some(card) = body.as_ref().and_then(|body| body["result"].get("card_id")) {
                observation.explicit_card =
                    card.as_str().filter(|id| !id.is_empty()).map(str::to_owned);
                if observation.explicit_card.is_none() {
                    observation.approval_stamp = None;
                }
            }
        }
        let stamp = observation
            .question
            .as_ref()
            .expect("a reply has a send stamp")
            .stamp;
        // A bad limits member is not a bad verdict. Only the approval decoder
        // decides whether there is a readable verdict to use or learn from.
        let limits = if stamp.declares_limits && matches!(decoded.verdict, Verdict::Allow { .. }) {
            decode_verdict_reply_with_limits(&reply)
                .ok()
                .and_then(|(_, limits)| limits)
        } else {
            None
        };
        let state = transport.0.lock().unwrap();
        observation.learning =
            state
                .model_spend
                .learn(self.module(), stamp, &decoded.verdict, limits);
        Ok(decoded)
    }

    fn stamp_send(
        &self,
        transport: &Transport,
        request: &VerdictRequest,
        ask: VerdictAsk,
        observation: &mut Observation,
        hooks: VerdictHooks<'_>,
    ) -> Result<Question, Refused> {
        if let Some(check) = hooks.check_choice {
            let current = transport.endpoint().map_err(Refused::new)?;
            if current.module() != self.module() {
                return Err(Refused::new("selected_owner_changed"));
            }
            check(&current, request, &ask).map_err(Refused::new)?;
        }
        let stamp = transport
            .send_context(
                self,
                observation.expected_generation,
                (hooks.spending_unsettled || hooks.before_send.is_some())
                    && !super::moves::only_looks_for_hold(request),
                if hooks.before_send.is_some() {
                    Some(QuestionGuard::KeySearch(
                        request,
                        matches!(ask, VerdictAsk::Unpriced(_)),
                    ))
                } else if hooks.check_choice.is_some() {
                    Some(QuestionGuard::Choice(
                        request,
                        matches!(ask, VerdictAsk::Unpriced(_)),
                    ))
                } else {
                    None
                },
                observation.placement_run,
            )
            .map_err(|reason| {
                observation.superseded_before_send = reason == "selected_owner_changed";
                Refused::new(reason)
            })?;
        if !(hooks.can_send)(self.module(), request) {
            return Err(Refused::new("approval_issuer_changed"));
        }
        observation.approval_stamp = (hooks.stamp_approval)(self.module(), &request.request_id);
        observation.question = Some(SentQuestion { stamp, ask });
        Ok(stamp)
    }
}

fn call_body(method: &str, params: impl serde::Serialize) -> Vec<u8> {
    json!({"method":method,"params":params})
        .to_string()
        .into_bytes()
}

fn never_forwarded(error: &CallError) -> bool {
    // NotSent describes the final SDK attempt, which may have followed an
    // earlier attempt whose result was lost. Use the whole call's evidence.
    error.never_forwarded() == Some(true)
        || matches!(
            error,
            CallError::DaemonTooOld { .. } | CallError::StaleRouteHandle(_)
        )
}

fn call_failure_reason(error: &CallError) -> Cow<'static, str> {
    if error.outcome_cause() == Some(OutcomeUnknownCause::Deadline)
        || error.not_sent_cause() == Some(NotSentCause::WriterCapacity)
    {
        return "timed_out".into();
    }
    if error.not_sent_cause() == Some(NotSentCause::InvalidResponse) {
        return "unreadable_answer".into();
    }
    error
        .code()
        .or_else(|| {
            error
                .route_open_refusal()
                .map(|refusal| refusal.code.as_str())
        })
        .map_or(Cow::Borrowed("call_failed"), |code| {
            Cow::Owned(code.to_owned())
        })
}

fn catalog_owner(modules: &Value) -> Option<Owner> {
    // budget/v1 has one owner; route.open decides if it can answer during a restart.
    modules
        .as_array()?
        .iter()
        .find_map(Owner::from_catalog_entry)
}

impl Owner {
    fn from_catalog_entry(module: &Value) -> Option<Self> {
        let provides = |capability: &str| {
            module["capabilities"]["provides"]
                .as_array()
                .is_some_and(|provided| provided.iter().any(|name| name == capability))
        };
        if !super::super::runners::catalog_entry_present(module) || !provides(CONTRACT) {
            return None;
        }
        Some(Owner {
            module: module["module_id"].as_str()?.to_owned(),
            unpriced: provides(BUDGET_UNPRICED_CAPABILITY),
            unpriced_extend: provides(BUDGET_UNPRICED_EXTEND_CAPABILITY),
            run_estimate: provides(BUDGET_RUN_ESTIMATE_CAPABILITY),
            run_approval_placement: provides(
                cortexkit_role_budget::BUDGET_RUN_APPROVAL_PLACEMENT_CAPABILITY,
            ),
            strict_placement: provides(BUDGET_STRICT_PLACEMENT_CAPABILITY),
            release_unused: provides(cortexkit_role_budget::BUDGET_RELEASE_UNUSED_CAPABILITY),
            limits_known: model_spend::provides_limits(module),
        })
    }
}

impl Transport {
    pub(super) fn choice_endpoint(
        &self,
        issuer: &Endpoint,
        generation: u64,
    ) -> Option<ChoiceEndpoint> {
        let state = self.0.try_lock().ok()?;
        let proof = ChoiceEndpoint {
            endpoint: issuer.clone(),
            generation,
            revision: state.choice_revision,
        };
        proof.matches(&state).then_some(proof)
    }

    pub(super) fn choice_endpoint_is_current(&self, proof: &ChoiceEndpoint) -> bool {
        self.0.try_lock().is_ok_and(|state| proof.matches(&state))
    }

    pub(super) fn try_resolution_current(
        &self,
        endpoint: &Endpoint,
        generation: Option<u64>,
    ) -> bool {
        self.0.try_lock().is_ok_and(|state| {
            state.still_routes_to(endpoint)
                && generation.is_some_and(|generation| {
                    state.model_spend.try_generation() == Some(generation)
                })
        })
    }

    pub(super) fn is_current(&self, endpoint: &Endpoint) -> bool {
        self.0.lock().unwrap().still_routes_to(endpoint)
    }

    #[cfg(test)]
    pub(super) fn set_before_final_send(&self, action: impl FnOnce() + Send + 'static) {
        self.0.lock().unwrap().before_final_send = Some(Box::new(action));
    }

    #[cfg(test)]
    pub(super) fn before_final_send(&self) {
        let action = self.0.lock().unwrap().before_final_send.take();
        if let Some(action) = action {
            action();
        }
    }

    pub(super) fn with_model_spend(model_spend: ModelSpend) -> Self {
        Self(Arc::new(Mutex::new(State {
            model_spend,
            ..State::default()
        })))
    }

    pub(super) fn model_spend(&self) -> ModelSpend {
        self.0.lock().unwrap().model_spend.clone()
    }

    pub(super) fn endpoint(&self) -> Result<Endpoint, &'static str> {
        self.0.lock().unwrap().endpoint()
    }

    pub(super) fn verdict_endpoint(
        &self,
        spend_check_wait: bool,
    ) -> (Result<Endpoint, &'static str>, Option<u64>) {
        let state = self.0.lock().unwrap();
        (
            state.endpoint(),
            spend_check_wait.then(|| state.model_spend.generation()),
        )
    }

    pub(super) fn has_complete_description(&self, endpoint: &Endpoint) -> bool {
        let state = self.0.lock().unwrap();
        state.catalog_complete && state.still_routes_to(endpoint)
    }

    fn limits_known(&self, endpoint: &Endpoint) -> bool {
        let state = self.0.lock().unwrap();
        if state.still_routes_to(endpoint) {
            state.owner.as_ref().is_some_and(|owner| owner.limits_known)
        } else {
            endpoint.owner.limits_known
        }
    }

    fn send_context(
        &self,
        endpoint: &Endpoint,
        expected_generation: Option<u64>,
        requires_consistent_limits: bool,
        guard: Option<QuestionGuard<'_>>,
        placement_run: Option<PlacementRunGuard>,
    ) -> Result<Question, &'static str> {
        // A catalog refresh can land between a hold lookup and an extension.
        // Check the selected route and generation when stamping the send.
        // Reachability can move to another module while both remain installed.
        let state = self.0.lock().unwrap();
        let current = state.still_routes_to(endpoint);
        if let Some(guard) = placement_run {
            let supported = state
                .owner
                .as_ref()
                .is_some_and(|owner| owner.run_approval_placement);
            let readable = match guard {
                PlacementRunGuard::New => supported,
                PlacementRunGuard::Reconstructed { named } => {
                    state.catalog_complete && named.is_none_or(|named| named == supported)
                }
            };
            if !current || !readable {
                return Err(PLACEMENT_DESCRIPTION_CHANGED);
            }
        }
        if expected_generation.is_some() && !current {
            return Err("selected_owner_changed");
        }
        let limits_known = current && state.owner.as_ref().is_some_and(|owner| owner.limits_known);
        if requires_consistent_limits
            && current
            && state.owner.as_ref().is_some_and(|owner| {
                !owner.strict_placement && (limits_known || endpoint.owner.strict_placement)
            })
        {
            return Err(INCONSISTENT_LIMITS);
        }
        if let Some(guard) = guard {
            let (request, omitted, changed) = match guard {
                QuestionGuard::Choice(request, omitted) => (request, omitted, CHOICE_CHANGED),
                QuestionGuard::KeySearch(request, omitted) if current => {
                    (request, omitted, "key_search_issuer_changed")
                }
                QuestionGuard::KeySearch(..) => return Err("key_search_issuer_changed"),
            };
            if !state
                .endpoint()
                .is_ok_and(|owner| owner.accepts_unchanged(request, omitted))
            {
                return Err(changed);
            }
        }
        state
            .model_spend
            .question_for(expected_generation, limits_known)
            .ok_or("selected_owner_changed")
    }

    pub(super) fn replace_catalog(
        &self,
        modules: &Value,
        complete: Option<bool>,
        consumer: &Arc<SubcConsumer>,
    ) {
        let mut state = self.0.lock().unwrap();
        state.catalog_complete = complete != Some(false);
        state.model_spend.observe_catalog(modules, complete);
        let owner = catalog_owner(modules);
        let binding = |owner: &Option<Owner>| {
            owner
                .as_ref()
                .map(|owner| (owner.module.clone(), owner.limits_known))
        };
        let changed = binding(&state.owner) != binding(&owner)
            || state
                .consumer
                .as_ref()
                .is_none_or(|old| !Arc::ptr_eq(old, consumer));
        state.choice_revision = state.choice_revision.wrapping_add(1);
        state.owner = owner;
        state.withdrawal_issuers = withdrawal::Issuers::from_catalog(modules);
        state.consumer = Some(Arc::clone(consumer));
        if state.owner.is_none() {
            state.warm_pending = false;
            state.unsettled_warm.pending = false;
        } else if changed {
            self.queue_warm_up(&mut state);
            self.queue_unsettled_warm_up(&mut state);
        }
    }

    pub(super) fn clear_consumer(&self) {
        let mut state = self.0.lock().unwrap();
        state.choice_revision = state.choice_revision.wrapping_add(1);
        state.consumer = None;
        state.warm_pending = false;
        state.unsettled_warm.pending = false;
    }

    fn queue_warm_up(&self, state: &mut State) {
        // Keep only one follow-up when refreshes or failed verdicts overlap.
        // Use the current endpoint when it starts; no admission waits for it.
        state.warm_pending = true;
        if std::mem::replace(&mut state.warming, true) {
            return;
        }
        let transport = self.clone();
        tokio::spawn(async move {
            loop {
                let endpoint = {
                    let mut state = transport.0.lock().unwrap();
                    let endpoint = if std::mem::take(&mut state.warm_pending) {
                        state.endpoint().ok()
                    } else {
                        None
                    };
                    if endpoint.is_none() {
                        state.warming = false;
                    }
                    endpoint
                };
                let Some(endpoint) = endpoint else { break };
                // Open the same cached route as the verdict without asking for a hold.
                let _ = timeout(
                    WARM_DEADLINE,
                    endpoint.call(&transport, "spend.limits.status", json!({}), WARM_DEADLINE),
                )
                .await;
            }
        });
    }

    #[cfg(test)]
    pub(super) fn owner_for_test(&self) -> Option<String> {
        let state = self.0.lock().unwrap();
        state.owner.as_ref().map(|owner| owner.module.clone())
    }

    /// `unpriced` asks to leave the estimate out. Afterwards it says whether
    /// the Spending Tracker was asked that way; without the capability, or
    /// without a Spending Tracker, it wasn't. `deadline` comes from
    /// [`verdict_deadline`], once for all questions that one request asks.
    /// `unchanged` repeats an earlier question exactly as it was sent.
    /// `expected_generation` is the opted-in attempt's owner generation.
    #[cfg(test)]
    pub(super) async fn verdict(
        &self,
        endpoint: Result<Endpoint, &'static str>,
        request: &VerdictRequest,
        unpriced: &mut bool,
        deadline: Instant,
        unchanged: bool,
        expected_generation: Option<u64>,
    ) -> (Option<Endpoint>, Option<VerdictReply>, Observation) {
        self.guarded_verdict(
            endpoint,
            request,
            unpriced,
            deadline,
            unchanged,
            expected_generation,
            VerdictHooks {
                before_send: None,
                spending_unsettled: false,
                reconstructing_placement: false,
                search_run_is_bound: false,
                check_choice: None,
                can_send: &|_, _| true,
                stamp_approval: &|_, _| None,
                read_reply: &|_, _, _| Ok(None),
            },
        )
        .await
    }

    pub(super) async fn guarded_verdict(
        &self,
        endpoint: Result<Endpoint, &'static str>,
        request: &VerdictRequest,
        unpriced: &mut bool,
        deadline: Instant,
        unchanged: bool,
        expected_generation: Option<u64>,
        hooks: VerdictHooks<'_>,
    ) -> (Option<Endpoint>, Option<VerdictReply>, Observation) {
        // Use the same catalog entry that chose the estimate. A replacement
        // can declare different capabilities even under the same module id.
        let mut observation = Observation {
            expected_generation,
            // An exact repeat already belongs to this issuer. A catalog
            // refresh cannot change the run the issuer expects on that id.
            placement_run: if hooks.reconstructing_placement {
                Some(PlacementRunGuard::Reconstructed {
                    named: (request.est_covers.is_none() && request.hold_id.is_none())
                        .then_some(request.run.is_some()),
                })
            } else if !unchanged && !hooks.search_run_is_bound && request.run.is_some() {
                Some(PlacementRunGuard::New)
            } else {
                None
            },
            ..Observation::default()
        };
        let answered = match &endpoint {
            Ok(_) if deadline <= Instant::now() => Err(Refused::new("timed_out")),
            Ok(endpoint) => timeout_at(
                deadline,
                endpoint.verdict(
                    self,
                    request,
                    unpriced,
                    deadline,
                    unchanged,
                    &mut observation,
                    hooks,
                ),
            )
            .await
            .unwrap_or_else(|_| Err(Refused::new("timed_out"))),
            Err(reason) => {
                *unpriced = false;
                Err(Refused::new(*reason))
            }
        };
        // A media approval reply is unexpected for a model request; track Ask only to close its card.
        let (answered, unexpected_card) = match answered {
            Ok(
                ask @ VerdictReply {
                    verdict: Verdict::Ask { .. },
                    ..
                },
            ) => (Err(Refused::new("unreadable_answer")), Some(ask)),
            Ok(VerdictReply {
                verdict: Verdict::Declined { .. },
                ..
            }) => (Err(Refused::new("unreadable_answer")), None),
            answer => (answer, None),
        };
        let mut state = self.0.lock().unwrap();
        match answered {
            Ok(verdict) => {
                if !(expected_generation.is_some()
                    && observation.learning.superseded
                    && matches!(verdict.verdict, Verdict::Allow { .. }))
                    && std::mem::take(&mut state.outage)
                {
                    crate::info_operator(
                        "[striatum] INFO: budget/v1 owner is answering again".into(),
                    );
                }
                (endpoint.ok(), Some(verdict), observation)
            }
            Err(Refused {
                reason,
                damage_causes,
                ..
            }) => {
                if reason != CHOICE_CHANGED
                    && endpoint
                        .as_ref()
                        .is_ok_and(|endpoint| state.still_routes_to(endpoint))
                {
                    if reason == CANNOT_READ_STRICT {
                        // An older version runs than the module list says.
                        if let Some(owner) =
                            state.owner.as_mut().filter(|owner| owner.strict_placement)
                        {
                            owner.strict_placement = false;
                            state.choice_revision = state.choice_revision.wrapping_add(1);
                        }
                    }
                    self.queue_warm_up(&mut state);
                }
                if reason != CHOICE_CHANGED && hooks.spending_unsettled && endpoint.is_ok() {
                    state.unsettled_warm.needed = true;
                    self.queue_unsettled_warm_up(&mut state);
                }
                observation.unavailable = Some(reason);
                observation.damage_causes = damage_causes;
                (
                    endpoint.ok().filter(|_| unexpected_card.is_some()),
                    unexpected_card,
                    observation,
                )
            }
        }
    }

    pub(super) fn proceeded_unchecked(&self, reason: &str) {
        if !std::mem::replace(&mut self.0.lock().unwrap().outage, true) {
            crate::warn_operator(format!("[striatum] WARN: budget/v1 owner unavailable; routing proceeded without a spending verdict (reason={reason:?})"));
        }
    }

    pub(super) fn resolution_current(&self, endpoint: &Endpoint, generation: Option<u64>) -> bool {
        let state = self.0.lock().unwrap();
        state.still_routes_to(endpoint) && generation == Some(state.model_spend.generation())
    }

    pub(super) async fn release(&self, endpoint: Endpoint, hold: &ReturnHold) -> bool {
        // A release may have happened even if its response was lost. Don't
        // use the managed call, which can reopen and retry based on reply code.
        let options = Endpoint::call_options(reply_timeout(), self.limits_known(&endpoint));
        let deadline = verdict_deadline();
        timeout_at(deadline, async {
            let target = RouteTarget::ManagementSurface {
                module_id: endpoint.owner.module.clone(),
            };
            let route = endpoint
                .consumer
                .open_route(
                    target,
                    BindIdentity::new(crate::DEFAULT_MODULE_ID, "spending-limit"),
                    options.clone(),
                )
                .await?;
            let slot = endpoint.consumer.reserve(&route, deadline).await?;
            let (_cancel, reply) = {
                // Route opening and writer capacity can outlast a catalog entry.
                // Check the issuer's current description at the queue handoff.
                let state = self.0.lock().unwrap();
                let mut request = ReleaseRequest::new(&hold.hold.hold_id);
                if hold.exposure == Exposure::NeverSent
                    && state
                        .consumer
                        .as_ref()
                        .is_some_and(|consumer| Arc::ptr_eq(consumer, &endpoint.consumer))
                    && state
                        .withdrawal_issuers
                        .get(endpoint.module())
                        .is_some_and(|owner| owner.release_unused)
                {
                    request = request.with_nothing_sent();
                }
                slot.send(
                    RequestBody::new(call_body("budget.release", request))?,
                    options,
                )
            };
            let reply = reply.await?;
            Ok::<_, CallError>(
                cortexkit_role_budget::decode_release_reply(&reply)
                    .is_ok_and(|reply| reply.released),
            )
        })
        .await
        .is_ok_and(|result| matches!(result, Ok(true)))
    }

    /// Cleanup can only use the module that issued the hold or card.
    pub(super) fn endpoint_for(&self, module: &str) -> Option<Endpoint> {
        self.0
            .lock()
            .unwrap()
            .endpoint()
            .ok()
            .filter(|endpoint| endpoint.module() == module)
    }
}

#[cfg(test)]
#[path = "transport_tests.rs"]
pub(in crate::routing_v1::budget) mod send_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_without_its_estimate_has_the_contracts_form() {
        for sample in [
            &include_bytes!("../../../fixtures/budget-unpriced-v1/verdict-request-unpriced.json")[..],
            include_bytes!(
                "../../../fixtures/budget-unpriced-v1/verdict-extension-request-unpriced.json"
            ),
        ] {
            let mut priced: Value = serde_json::from_slice(sample).unwrap();
            priced["est_cost_nanos"] = json!(1);
            let request = cortexkit_role_budget::validate_verdict_request(&priced).unwrap();
            let mut sent = serde_json::to_vec(&without_estimate(&request)).unwrap();
            sent.push(b'\n');
            assert_eq!(sent, sample);
        }
    }
}
