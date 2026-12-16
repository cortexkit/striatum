use std::borrow::Cow;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cortexkit_role_budget::{
    decode_verdict_reply, decode_withdraw_reply, ReleaseRequest, ReplyDecodeError, Verdict,
    VerdictRequest, WithdrawReply, WithdrawRequest,
};
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions, NotSentCause, OutcomeUnknownCause, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::time::timeout;

const DEADLINE: Duration = Duration::from_millis(300);
const WARM_DEADLINE: Duration = Duration::from_secs(2);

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
    owner: Option<String>,
    consumer: Option<Arc<SubcConsumer>>,
    warming: bool,
    warm_pending: bool,
}

impl State {
    fn endpoint(&self) -> Result<Endpoint, &'static str> {
        Ok(Endpoint {
            consumer: self.consumer.clone().ok_or("no_daemon_connection_yet")?,
            module: self.owner.clone().ok_or("no_owner_running_in_catalog")?,
        })
    }

    fn still_routes_to(&self, endpoint: &Endpoint) -> bool {
        self.owner.as_ref() == Some(&endpoint.module)
            && self
                .consumer
                .as_ref()
                .is_some_and(|consumer| Arc::ptr_eq(consumer, &endpoint.consumer))
    }
}

#[derive(Clone)]
pub(super) struct Endpoint {
    consumer: Arc<SubcConsumer>,
    pub(super) module: String,
}

impl Endpoint {
    async fn call(
        &self,
        method: &str,
        params: impl serde::Serialize,
        deadline: Duration,
    ) -> Result<Vec<u8>, CallError> {
        let body = json!({"method":method,"params":params})
            .to_string()
            .into_bytes();
        self.consumer
            .call(
                RouteTarget::ManagementSurface {
                    module_id: self.module.clone(),
                },
                BindIdentity::new(crate::DEFAULT_MODULE_ID, "spending-limit"),
                body,
                CallOptions {
                    timeout: deadline,
                    ..Default::default()
                },
            )
            .await
    }

    async fn verdict(&self, request: &VerdictRequest) -> Result<Verdict, Cow<'static, str>> {
        let reply = self
            .call("budget.verdict", request, DEADLINE)
            .await
            .map_err(|error| call_failure_reason(&error))?;
        decode_verdict_reply(&reply).map_err(|error| match error {
            ReplyDecodeError::Refused { code, .. } => Cow::Owned(code),
            _ => Cow::Borrowed("unreadable_answer"),
        })
    }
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

fn catalog_owner(modules: &Value) -> Option<String> {
    // budget/v1 has one owner; route.open decides if it can answer during a restart.
    modules.as_array()?.iter().find_map(|module| {
        (super::super::runners::catalog_entry_present(module)
            && module["capabilities"]["provides"]
                .as_array()
                .is_some_and(|roles| roles.iter().any(|role| role == "budget/v1")))
        .then(|| module["module_id"].as_str().map(str::to_owned))
        .flatten()
    })
}

impl Transport {
    pub(super) fn replace_catalog(&self, modules: &Value, consumer: &Arc<SubcConsumer>) {
        let owner = catalog_owner(modules);
        let mut state = self.0.lock().unwrap();
        let changed = state.owner != owner
            || state
                .consumer
                .as_ref()
                .is_none_or(|old| !Arc::ptr_eq(old, consumer));
        state.owner = owner;
        state.consumer = Some(Arc::clone(consumer));
        if state.owner.is_none() {
            state.warm_pending = false;
        } else if changed {
            self.queue_warm_up(&mut state);
        }
    }

    pub(super) fn clear_consumer(&self) {
        let mut state = self.0.lock().unwrap();
        state.consumer = None;
        state.warm_pending = false;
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
                    endpoint.call("spend.limits.status", json!({}), WARM_DEADLINE),
                )
                .await;
            }
        });
    }

    #[cfg(test)]
    pub(super) fn owner_for_test(&self) -> Option<String> {
        self.0.lock().unwrap().owner.clone()
    }

    pub(super) async fn verdict(
        &self,
        request: &VerdictRequest,
    ) -> (Option<Endpoint>, Option<Verdict>) {
        let endpoint = self.0.lock().unwrap().endpoint();
        let answered = match &endpoint {
            Ok(endpoint) => timeout(DEADLINE, endpoint.verdict(request))
                .await
                .unwrap_or_else(|_| Err("timed_out".into())),
            Err(reason) => Err((*reason).into()),
        };
        // A media approval reply is unexpected for a model request; track Ask only to close its card.
        let (answered, unexpected_card) = match answered {
            Ok(ask @ Verdict::Ask { .. }) => (Err("unreadable_answer".into()), Some(ask)),
            Ok(Verdict::Declined { .. }) => (Err("unreadable_answer".into()), None),
            answer => (answer, None),
        };
        let mut state = self.0.lock().unwrap();
        match answered {
            Ok(verdict) => {
                if std::mem::take(&mut state.outage) {
                    crate::info_operator(
                        "[striatum] INFO: budget/v1 owner is answering again".into(),
                    );
                }
                (endpoint.ok(), Some(verdict))
            }
            Err(reason) => {
                if !std::mem::replace(&mut state.outage, true) {
                    crate::warn_operator(format!("[striatum] WARN: budget/v1 owner unavailable; proceeding without a spending verdict (reason={reason:?})"));
                }
                if endpoint
                    .as_ref()
                    .is_ok_and(|endpoint| state.still_routes_to(endpoint))
                {
                    self.queue_warm_up(&mut state);
                }
                (
                    endpoint.ok().filter(|_| unexpected_card.is_some()),
                    unexpected_card,
                )
            }
        }
    }

    pub(super) async fn release(&self, endpoint: Endpoint, hold_id: &str) {
        let _ = timeout(
            DEADLINE,
            endpoint.call("budget.release", ReleaseRequest::new(hold_id), DEADLINE),
        )
        .await;
    }

    pub(super) fn endpoint_for(&self, module: &str) -> Option<Endpoint> {
        self.0
            .lock()
            .unwrap()
            .endpoint()
            .ok()
            .filter(|endpoint| endpoint.module == module)
    }

    pub(super) async fn withdraw(&self, owner: &str, request_id: String) -> Option<WithdrawReply> {
        let request = WithdrawRequest::new(request_id);
        // Try once more after a transport failure; the owner's card expiry is the backstop.
        for _ in 0..2 {
            let Some(endpoint) = self.endpoint_for(owner) else {
                continue;
            };
            match timeout(
                DEADLINE,
                endpoint.call("budget.withdraw", &request, DEADLINE),
            )
            .await
            {
                Ok(Ok(reply)) => return decode_withdraw_reply(&reply).ok(),
                Err(_) => {}
                Ok(Err(error))
                    if matches!(
                        error,
                        CallError::NotSent(_)
                            | CallError::OutcomeUnknown(_)
                            | CallError::RouteDead(_)
                            | CallError::StaleRouteHandle(_)
                    ) && error.not_sent_cause() != Some(NotSentCause::InvalidResponse) => {}
                Ok(Err(_)) => return None,
            }
        }
        None
    }
}
