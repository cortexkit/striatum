use cortexkit_role_budget::SPENDING_UNSETTLED_CONSUMER;
use subc_client_rs::{CloseRouteOptions, RequestBody, RouteHandle};
use subc_protocol::error_codes::MODULE_RELOADING;

use super::*;

#[derive(Default)]
pub(super) struct Warm {
    pub(super) needed: bool,
    pub(super) pending: bool,
    running: bool,
}

impl Endpoint {
    fn unsettled_options(timeout: Duration, declares_limits: bool) -> CallOptions {
        Self::call_options(timeout, declares_limits)
            .with_consumer_capability(SPENDING_UNSETTLED_CONSUMER)
            .expect("the spending contract declares a valid capability")
    }

    async fn open_unsettled(&self, options: CallOptions) -> Result<RouteHandle, CallError> {
        self.consumer
            .open_route(
                RouteTarget::ManagementSurface {
                    module_id: self.owner.module.clone(),
                },
                BindIdentity::new(crate::DEFAULT_MODULE_ID, "spending-limit"),
                options,
            )
            .await
    }

    pub(super) async fn dispatch_opted_in(
        &self,
        transport: &Transport,
        request: &VerdictRequest,
        body: Vec<u8>,
        ask: VerdictAsk,
        deadline: Instant,
        observation: &mut Observation,
        hooks: VerdictHooks<'_>,
    ) -> Result<Result<Vec<u8>, CallError>, Refused> {
        let body = match RequestBody::new(body) {
            Ok(body) => body,
            Err(error) => return Ok(Err(error)),
        };
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(Refused::new("timed_out"));
        }
        let declares_limits = transport.limits_known(self);
        let options = Self::unsettled_options(left, declares_limits);
        let route = match self.open_unsettled(options.clone()).await {
            Ok(route) => route,
            Err(error) => return Ok(Err(error)),
        };
        let slot = match self.consumer.reserve(&route, deadline).await {
            Ok(slot) => slot,
            Err(error) => return Ok(Err(error)),
        };
        // Opening and reserving can both wait. Only the reserved one-shot send
        // lets the guards run after those waits without permitting a hidden retry.
        let stamped = self.stamp_send(transport, request, ask, observation, hooks);
        if Instant::now() >= deadline {
            observation.question = None;
            return Err(Refused::new("timed_out"));
        }
        stamped?;
        if let Some(sent) = &mut observation.question {
            sent.stamp.declares_limits = declares_limits;
        }
        let (_correlation, reply) = slot.send_with_reply(body, false, options);
        let reply = reply.await;
        if reply.as_ref().is_err_and(|error| {
            error.is_route_dead()
                || matches!(error, CallError::Module(body) if body.code == MODULE_RELOADING)
        }) {
            // Evict the failed handle for the next attempt, not for a resend
            // of this question. Closing must share the original verdict deadline.
            let _ = self
                .consumer
                .close_handle(&route, CloseRouteOptions::default())
                .await;
        }
        Ok(reply.map(|reply| reply.into_body()))
    }
}

impl Transport {
    pub(super) fn queue_unsettled_warm_up(&self, state: &mut State) {
        if !state.unsettled_warm.needed || state.owner.is_none() {
            return;
        }
        state.unsettled_warm.pending = true;
        if std::mem::replace(&mut state.unsettled_warm.running, true) {
            return;
        }
        let transport = self.clone();
        tokio::spawn(async move {
            loop {
                let endpoint = {
                    let mut state = transport.0.lock().unwrap();
                    let endpoint = std::mem::take(&mut state.unsettled_warm.pending)
                        .then(|| state.endpoint().ok())
                        .flatten();
                    if endpoint.is_none() {
                        state.unsettled_warm.running = false;
                    }
                    endpoint
                };
                let Some(endpoint) = endpoint else { break };
                // Use the SDK's cache and its in-flight open deduplication.
                // Warming this channel needs no question to the owner at all.
                let options =
                    Endpoint::unsettled_options(WARM_DEADLINE, transport.limits_known(&endpoint));
                let _ = timeout(WARM_DEADLINE, endpoint.open_unsettled(options)).await;
            }
        });
    }
}
