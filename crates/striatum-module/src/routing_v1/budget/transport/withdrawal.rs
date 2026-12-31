use std::collections::HashMap;

use cortexkit_role_budget::{decode_withdraw_reply, WithdrawReply, WithdrawRequest};
use subc_client_rs::RequestBody;

use super::*;
use crate::routing_v1::budget::Budget;

#[derive(Default)]
pub(super) struct Issuers(HashMap<String, Option<Arc<Owner>>>);

impl Issuers {
    pub(super) fn from_catalog(modules: &Value) -> Self {
        let mut issuers = HashMap::new();
        for entry in modules.as_array().into_iter().flatten() {
            let Some(module) = entry["module_id"].as_str().filter(|id| !id.is_empty()) else {
                continue;
            };
            // Duplicate identities are ambiguous even if only one row declares budget/v1.
            issuers
                .entry(module.to_owned())
                .and_modify(|owner| *owner = None)
                .or_insert_with(|| Owner::from_catalog_entry(entry).map(Arc::new));
        }
        Self(issuers)
    }

    pub(super) fn get(&self, module: &str) -> Option<&Arc<Owner>> {
        self.0.get(module)?.as_ref()
    }
}

impl Transport {
    pub(in super::super) fn forget_withdrawal_issuers(&self) {
        let mut state = self.0.lock().unwrap();
        state.withdrawal_issuers = Issuers::default();
        state.catalog_complete = false;
    }

    pub(in super::super) async fn withdraw(
        &self,
        budget: &Budget,
        principal: &str,
        issuer: &str,
        request_id: &str,
        expires_at_ms: Option<u64>,
    ) -> Option<(WithdrawReply, super::super::approval_resolution::Stamp)> {
        let (consumer, owner) = {
            let state = self.0.lock().unwrap();
            (
                state.consumer.clone()?,
                state.withdrawal_issuers.get(issuer)?.clone(),
            )
        };
        let options = Endpoint::call_options(reply_timeout(), owner.limits_known);
        let expired = || expires_at_ms.is_some_and(|at| at <= crate::now_ms());
        let mut stamped = None;
        // A transport failure can retry once, but not against a different issuer or card.
        for _ in 0..2 {
            if expired() {
                return None;
            }
            let deadline = verdict_deadline();
            let reply = timeout_at(deadline, async {
                let target = RouteTarget::ManagementSurface {
                    module_id: owner.module.clone(),
                };
                let route = consumer
                    .open_route(
                        target,
                        BindIdentity::new(crate::DEFAULT_MODULE_ID, "spending-limit"),
                        options.clone(),
                    )
                    .await?;
                let body = RequestBody::new(call_body(
                    "budget.withdraw",
                    WithdrawRequest::new(request_id),
                ))?;
                let slot = consumer.reserve(&route, deadline).await?;
                #[cfg(test)]
                {
                    let before_send = self.0.lock().unwrap().before_withdrawal_send.take();
                    if let Some(before_send) = before_send {
                        before_send();
                    }
                }
                let reply = {
                    let mut budget = budget.0.lock().unwrap();
                    let state = self.0.lock().unwrap();
                    if expired()
                        || Instant::now() >= deadline
                        || !state
                            .consumer
                            .as_ref()
                            .is_some_and(|current| Arc::ptr_eq(current, &consumer))
                        || !state
                            .withdrawal_issuers
                            .get(issuer)
                            .is_some_and(|current| Arc::ptr_eq(current, &owner))
                    {
                        return Ok(None);
                    }
                    // The reservation is already open and has writer capacity. Stamp the
                    // card and check its route against the catalog at the queue handoff.
                    let card = budget.approvals.stamp(principal, issuer, request_id);
                    if stamped.as_ref().is_some_and(
                        |prior: &super::super::approval_resolution::Stamp| !prior.same_card(&card),
                    ) {
                        return Ok(None);
                    }
                    stamped = Some(card);
                    slot.send(body, options.clone()).1
                };
                reply.await.map(Some)
            })
            .await;
            match reply {
                Ok(Ok(reply)) => return Some((decode_withdraw_reply(&reply?).ok()?, stamped?)),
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

    #[cfg(test)]
    pub(in super::super) fn set_before_withdrawal_send(
        &self,
        action: impl FnOnce() + Send + 'static,
    ) {
        self.0.lock().unwrap().before_withdrawal_send = Some(Box::new(action));
    }
}
