use std::sync::{Arc, Mutex};
use std::time::Duration;

use cortexkit_role_budget::{ReleaseRequest, Verdict, VerdictRequest};
use serde_json::{json, Value};
use subc_client_rs::{CallOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::time::timeout;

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
    owner: Option<String>,
    consumer: Option<Arc<SubcConsumer>>,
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
        let owner = running_owner(modules);
        let mut state = self.0.lock().unwrap();
        state.owner = owner;
        state.consumer = Some(Arc::clone(consumer));
    }

    pub(super) fn clear_consumer(&self) {
        self.0.lock().unwrap().consumer = None;
    }

    fn endpoint(&self) -> Option<Endpoint> {
        let state = self.0.lock().unwrap();
        Some(Endpoint {
            consumer: state.consumer.clone()?,
            module: state.owner.clone()?,
        })
    }

    #[cfg(test)]
    pub(super) fn owner_for_test(&self) -> Option<String> {
        self.0.lock().unwrap().owner.clone()
    }

    pub(super) async fn verdict(
        &self,
        request: &VerdictRequest,
    ) -> (Option<Endpoint>, Option<Verdict>) {
        let answered = timeout(DEADLINE, async {
            let endpoint = self.endpoint()?;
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
