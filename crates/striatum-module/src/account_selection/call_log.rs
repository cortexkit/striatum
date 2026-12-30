//! Observe admission pressure without changing allocator inputs or stored replies.

use super::*;
use std::sync::{Arc, Mutex};

/// Whether the consumer declares work that somebody waits for, or a person
/// said so in the settings. Work that nobody declared counts as background.
pub(crate) fn is_wanted_work(
    config: &std::sync::Arc<crate::config_overrides::LiveConfig>,
    consumer: &str,
) -> bool {
    use cortexkit_role_routing::declarations::ConsumerPriority;
    matches!(
        crate::routing_v1::consumers::effective(config).declared_priority(consumer),
        Some(ConsumerPriority::Interactive | ConsumerPriority::Blocking | ConsumerPriority::Worker)
    )
}

#[derive(Clone, Debug)]
pub(crate) struct AccountCall {
    surface: &'static str,
    consumer: Option<String>,
    runner_module: Option<String>,
    pub(super) spending_attribution: SpendingAttribution,
    pub(crate) head_call: bool,
    attempt: Arc<Mutex<Attempt>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct SpendingAttribution {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) attributed_agent: Option<crate::route_binding::AttributedAgent>,
}

#[derive(Debug, Default)]
struct Attempt {
    would_refuse: Option<Value>,
    fork_reset_login: Option<CandidateRef>,
}

impl AccountCall {
    pub(crate) fn with_spending_attribution(mut self, caller: &crate::routing_v1::Caller) -> Self {
        self.spending_attribution = SpendingAttribution {
            project_id: caller.stamped_project().map(str::to_owned),
            attributed_agent: caller.attributed_agent().cloned(),
        };
        self
    }

    /// A body declaration is trusted only when the daemon-stamped principal is
    /// `reserved:<module>` and that module is enrolled through settings or the
    /// daemon's verified runner catalog. Neither `caller.runner` nor account
    /// allocation authority establishes head-turn trust.
    pub(crate) fn head_turn_source(
        params: &Value,
        principal: &str,
        config: &crate::config_overrides::LiveConfig,
        credentials: &crate::broca_credentials::BrocaCredentials,
    ) -> Option<&'static str> {
        (params["head_turn"].as_bool() == Some(true)
            && principal.strip_prefix("reserved:").is_some_and(|module| {
                crate::routing_v1::runners::enrollment::policies(&config.v1_runners(), credentials)
                    .iter()
                    .any(|runner| runner.module == module)
            }))
        .then_some("head_turn")
    }

    /// Reading `head_turn` on the older caller-bearing `account_for` shape is
    /// routing's own extension (the contract defines it only on routing/v1);
    /// it goes when that shape is retired. It uses the same trust rule as v1.
    pub(crate) fn legacy(
        params: &Value,
        principal: &str,
        config: Option<&crate::config_overrides::LiveConfig>,
        credentials: Option<&crate::broca_credentials::BrocaCredentials>,
        decision: &RequestDecision,
    ) -> Self {
        let consumer = decision
            .if_read()
            .map(|decision| decision.consumer().to_owned());
        Self::record(
            "route.account_for",
            principal,
            params["caller"]["runner"].as_str(),
            None,
            None,
            config.zip(credentials).and_then(|(config, credentials)| {
                Self::head_turn_source(params, principal, config, credentials)
            }),
            params["caller"]["harness"].as_str(),
            consumer,
        )
    }

    pub(crate) fn routing(
        caller: &crate::routing_v1::Caller,
        runner: Option<&str>,
        head_call_source: Option<&'static str>,
        selection: Option<&striatum_store::V1Decision>,
    ) -> Self {
        let scope = caller.scope_authority.as_ref();
        Self::record(
            "routing/v1",
            &caller.principal,
            runner,
            scope.map(|scope| wire(&scope.kind)),
            scope.map(|scope| scope.owner.as_str()),
            head_call_source,
            None,
            selection
                .filter(|decision| runner == Some(&decision.runner_module))
                .map(|decision| decision.consumer.clone()),
        )
        .with_spending_attribution(caller)
    }

    #[allow(clippy::too_many_arguments)]
    fn record(
        surface: &'static str,
        principal: &str,
        runner: Option<&str>,
        scope_kind: Option<Value>,
        scope_owner: Option<&str>,
        head_call_source: Option<&'static str>,
        harness: Option<&str>,
        consumer: Option<String>,
    ) -> Self {
        let head_call = head_call_source.is_some();
        crate::info_operator(format!(
            "routing account call {}",
            json!({"surface":surface,"principal":principal,"runner_module":runner,
                "scope_kind":scope_kind,"scope_owner":scope_owner,"consumer":consumer,
                "harness":harness,"head_call":head_call,"head_call_source":head_call_source})
        ));
        Self {
            surface,
            consumer,
            runner_module: runner.map(str::to_owned),
            spending_attribution: SpendingAttribution::default(),
            head_call,
            attempt: Arc::default(),
        }
    }

    pub(crate) fn finish(&self) {
        if let Some(detail) = self.attempt.lock().unwrap().would_refuse.take() {
            crate::info_operator(format!("routing account concurrency would refuse {detail}"));
        }
    }

    pub(super) fn reset(&self) {
        // A writer can retry a command after reloading state. Only its final
        // evaluation describes the request, not an abandoned attempt.
        *self.attempt.lock().unwrap() = Attempt::default();
    }

    pub(super) fn note_fork_reset_login(&self, login: CandidateRef) {
        self.attempt.lock().unwrap().fork_reset_login = Some(login);
    }

    pub(super) fn clear_fork_reset_login(&self) {
        self.attempt.lock().unwrap().fork_reset_login = None;
    }

    pub(super) fn fork_reset_login(&self) -> Option<CandidateRef> {
        self.attempt.lock().unwrap().fork_reset_login.clone()
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn evaluate(
        &self,
        tx: &mut crate::account_state::AccountCommand<'_>,
        ctx: &CommandContext,
        params: &AccountForParams,
        principal: &str,
        hash: &str,
        decision: &Decision,
        state: &AllocatorState,
        inputs: &striatum_core::accounts::AllocationContext,
    ) {
        let Outcome::Admit(admission) = &decision.outcome else {
            return;
        };
        if self.head_call {
            return;
        }
        let caps = &ctx.concurrency_caps;
        // Retained affinity can use capacity reserved against new conversations.
        // Judge its account alone: a free sibling cannot hide pressure there.
        let retained = decision.retains_account();
        // An accepted import skips cold scoring entirely, but is only a
        // preference, not an established affinity. Include its free siblings.
        let cold;
        let eligibility = if !retained
            && matches!(
                decision.explanation.import,
                Some(striatum_core::accounts::ImportNote::Accepted { .. })
            ) {
            let mut request = params.request(principal, false);
            request.preferred_existing_account = None;
            let mut state = state.clone();
            state.affinity = None;
            cold =
                striatum_core::accounts::decide_with_context(&request, &state, ctx.now_ms, inputs);
            &cold
        } else {
            decision
        };
        let mut eligible: BTreeSet<_> = eligibility
            .explanation
            .accounts
            .iter()
            .filter(|note| !retained && note.score.is_some())
            .map(|note| note.account_id.clone())
            .collect();
        eligible.insert(admission.account_id.clone());
        let provider = normalize(&params.provider);
        if eligible
            .iter()
            .any(|account| caps.cap(&provider, account, &params.model).limit.is_none())
        {
            return;
        }
        let mut accounts = Vec::new();
        let mut room = false;
        for account in eligible {
            let cap = caps.cap(&provider, &account, &params.model).limit;
            let count =
                tx.inflight_count_for_model(caps, &provider, &account, &params.model, ctx.now_ms);
            let holds_slot = tx.inflight_conversation(
                caps,
                &provider,
                &account,
                &params.model,
                principal,
                hash,
                ctx.now_ms,
            );
            room |= holds_slot || cap.is_none_or(|cap| (count as u64) < cap);
            accounts.push(json!({"account_id":account,"count":count,"cap":cap}));
        }
        if !room {
            self.attempt.lock().unwrap().would_refuse =
                Some(self.pressure(ctx, &params.model, accounts));
        }
    }

    /// Record the line of a request that enforcement refused. It is the
    /// would-refuse line marked as a refusal, so one day's counts compare
    /// across the enforcement switch.
    pub(super) fn refused(&self, ctx: &CommandContext, model: &str, accounts: Vec<Value>) {
        let mut line = self.pressure(ctx, model, accounts);
        line["refused"] = json!(true);
        self.attempt.lock().unwrap().would_refuse = Some(line);
    }

    /// The priority class of the consumer on the decision this call is bound
    /// to, never of the runner module that makes it; `worker` when the call
    /// is bound to none.
    pub(super) fn class(
        &self,
        ctx: &CommandContext,
    ) -> cortexkit_role_routing::declarations::ConsumerPriority {
        self.consumer
            .as_deref()
            .zip(ctx.classes.as_ref())
            .and_then(|(consumer, classes)| {
                crate::routing_v1::consumers::effective(&classes.config)
                    .defaults_for(consumer)
                    .priority
            })
            .unwrap_or_default()
    }

    /// Whether the consumer on the decision this call is bound to declares
    /// itself as work that somebody waits for. Upkeep declares `background`,
    /// and a consumer that declares no class isn't taken for more than that.
    pub(super) fn declares_wanted_work(
        &self,
        config: &std::sync::Arc<crate::config_overrides::LiveConfig>,
    ) -> bool {
        self.consumer
            .as_deref()
            .is_some_and(|consumer| is_wanted_work(config, consumer))
    }

    fn pressure(&self, ctx: &CommandContext, model: &str, accounts: Vec<Value>) -> Value {
        let class = self.class(ctx);
        json!({
            "surface":self.surface,"consumer":self.consumer.as_ref().or(self.runner_module.as_ref()),
            "class":class,"model":model,"accounts":accounts
        })
    }
}
