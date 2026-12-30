//! Request-local admission checks for selections that must stay within a plan.

use super::*;
use account_selection::admission::{self, PreflightRefusal};
use cortexkit_role_routing::{capabilities::COST_NOTHING_EXTRA, cost::Cost};
use std::sync::Arc;
use striatum_store::CostRestriction;

use super::super::runners::Registry;
use crate::broca_credentials::BrocaCredentials;

#[cfg(test)]
#[path = "restricted_cost_tests.rs"]
pub(super) mod tests;

pub(in crate::routing_v1) type Blocks = HashMap<RouteId, PreflightRefusal>;

pub(super) const NO_COVERAGE: &str = "none_without_extra_cost";
pub(super) const RUNNER_UNAVAILABLE: &str = "runner_unavailable";

impl RequestInputs {
    pub(in crate::routing_v1) fn restrict_runner_registry(
        &self,
        cost: Option<Cost>,
        registry: &mut Arc<Registry>,
        credentials: &BrocaCredentials,
        facts: &[ModelFact],
    ) -> Option<Arc<Registry>> {
        cost?;
        let restricted =
            registry.for_nothing_extra(credentials, facts, &self.catalog_targets, now_ms());
        Some(std::mem::replace(registry, Arc::new(restricted)))
    }
}

pub(in crate::routing_v1) fn check_group(
    params: &Value,
    capabilities: &[&str],
) -> Result<(), Refusal> {
    if params.get("cost").is_some() && !capabilities.contains(&COST_NOTHING_EXTRA) {
        return Err(Refusal::invalid_request(
            "cost",
            "cost_nothing_extra is not declared",
        ));
    }
    Ok(())
}

pub(super) fn refuse_engine_cost(params: &Value) -> Result<(), Refusal> {
    if params.get("cost").is_some() {
        return Err(Refusal::invalid_request(
            "cost",
            "cost is only served for language models",
        ));
    }
    Ok(())
}

pub(super) fn stored(cost: Option<Cost>) -> Option<CostRestriction> {
    cost.map(|_| CostRestriction::NothingExtra)
}

pub(super) fn pin_falls_back(request: &SelectRequest) -> bool {
    request.cost.is_none() && request.pin_fallback == Some(PinFallback::Route)
}

pub(super) fn keeps_settings_order(
    request: &SelectRequest,
    policy: &crate::config_policy::ConsumerPolicy,
) -> bool {
    request.cost.is_some() && policy.operator_ladder()
}

pub(super) fn keyless(
    registry: &super::super::runners::Registry,
    runner: &RunnerPolicy,
    route: RouteId<&str>,
) -> bool {
    registry
        .get(runner)
        .is_some_and(|runner| runner.keyless(route))
}

#[allow(clippy::too_many_arguments)]
pub(in crate::routing_v1) fn check_candidates(
    cost: Option<Cost>,
    deps: &Deps<'_>,
    live: &config_overrides::LiveConfig,
    operator: &config_overrides::LiveConfig,
    classes: Option<&account_selection::ClassContext>,
    private: Option<&std::sync::Arc<crate::account_state::AccountState>>,
    facts: &[ModelFact],
    available: &RouteSet,
    keyless: &HashSet<RouteId>,
    priced_per_token: bool,
    now: f64,
) -> Blocks {
    if cost.is_none() {
        return Blocks::new();
    }
    let mut context = account_selection::Ctx {
        store: deps.store,
        accounts: crate::ACCOUNT_QUOTA.get(),
        flags: live.account_flags(),
        policy: operator.allocator_policy_ref(""),
        now_ms: classes.map_or(now as i64, |classes| classes.now_ms),
        classes: classes.cloned(),
    };
    facts
        .iter()
        .filter(|fact| available.contains_exact(fact.route_id()))
        .filter_map(|fact| {
            let route = fact.route_id();
            let result = if keyless.contains(&route as &dyn RouteLookup) {
                Err(PreflightRefusal {
                    code: NO_COVERAGE.into(),
                    message: "the runner can only serve this route without a login".into(),
                    reset_at_ms: None,
                    transient_retry_at_ms: None,
                    returns_soon: false,
                })
            } else {
                context.policy = operator.allocator_policy_ref(&fact.provider_id);
                admission::preflight_without_extra_cost(&context, fact, priced_per_token, private)
            };
            result.err().map(|refusal| (route.to_owned_id(), refusal))
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
pub(super) fn capacity_account_source<'a>(
    cost: Option<Cost>,
    deps: &'a Deps<'_>,
    live: &'a config_overrides::LiveConfig,
    operator: &'a config_overrides::LiveConfig,
    classes: Option<&'a account_selection::ClassContext>,
    evaluation: Option<&'a Evaluation<'_>>,
    blocks: &'a Blocks,
    priced_per_token: bool,
    now: f64,
) -> impl FnMut(&ModelFact) -> Option<Vec<(String, bool)>> + 'a {
    let mut source = None;
    move |fact| {
        cost?;
        let route = fact.route_id();
        if blocks.contains_key(&route as &dyn RouteLookup) {
            return Some(Vec::new());
        }
        let (context, private) = source.get_or_insert_with(|| {
            let context = account_selection::Ctx {
                store: deps.store,
                accounts: crate::ACCOUNT_QUOTA.get(),
                flags: live.account_flags(),
                policy: operator.allocator_policy_ref(""),
                now_ms: classes.map_or(now as i64, |classes| classes.now_ms),
                classes: classes.cloned(),
            };
            let private = evaluation
                .filter(|view| view.task.is_some() || view.accounts.assumes_limits())
                .map(|view| view.accounts.state());
            (context, private)
        });
        context.policy = operator.allocator_policy_ref(&fact.provider_id);
        let keep_free = context
            .classes
            .as_ref()
            .filter(|_| !priced_per_token)
            .map_or(0.0, |classes| {
                classes
                    .config
                    .pricing()
                    .keep_free_percent(&fact.provider_id)
            });
        Some(
            admission::concurrency_accounts_without_extra_cost(
                context,
                fact,
                priced_per_token,
                private.as_ref(),
                keep_free,
            )
            .unwrap_or_default(),
        )
    }
}

fn is_quota(code: &str) -> bool {
    matches!(
        code,
        "quota_exhausted" | "account_pool_exhausted" | "account_pool_reserve_limited"
    )
}

fn future_reset(block: &PreflightRefusal, now: f64) -> Option<u64> {
    block
        .reset_at_ms
        .and_then(|at| u64::try_from(at).ok())
        .filter(|at| *at as f64 > now)
}

fn future_backoff(block: &PreflightRefusal, now: f64) -> Option<u64> {
    if !block.returns_soon {
        return None;
    }
    block
        .transient_retry_at_ms
        .and_then(|at| u64::try_from(at).ok())
        .filter(|at| *at as f64 > now)
}

pub(in crate::routing_v1) fn account_refusal(
    block: &PreflightRefusal,
    pin: Option<&str>,
    now: f64,
) -> Refusal {
    let reset = future_reset(block, now);
    if let Some(retry) =
        future_backoff(block, now).filter(|retry| reset.is_none_or(|at| *retry < at))
    {
        return match pin {
            Some(pin) => Refusal::pin_unavailable(pin, PinUnavailableReason::Backoff, Some(retry)),
            None => Refusal::no_route(NoRouteReason::parse("accounts_blocked"), Some(retry)),
        };
    }
    match (pin, block.code.as_str()) {
        (Some(pin), NO_COVERAGE) => {
            Refusal::pin_unavailable(pin, PinUnavailableReason::parse("costs_extra"), None)
        }
        (None, NO_COVERAGE) => Refusal::no_route(NoRouteReason::parse(NO_COVERAGE), None),
        (Some(pin), "usage_reading_pending") => {
            Refusal::pin_unavailable(pin, PinUnavailableReason::Backoff, reset)
        }
        (None, "usage_reading_pending") => {
            Refusal::no_route(NoRouteReason::parse("accounts_blocked"), reset)
        }
        (Some(pin), code) if is_quota(code) => {
            Refusal::pin_unavailable(pin, PinUnavailableReason::QuotaExhausted, reset)
        }
        (None, code) if is_quota(code) => Refusal::no_route(NoRouteReason::QuotaOrCooldown, reset),
        (_, code) => provider_refusal(code, &block.message),
    }
}

impl Selection<'_> {
    pub(super) fn restricted_pin_runner_refusal(
        &self,
        pin: &str,
        route: RouteId<&str>,
        code: &str,
        answer: bool,
    ) -> Option<Refusal> {
        (matches!(code, "not_available" | RUNNER_UNAVAILABLE)
            && self.rejections.exact_reason(self.coverage_route(route)) == Some(RUNNER_UNAVAILABLE))
        .then(|| {
            let mut refusal =
                Refusal::pin_unavailable(pin, PinUnavailableReason::NotAvailable, None);
            refusal.message = format!("no runner can serve {pin} under a nothing-extra decision");
            self.with_pin_cause(answer, refusal, || {
                crate::causes::local_cause(&crate::causes::selection::RUNNER_UNAVAILABLE, [])
            })
        })
    }

    pub(super) fn decision_runner_emptied_routes(&self, error: &NoRouteError) -> bool {
        self.request.cost.is_some()
            && self.available.is_empty()
            && error.reason == RouteFailureReason::NoAvailableModel
            && error.rejected.iter().any(|route| {
                route.reason == "not_available"
                    && route.detail.as_deref() == Some(RUNNER_UNAVAILABLE)
            })
    }

    pub(super) fn restricted_score_refusal(
        &self,
        cause: &choose::ScoreRefusal,
        error: &NoRouteError,
    ) -> Option<Refusal> {
        if self.cost_blocks.is_empty()
            || matches!(
                cause,
                choose::ScoreRefusal::HarnessUnavailable | choose::ScoreRefusal::LoginConditions(_)
            )
            || matches!(
                error.reason,
                RouteFailureReason::InvalidRequirements | RouteFailureReason::ConcurrencyFull
            )
        {
            return None;
        }
        // Check a rejected login's route against the same hard filters and
        // quality floor as a pick. Otherwise a reset on a model the caller
        // excluded, cannot run or would not use could set the reply's time.
        let mut blocks: Vec<_> = self.cost_blocks.iter().collect();
        blocks.sort_unstable_by_key(|(route, block)| {
            let precedence = match block.code.as_str() {
                "auth_required" => 0,
                code if is_quota(code) => 1,
                NO_COVERAGE => 3,
                _ => 2,
            };
            (
                precedence,
                future_reset(block, self.now)
                    .into_iter()
                    .chain(future_backoff(block, self.now))
                    .min()
                    .unwrap_or(u64::MAX),
                *route,
            )
        });
        blocks.into_iter().find_map(|(route, block)| {
            self.route_except_account_block(route, block)
                .then(|| account_refusal(block, None, self.now))
        })
    }

    fn route_except_account_block(&self, route: &RouteId, block: &PreflightRefusal) -> bool {
        let id = route.as_view();
        if !self.providers.permits(id.capacity().provider())
            || !self.ladder_names(id)
            || !self
                .classifier_order
                .as_ref()
                .is_none_or(|order| order.permits_recovery(id))
        {
            return false;
        }
        let named = self.consumer_policy.operator_ladder();
        let entry = self
            .ladder
            .iter()
            .flatten()
            .find(|entry| entry.permits_recovery(id));
        let explicit = entry.and_then(select_policy::LadderEntry::variant);
        let base = select_policy::RouteTarget::Automatic(route.clone());
        let target = entry.map_or(&base, |entry| &entry.target);
        let mut snapshot = clone_scoring_snapshot(self.snapshot);
        if !self.keyless_routes.contains(route) {
            saved_reset::lift_quota_walls(
                &mut snapshot,
                true,
                self.facts.iter().filter(|fact| fact.route_id() == id),
            );
        }
        if block.code != NO_COVERAGE {
            for state in snapshot
                .route_and_capacity_states_mut(id)
                .into_iter()
                .flatten()
            {
                state.credential_refusal = None;
                state.statically_routable = Some(true);
            }
        }
        let allowed = std::iter::once(id)
            .filter(|route| {
                self.sources.operator_config.route_allowed(
                    self.consumer,
                    &route.legacy_route_key(),
                    self.names_model(named, Some(target)),
                )
            })
            .collect();
        let mut input = self.attempt_input(&allowed, snapshot, named, Some(target));
        select_policy::apply_explicit_variant(&mut input, explicit);
        self.score_input_evaluated(
            input,
            self.consumer_exclude,
            explicit,
            if named {
                ScoreAttempt::ExemptPin
            } else {
                ScoreAttempt::Automatic
            },
            Some(target),
            None,
        )
        .is_ok_and(|picked| {
            picked.below_floor.is_none() && self.check_ladder_variant(&picked, explicit).is_ok()
        })
    }

    pub(super) fn restricted_account_check(&self, route: &RouteId) -> Result<(), Refusal> {
        let route = self.coverage_route(route.as_view());
        if let Some(block) = self.cost_blocks.get(&route as &dyn RouteLookup) {
            return Err(account_refusal(block, None, self.now));
        }
        if !self.available.contains_exact(route) {
            return Err(Refusal::no_route(NoRouteReason::NoAvailableModel, None));
        }
        Ok(())
    }

    pub(super) fn restricted_pin_account_refusal(
        &self,
        pin: &str,
        route: RouteId<&str>,
        code: &str,
    ) -> Option<Refusal> {
        let route = self.coverage_route(route);
        let block = self.cost_blocks.get(&route as &dyn RouteLookup)?;
        // A missing capability, exclusion or invalid pin is not a cost refusal.
        matches!(
            code,
            "admitted"
                | "quota_or_cooldown_exhausted"
                | "quota_exhausted"
                | "no_eligible_account"
                | "login_condition"
                | "credential_unentitled"
                | "credential_billing_exhausted"
                | "subscription_reserve"
                | "not_available"
                | "no_available_model"
        )
        .then(|| account_refusal(block, Some(pin), self.now))
    }

    fn coverage_route<'a>(&'a self, route: RouteId<&'a str>) -> RouteId<&'a str> {
        // A named or catalog-selected effort can use the base model's row.
        // Check the same source row that ordinary pin admission uses.
        work_model_pin::source_row(self.facts, route).map_or(route, ModelFact::route_id)
    }
}
