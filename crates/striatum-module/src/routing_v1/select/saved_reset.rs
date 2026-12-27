//! What a selection does instead of ending when only used-up accounts stand
//! between it and every model that could do the job.
//!
//! Runs after the last step that can still find a model, and only for a live
//! selection. It judges the routes as if no quota held them back, asks
//! [`account_selection::saved_reset`] how their accounts stand, and either
//! opens the last percent of some accounts for one more attempt or tells the
//! caller to wait for a saved reset.

use account_selection::saved_reset::{next_for, route_for_selection, Asker, Next, Opened, Route};

use super::preview::Scoring;
use super::*;

pub(super) enum Instead {
    Open(Opened),
    Wait { retry_at_ms: i64 },
}

impl Instead {
    pub(super) fn refusal(self) -> Refusal {
        let retry_at = match self {
            Self::Wait { retry_at_ms } => u64::try_from(retry_at_ms).ok(),
            Self::Open(_) => None,
        };
        let mut refusal = Refusal::no_route(NoRouteReason::ConcurrencyFull, retry_at);
        refusal.message = "Every account that could do this job is at its limit, and a saved reset is being used. Ask again at reset_at_ms.".into();
        refusal.detail.insert(
            "waiting_for".into(),
            json!(crate::saved_resets::WAITING_FOR),
        );
        match self {
            Self::Wait { .. } => crate::causes::selection::attach(
                refusal,
                crate::causes::local_cause(&crate::causes::selection::RESET_IN_PROGRESS, []),
            ),
            Self::Open(_) => refusal,
        }
    }
}

/// Let the scorer admit these models although their quota is used up. A
/// keep-free share that a person set stays where `keep_share` says so.
pub(super) fn lift_quota_walls<'a>(
    snapshot: &mut ModelRouteStateSnapshot,
    keep_share: bool,
    facts: impl Iterator<Item = &'a ModelFact>,
) {
    let lift = |state: &mut striatum_core::RouteRuntimeState| {
        state.quota_exhausted_until = None;
        state.needs_purchased_credit = false;
        state.purchased_credit_unread = false;
        state.provider_reset_until = None;
        let Some(pool) = &mut state.subscription_pool else {
            return;
        };
        let pool = std::sync::Arc::make_mut(pool);
        if !keep_share {
            pool.keep_free_percent = 0.0;
        }
        for account in pool.plans.iter_mut().flat_map(|plan| &mut plan.accounts) {
            account.short_walled = false;
            // The least that the scorer still counts as room.
            account.weekly_used = account.weekly_used.min(99.9);
        }
    };
    for fact in facts {
        let route = fact_route_keys(fact);
        for state in [
            snapshot.by_route.get_mut(&route.route_key),
            snapshot.by_capacity.get_mut(&route.capacity_key),
        ]
        .into_iter()
        .flatten()
        {
            lift(state);
        }
    }
}

/// One set of routes that the selection tries together.
struct Step {
    routes: HashSet<String>,
    /// Named by a pin, or by the ladder in a person's settings.
    named: bool,
    /// A pin is taken whatever the demand is.
    pin: bool,
    variant: Option<String>,
    key: Option<String>,
}

/// Something else than a confirmed limit keeps a good route closed.
struct OtherReason;

impl Selection<'_> {
    pub(super) fn instead_of_refusing(
        &self,
        failure: &select_policy::OrderFailure<Refusal, NoRouteError>,
    ) -> Option<Instead> {
        let (opened, classes) = (self.opened?, self.classes?);
        if !classes.quota.saved_resets.can_help() {
            return None;
        }
        let steps = self.steps(failure)?;
        let mut routes = Vec::new();
        let mut seen = HashSet::new();
        for step in &steps {
            routes.extend(self.good_routes(step, classes, &mut seen).ok()?);
        }
        let wanted = account_selection::call_log::is_wanted_work(
            self.sources.operator_config,
            self.consumer,
        );
        let asker = Asker {
            owner: None,
            may_ask: wanted,
            may_be_let_through: wanted,
            refused_account: None,
        };
        match next_for(classes, || routes, opened, &asker) {
            Next::Refuse => None,
            Next::Retry(opened) => Some(Instead::Open(opened)),
            Next::Wait(retry_at_ms) => Some(Instead::Wait { retry_at_ms }),
        }
    }

    /// What the selection tried, in its order.
    fn steps(
        &self,
        failure: &select_policy::OrderFailure<Refusal, NoRouteError>,
    ) -> Option<Vec<Step>> {
        if let select_policy::OrderFailure::Pin(refusal) = failure {
            // Every other reason stays after a reset.
            if !matches!(
                refusal.detail.get("reason").and_then(Value::as_str),
                Some("quota_exhausted" | "not_available")
            ) {
                return None;
            }
            let pin = self
                .request
                .pin
                .as_deref()
                .or(self.slot_pin)
                .filter(|_| self.request.pin_fallback != Some(PinFallback::Route))
                .or(self.fallback_pin)
                .or(self.project_pin)?;
            let parsed = work_model_pin::parse_pin(pin, self.facts)?;
            let (route, capacity) = work_model_pin::route_keys(&parsed, self.facts);
            self.valid_variant(&parsed.provider, &parsed.model, parsed.variant.as_deref())?;
            return Some(vec![Step {
                routes: select_policy::routes_matching(self.available, self.facts, &route),
                named: true,
                pin: true,
                variant: parsed.variant,
                key: Some(capacity),
            }]);
        }
        if let Some(order) = &self.classifier_order {
            return Some(
                order
                    .entries()
                    .map(|(route, exact)| Step {
                        routes: if exact {
                            self.available.get(route).into_iter().cloned().collect()
                        } else {
                            select_policy::routes_matching(self.available, self.facts, route)
                        },
                        named: false,
                        pin: false,
                        variant: None,
                        key: Some(route.to_owned()),
                    })
                    .collect(),
            );
        }
        if self.laddered() {
            let named = self.consumer_policy.operator_ladder();
            return Some(
                self.consumer_policy
                    .ladder
                    .iter()
                    .flatten()
                    .filter_map(|entry| {
                        let step = self.ladder_step(entry)?;
                        if named {
                            let (provider, model) = step.route_key.split_once('/')?;
                            self.valid_variant(provider, model, step.variant.as_deref())?;
                        }
                        Some(Step {
                            routes: step.routes,
                            named,
                            pin: false,
                            variant: step.variant,
                            key: named.then_some(step.route_key),
                        })
                    })
                    .collect(),
            );
        }
        Some(vec![Step {
            routes: self.recovery_available.clone(),
            named: false,
            pin: false,
            variant: None,
            key: None,
        }])
    }

    fn valid_variant(&self, provider: &str, model: &str, variant: Option<&str>) -> Option<()> {
        let Some(variant) = variant else {
            return Some(());
        };
        work_model_pin::validate_variant(
            &format!("{provider}/{model}:{variant}"),
            provider,
            model,
            Some(variant),
            self.reasoning_catalog().as_deref(),
            self.sources.catalog_targets,
        )
        .ok()
        .map(|_| ())
    }

    /// The routes of one step that would do the job if their accounts had
    /// quota, best first. Routes whose accounts can't come back by waiting are
    /// left out.
    fn good_routes<'c>(
        &self,
        step: &Step,
        classes: &'c account_selection::ClassContext,
        seen: &mut HashSet<String>,
    ) -> Result<Vec<Route<'c>>, OtherReason> {
        let (named, variant, key) = (step.named, step.variant.as_deref(), step.key.as_deref());
        let permitted = self.names_model(named, key);
        let allowed: HashSet<String> = step
            .routes
            .iter()
            .filter(|route| {
                self.sources
                    .operator_config
                    .route_allowed(self.consumer, route, permitted)
            })
            .cloned()
            .collect();
        let mut snapshot = self.scoring_snapshot(permitted);
        lift_quota_walls(
            &mut snapshot,
            false,
            self.facts
                .iter()
                .filter(|fact| allowed.contains(&fact_route_key(fact))),
        );
        let input = self.attempt_input(&allowed, snapshot, named, key);
        let scoring = Scoring::of_input(self, input, named, variant, key);
        let routes = &scoring.routes;
        let rejected: HashMap<&str, &str> = routes
            .rejected()
            .iter()
            .map(|row| (row.route_key.as_str(), row.reason.as_str()))
            .collect();
        let mut good = Vec::new();
        for fact in self.facts {
            let route_key = fact_route_key(fact);
            if !allowed.contains(&route_key)
                || seen.contains(&route_key)
                || !(step.pin || routes.could_serve(&route_key, &self.demand))
            {
                continue;
            }
            match rejected.get(route_key.as_str()) {
                Some(&("cooldown_active" | "backoff_active")) => return Err(OtherReason),
                // Not for this job, or closed until a person does something.
                Some(_) => continue,
                None if self.keyless_routes.contains(&route_key) => return Err(OtherReason),
                None => {}
            }
            let route = route_for_selection(classes, fact, self.priced_per_token);
            if !route.is_lost() {
                good.push((route_key, route));
            }
        }
        if good.len() > 1 {
            let order = routes
                .pick(self.demand, scoring.profiles(self), None)
                .map(|pick| {
                    let mut order = vec![pick.selected.route_key];
                    order.extend(pick.following);
                    order
                })
                .unwrap_or_default();
            good.sort_by_key(|(key, _)| {
                order
                    .iter()
                    .position(|listed| listed == key)
                    .unwrap_or(order.len())
            });
        }
        Ok(good
            .into_iter()
            .map(|(key, route)| {
                seen.insert(key);
                route
            })
            .collect())
    }
}
