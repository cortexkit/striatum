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

#[cfg(test)]
#[path = "saved_reset_tests.rs"]
mod tests;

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

/// Temporarily bypass quota for the named routes' accounts. A saved reset
/// cannot clear a historical restriction that names only a route spelling.
/// A keep-free share that a person set stays where `keep_share` says so.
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
        let route = fact.route_id();
        if let Some(state) = snapshot.route_state_mut(route) {
            lift(state);
        }
        if let Some(state) = snapshot.capacity_state_mut(*route.capacity()) {
            lift(state);
        }
    }
}

/// One set of routes that the selection tries together.
struct Step {
    routes: RouteSet,
    /// Named by a pin, or by the ladder in a person's settings.
    named: bool,
    /// A pin is taken whatever the demand is.
    pin: bool,
    variant: Option<String>,
    key: Option<select_policy::RouteTarget>,
}

/// Something else than a confirmed limit keeps a good route closed.
struct OtherReason;

impl Selection<'_> {
    pub(super) fn instead_of_refusing(
        &self,
        failure: &select_policy::OrderFailure<Refusal, NoRouteError>,
    ) -> Option<Instead> {
        #[cfg(test)]
        crate::routing_v1::pin_search_trace::count(
            crate::routing_v1::pin_search_trace::Event::SavedReset,
        );
        let (opened, classes) = (self.opened?, self.classes?);
        if !classes.quota.saved_resets.can_help() {
            return None;
        }
        let steps = self.steps(failure)?;
        let mut routes = Vec::new();
        let mut seen = HashSet::new();
        for step in &steps {
            routes.extend(self.good_routes(step, classes, &mut seen, None).ok()?);
        }
        let wanted = account_selection::call_log::is_wanted_work(
            self.sources.operator_config,
            self.consumer,
        );
        let asker = Asker {
            owner: None,
            may_ask: wanted,
            may_be_let_through: wanted && self.request.cost.is_none(),
            refused_account: None,
        };
        match next_for(classes, || routes, opened, &asker) {
            Next::Refuse => None,
            Next::Retry(opened) => Some(Instead::Open(opened)),
            Next::Wait(retry_at_ms) => Some(Instead::Wait { retry_at_ms }),
        }
    }

    pub(super) fn waiting_on_saved_reset(
        &self,
        refusal: &Refusal,
        requested: RouteId<&str>,
        rows: &[&ModelFact],
        captured: &crate::saved_resets::SavedResetSnapshot,
    ) -> Option<Refusal> {
        let classes = self.classes.filter(|_| captured.can_help())?;
        if !matches!(
            refusal.detail.get("reason").and_then(Value::as_str),
            Some("quota_exhausted" | "not_available")
        ) {
            return None;
        }
        self.valid_variant(
            requested.capacity().provider(),
            requested.capacity().model(),
            requested.variant(),
        )?;
        let id = work_model_pin::resolve_route_keys(requested, rows.iter().copied());
        let (_, available) = pin::pin_inputs(
            &Default::default(),
            self.available,
            id,
            rows.iter().map(|fact| fact.route_id()),
        );
        let local: Vec<_> = rows.iter().map(|fact| (*fact).clone()).collect();
        let step = Step {
            routes: select_policy::routes_matching(
                &available,
                &local,
                &select_policy::RouteTarget::Automatic(id.to_owned_id()),
            ),
            named: true,
            pin: true,
            variant: requested.variant().map(str::to_owned),
            key: Some(select_policy::RouteTarget::Capacity(
                id.capacity().to_owned_id(),
            )),
        };
        let routes = self
            .good_routes(&step, classes, &mut HashSet::new(), Some((id, rows)))
            .ok()?;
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
        match account_selection::saved_reset::next_for_with_snapshot(
            classes,
            || routes,
            &Opened::default(),
            &asker,
            Some(captured),
        ) {
            Next::Wait(retry_at_ms) => Some(Instead::Wait { retry_at_ms }.refusal()),
            Next::Retry(_) | Next::Refuse => None,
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
                .filter(|_| !restricted_cost::pin_falls_back(self.request))
                .or(self.fallback_pin)
                .or(self.project_pin)?;
            let parsed = work_model_pin::parse_pin(pin, self.facts)?;
            let id = work_model_pin::route_keys(&parsed, self.facts);
            let capacity = id.capacity().to_owned_id();
            self.valid_variant(&parsed.provider, &parsed.model, parsed.variant.as_deref())?;
            return Some(vec![Step {
                routes: select_policy::routes_matching(
                    self.available,
                    self.facts,
                    &select_policy::RouteTarget::Automatic(id.to_owned_id()),
                ),
                named: true,
                pin: true,
                variant: parsed.variant,
                key: Some(select_policy::RouteTarget::Capacity(capacity)),
            }]);
        }
        if let Some(order) = &self.classifier_order {
            return Some(
                order
                    .entries()
                    .map(|target| Step {
                        routes: select_policy::routes_matching(self.available, self.facts, target),
                        named: false,
                        pin: false,
                        variant: None,
                        key: Some(target.clone()),
                    })
                    .collect(),
            );
        }
        if self.laddered() {
            let named = self.consumer_policy.operator_ladder();
            return Some(
                self.ladder
                    .iter()
                    .flatten()
                    .filter_map(|entry| {
                        let step = self.ladder_step(entry)?;
                        if let Some(pin) = &entry.pin {
                            self.valid_variant(&pin.provider, &pin.model, entry.variant())?;
                        }
                        Some(Step {
                            routes: step.routes,
                            named,
                            pin: false,
                            variant: entry.variant().map(str::to_owned),
                            key: named.then(|| step.target.clone()),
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
            &striatum_core::make_pin(provider, model, Some(variant)),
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
        seen: &mut HashSet<RouteId>,
        pin_rows: Option<(RouteId<&str>, &[&ModelFact])>,
    ) -> Result<Vec<Route<'c>>, OtherReason> {
        let (named, variant, key) = (step.named, step.variant.as_deref(), step.key.as_ref());
        let permitted = self.names_model(named, key);
        let mut allowed = step.routes.clone();
        allowed.retain(|route| {
            self.sources.operator_config.route_allowed(
                self.consumer,
                &route.legacy_route_key(),
                permitted,
            )
        });
        let local_facts;
        let (mut snapshot, facts) = if let Some((id, rows)) = pin_rows {
            local_facts = rows.iter().map(|fact| (*fact).clone()).collect::<Vec<_>>();
            (
                pin::pin_inputs(
                    self.snapshot,
                    &allowed,
                    id,
                    rows.iter().map(|fact| fact.route_id()),
                )
                .0,
                local_facts.as_slice(),
            )
        } else {
            (clone_scoring_snapshot(self.snapshot), self.facts)
        };
        lift_quota_walls(
            &mut snapshot,
            false,
            facts
                .iter()
                .filter(|fact| allowed.contains_exact(fact.route_id())),
        );
        let input = self.attempt_input_from(&allowed, snapshot, named, key, facts);
        let scoring = Scoring::of_input(self, input, named, variant, key);
        let routes = &scoring.routes;
        let rejected: HashMap<_, _> = routes
            .rejected()
            .iter()
            .map(|row| (row.route_id.as_view(), row.reason.as_str()))
            .collect();
        let mut good = Vec::new();
        for fact in facts {
            let id = fact.route_id();
            if !allowed.contains_exact(id)
                || seen.contains(&id as &dyn RouteLookup)
                || !(step.pin || routes.could_serve(id, &self.demand))
            {
                continue;
            }
            match rejected.get(&id) {
                Some(&("cooldown_active" | "backoff_active")) => return Err(OtherReason),
                // Not for this job, or closed until a person does something.
                Some(_) => continue,
                None if self
                    .keyless_routes
                    .contains(&fact.route_id() as &dyn RouteLookup) =>
                {
                    if self.request.cost.is_some() {
                        continue;
                    }
                    return Err(OtherReason);
                }
                None => {}
            }
            let route = route_for_selection(
                classes,
                fact,
                self.priced_per_token,
                self.request.cost.is_some(),
            );
            if !route.is_lost() {
                good.push((id.to_owned_id(), route));
            }
        }
        if good.len() > 1 {
            let order = routes
                .pick(self.demand, scoring.profiles(self), None)
                .map(|pick| {
                    std::iter::once(pick.selected.route_id)
                        .chain(pick.following)
                        .collect::<Vec<_>>()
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
