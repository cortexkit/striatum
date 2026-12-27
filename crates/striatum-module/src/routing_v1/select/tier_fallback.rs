use super::*;

#[cfg(test)]
#[path = "tier_plan_wait_tests.rs"]
mod tests;

pub(super) async fn select_with_tier_fallback(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    profile_lookup: &ProfileLookup,
    request: &SelectRequest,
    settings_layers: &crate::tier_settings::Layers,
    project_settings: Option<cortexkit_role_routing::select::ProjectSettings>,
    panel_seat: bool,
    shared: &RequestInputs,
    inputs: &mut SelectionInputs,
    run: Run<'_, '_>,
) -> Result<Answer, Refusal> {
    use cortexkit_role_routing::service_tier::{fallback, ServiceTier};
    let mut trace = TierTrace {
        project_settings,
        ..Default::default()
    };
    let twin_pin_tier = inputs
        .twin_pin_tier
        .filter(|_| run.pins != run::Pins::Automatic);
    let Some(requested) = twin_pin_tier.or(request.service_tier) else {
        return select_at_tier(
            params,
            caller,
            deps,
            profile_lookup,
            None,
            OwnLogin::None,
            &mut trace,
            settings_layers,
            panel_seat,
            run,
            shared,
            inputs,
        )
        .await;
    };
    if let Some(previous) = request
        .affinity
        .as_deref()
        .map(|key| {
            deps.store
                .v1_affinity_decision(&caller.principal, &request.consumer, key)
        })
        .transpose()
        .map_err(store_refusal)?
        .flatten()
        .filter(|previous| run.providers.permits(&previous.provider))
    {
        if let Some(bound) = deps
            .store
            .bound_decision(&previous.decision_id)
            .map_err(store_refusal)?
            .and_then(|decision| decision.facts.service_tier)
        {
            if let Some(tier) = ServiceTier::parse(&bound.tier)
                .filter(|tier| fallback(requested).any(|level| level == *tier))
            {
                let credential = deps
                    .store
                    .decision_provider_identity(&previous.decision_id)
                    .map_err(store_refusal)?
                    .and_then(|identity| identity.credential_id);
                let state = match run.comparison_state(inputs.now as i64) {
                    Some(state) => state,
                    None => crate::account_state::published(deps.store, inputs.now as i64)
                        .map_err(store_refusal)?,
                };
                let running = state.login_of_live_decision(&previous.decision_id);
                let own_login = match (&running, &credential) {
                    (Some(login), _) => OwnLogin::Only(login),
                    (None, Some(login)) => OwnLogin::LastRun(login),
                    (None, None) => OwnLogin::None,
                };
                trace.affinity = true;
                match select_at_tier(
                    params,
                    caller,
                    deps,
                    profile_lookup,
                    Some(tier),
                    own_login,
                    &mut trace,
                    settings_layers,
                    panel_seat,
                    run,
                    shared,
                    inputs,
                )
                .await
                {
                    Ok(answer) => return Ok(answer),
                    Err(error) => trace.record_failure(tier, &error),
                }
                trace.affinity = false;
            }
        }
    }
    let mut last = None;
    let mut allowed_wait = None;
    trace.search_for_plan_room = !requested.is_exact_only() && fallback(requested).nth(1).is_some();
    for tier in fallback(requested) {
        match select_at_tier(
            params,
            caller,
            deps,
            profile_lookup,
            Some(tier),
            OwnLogin::None,
            &mut trace,
            settings_layers,
            panel_seat,
            run,
            shared,
            inputs,
        )
        .await
        {
            Ok(answer) => return Ok(answer),
            Err(error)
                if matches!(
                    error.code,
                    RefusalCode::NoRoute
                        | RefusalCode::PinUnavailable
                        | RefusalCode::AccountHold
                        | RefusalCode::AuthRequired
                ) =>
            {
                if let Some(error) = trace.remember_plan_wait(tier, error) {
                    // A lower level with no remaining route cannot erase a wait
                    // on a permitted provider at a higher level.
                    if !run.providers.unrestricted() && project::is_ordinary_wait(&error) {
                        allowed_wait = Some(error.clone());
                    }
                    last = Some(error);
                }
            }
            Err(error) => return Err(error),
        }
    }
    if let Some(wait) = &trace.plan_wait {
        return match wait.capacity {
            PlanCapacity::Accounts => Err(wait.refusal.clone()),
            PlanCapacity::CallerSlots => {
                // Caller slots queue an ordinary selection. Commit it only
                // after looking for a plan that can run now at another tier.
                // The queue probe for the tier we commit isn't a failed fallback.
                trace.attempts.remove(wait.attempt);
                trace.search_for_plan_room = false;
                select_at_tier(
                    params,
                    caller,
                    deps,
                    profile_lookup,
                    Some(wait.tier),
                    OwnLogin::None,
                    &mut trace,
                    settings_layers,
                    panel_seat,
                    run,
                    shared,
                    inputs,
                )
                .await
            }
        };
    }
    if run.is_live()
        && !panel_seat
        && inputs
            .priced
            .classes
            .as_ref()
            .is_some_and(|classes| classes.quota.saved_resets.can_help())
    {
        inputs.judges_used_up = true;
        let judged = select_at_tier(
            params,
            caller,
            deps,
            profile_lookup,
            Some(requested.min(ServiceTier::Standard)),
            OwnLogin::None,
            &mut trace,
            settings_layers,
            panel_seat,
            run,
            shared,
            inputs,
        )
        .await;
        match judged {
            Err(refusal) if !refusal.detail.contains_key("waiting_for") => {}
            judged => return judged,
        }
    }
    Err(allowed_wait
        .or(last)
        .unwrap_or_else(|| Refusal::no_route(NoRouteReason::NoAvailableModel, None)))
}

#[derive(Default)]
pub(super) struct TierTrace {
    pub(super) project_settings: Option<cortexkit_role_routing::select::ProjectSettings>,
    pub(super) attempts: Vec<Value>,
    pub(super) rejections: Vec<Value>,
    pub(super) affinity: bool,
    pub(super) search_for_plan_room: bool,
    pub(super) plan_capacity: Option<PlanCapacity>,
    plan_wait: Option<TierPlanWait>,
}

pub(super) enum PlanCapacity {
    Accounts,
    CallerSlots,
}

struct TierPlanWait {
    tier: cortexkit_role_routing::service_tier::ServiceTier,
    attempt: usize,
    capacity: PlanCapacity,
    refusal: Refusal,
}

impl TierTrace {
    /// Once a suitable plan is busy, a lower tier can offer room but can't
    /// change the payer. Keep the highest tier's wait for when none has room.
    fn remember_plan_wait(
        &mut self,
        tier: cortexkit_role_routing::service_tier::ServiceTier,
        refusal: Refusal,
    ) -> Option<Refusal> {
        let attempt = self.attempts.len();
        self.record_failure(tier, &refusal);
        let Some(capacity) = self.plan_capacity.take() else {
            return Some(refusal);
        };
        self.plan_wait.get_or_insert(TierPlanWait {
            tier,
            attempt,
            capacity,
            refusal,
        });
        None
    }

    pub(super) fn holds_metered(&self) -> bool {
        self.plan_wait.is_some()
    }

    fn record_failure(
        &mut self,
        tier: cortexkit_role_routing::service_tier::ServiceTier,
        refusal: &Refusal,
    ) {
        if matches!(
            refusal.code,
            RefusalCode::AccountHold | RefusalCode::AuthRequired
        ) {
            self.rejections
                .push(json!({"check": "account", "refusal_code": refusal.code}));
        }
        self.attempts.push(json!({
            "tier": tier.as_str(),
            "affinity": self.affinity,
            "refusal_code": refusal.code,
            "reason": refusal.detail.get("reason"),
            "rejections": std::mem::take(&mut self.rejections),
        }));
    }
}
