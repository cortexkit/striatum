use super::*;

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
    evaluation: Option<&Evaluation<'_>>,
) -> Result<Value, Refusal> {
    use cortexkit_role_routing::service_tier::{fallback, ServiceTier};
    let mut trace = TierTrace {
        project_settings,
        ..Default::default()
    };
    let Some(requested) = inputs.twin_pin_tier.or(request.service_tier) else {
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
            evaluation,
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
                let running = crate::account_state::published(deps.store, inputs.now as i64)
                    .map_err(store_refusal)?
                    .login_of_live_decision(&previous.decision_id);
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
                    evaluation,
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
            evaluation,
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
                trace.record_failure(tier, &error);
                last = Some(error);
            }
            Err(error) => return Err(error),
        }
    }
    if evaluation.is_none()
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
            evaluation,
            shared,
            inputs,
        )
        .await;
        match judged {
            Err(refusal) if !refusal.detail.contains_key("waiting_for") => {}
            judged => return judged,
        }
    }
    Err(last.unwrap_or_else(|| Refusal::no_route(NoRouteReason::NoAvailableModel, None)))
}

#[derive(Default)]
pub(super) struct TierTrace {
    pub(super) project_settings: Option<cortexkit_role_routing::select::ProjectSettings>,
    pub(super) attempts: Vec<Value>,
    pub(super) rejections: Vec<Value>,
    pub(super) affinity: bool,
}

impl TierTrace {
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
