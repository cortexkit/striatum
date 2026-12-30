//! A panel fixes the route of a seat, but that internal pin is not authority
//! to pay. The panel supplies the provider rule and tracks how many seats in
//! each phase may use a payable account.

use super::*;
use cortexkit_role_routing::select::ProjectSettings;

#[derive(Clone, Copy, Default)]
pub(in crate::routing_v1) enum PaymentCheck<'a> {
    #[default]
    Ordinary,
    Baseline,
    Restricted {
        denied: Option<&'a str>,
    },
}

impl PaymentCheck<'_> {
    pub(super) fn tracked(self) -> bool {
        !matches!(self, Self::Ordinary)
    }

    pub(super) fn restricted(self) -> bool {
        matches!(self, Self::Restricted { .. })
    }

    pub(super) fn answer(self, wire: Value, payable: bool) -> Answer {
        if self.tracked() {
            Answer::Panel { wire, payable }
        } else {
            Answer::Wire(wire)
        }
    }

    fn charge_denied(self) -> Refusal {
        let denied = match self {
            Self::Restricted { denied } => denied,
            _ => None,
        };
        project::charge_denied(None, denied)
    }
}

pub(super) fn seat_payment(
    run: Run<'_, '_>,
    payment: run::Payment,
    keyless: bool,
    follows_account_choice: bool,
    accounts_enabled: bool,
) -> Result<bool, Refusal> {
    use run::Payment;

    if !run.panel_payment.restricted() {
        return Ok(payment == Payment::Payable);
    }
    match payment {
        Payment::Payable | Payment::ZeroRateKey if !run.limits_payment() => return Ok(true),
        Payment::Payable | Payment::ZeroRateKey => return Err(run.panel_payment.charge_denied()),
        Payment::Unknown if !run.limits_payment() => return Err(run.panel_payment.charge_denied()),
        _ => {}
    }
    if keyless || (accounts_enabled && follows_account_choice) {
        Ok(false)
    } else {
        Err(run.panel_payment.charge_denied())
    }
}

pub(in crate::routing_v1) struct SeatPolicy<'a> {
    pub layers: &'a crate::tier_settings::Layers,
    pub status: Option<ProjectSettings>,
    pub providers: project::Providers<'a>,
    pub payment: PaymentCheck<'a>,
    pub can_pay: bool,
    pub echo_cost: bool,
    pub package_tokens: Option<u64>,
    pub probes: Option<&'a super::super::decision_probes::Unpublished<'a>>,
}

#[allow(clippy::too_many_arguments)]
pub(in crate::routing_v1) async fn pick(
    params: &Value,
    pin: RouteId<&str>,
    caller: &Caller,
    deps: &Deps<'_>,
    shared: &RequestInputs,
    policy: SeatPolicy<'_>,
    preview: Option<(&Evaluation<'_>, &ProfileLookup)>,
) -> Result<(Value, bool), Refusal> {
    if !policy.providers.permits(pin.capacity().provider()) {
        return Err(project::denied(None, Some(pin.capacity().provider())));
    }
    if preview.is_none() {
        validate_select_shape(params)?;
    }
    let view = preview.map(|(view, _)| view);
    let mut inputs = prepare_selection(
        params,
        caller,
        deps,
        shared,
        policy.layers,
        view,
        Some(pin),
        None,
        policy.payment.tracked(),
    )
    .await?;
    inputs.echo_cost = policy.echo_cost;
    inputs.panel_package_tokens = policy.package_tokens;
    let request = inputs.request.clone();
    let profiles = preview.map_or(&live_profile_lookup as &ProfileLookup, |(_, lookup)| lookup);
    let start = || match view {
        Some(view) => Run::preview(view),
        None => Run::live(policy.providers),
    };
    let mut run = start();
    run.providers = policy.providers;
    run.panel_payment = policy.payment;
    run.panel_probes = policy.probes;
    if policy.payment.tracked() {
        run.nonpayable = (policy.payment.restricted() && !policy.can_pay)
            || !project::panel_seat_can_pay(&inputs, &shared.operator_config, pin);
    }
    // Keep the unfiltered context for explaining a rejected payment limit:
    // reserve_probes narrows the live roster before touching a probe.
    let ordinary_classes = (run.is_live() && run.panel_payment.restricted() && run.nonpayable)
        .then(|| inputs.priced.classes.clone());
    if run.is_live() {
        let capacity = policy.payment.tracked().then(|| *pin.capacity());
        project::reserve_probes(&mut inputs, deps, run, capacity)?;
    }
    let choice = Choice {
        params,
        caller,
        deps,
        profiles,
        request: &request,
        policy: &policy,
        shared,
    };
    let mut result = choice.pick(&mut inputs, run).await;
    if run.panel_payment.restricted() {
        if !run.nonpayable && result.as_ref().is_err_and(project::is_project_refusal) {
            // A covered account needs a runner that can honor the binding even
            // when the phase can still pay. Retry with only those runners.
            run.nonpayable = true;
            result = choice.pick(&mut inputs, run).await;
        }
        if run.nonpayable
            && result.as_ref().is_err_and(|error| {
                matches!(
                    error.code,
                    RefusalCode::NoRoute | RefusalCode::PinUnavailable | RefusalCode::AuthRequired
                ) && !project::is_project_refusal(error)
                    && !project::is_ordinary_wait(error)
            })
        {
            // Only say the rule barred this route if the ordinary seat check
            // would succeed. This comparison never acquires a key or probe.
            if let Some(classes) = ordinary_classes {
                inputs.priced.classes = classes;
            }
            let snapshot = match view {
                Some(view) => view.accounts.state(),
                None => crate::account_state::snapshot(deps.store).map_err(store_refusal)?,
            };
            let ordinary = choice
                .pick(&mut inputs, Run::compare(policy.providers, &snapshot))
                .await;
            if ordinary.is_ok() || ordinary.as_ref().is_err_and(project::is_ordinary_wait) {
                result = Err(policy.payment.charge_denied());
            }
        }
    }
    if run.is_live() {
        if let Err(refusal) = &result {
            if matches!(
                refusal.code,
                RefusalCode::NoRoute
                    | RefusalCode::PinUnavailable
                    | RefusalCode::AccountHold
                    | RefusalCode::AuthRequired
            ) && !refusal.detail.contains_key("waiting_for")
            {
                record_pinned_refusal(&request, refusal, ChosenBy::Panel, caller, deps);
            }
        }
    }
    match result? {
        Answer::Panel { wire, payable } => Ok((wire, payable)),
        Answer::Wire(wire) => Ok((wire, false)),
        Answer::Compared(_) => unreachable!("only a seat evaluation or live choice is returned"),
    }
}

struct Choice<'a, 'deps> {
    params: &'a Value,
    caller: &'a Caller,
    deps: &'a Deps<'deps>,
    profiles: &'a ProfileLookup,
    request: &'a SelectRequest,
    policy: &'a SeatPolicy<'a>,
    shared: &'a RequestInputs,
}

impl Choice<'_, '_> {
    async fn pick(
        &self,
        inputs: &mut SelectionInputs,
        run: Run<'_, '_>,
    ) -> Result<Answer, Refusal> {
        Box::pin(select_with_tier_fallback(
            self.params,
            self.caller,
            self.deps,
            self.profiles,
            self.request,
            self.policy.layers,
            self.policy.status.clone(),
            true,
            self.shared,
            inputs,
            run,
        ))
        .await
    }
}
