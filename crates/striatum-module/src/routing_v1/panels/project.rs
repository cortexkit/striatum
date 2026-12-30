use super::*;
use crate::managed_settings::projects::DelegatedProject;
use crate::routing_v1::select::{self, panel as select_panel, project as providers};
use cortexkit_role_routing::select::ProjectSettings;

/// `None` in the panel row means that its writer did not record a binding.
/// An explicitly unscoped panel must not be mistaken for that older format.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Binding {
    Unscoped,
    Project(String),
}

impl Binding {
    pub(super) fn record(caller: &Caller) -> Self {
        caller
            .stamped_project()
            .map_or(Self::Unscoped, |id| Self::Project(id.to_owned()))
    }

    pub(super) fn check(
        state: &StoredPanel,
        caller: &Caller,
        deps: &Deps<'_>,
    ) -> Result<(), Refusal> {
        let stamp = caller.stamped_project();
        let matches = match &state.binding {
            Some(Self::Unscoped) => stamp.is_none(),
            Some(Self::Project(id)) => stamp == Some(id.as_str()),
            None => {
                let mut proved = None;
                for seat in &state.answer.seats {
                    if let Some(id) = deps
                        .store
                        .v1_decision(&seat.answer.decision_id)
                        .map_err(store_refusal)?
                        .and_then(|decision| decision.project_id)
                    {
                        if proved.as_ref().is_some_and(|earlier| earlier != &id) {
                            return Err(Refusal::unknown_decision());
                        }
                        proved = Some(id);
                    }
                }
                proved.as_deref().is_none_or(|id| stamp == Some(id))
            }
        };
        matches.then_some(()).ok_or_else(Refusal::unknown_decision)
    }
}

pub(super) struct Scope {
    pub layers: crate::tier_settings::Layers,
    status: Option<ProjectSettings>,
    project: Option<DelegatedProject>,
    canonical_ids: Option<HashMap<RouteId, String>>,
}

impl Scope {
    #[cfg(test)]
    pub(super) fn unscoped() -> Self {
        Self {
            layers: Default::default(),
            status: None,
            project: None,
            canonical_ids: None,
        }
    }

    pub(super) async fn read(
        request: &SelectPanelRequest,
        caller: &Caller,
        deps: &Deps<'_>,
        shared: &select::RequestInputs,
        delegated: bool,
    ) -> Result<Self, Refusal> {
        let settings = request.settings.as_ref();
        let config = &shared.operator_config;
        if let Some(stamp) = caller.stamped_project().filter(|_| delegated) {
            if let Some(settings) = settings {
                settings.check_project_stamp(Some(stamp))?;
            }
            let (layers, status, project) =
                providers::lookup(settings, stamp, deps, config, &shared.project_views).await?;
            if matches!(project, DelegatedProject::Waiting) {
                return Err(providers::waiting());
            }
            let canonical_ids = (!providers::policies(Some(&project)).unrestricted())
                .then(|| deps.store.canonical_ids_by_route().map_err(store_refusal))
                .transpose()?;
            Ok(Self {
                layers,
                status,
                project: Some(project),
                canonical_ids,
            })
        } else {
            let (layers, status) = super::super::scoped_settings(
                settings,
                caller,
                deps,
                config,
                Some(&shared.project_views),
            )
            .await?;
            Ok(Self {
                layers,
                status,
                project: None,
                canonical_ids: None,
            })
        }
    }

    pub(super) fn providers(&self) -> providers::Providers<'_> {
        providers::policies(self.project.as_ref())
    }

    pub(super) fn canonical_ids(
        &self,
        deps: &Deps<'_>,
    ) -> Result<HashMap<RouteId, String>, Refusal> {
        // Family and model deduplication must start from the same catalog on
        // both sides of a comparison and throughout any later refill.
        match &self.canonical_ids {
            Some(ids) => Ok(ids.clone()),
            None => deps.store.canonical_ids_by_route().map_err(store_refusal),
        }
    }
}

enum Payment<'a> {
    Ordinary,
    Baseline,
    Restricted {
        remaining: [usize; 2],
        denied: [Option<&'a str>; 2],
        zero_rate_routes: [HashSet<RouteId>; 2],
    },
}

pub(super) struct PassPolicy<'a> {
    pub scope: &'a Scope,
    pub providers: providers::Providers<'a>,
    payment: Payment<'a>,
    pub(super) probes: Option<&'a super::super::decision_probes::Unpublished<'a>>,
}

impl<'a> PassPolicy<'a> {
    pub(super) fn ordinary(scope: &'a Scope) -> Self {
        Self {
            scope,
            providers: Default::default(),
            payment: Payment::Ordinary,
            probes: None,
        }
    }

    pub(super) fn baseline(scope: &'a Scope) -> Self {
        Self {
            scope,
            providers: Default::default(),
            payment: Payment::Baseline,
            probes: None,
        }
    }

    pub(super) fn restricted(
        scope: &'a Scope,
        providers: providers::Providers<'a>,
        baseline: impl IntoIterator<Item = &'a EvaluatedSeat>,
    ) -> Self {
        if providers.unrestricted() {
            return Self::ordinary(scope);
        }
        let mut remaining = [0; 2];
        let mut denied = [None; 2];
        let mut zero_rate_routes: [HashSet<RouteId>; 2] = Default::default();
        for seat in baseline {
            let index = phase_index(seat.phase.clone());
            remaining[index] += usize::from(seat.payment == select_panel::Payment::Payable);
            if seat.payment == select_panel::Payment::ZeroRateKey {
                zero_rate_routes[index]
                    .insert(crate::work_model_pin::pin_parts(&seat.answer.route).to_owned_id());
            }
            let provider = seat.answer.route.provider.as_str();
            if !providers.permits(provider) {
                denied[index].get_or_insert(provider);
            }
        }
        Self {
            scope,
            providers,
            payment: Payment::Restricted {
                remaining,
                denied,
                zero_rate_routes,
            },
            probes: None,
        }
    }

    pub(super) fn seat(
        &self,
        route: &RouteId,
        phase: PanelPhase,
        plan_full: bool,
    ) -> select_panel::SeatPolicy<'_> {
        use select_panel::PaymentCheck;
        let (payment, can_use_a_key) = match &self.payment {
            Payment::Ordinary | Payment::Baseline if plan_full => {
                (PaymentCheck::WithoutCharge, false)
            }
            Payment::Ordinary => (PaymentCheck::Ordinary, true),
            Payment::Baseline => (PaymentCheck::Baseline, true),
            Payment::Restricted {
                remaining,
                denied,
                zero_rate_routes,
            } => {
                let index = phase_index(phase);
                let can_pay = remaining[index] != 0 && !plan_full;
                // A zero-rate key only preserves an existing choice. It never
                // gives another route that phase's authority to charge.
                let same_zero_rate_route = !plan_full && zero_rate_routes[index].contains(route);
                (
                    PaymentCheck::Restricted {
                        denied: denied[index],
                        can_pay,
                        same_zero_rate_route,
                    },
                    can_pay || same_zero_rate_route,
                )
            }
        };
        select_panel::SeatPolicy {
            layers: &self.scope.layers,
            status: self.scope.status.clone(),
            providers: self.providers,
            echo_cost: true,
            package_tokens: None,
            payment,
            can_use_a_key,
            probes: self.probes,
        }
    }

    pub(super) fn spent(&mut self, phase: PanelPhase, payment: select_panel::Payment) {
        if let Payment::Restricted { remaining, .. } = &mut self.payment {
            remaining[phase_index(phase)] -= usize::from(payment == select_panel::Payment::Payable);
        }
    }

    pub(super) fn denied_baseline_seat(&self, phase: PanelPhase) -> bool {
        matches!(&self.payment, Payment::Restricted { denied, .. } if denied[phase_index(phase)].is_some())
    }
}

fn phase_index(phase: PanelPhase) -> usize {
    usize::from(phase == PanelPhase::Extra)
}

pub(super) fn rejected(model: String, refusal: &Refusal) -> PanelRejectedCandidate {
    let mut cause = PanelRejectedCandidate::new(model, providers::REASON);
    cause.detail = Some(json!(refusal));
    cause
}
