//! Class-policy panels reuse the scorer, while each seat is a retained v1 select.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex, Weak};

use cortexkit_role_routing::errors::{NoRouteDetail, NoRouteReason, Refusal, RefusalCode};
use cortexkit_role_routing::{panel::*, select::SelectAnswer};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use striatum_core::model_identity::{CapacityLookup, RouteLookup};
use striatum_core::panel::PanelSubject;
use striatum_core::provider_model_spec::RequestEntry;
use striatum_core::{panel as scoring, CapacityId, RouteId};

use super::context_fit::{ContextFit, PackageLimits};
use super::select::readiness::{not_ready, not_ready_instead};
use super::select::restricted_cost;
use super::select::{self, project as providers};
use super::{operator_config, store_refusal, Caller, Deps};
use crate::config_overrides::RouteCost;

mod project;
use project::{PassPolicy, Scope};

// Replacement reads and writes the whole history. Only replacements of the
// same panel must wait for one another; creation and unrelated panels proceed.
static REPLACEMENT_LOCKS: LazyLock<Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

pub(super) fn replacement_lock(id: &str) -> Result<Arc<tokio::sync::Mutex<()>>, Refusal> {
    let mut locks = REPLACEMENT_LOCKS.lock().map_err(store_refusal)?;
    if let Some(lock) = locks.get(id).and_then(Weak::upgrade) {
        return Ok(lock);
    }
    // Idle panels own no lock. Reclaim their weak entries when another panel
    // first needs a lock, rather than retaining every panel id indefinitely.
    locks.retain(|_, lock| lock.strong_count() > 0);
    let lock = Arc::new(tokio::sync::Mutex::new(()));
    locks.insert(id.to_owned(), Arc::downgrade(&lock));
    Ok(lock)
}

#[derive(Serialize, Deserialize)]
struct StoredPanel {
    request: SelectPanelRequest,
    answer: SelectPanelAnswer,
    history: BTreeSet<String>,
    #[serde(default)]
    served_history: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    binding: Option<project::Binding>,
}

pub(super) async fn select_panel(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
) -> Result<Value, Refusal> {
    let capabilities = super::describe::capabilities();
    restricted_cost::check_group(params, &capabilities)?;
    if params.get("replace").is_some() {
        if params.get("cost").is_some() {
            return Err(Refusal::invalid_request(
                "cost",
                "not a panel replacement member",
            ));
        }
        super::shapes::closed(params, "replace", &["panel_id", "slot"])?;
        let request = parse_panel_replacement_request(params)?;
        return replace(request, caller, deps, || panel_inputs(deps, None)).await;
    }
    super::shapes::settings(params)?;
    super::shapes::closed(
        params,
        "requirements",
        &["context_window", "modalities", "harness_capabilities"],
    )?;
    let request = parse_select_panel_request_serving(params, &capabilities)?;
    let config = operator_config(deps);
    super::consumers::effective(&config).admit(&request.consumer, caller)?;
    let policy = request_policy(&request, &config)?;
    let shared = select::RequestInputs::read_with_config(deps, config.clone(), config)?;
    shared.refuse_variants("exclude", request.exclude.as_deref())?;
    shared.refuse_variants("available_routes", request.available_routes.as_deref())?;
    let scope = Scope::read(&request, caller, deps, &shared, true).await?;
    let providers = scope.providers();
    let baseline;
    let evaluated;
    let mut pass_policy;
    if request.estimate == Some(true) || !providers.unrestricted() {
        let accounts =
            crate::account_selection::Sweep::capture(deps.store).map_err(store_refusal)?;
        let dry = DryRun {
            accounts: &accounts,
            inputs: &shared,
            profile_lookup: &select::live_profile_lookup,
        };
        baseline = if providers.unrestricted()
            || (providers.denies_all() && providers.overlap().is_none())
        {
            None
        } else {
            let accounts = accounts.fork();
            let dry = DryRun {
                accounts: &accounts,
                ..dry
            };
            Some(
                seat_panel(
                    &request,
                    policy,
                    caller,
                    deps,
                    Some(&dry),
                    &shared,
                    PassPolicy::baseline(&scope),
                )
                .await?,
            )
        };
        let baseline = || {
            baseline
                .iter()
                .flat_map(|panel| panel.seats.iter().filter_map(Seat::evaluated))
        };
        pass_policy = PassPolicy::restricted(&scope, providers, baseline());
        if request.estimate == Some(true) || providers.overlap().is_some() {
            let trial_accounts = accounts.fork();
            let trial_dry = DryRun {
                accounts: &trial_accounts,
                ..dry
            };
            let trial = seat_panel(
                &request,
                policy,
                caller,
                deps,
                Some(&trial_dry),
                &shared,
                PassPolicy::restricted(&scope, providers, baseline()),
            )
            .await
            .map_err(|refusal| not_ready_instead(&refusal, deps).unwrap_or(refusal))?;
            if let Some(overlap) = providers
                .overlap()
                .filter(|_| trial.seats.len() < policy.width())
            {
                for alone in overlap.into_iter().filter(|rule| !rule.unusable()) {
                    let accounts = accounts.fork();
                    let dry = DryRun {
                        accounts: &accounts,
                        ..dry
                    };
                    let alone = seat_panel(
                        &request,
                        policy,
                        caller,
                        deps,
                        Some(&dry),
                        &shared,
                        PassPolicy::restricted(&scope, alone, baseline()),
                    )
                    .await?;
                    if alone
                        .seats
                        .iter()
                        .any(|seat| !trial.seats.iter().any(|other| other.slot() == seat.slot()))
                    {
                        return Err(providers::waiting());
                    }
                }
            }
            evaluated = Some(trial);
        } else {
            evaluated = None;
        }
    } else {
        pass_policy = PassPolicy::ordinary(&scope);
        evaluated = None;
    }
    if request.estimate == Some(true) {
        let evaluated = evaluated.expect("the estimate ran on a private account view");
        refuse_empty_before_ready(evaluated.seats.is_empty() && !providers.denies_all(), deps)?;
        let seats = evaluated
            .seats
            .into_iter()
            .filter_map(Seat::into_evaluated)
            .map(|seat| {
                let mut estimated = PanelEstimateSeat::new(seat.slot, seat.phase, seat.answer);
                estimated.family = seat.family;
                estimated.temperature = request
                    .temperatures
                    .as_ref()
                    .and_then(|values| values.get(seat.slot as usize).copied());
                estimated
            })
            .collect();
        let mut answer = SelectPanelEstimate::new(answer_policy(&request, policy), seats);
        answer.shortfall = evaluated.shortfall;
        answer.cost = request.cost.map(|cost| cost.as_str().to_owned());
        return serde_json::to_value(answer).map_err(store_refusal);
    }
    let unpublished = super::decision_probes::Unpublished::new(deps.store);
    pass_policy.probes = Some(&unpublished);
    let seated = seat_panel(&request, policy, caller, deps, None, &shared, pass_policy)
        .await
        .map_err(|refusal| not_ready_instead(&refusal, deps).unwrap_or(refusal))?;
    refuse_empty_before_ready(seated.seats.is_empty() && !providers.denies_all(), deps)?;
    // A live pass admits every seat through `route.select`, so each is `Live`.
    let seats = seated
        .seats
        .into_iter()
        .filter_map(|seat| match seat {
            Seat::Live(seat) => Some(seat),
            Seat::Evaluated(_) => None,
        })
        .collect();
    let mut answer = SelectPanelAnswer::new(
        striatum_store::new_decision_id(),
        answer_policy(&request, policy),
        seats,
    );
    answer.shortfall = seated.shortfall;
    answer.cost = request.cost.map(|cost| cost.as_str().to_owned());
    let state = StoredPanel {
        request,
        history: answer
            .seats
            .iter()
            .map(|s| s.answer.route.route_key())
            .collect(),
        served_history: answer.seats.iter().map(|s| s.answer.route.pin()).collect(),
        binding: Some(project::Binding::record(caller)),
        answer,
    };
    deps.store
        .v1_create_panel(
            &state.answer.panel_id,
            &caller.principal,
            &serde_json::to_string(&state).map_err(store_refusal)?,
            super::now_ms() as i64,
        )
        .map_err(store_refusal)?;
    unpublished.publish(None);
    serde_json::to_value(state.answer).map_err(store_refusal)
}

/// A panel without seats says that no model can sit in it. That isn't known yet
/// while routing misses the logins or the runners.
fn refuse_empty_before_ready(empty: bool, deps: &Deps<'_>) -> Result<(), Refusal> {
    if empty {
        return not_ready(deps).map_or(Ok(()), Err);
    }
    Ok(())
}

fn answer_policy(request: &SelectPanelRequest, policy: scoring::ClassPanelPolicy) -> PanelPolicy {
    let mut answer = PanelPolicy::new(
        policy.width() as u64,
        policy.top_k as u64,
        policy.extra as u64,
    );
    answer.ranking = Some(json!(policy.by));
    answer.extra_ranking = policy.extra_by.map(|order| json!(order));
    answer.floor = policy.floor.map(|floor| json!(floor));
    answer.seed = request.seed.as_ref().map(|seed| json!(seed));
    answer
}

/// The class policy a new panel runs under, refusing a class routing has no
/// policy for and a configured width outside 1-8.
pub(super) fn request_policy(
    request: &SelectPanelRequest,
    config: &crate::config_overrides::LiveConfig,
) -> Result<scoring::ClassPanelPolicy, Refusal> {
    let class = class(request)?;
    let policy = crate::panel_policy::class_policy(config.panels(), class);
    if !(1..=8).contains(&policy.width()) {
        return Err(Refusal::invalid_request(
            "class",
            "panel policy size must be 1-8",
        ));
    }
    Ok(policy)
}

/// Call-local inputs for read-only panel sizing or an operator what-if:
/// configuration/catalogue inputs and a private account-state copy. Seats use
/// select's evaluation path, which returns before recording a decision, taking
/// a hold or acquiring a pool key, and no panel row is written.
#[derive(Clone, Copy)]
pub(super) struct DryRun<'a> {
    pub accounts: &'a crate::account_selection::Sweep,
    pub inputs: &'a super::select::RequestInputs,
    pub profile_lookup: &'a super::select::ProfileLookup,
}

/// A seat a dry-run panel would fill. No decision backs it.
pub(super) struct EvaluatedSeat {
    pub slot: u64,
    pub phase: PanelPhase,
    pub route: Value,
    pub variant: Value,
    pub cost_usd: Value,
    pub answer: PanelEstimateSelection,
    pub family: Option<String>,
    /// The scorer's rank within the seat's phase; absent for a random extra draw.
    pub rank: Option<usize>,
    pub catalog_choice: Option<super::efforts::Choice>,
    payment: select::panel::Payment,
}

/// What a dry-run panel would seat, with the scorer's admission evidence.
pub(super) struct PanelEvaluation {
    pub seats: Vec<EvaluatedSeat>,
    pub shortfall: Option<PanelShortfall>,
    /// Whether a model without a seat is only out of quota, paused or full.
    pub out_of_quota: bool,
    pub funnel: scoring::PanelCandidateFunnel,
    pub effort_diagnostics: Option<super::efforts::Diagnostics>,
}

/// Seat a new panel exactly as live selection does, against call-local
/// configuration and an account snapshot, and record nothing.
pub(super) async fn evaluate_panel(
    request: &SelectPanelRequest,
    policy: scoring::ClassPanelPolicy,
    caller: &Caller,
    deps: &Deps<'_>,
    dry: &DryRun<'_>,
) -> Result<PanelEvaluation, Refusal> {
    let shared = dry.inputs;
    shared.refuse_variants("exclude", request.exclude.as_deref())?;
    shared.refuse_variants("available_routes", request.available_routes.as_deref())?;
    let scope = Scope::read(request, caller, deps, shared, false).await?;
    let seated = seat_panel(
        request,
        policy,
        caller,
        deps,
        Some(dry),
        shared,
        PassPolicy::ordinary(&scope),
    )
    .await?;
    Ok(PanelEvaluation {
        // A dry pass checks every seat through select's evaluation path.
        seats: seated
            .seats
            .into_iter()
            .filter_map(Seat::into_evaluated)
            .collect(),
        shortfall: seated.shortfall,
        out_of_quota: seated.out_of_quota,
        funnel: seated.panel.policy.funnel,
        effort_diagnostics: Some(seated.diagnostics),
    })
}

enum Seat {
    Live(PanelSeat),
    Evaluated(EvaluatedSeat),
}

impl Seat {
    fn slot(&self) -> u64 {
        match self {
            Seat::Live(seat) => seat.slot,
            Seat::Evaluated(seat) => seat.slot,
        }
    }

    fn evaluated(&self) -> Option<&EvaluatedSeat> {
        match self {
            Self::Evaluated(seat) => Some(seat),
            Self::Live(_) => None,
        }
    }

    fn into_evaluated(self) -> Option<EvaluatedSeat> {
        match self {
            Self::Evaluated(seat) => Some(seat),
            Self::Live(_) => None,
        }
    }
}

/// A candidate without a seat, and what the panel does about it.
///
/// The cause is for the answer. What the panel does next is settled where the
/// candidate is turned down, so that wording an answer differently can't change
/// who sits.
struct Rejected {
    cause: PanelRejectedCandidate,
    /// Every login of the model is busy, so another model may take the seat.
    refillable: bool,
    /// The model is only full, paused after a rate limit or a failure, or being
    /// tested.
    returns_soon: bool,
    /// The model would sit if it weren't only out of quota, paused or full.
    out_of_quota: bool,
}

impl Rejected {
    /// A candidate that waiting doesn't bring back.
    fn for_good(cause: PanelRejectedCandidate) -> Self {
        Self {
            cause,
            refillable: false,
            returns_soon: false,
            out_of_quota: false,
        }
    }
}

/// Whether the marks that the catalog's publisher set to keep models from a kind
/// of work give way for a seat that would stay empty: only if one of them can,
/// and no model without such a mark returns in a moment.
fn marks_give_way(diagnostics: &super::efforts::Diagnostics, rejected: &[Rejected]) -> bool {
    diagnostics.any_can_be_lifted() && !rejected.iter().any(|candidate| candidate.returns_soon)
}

/// What one pass over the candidates found.
struct Pass {
    panel: scoring::SelectedPanel,
    seats: Vec<Seat>,
    rejected: Vec<Rejected>,
    diagnostics: super::efforts::Diagnostics,
    admission_package_blocked: bool,
}

struct SeatedPanel {
    panel: scoring::SelectedPanel,
    seats: Vec<Seat>,
    /// Present when fewer seats than the policy's width were filled.
    shortfall: Option<PanelShortfall>,
    out_of_quota: bool,
    diagnostics: super::efforts::Diagnostics,
}

/// Seat a panel. One that would stay empty is seated once more without the marks
/// that the catalog's publisher set to keep models from its kind of work, unless
/// a model without such a mark returns in a moment.
async fn seat_panel(
    request: &SelectPanelRequest,
    policy: scoring::ClassPanelPolicy,
    caller: &Caller,
    deps: &Deps<'_>,
    dry: Option<&DryRun<'_>>,
    shared: &select::RequestInputs,
    mut eligibility: PassPolicy<'_>,
) -> Result<SeatedPanel, Refusal> {
    let mut shared = shared.clone();
    let mut pass = seat_panel_once(
        request,
        policy,
        caller,
        deps,
        dry,
        &shared,
        &mut eligibility,
    )
    .await?;
    if pass.seats.is_empty() && marks_give_way(&pass.diagnostics, &pass.rejected) {
        shared.efforts.marks_lifted = true;
        pass = seat_panel_once(
            request,
            policy,
            caller,
            deps,
            dry,
            &shared,
            &mut eligibility,
        )
        .await?;
    }
    let out_of_quota = pass.rejected.iter().any(|candidate| candidate.out_of_quota);
    let shortfall = (pass.seats.len() < policy.width()).then(|| {
        panel_shortfall(
            pass.panel.shortfall.as_ref(),
            pass.seats.len(),
            policy.width(),
            request.package_tokens,
            causes(pass.rejected),
            eligibility.providers.unusable(),
            pass.admission_package_blocked,
        )
    });
    Ok(SeatedPanel {
        panel: pass.panel,
        seats: pass.seats,
        shortfall,
        out_of_quota,
        diagnostics: pass.diagnostics,
    })
}

/// Rank, dedupe by family and admit every scored member, in slot order.
async fn seat_panel_once(
    request: &SelectPanelRequest,
    policy: scoring::ClassPanelPolicy,
    caller: &Caller,
    deps: &Deps<'_>,
    dry: Option<&DryRun<'_>>,
    shared: &super::select::RequestInputs,
    eligibility: &mut PassPolicy<'_>,
) -> Result<Pass, Refusal> {
    let (panel, _, mut rejected, canonical_ids, catalog) = candidates(
        request,
        &[],
        &BTreeSet::new(),
        &[],
        caller,
        deps,
        dry,
        shared,
        eligibility,
    )?;
    let mut seats = Vec::new();
    let mut families = HashSet::new();
    let mut models = HashSet::new();
    let mut attempted = HashSet::new();
    let mut vacancies = Vec::new();
    for member in &panel.members {
        attempted.insert(&member.route_id);
        let family = family(member.family.as_deref());
        if families.contains(&family) {
            let mut cause =
                PanelRejectedCandidate::new(member.legacy_route_key(), "family_duplicate");
            cause.detail = Some(json!(format!(
                "a seated route already represents family {family}"
            )));
            rejected.push(Rejected::for_good(cause));
            continue;
        }
        let scored = panel
            .policy
            .seats
            .iter()
            .find(|seat| seat.route_id == member.route_id);
        let slot = scored.map_or(seats.len() as u64, |seat| seat.slot as u64);
        let top = policy.top_k as u64;
        let admission = try_seat(
            request,
            member,
            slot,
            top,
            scored.and_then(|seat| seat.rank),
            caller,
            deps,
            dry,
            shared,
            &catalog,
            eligibility,
            false,
            true,
        )
        .await?;
        match admission {
            SeatAdmission::Seated(seat) => {
                families.insert(family);
                models.extend(
                    canonical_ids
                        .get(&member.route_id)
                        .filter(|id| !id.trim().is_empty())
                        .cloned(),
                );
                seats.push(seat);
            }
            SeatAdmission::Rejected(candidate) => {
                if candidate.refillable {
                    vacancies.push((
                        slot,
                        member,
                        candidate.returns_soon,
                        candidate.cause.reason == "package_too_large",
                    ));
                }
                rejected.push(candidate);
            }
        }
    }
    // Keep successful original seats before filling holes: a spare must not
    // displace a later seat's family or canonical model. The scorer already
    // dropped spares below the panel class's minimum quality grade and spares
    // whose priced windows can't hold the evidence package. A spare still
    // checks the limits of the account it will actually use when admitted.
    let mut admission_package_blocked = false;
    for (slot, original, full, mut too_large) in vacancies {
        let mut filled = false;
        let mut plan_full = request.cost.is_none()
            && full
            && catalog.plan_routes.contains(&original.route_id)
            && !families.contains(&family(original.family.as_deref()))
            && !canonical_ids
                .get(&original.route_id)
                .is_some_and(|id| !id.trim().is_empty() && models.contains(id));
        for spare in &panel.runner_up {
            if spare.phase != scoring_phase(slot, policy.top_k as u64)
                || (plan_full && catalog.metered_routes.contains(&spare.route))
                || !attempted.insert(&spare.route)
                || families.contains(&family(spare.family.as_deref()))
                || canonical_ids
                    .get(&spare.route)
                    .is_some_and(|id| !id.trim().is_empty() && models.contains(id))
            {
                continue;
            }
            let member = spare_member(spare);
            let admission = try_seat(
                request,
                &member,
                slot,
                policy.top_k as u64,
                None,
                caller,
                deps,
                dry,
                shared,
                &catalog,
                eligibility,
                plan_full,
                true,
            )
            .await?;
            match admission {
                SeatAdmission::Seated(seat) => {
                    filled = true;
                    families.insert(family(member.family.as_deref()));
                    models.extend(
                        canonical_ids
                            .get(&member.route_id)
                            .filter(|id| !id.trim().is_empty())
                            .cloned(),
                    );
                    seats.push(seat);
                    break;
                }
                SeatAdmission::Rejected(candidate) => {
                    too_large |= candidate.cause.reason == "package_too_large";
                    // A busy plan still covers this seat. Try another plan or a
                    // free route, but leave a shortfall rather than charge for it.
                    plan_full |= request.cost.is_none()
                        && candidate.returns_soon
                        && candidate.refillable
                        && catalog.plan_routes.contains(&spare.route);
                    rejected.push(candidate);
                }
            }
        }
        admission_package_blocked |= !filled && too_large;
    }
    seats.sort_by_key(Seat::slot);
    Ok(Pass {
        panel,
        seats,
        rejected,
        diagnostics: catalog.diagnostics,
        admission_package_blocked,
    })
}

fn scoring_phase(slot: u64, top: u64) -> scoring::PanelPhase {
    if slot < top {
        scoring::PanelPhase::TopK
    } else {
        scoring::PanelPhase::Extra
    }
}

fn spare_member(spare: &scoring::PanelRunnerUp) -> scoring::PanelMember {
    scoring::PanelMember {
        route_id: spare.route.clone(),
        prompt_params: spare.prompt_params.clone(),
        family: spare.family.clone(),
        temperature: None,
        max_output_tokens: spare.max_output_tokens,
        context_window: spare.context_window,
    }
}

/// What an answer says about the candidates without a seat.
fn causes(rejected: Vec<Rejected>) -> Vec<PanelRejectedCandidate> {
    rejected
        .into_iter()
        .map(|candidate| candidate.cause)
        .collect()
}

fn panel_shortfall(
    scored: Option<&scoring::PanelShortfall>,
    seated: usize,
    required: usize,
    package_tokens: Option<u64>,
    rejected: Vec<PanelRejectedCandidate>,
    unusable: bool,
    admission_package_blocked: bool,
) -> PanelShortfall {
    let scored = scored.filter(|_| !unusable);
    let late_package = admission_package_blocked && !unusable;
    let code = if late_package {
        ShortfallCode::PackageUnmeetable
    } else {
        scored
            .map(|s| match s.code {
                scoring::PanelShortfallCode::PackageUnmeetable => ShortfallCode::PackageUnmeetable,
                scoring::PanelShortfallCode::IqFloorUnmeetable => ShortfallCode::FloorUnmeetable,
                scoring::PanelShortfallCode::DiversityUnmeetable => {
                    ShortfallCode::DiversityUnmeetable
                }
                scoring::PanelShortfallCode::SizeReduced => ShortfallCode::SizeReduced,
            })
            .unwrap_or(ShortfallCode::SizeReduced)
    };
    let message = if unusable {
        providers::unusable().message
    } else if late_package {
        format!("Final admission seated only {seated} of {required} requested slots: not enough paying routes could hold the evidence package. See candidate budgets.")
    } else if seated == 0
        && !rejected.is_empty()
        && rejected.iter().all(|row| row.reason == providers::REASON)
    {
        "No candidate met the project's provider rules.".into()
    } else {
        match scored {
            Some(scored) => format!(
                "{} Final admission seated {} of {} requested slots.",
                scored.detail, seated, required
            ),
            None => format!(
                "Final runner or credential admission seated only {} of {} requested slots; see candidate causes.",
                seated, required
            ),
        }
    };
    let mut detail = PanelShortfallDetail::new(message);
    detail.package_tokens = package_tokens;
    detail.causes = rejected;
    PanelShortfall::new(code).with_typed_detail(detail)
}

pub(super) fn class(request: &SelectPanelRequest) -> Result<scoring::PanelClass, Refusal> {
    serde_json::from_value(json!(request.class.as_str().to_ascii_uppercase()))
        .map_err(|_| Refusal::invalid_request("class", "no policy for panel class"))
}

fn family(value: Option<&str>) -> String {
    value.unwrap_or("unknown").to_owned()
}

enum SeatAdmission<S = PanelSeat> {
    Seated(S),
    Rejected(Rejected),
}

impl<S> SeatAdmission<S> {
    fn map<T>(self, seat: impl FnOnce(S) -> T) -> SeatAdmission<T> {
        match self {
            SeatAdmission::Seated(seated) => SeatAdmission::Seated(seat(seated)),
            SeatAdmission::Rejected(candidate) => SeatAdmission::Rejected(candidate),
        }
    }
}

/// Keep the request's pin text for reporting and the member's parts for admission.
fn seat_select(
    request: &SelectPanelRequest,
    member: &scoring::PanelMember,
) -> Result<(Value, cortexkit_role_routing::select::RouteRef), Refusal> {
    let mut select = request.seat_request(&[]);
    select.cost = request.cost;
    let mut select = serde_json::to_value(select).map_err(store_refusal)?;
    let capacity = member.route_id.capacity();
    let route = cortexkit_role_routing::select::RouteRef {
        provider: capacity.provider().into(),
        model: capacity.model().into(),
        variant: member
            .prompt_params
            .get("variant")
            .and_then(Value::as_str)
            .map(str::to_owned),
    };
    select["pin"] = json!(route.pin());
    Ok((select, route))
}

/// A seat refusal that leaves the slot to the next member, or `None` when the
/// refusal must fail the whole panel.
fn seat_rejection(
    route: &cortexkit_role_routing::select::RouteRef,
    refusal: &Refusal,
) -> Option<Rejected> {
    let capacity = match refusal.code.as_str() {
        "package_too_large" => Some((
            "package_too_large",
            refusal.detail.get("package_fit").cloned(),
        )),
        "panel_context_too_small" => Some(("capability", Some(json!(refusal.message)))),
        _ => None,
    };
    if let Some((reason, detail)) = capacity {
        let mut cause = PanelRejectedCandidate::new(route.pin(), reason);
        cause.detail = detail;
        let mut rejected = Rejected::for_good(cause);
        rejected.refillable = true;
        return Some(rejected);
    }
    if !matches!(
        refusal.code,
        RefusalCode::NoRoute
            | RefusalCode::PinUnavailable
            | RefusalCode::AccountHold
            | RefusalCode::AuthRequired
    ) {
        return None;
    }
    if providers::is_project_refusal(refusal) {
        let mut rejected = Rejected::for_good(project::rejected(route.pin(), refusal));
        // A different model may still have credentials that this seat can use.
        rejected.refillable = true;
        return Some(rejected);
    }
    let mut cause = PanelRejectedCandidate::new(route.pin(), refusal.code.as_str());
    cause.reset_at_ms = refusal.detail.get("reset_at_ms").and_then(Value::as_u64);
    cause.detail = Some(json!(refusal));
    // Both refusals pass the slot to a spare, but only a busy model can
    // become usable again without a change in coverage.
    let full = refusal.code == RefusalCode::NoRoute
        && refusal
            .detail_as::<NoRouteDetail>()
            .is_some_and(|detail| detail.reason == NoRouteReason::ConcurrencyFull);
    let costs_extra = refusal.code == RefusalCode::PinUnavailable
        && refusal.detail.get("reason").and_then(Value::as_str) == Some("costs_extra");
    Some(Rejected {
        cause,
        refillable: full || costs_extra,
        returns_soon: full,
        out_of_quota: super::settings_simulate::out_of_quota(refusal),
    })
}

fn seat_phase(slot: u64, top: u64) -> PanelPhase {
    if slot < top {
        PanelPhase::Top
    } else {
        PanelPhase::Extra
    }
}

#[allow(clippy::too_many_arguments)]
async fn try_seat(
    request: &SelectPanelRequest,
    member: &scoring::PanelMember,
    slot: u64,
    top: u64,
    rank: Option<usize>,
    caller: &Caller,
    deps: &Deps<'_>,
    dry: Option<&DryRun<'_>>,
    shared: &select::RequestInputs,
    catalog: &CatalogSeats,
    eligibility: &mut PassPolicy<'_>,
    plan_full: bool,
    echo_cost: bool,
) -> Result<SeatAdmission<Seat>, Refusal> {
    let phase = seat_phase(slot, top);
    let mut policy = eligibility.seat(&member.route_id, phase.clone(), plan_full);
    policy.echo_cost = echo_cost;
    policy.package_tokens = request.package_tokens;
    let attempted = seat_select(request, member)?;
    Ok(match dry {
        Some(dry) => evaluate_seat(
            attempted,
            member,
            slot,
            top,
            rank,
            caller,
            deps,
            dry,
            shared,
            catalog.choices.get(&member.route_id),
            policy,
        )
        .await?
        .map(|seat| {
            eligibility.spent(phase, seat.payment);
            Seat::Evaluated(seat)
        }),
        None => admit_seat(
            attempted, request, member, slot, top, caller, deps, shared, policy,
        )
        .await?
        .map(|(seat, payment)| {
            eligibility.spent(phase, payment);
            Seat::Live(seat)
        }),
    })
}

#[allow(clippy::too_many_arguments)]
async fn admit_seat(
    (select, route): (Value, cortexkit_role_routing::select::RouteRef),
    request: &SelectPanelRequest,
    member: &scoring::PanelMember,
    slot: u64,
    top: u64,
    caller: &Caller,
    deps: &Deps<'_>,
    shared: &super::select::RequestInputs,
    policy: select::panel::SeatPolicy<'_>,
) -> Result<SeatAdmission<(PanelSeat, select::panel::Payment)>, Refusal> {
    let (answer, payment) = match select::panel::pick(
        &select,
        crate::work_model_pin::pin_parts(&route),
        caller,
        deps,
        shared,
        policy,
        None,
    )
    .await
    {
        Ok((answer, payment)) => (
            serde_json::from_value::<SelectAnswer>(answer).map_err(store_refusal)?,
            payment,
        ),
        Err(refusal) => {
            return seat_rejection(&route, &refusal)
                .map(SeatAdmission::Rejected)
                .ok_or(refusal)
        }
    };
    let mut seat = PanelSeat::new(slot, seat_phase(slot, top), answer);
    seat.family = member.family.clone();
    seat.temperature = request
        .temperatures
        .as_ref()
        .and_then(|t| t.get(slot as usize))
        .copied();
    Ok(SeatAdmission::Seated((seat, payment)))
}

/// `admit_seat` for a dry run: the same pinned select request, checked by
/// select's evaluation path against the dry run's configuration and accounts.
#[allow(clippy::too_many_arguments)]
async fn evaluate_seat(
    (select, route): (Value, cortexkit_role_routing::select::RouteRef),
    member: &scoring::PanelMember,
    slot: u64,
    top: u64,
    rank: Option<usize>,
    caller: &Caller,
    deps: &Deps<'_>,
    dry: &DryRun<'_>,
    shared: &super::select::RequestInputs,
    catalog_choice: Option<&super::efforts::Choice>,
    policy: select::panel::SeatPolicy<'_>,
) -> Result<SeatAdmission<EvaluatedSeat>, Refusal> {
    // The seat request's requirements are the inert `iq: 0`; the evaluation's
    // demand must match it, as the live seat check reads it from the request.
    let view = super::select::Evaluation {
        accounts: dry.accounts,
        inputs: dry.inputs,
        iq: 0.0,
        eq: None,
        evidence: Mutex::new(Default::default()),
        effort_diagnostics: Mutex::new(Default::default()),
        task: None,
    };
    let evaluated = select::panel::pick(
        &select,
        crate::work_model_pin::pin_parts(&route),
        caller,
        deps,
        shared,
        policy,
        Some((&view, dry.profile_lookup)),
    )
    .await;
    dry.accounts
        .after_evaluation(deps.settings.path(), true, slot as usize + 1);
    let (answer, payment) = match evaluated {
        Ok(answer) => answer,
        Err(refusal) => {
            return seat_rejection(&route, &refusal)
                .map(SeatAdmission::Rejected)
                .ok_or(refusal)
        }
    };
    Ok(SeatAdmission::Seated(EvaluatedSeat {
        slot,
        phase: seat_phase(slot, top),
        route: answer["route"].clone(),
        variant: answer["variant"].clone(),
        cost_usd: answer["cost_usd"].clone(),
        answer: serde_json::from_value(answer["selection"].clone()).map_err(store_refusal)?,
        family: member.family.clone(),
        rank,
        catalog_choice: catalog_choice.cloned(),
        payment,
    }))
}

async fn replace(
    request: PanelReplacementRequest,
    caller: &Caller,
    deps: &Deps<'_>,
    read_inputs: impl FnOnce() -> Result<super::select::RequestInputs, Refusal>,
) -> Result<Value, Refusal> {
    let id = &request.replace.panel_id;
    let lock = replacement_lock(id)?;
    let _writer = lock.lock().await;
    if !caller.binding_is_current() {
        return Err(Refusal::unknown_decision());
    }
    let raw = deps
        .store
        .v1_panel(id, &caller.principal)
        .map_err(store_refusal)?
        .ok_or_else(Refusal::unknown_decision)?;
    let mut state: StoredPanel = serde_json::from_str(&raw).map_err(store_refusal)?;
    project::Binding::check(&state, caller, deps)?;
    let slot = request.replace.slot;
    if slot >= state.answer.policy.size {
        return Err(Refusal::invalid_request(
            "replace.slot",
            "slot outside panel policy",
        ));
    }
    // Older panels remember only the base key. Recover exact identities for
    // standing seats; keep base exclusions for historical seats we cannot recover.
    if state.served_history.is_empty() {
        state.served_history.extend(
            state
                .answer
                .seats
                .iter()
                .map(|seat| seat.answer.route.pin()),
        );
    }
    let exclude = legacy_base_history(&state.history, &state.served_history)
        .into_iter()
        .chain(request.exclude.iter().flatten().map(String::as_str))
        .map(RequestEntry::from)
        .collect::<Vec<_>>();
    let shared = read_inputs()?;
    shared.refuse_variants("exclude", request.exclude.as_deref())?;
    shared.consumers().admit(&state.request.consumer, caller)?;
    let mut seat_request = state.request.clone();
    if state.binding.is_none() {
        // An older request may name a project for its settings lookup. Only
        // the replacement's attested stamp can set the project in that case.
        if let (Some(stamp), Some(settings)) =
            (caller.stamped_project(), &mut seat_request.settings)
        {
            if settings.project_id.as_deref().is_some_and(|id| id != stamp) {
                settings.project_id = None;
            }
        }
    }
    let scope = Scope::read(&seat_request, caller, deps, &shared, true).await?;
    let providers = scope.providers();
    let replacement = Replacement {
        id,
        slot,
        top: state.answer.policy.top,
        request: &seat_request,
        exclude: &exclude,
        served_history: &state.served_history,
        standing: state
            .answer
            .seats
            .iter()
            .filter(|s| s.slot != slot)
            .collect(),
    };
    let baseline;
    let mut policy = if providers.unrestricted() {
        PassPolicy::ordinary(&scope)
    } else {
        let accounts =
            crate::account_selection::Sweep::capture(deps.store).map_err(store_refusal)?;
        let compare = accounts.fork();
        let dry = DryRun {
            accounts: &compare,
            inputs: &shared,
            profile_lookup: &select::live_profile_lookup,
        };
        baseline = if providers.denies_all() && providers.overlap().is_none() {
            None
        } else {
            replacement
                .pick(
                    caller,
                    deps,
                    Some(&dry),
                    &shared,
                    PassPolicy::baseline(&scope),
                )
                .await?
                .ok()
        };
        let baseline = || baseline.as_ref().and_then(Seat::evaluated);
        if let Some(overlap) = providers.overlap() {
            let trial = accounts.fork();
            let dry = DryRun {
                accounts: &trial,
                ..dry
            };
            if replacement
                .pick(
                    caller,
                    deps,
                    Some(&dry),
                    &shared,
                    PassPolicy::restricted(&scope, providers, baseline()),
                )
                .await?
                .is_err()
            {
                for alone in overlap.into_iter().filter(|rule| !rule.unusable()) {
                    let accounts = accounts.fork();
                    let dry = DryRun {
                        accounts: &accounts,
                        ..dry
                    };
                    if replacement
                        .pick(
                            caller,
                            deps,
                            Some(&dry),
                            &shared,
                            PassPolicy::restricted(&scope, alone, baseline()),
                        )
                        .await?
                        .is_ok()
                    {
                        return Err(providers::waiting());
                    }
                }
            }
        }
        PassPolicy::restricted(&scope, providers, baseline())
    };
    let unpublished = super::decision_probes::Unpublished::new(deps.store);
    policy.probes = Some(&unpublished);
    let answer = match replacement
        .pick(caller, deps, None, &shared, policy)
        .await?
    {
        Ok(Seat::Live(seat)) => {
            let previous = state
                .answer
                .seats
                .iter()
                .find(|old| old.slot == slot)
                .map(|old| old.answer.decision_id.clone());
            state.history.insert(seat.answer.route.route_key());
            state.served_history.insert(seat.answer.route.pin());
            state.answer.seats.retain(|s| s.slot != slot);
            state.answer.seats.push(seat.clone());
            state.answer.seats.sort_by_key(|s| s.slot);
            super::decision_probes::replace_panel(
                deps.store,
                id,
                serde_json::to_string(&state).map_err(store_refusal)?,
                previous.as_deref(),
            )
            .map_err(store_refusal)?;
            unpublished.publish(None);
            PanelReplacement::seated(id, seat)
        }
        Ok(Seat::Evaluated(_)) => unreachable!("a live replacement returns a decision"),
        Err(answer) => answer,
    };
    serde_json::to_value(answer).map_err(store_refusal)
}

struct Replacement<'a> {
    id: &'a str,
    slot: u64,
    top: u64,
    request: &'a SelectPanelRequest,
    exclude: &'a [RequestEntry],
    served_history: &'a BTreeSet<String>,
    standing: Vec<&'a PanelSeat>,
}

impl Replacement<'_> {
    async fn pick(
        &self,
        caller: &Caller,
        deps: &Deps<'_>,
        dry: Option<&DryRun<'_>>,
        shared: &select::RequestInputs,
        mut eligibility: PassPolicy<'_>,
    ) -> Result<Result<Seat, PanelReplacement>, Refusal> {
        let mut shared = shared.clone();
        loop {
            let (panel, package_blocked, mut rejected, _, catalog) = candidates(
                self.request,
                self.exclude,
                self.served_history,
                &self.standing,
                caller,
                deps,
                dry,
                &shared,
                &eligibility,
            )?;
            let mut plan_full = false;
            let mut refill = false;
            let mut admission_package_blocked = false;
            let members = panel.members.iter().map(std::borrow::Cow::Borrowed);
            let phase = scoring_phase(self.slot, self.top);
            let spares = panel
                .runner_up
                .iter()
                .filter(|spare| spare.phase == phase)
                .map(|spare| std::borrow::Cow::Owned(spare_member(spare)));
            for (index, member) in members.chain(spares).enumerate() {
                // Look outside the scored seats only when a seat passed its place on.
                if index >= panel.members.len() && !(refill || plan_full) {
                    break;
                }
                if plan_full && catalog.metered_routes.contains(&member.route_id) {
                    continue;
                }
                match try_seat(
                    self.request,
                    &member,
                    self.slot,
                    self.top,
                    None,
                    caller,
                    deps,
                    dry,
                    &shared,
                    &catalog,
                    &mut eligibility,
                    plan_full,
                    false,
                )
                .await?
                {
                    SeatAdmission::Seated(seat) => return Ok(Ok(seat)),
                    SeatAdmission::Rejected(candidate) => {
                        admission_package_blocked |= candidate.cause.reason == "package_too_large";
                        refill |= candidate.refillable
                            && (self.request.cost.is_some()
                                || matches!(
                                    candidate.cause.reason.as_str(),
                                    providers::REASON | "package_too_large" | "capability"
                                ));
                        plan_full |= self.request.cost.is_none()
                            && candidate.refillable
                            && candidate.returns_soon
                            && catalog.plan_routes.contains(&member.route_id);
                        rejected.push(candidate);
                    }
                }
            }
            let package_blocked = package_blocked || admission_package_blocked;
            if !package_blocked
                && !shared.efforts.marks_lifted
                && marks_give_way(&catalog.diagnostics, &rejected)
            {
                shared.efforts.marks_lifted = true;
                continue;
            }
            let mut answer = PanelReplacement::unseated(
                self.id,
                self.slot,
                if package_blocked
                    && !eligibility.denied_baseline_seat(seat_phase(self.slot, self.top))
                {
                    ReplacementCause::PackageUnmeetable
                } else {
                    ReplacementCause::NoCandidate
                },
            );
            answer.detail = panel_shortfall(
                panel.shortfall.as_ref(),
                0,
                1,
                self.request.package_tokens,
                causes(rejected),
                eligibility.providers.unusable(),
                admission_package_blocked,
            )
            .detail;
            return Ok(Err(answer));
        }
    }
}

fn legacy_base_history<'a>(
    history: &'a BTreeSet<String>,
    served_history: &BTreeSet<String>,
) -> BTreeSet<&'a str> {
    let mut bases: BTreeSet<_> = history.iter().map(String::as_str).collect();
    for pin in served_history {
        // A stored base key preserves colons in the model. Only drop an
        // effort suffix if the complete pin is not already a base key.
        let base = if history.contains(pin) {
            pin.as_str()
        } else {
            pin.rsplit_once(':').map_or(pin.as_str(), |(base, _)| base)
        };
        bases.remove(base);
    }
    bases
}

fn legacy_served_history_matches(
    served_history: &BTreeSet<String>,
    capacity: &CapacityId<&str>,
    served_effort: Option<&str>,
) -> bool {
    // Historical pins have no parts, so all candidates with the same pin
    // spelling are excluded, even when they name different models.
    !served_history.is_empty()
        && served_history.contains(&RouteId::with_capacity(*capacity, served_effort).legacy_pin())
}

fn panel_inputs(
    deps: &Deps<'_>,
    dry: Option<&DryRun<'_>>,
) -> Result<super::select::RequestInputs, Refusal> {
    if let Some(dry) = dry {
        return Ok(dry.inputs.clone());
    }
    super::select::RequestInputs::read(deps, None)
}

#[derive(Default)]
struct CatalogSeats {
    choices: HashMap<RouteId, super::efforts::Choice>,
    diagnostics: super::efforts::Diagnostics,
    plan_routes: HashSet<RouteId>,
    metered_routes: HashSet<RouteId>,
}

#[derive(Clone)]
struct CostBlock {
    refusal: Refusal,
    /// A covered login could serve after a brief pause. The wire refusal can
    /// have the same code as a login with no allowance left.
    returns_soon: bool,
}

/// What the panels of one task choose from, before the panel's class matters.
#[derive(Clone)]
pub(super) struct Field {
    facts: Vec<striatum_core::ModelFact>,
    priced_credentials: Option<crate::broca_credentials::BrocaCredentials>,
    snapshot: striatum_core::ModelRouteStateSnapshot,
    rejected: Vec<PanelRejectedCandidate>,
    /// Models, by capacity key, whose logins are only paused or being tested. The
    /// snapshot shows them as out of quota.
    pausing: HashSet<CapacityId>,
    stored_ids: HashMap<RouteId, String>,
    /// Routes that cost nothing.
    free: HashSet<RouteId>,
    alias_subscriptions: striatum_core::RouteSet,
    cost_blocks: HashMap<RouteId, CostBlock>,
}

fn canonical_id<'a>(
    stored: &'a HashMap<RouteId, String>,
    aliases: &std::collections::BTreeMap<String, String>,
    route: RouteId<&str>,
) -> Option<&'a String> {
    let catalog_route = striatum_core::score_alias::catalog_route_id(aliases, &route);
    stored.get(&catalog_route as &dyn RouteLookup)
}

#[allow(clippy::too_many_arguments)]
fn field(
    request: &SelectPanelRequest,
    standing: &[&PanelSeat],
    prepared: super::select::PricedInputs,
    read_canonical_ids: impl FnOnce() -> Result<HashMap<RouteId, String>, Refusal>,
    policy: &crate::config_policy::ConsumerPolicy,
    metered: bool,
    layers: &crate::tier_settings::Layers,
    deps: &Deps<'_>,
    dry: Option<&DryRun<'_>>,
    shared: &super::select::RequestInputs,
    providers: providers::Providers<'_>,
) -> Result<Field, Refusal> {
    #[cfg(test)]
    if dry.is_some() {
        super::select::prepared::count_page_build(&shared.operator_config, 3);
    }
    let config = &shared.operator_config;
    let aliases = &shared.catalog_targets;
    let registry = {
        // A snapshot, so that nobody waits for the logins during the build.
        let credentials = deps
            .broca_credentials
            .lock()
            .map_err(store_refusal)?
            .snapshot();
        let mut registry = shared.task_registry(
            &prepared,
            &credentials,
            policy,
            super::now_ms(),
            request.harness.as_deref(),
            &request.seat_request(&[]).requirements,
        );
        drop(shared.restrict_runner_registry(
            request.cost,
            &mut registry,
            &credentials,
            &prepared.facts,
        ));
        registry
    };
    let super::select::PricedInputs {
        now,
        facts,
        snapshot,
        mut priced,
        ..
    } = prepared;
    let mut facts = Arc::unwrap_or_clone(facts);
    let mut snapshot = Arc::unwrap_or_clone(snapshot);
    let runners: Vec<_> = registry
        .task_policies()
        .into_iter()
        .filter(|r| {
            request
                .runners
                .as_ref()
                .is_none_or(|names| names.contains(&r.module))
                && policy.runner.as_ref().is_none_or(|name| name == &r.module)
                && registry.get(r).is_some_and(|entry| {
                    super::runners::placements::usable(r, entry.wire_declaration())
                        && request.harness.as_ref().is_none_or(|harness| {
                            r.harness.as_ref().is_none_or(|bound| bound == harness)
                                && entry.harnesses.contains(harness)
                        })
                })
        })
        .collect();
    let mut keyless = super::select::keyless::routes(
        &facts,
        &registry,
        &runners,
        policy.runner.as_deref(),
        |runner, route| registry.runs(runner, route),
    );
    if request.cost.is_some() {
        keyless.retain(|route| {
            !runners.iter().any(|runner| {
                registry.runs(runner, route.as_view())
                    && registry
                        .get(runner)
                        .is_some_and(|r| !r.keyless(route.as_view()))
            })
        });
    }
    // A restricted panel only reserves probes while committing an individual
    // permitted seat, not while gathering candidates or comparing policies.
    if let Some(classes) = priced
        .classes
        .as_mut()
        .filter(|_| dry.is_none() && providers.unrestricted() && request.cost.is_none())
    {
        let without_logins =
            super::select::keyless::models_without_logins(&facts, &registry, &runners);
        classes
            .reserve_selection_probes_where(deps.store, deps.broca_credentials, |fact| {
                !without_logins.contains(&(fact.provider_id.as_str(), fact.model_id.as_str()))
            })
            .map_err(store_refusal)?;
    }
    let tier_consumer = request
        .settings
        .as_ref()
        .and_then(|s| s.tier_consumer.as_deref())
        .unwrap_or(&request.consumer);
    super::select::keyless::clear_account_state(&keyless, &mut facts, &mut snapshot);
    let mut pausing = HashSet::new();
    if let Some(classes) = &mut priced.classes {
        let tiers = layers.tier_resolver(config, tier_consumer);
        classes.apply_configured_service_tiers(
            &mut facts,
            |fact| {
                request
                    .service_tier
                    .or_else(|| tiers.resolve(&fact.provider_id, &fact.model_id))
            },
            &runners,
            &registry,
            metered,
        );
        let credentialed = || {
            facts.iter().filter(|fact| {
                !keyless
                    .contains(&fact.route_id() as &dyn striatum_core::model_identity::RouteLookup)
            })
        };
        classes.apply_eligibility(&mut snapshot, credentialed(), metered, false);
        // Asked of the logins that offer the service level chosen above. While
        // they pause, the model returns in a moment, even if another login of it
        // is free: that one can't serve this level.
        if request.cost.is_none() {
            pausing =
                classes.apply_legacy_route_fences(&mut snapshot, credentialed(), metered, false);
        }
    }
    let required = request.requirements.as_ref();
    let stored_ids = read_canonical_ids()?;
    let standing_families: HashSet<_> = standing
        .iter()
        .map(|seat| family(seat.family.as_deref()))
        .collect();
    let standing_models: HashSet<_> = standing
        .iter()
        .filter_map(|seat| {
            let route = &seat.answer.route;
            // Use the model without its served effort: appending the effort
            // after a colon can spell another catalog model's name.
            canonical_id(
                &stored_ids,
                aliases,
                RouteId::from_parts(route.provider.as_str(), route.model.as_str(), None),
            )
        })
        .filter(|id| !id.trim().is_empty())
        .collect();
    let mut rejected = Vec::new();
    let available_capacities = request
        .available_routes
        .as_deref()
        .map(super::select::route_keys::available_capacities);
    facts.retain(|fact| {
        // Keep withdrawn facts until core admission can count their rejection
        // before runner or capability shortfalls in the candidate funnel.
        if fact.decommissioned {
            return true;
        }
        let route = fact.route_id();
        if let Some(reason) = striatum_core::model_facts::llm_classification_rejection(fact, false)
        {
            rejected.push(PanelRejectedCandidate::new(
                route.legacy_route_key(),
                reason,
            ));
            return false;
        }
        let modalities_fit =
            required
                .and_then(|r| r.modalities.as_ref())
                .is_none_or(|modalities| {
                    modalities.iter().all(|m| match m.as_str() {
                        "text" => true,
                        "image" => fact.supports_vision == Some(true),
                        modality @ ("audio" | "pdf") => {
                            shared.supports_catalog_input(fact, modality)
                        }
                        _ => false,
                    })
                });
        let cause = if !modalities_fit {
            Some((
                "capability",
                "catalog modalities do not meet requirements.modalities",
            ))
        } else if fact.supports_tool_use != Some(true) {
            // Panel seats read code with tools, and a panel request has no field
            // to say so. A model that may not take tools would win a seat and
            // then fail its run, so it isn't ranked at all.
            Some(("capability", "the catalog doesn't confirm tool support"))
        } else if standing_families.contains(&family(fact.family.as_deref())) {
            Some((
                "family_duplicate",
                "family is already represented by a standing seat",
            ))
        } else if canonical_id(&stored_ids, aliases, route)
            .is_some_and(|id| standing_models.contains(id))
        {
            Some((
                "model_duplicate",
                "the canonical model is already represented by a standing seat",
            ))
        } else if !available_capacities
            .as_ref()
            .is_none_or(|routes| routes.contains(route.capacity()))
        {
            Some((
                "unavailable",
                "route is not in the request's available_routes",
            ))
        } else if !runners.iter().any(|r| registry.runs(r, route)) {
            Some((
                "unavailable",
                "no eligible requested runner serves this route",
            ))
        } else {
            None
        };
        if let Some((reason, detail)) = cause {
            let mut cause = PanelRejectedCandidate::new(route.legacy_route_key(), reason);
            cause.detail = Some(json!(detail));
            rejected.push(cause);
            false
        } else {
            true
        }
    });
    let mut cost_blocks = HashMap::new();
    if request.cost.is_some() {
        let available = facts
            .iter()
            .filter(|fact| !fact.decommissioned)
            .map(striatum_core::ModelFact::route_id)
            .collect();
        let private = dry
            .filter(|dry| dry.accounts.assumes_limits())
            .map(|dry| dry.accounts.state());
        let blocks = restricted_cost::check_candidates(
            request.cost,
            deps,
            &shared.live_config,
            config,
            priced.classes.as_ref(),
            private.as_ref(),
            &facts,
            &available,
            &keyless,
            metered,
            now,
        );
        let walls = super::select::ReadingWalls::new(deps, &shared.live_config, config, now, None);
        for fact in &facts {
            let route = fact.route_id();
            if let Some(block) = blocks.get(&route as &dyn RouteLookup) {
                cost_blocks.insert(
                    route.to_owned_id(),
                    CostBlock {
                        refusal: restricted_cost::account_refusal(block, None, now),
                        returns_soon: block.returns_soon,
                    },
                );
            } else if available.contains_exact(route) {
                walls.open_for_covered(&mut snapshot, fact);
            }
        }
    }
    let free = crate::plan_coverage::free_routes(&facts, &keyless, |fact| {
        striatum_core::billing::plan_pays(
            fact.billing_plane.as_ref(),
            priced
                .classes
                .as_ref()
                .is_some_and(|classes| classes.class(fact, metered).subscription),
        )
    });
    let alias_subscriptions = facts
        .iter()
        .filter(|fact| aliases.contains_key(&fact.provider_id))
        .filter_map(|fact| {
            let route = fact.route_id();
            (!keyless.contains(&route as &dyn RouteLookup)
                && priced
                    .classes
                    .as_ref()
                    .is_some_and(|classes| classes.class(fact, metered).subscription))
            .then_some(route)
        })
        .collect();
    Ok(Field {
        facts,
        priced_credentials: priced.classes.map(|classes| classes.credentials),
        snapshot,
        rejected,
        pausing,
        stored_ids,
        free,
        alias_subscriptions,
        cost_blocks,
    })
}

fn candidates(
    request: &SelectPanelRequest,
    extra_exclude: &[RequestEntry],
    served_history: &BTreeSet<String>,
    standing: &[&PanelSeat],
    caller: &Caller,
    deps: &Deps<'_>,
    dry: Option<&DryRun<'_>>,
    shared: &super::select::RequestInputs,
    eligibility: &PassPolicy<'_>,
) -> Result<
    (
        scoring::SelectedPanel,
        bool,
        Vec<Rejected>,
        HashMap<RouteId, String>,
        CatalogSeats,
    ),
    Refusal,
> {
    let config = &shared.operator_config;
    let layers = &eligibility.scope.layers;
    let consumers = shared.consumers();
    let mut policy =
        config.consumer_policy(&request.consumer, &Default::default(), &consumers.policies);
    let project_runners = layers.runners(&request.consumer, config, policy.runners.as_deref());
    if let Some(runners) = project_runners {
        policy.runners = Some(runners);
        policy.runner = None;
    }
    let metered = crate::select_policy::priced_per_token(
        &policy,
        crate::select_policy::Consumer::from_id(&request.consumer),
    );
    // A dry run reads and repairs its private account state and grants no
    // probe, exactly as select's evaluation path does.
    let prepared = shared.priced(deps, dry.map(|dry| dry.accounts), metered, None)?;
    candidates_with_inputs(
        request,
        extra_exclude,
        served_history,
        standing,
        deps,
        dry,
        shared,
        &consumers,
        layers,
        caller.attributed_alfonso(),
        &policy,
        metered,
        prepared,
        || eligibility.scope.canonical_ids(deps),
        eligibility.providers,
    )
}

#[allow(clippy::too_many_arguments)]
fn candidates_with_inputs(
    request: &SelectPanelRequest,
    extra_exclude: &[RequestEntry],
    served_history: &BTreeSet<String>,
    standing: &[&PanelSeat],
    deps: &Deps<'_>,
    dry: Option<&DryRun<'_>>,
    shared: &super::select::RequestInputs,
    consumers: &super::consumers::Registry,
    layers: &crate::tier_settings::Layers,
    alfonso: Option<&str>,
    policy: &crate::config_policy::ConsumerPolicy,
    metered: bool,
    prepared: super::select::PricedInputs,
    read_canonical_ids: impl FnOnce() -> Result<HashMap<RouteId, String>, Refusal>,
    providers: providers::Providers<'_>,
) -> Result<
    (
        scoring::SelectedPanel,
        bool,
        Vec<Rejected>,
        HashMap<RouteId, String>,
        CatalogSeats,
    ),
    Refusal,
> {
    let config = &shared.operator_config;
    let live = &shared.live_config;
    let aliases = &shared.catalog_targets;
    // A cached field already has its canonical IDs. Read them only during a
    // field build, after applying account eligibility and quota restrictions.
    let find = |prepared| {
        field(
            request,
            standing,
            prepared,
            read_canonical_ids,
            policy,
            metered,
            layers,
            deps,
            dry,
            shared,
            providers,
        )
    };
    let field = if standing.is_empty() && providers.unrestricted() {
        prepared.panel_field(request, find)?
    } else {
        Arc::new(find(prepared)?)
    };
    let Field {
        mut facts,
        priced_credentials,
        mut snapshot,
        mut rejected,
        pausing,
        stored_ids,
        free,
        alias_subscriptions,
        cost_blocks,
    } = Arc::unwrap_or_clone(field);
    let context_floor = request.requirements.as_ref().and_then(|r| r.context_window);
    // The field cache can share priced rows, but not the limits of a caller
    // or a project. Resolve those here, once the effort to serve is known.
    let check_limits = request.package_tokens.is_some() || context_floor.is_some();
    let mut fit = ContextFit::new(
        live.model_limits(),
        layers.model_limits.as_deref(),
        priced_credentials
            .as_ref()
            .map(|credentials| &credentials.billing_catalog),
        &request.consumer,
        alfonso,
    );
    let variants = limit_variants(&facts, &mut fit, check_limits);
    let class = class(request)?;
    let panel_policy = crate::panel_policy::class_policy(config.panels(), class);
    let class_consumer = if class == scoring::PanelClass::Lab {
        crate::select_policy::Consumer::Lab.id()
    } else {
        crate::select_policy::Consumer::Athena.id()
    };
    let group_consumer =
        if crate::config_policy::consumer_matches(class_consumer, &request.consumer) {
            request.consumer.as_str()
        } else {
            class_consumer
        };
    let group = config.consumer_exclusions(group_consumer);
    let key_plan_covered = {
        let credentials = deps.broca_credentials.lock().map_err(store_refusal)?;
        crate::plan_coverage::key_plan_covered_routes(&credentials, &facts, aliases, None)
    };
    let operator_policy = config.routing_policy_for(&request.consumer);
    let mut operator_exclude =
        crate::panel_policy::operator_exclusions(&facts, &operator_policy.input.exclude, &group);
    operator_exclude.extend(
        facts
            .iter()
            .filter(|f| {
                let route = f.route_id();
                let key_covered = key_plan_covered.contains_exact(route)
                    && (!aliases.contains_key(&f.provider_id)
                        || alias_subscriptions.contains_exact(route));
                !config.route_allowed_on_plane(
                    &request.consumer,
                    &route.legacy_route_key(),
                    false,
                    RouteCost::of(
                        f,
                        free.contains(&route as &dyn striatum_core::model_identity::RouteLookup),
                    ),
                    key_covered,
                )
            })
            .map(|f| f.route_id().to_owned_id()),
    );
    let available = facts
        .iter()
        .map(striatum_core::ModelFact::route_id)
        .collect();
    let mut subscription = striatum_core::launch_policy::catalog_subscription_routes(
        facts.iter().map(striatum_core::ModelFact::route_id),
        &operator_policy,
        &crate::provider_auth_types(None),
        &aliases,
    );
    crate::plan_coverage::extend_subscription_keys(
        &mut subscription,
        &operator_policy.subscription,
        &key_plan_covered,
    );
    // On borrowed routes, use the account class that priced the candidate,
    // not the upstream provider's policy or a key outside that class.
    subscription.retain(|route| !aliases.contains_key(route.capacity().provider()));
    for route in alias_subscriptions.exact() {
        subscription.insert_row(route.as_view());
    }
    let context = scoring::PanelSelectionContext {
        seed: request.seed.clone().unwrap_or_default(),
        pins: scoring::PanelPins {
            synthesizer: config
                .slot_pin(crate::config_policy::ATHENA_SYNTHESIZER_CONSUMER)
                .map(|pin| scoring::PanelSynthesizerPin {
                    model: pin.model.clone(),
                    variant: pin.variant.clone(),
                }),
        },
        canonical_ids: facts
            .iter()
            .filter_map(|fact| {
                let route = fact.route_id();
                canonical_id(&stored_ids, aliases, route)
                    .map(|id| (route.to_owned_id(), id.clone()))
            })
            .collect(),
    };
    let families: HashMap<_, _> = facts
        .iter()
        .map(|fact| {
            (
                fact.route_id().capacity().to_owned_id(),
                fact.family.clone(),
            )
        })
        .collect();
    let outcome = live.apply(&mut facts);
    let mut catalog = {
        let preview = &shared.efforts;
        let declared = consumers.defaults_for(&request.consumer);
        let workload = preview.workload(
            &request.consumer,
            config,
            None,
            declared.workload.as_deref(),
        );
        let mut catalog = CatalogSeats::default();
        facts.retain_mut(|fact| {
            if fact.decommissioned {
                return true;
            }
            let route = fact.route_id();
            match preview.resolve(fact, aliases, workload, false, None) {
                Ok(choice) => {
                    if legacy_served_history_matches(
                        served_history,
                        route.capacity(),
                        choice.variant.as_deref(),
                    ) {
                        rejected.push(PanelRejectedCandidate::new(
                            route.legacy_route_key(),
                            "excluded",
                        ));
                        return false;
                    }
                    let limits = if check_limits {
                        let served =
                            RouteId::with_capacity(*route.capacity(), choice.variant.as_deref());
                        let limits = variants.get(served).unwrap_or_else(|| {
                            PackageLimits::from_resolved(&fit.resolve(fact, fact.context_window))
                        });
                        if !limits.meets_context(context_floor) {
                            let mut cause =
                                PanelRejectedCandidate::new(route.legacy_route_key(), "capability");
                            cause.detail = Some(json!(
                                "effective window does not meet requirements.context_window"
                            ));
                            rejected.push(cause);
                            return false;
                        }
                        Some(limits)
                    } else {
                        None
                    };
                    if providers.permits(&fact.provider_id)
                        && choice.minimum_unverified.is_some()
                        && fact.score_provenance != striatum_core::ScoreProvenance::Unscored
                        && !fact.named_only
                        && !operator_exclude
                            .iter()
                            .any(|excluded| excluded.as_view() == route)
                    {
                        catalog
                            .diagnostics
                            .minimum_unverified
                            .insert(route.to_owned_id());
                    }
                    let route = route.to_owned_id();
                    if let Some(limits) = limits {
                        fact.context_window = limits.context.map(|window| window as f64);
                        fact.max_output_tokens = limits.output;
                    }
                    choice.apply_scores(fact);
                    catalog.choices.insert(route, choice);
                    true
                }
                Err(reason) => {
                    let mut candidate =
                        PanelRejectedCandidate::new(route.legacy_route_key(), reason.code());
                    candidate.detail = Some(json!(reason));
                    if !providers.permits(&fact.provider_id) {
                        let refusal = if providers.unusable() {
                            providers::unusable()
                        } else {
                            providers::denied(None, Some(&fact.provider_id))
                        };
                        rejected.push(project::rejected(route.legacy_route_key(), &refusal));
                        // A denied provider cannot trigger a retry that ignores
                        // the catalog's workload restrictions.
                        return false;
                    }
                    rejected.push(candidate);
                    catalog
                        .diagnostics
                        .rejected
                        .insert(route.to_owned_id(), reason);
                    false
                }
            }
        });
        catalog
    };
    let mut route_evidence = HashMap::new();
    let mut capacity_evidence = HashMap::new();
    // Both reasons can be reported for a specific route or a whole capacity.
    let mut soon = HashSet::new();
    let mut withheld = HashMap::new();
    let mut availability = striatum_core::AvailabilityRejections::default();
    for fact in &facts {
        let route = fact.route_id();
        let capacity = route.capacity();
        if !providers.permits(capacity.provider()) {
            // The core includes statically routable rows in the quality scale
            // but removes an availability rejection before ranking any seat.
            snapshot
                .route_state_or_default(route)
                .statically_routable
                .get_or_insert(true);
            availability.insert_exact(route, providers::REASON.into());
            continue;
        }
        if outcome.routing_config.paid_after_plans && !metered {
            let covered = striatum_core::billing::plan_pays(
                fact.billing_plane.as_ref(),
                subscription.contains(route),
            );
            if covered {
                catalog.plan_routes.insert(route.to_owned_id());
            } else if !fact.states_free_rates()
                && !snapshot.keyless_routes.contains(&route as &dyn RouteLookup)
            {
                catalog.metered_routes.insert(route.to_owned_id());
            }
        }
        if super::select::purchased_credit::is_withheld(&snapshot, *capacity) {
            let unread = super::select::purchased_credit::is_unread(&snapshot, *capacity);
            let sentence = super::withheld_credit_sentence(&fact.provider_id, unread);
            withheld.insert(PanelSubject::Route(route.to_owned_id()), sentence.clone());
            withheld.insert(PanelSubject::Capacity(capacity.to_owned_id()), sentence);
        }
        let cooling = [
            snapshot.route_state(route),
            snapshot.capacity_state(*capacity),
        ]
        .into_iter()
        .flatten()
        .any(|state| {
            state
                .cooldown_until
                .is_some_and(|until| until > snapshot.now)
        });
        if cooling || pausing.contains(capacity as &dyn CapacityLookup) {
            soon.insert(PanelSubject::Route(route.to_owned_id()));
            soon.insert(PanelSubject::Capacity(capacity.to_owned_id()));
        } else if snapshot
            .unresolved_route_state(route)
            .and_then(|state| state.cooldown_until)
            .is_some_and(|until| until > snapshot.now)
        {
            // route_state prefers the entry keyed by provider, model and effort.
            // A cooldown stored under the raw spelling still applies to the
            // matching route, but not to the whole capacity.
            soon.insert(PanelSubject::Route(route.to_owned_id()));
        }
        let fit = request.package_tokens.map(|_| PackageLimits {
            context: fact.context_window.map(|window| window as u64),
            output: fact.max_output_tokens,
        });
        let reset = striatum_core::model_router::route_wall_until(&snapshot, route)
            .filter(|until| until.is_finite() && *until > 0.0)
            .map(|until| until.ceil() as u64);
        // A no-effort row supplied the capacity spelling itself. Otherwise
        // the first fact for that capacity supplied its evidence.
        if route.variant().is_none() {
            capacity_evidence.insert(capacity.to_owned_id(), (fit, reset));
        } else {
            capacity_evidence
                .entry(capacity.to_owned_id())
                .or_insert((fit, reset));
        }
        route_evidence.insert(route.to_owned_id(), (fit, reset));
    }
    // Let the scorer apply exclusions before reporting that a route has no
    // covered login ready. Keep the facts so the quality bar is unchanged.
    for (route, block) in &cost_blocks {
        if !providers.permits(route.capacity().provider()) {
            continue;
        }
        snapshot
            .route_state_or_default(route.as_view())
            .statically_routable
            .get_or_insert(true);
        availability.insert_row(route.as_view(), block.refusal.code.as_str().to_owned());
    }
    let mut panel = scoring::select_panel_with_availability(
        scoring::SelectPanelInput {
            package_tokens: request.package_tokens.map(|tokens| tokens as usize),
            panel_spec: scoring::PanelSpec {
                class,
                temperature_spread: request.temperatures.clone(),
            },
            facts,
            runtime_snapshot: Some(snapshot),
            exclude_route_keys: request
                .exclude
                .iter()
                .flatten()
                .map(|entry| entry.as_str().into())
                .chain(extra_exclude.iter().cloned())
                .collect(),
            operator_exclude_keys: Vec::new(),
            computed_operator_exclusions: operator_exclude,
            required_capabilities: None,
            available_models: available,
            availability_substrate: scoring::AvailabilitySubstrate::Broca,
            availability_label: crate::legacy_wire::availability_label(
                scoring::AvailabilitySubstrate::Broca,
            )
            .to_owned(),
            is_subscription_route: Some(Box::new(|route| {
                subscription.contains(route.id().as_view())
            })),
        },
        &outcome.routing_config,
        &panel_policy,
        &context,
        &availability,
    )
    .map_err(|e| Refusal::invalid_request("class", e.0))?;
    // The scorer groups unlabeled lineages as `other`; the public answer keeps
    // the catalog's absence rather than inventing a family label for it.
    for member in &mut panel.members {
        member.family = families.get(member.route_id.capacity()).cloned().flatten();
    }
    let package_blocked = panel
        .shortfall
        .as_ref()
        .is_some_and(|s| s.code == scoring::PanelShortfallCode::PackageUnmeetable)
        && !providers.unusable();
    // Admission pins the exact served effort, while the route key still
    // identifies the catalog row used for ranking and capacity.
    let apply = |key: &RouteId, params: &mut serde_json::Map<String, Value>| {
        if let Some(choice) = catalog.choices.get(key) {
            choice.apply_prompt_map(params);
        }
    };
    for member in &mut panel.members {
        apply(&member.route_id, &mut member.prompt_params);
    }
    for spare in &mut panel.runner_up {
        apply(&spare.route, &mut spare.prompt_params);
    }
    let mut rejected: Vec<_> = rejected.into_iter().map(Rejected::for_good).collect();
    // An answer doesn't name decommissioned models.
    let scored_out = panel
        .rejected_causes
        .iter()
        .filter(|cause| cause.reason != scoring::PanelCauseReason::Decommissioned)
        .filter(|cause| !providers.unusable() || !matches!(cause.subject, PanelSubject::None));
    rejected.extend(scored_out.map(|cause| {
        let denied = match &cause.subject {
            PanelSubject::Route(route) if !providers.permits(route.capacity().provider()) => {
                Some(route.capacity().provider())
            }
            _ => None,
        };
        if cause.reason == scoring::PanelCauseReason::Unavailable {
            if let Some(provider) = denied {
                let refusal = if providers.unusable() { providers::unusable() } else { providers::denied(None, Some(provider)) };
                return Rejected::for_good(project::rejected(cause.subject.legacy_model(), &refusal));
            }
        }
        if cause.reason == scoring::PanelCauseReason::Unavailable {
            if let PanelSubject::Route(route) = &cause.subject {
                if let Some(block) = cost_blocks.get(route) {
                    let refusal = &block.refusal;
                    let mut candidate = PanelRejectedCandidate::new(cause.subject.legacy_model(), refusal.code.as_str());
                    candidate.reset_at_ms = refusal.detail.get("reset_at_ms").and_then(Value::as_u64);
                    candidate.detail = Some(json!(refusal));
                    return Rejected {
                        cause: candidate,
                        refillable: false,
                        returns_soon: block.returns_soon,
                        out_of_quota: super::settings_simulate::out_of_quota(refusal),
                    };
                }
            }
        }
        let reason = serde_json::to_value(cause.reason).expect("panel reason is JSON");
        let mut candidate = PanelRejectedCandidate::new(
            cause.subject.legacy_model(),
            reason.as_str().expect("panel reason is a string"),
        );
        candidate.detail = cause.detail.as_ref().map(|detail| json!(detail));
        candidate.reset_at_ms = cause
            .reset_at_ms
            .and_then(|reset| u64::try_from(reset).ok());
        let evidence = match &cause.subject {
            PanelSubject::Route(route) => route_evidence.get(route).or_else(|| capacity_evidence.get(route.capacity())),
            PanelSubject::Capacity(capacity) => capacity_evidence.get(capacity),
            PanelSubject::None => None,
        };
        if let Some((fit, reset)) = evidence {
            if cause.reason == scoring::PanelCauseReason::PackageTooLarge {
                if let (Some(fit), Some(tokens)) = (fit, request.package_tokens) {
                    candidate = candidate.with_typed_detail(fit.detail(tokens));
                }
            }
            if matches!(
                cause.reason,
                scoring::PanelCauseReason::QuotaExhausted
                    | scoring::PanelCauseReason::BackoffActive
            ) {
                candidate.reset_at_ms = reset.or(candidate.reset_at_ms);
            }
        }
        if let Some(sentence) = withheld
            .get(&cause.subject)
            .filter(|_| matches!(cause.reason, scoring::PanelCauseReason::QuotaExhausted))
        {
            // Waiting doesn't open such a key, so no time is named.
            candidate.detail = Some(json!(sentence));
            candidate.reset_at_ms = None;
        }
        let (returns_soon, out_of_quota) = match cause.reason {
            scoring::PanelCauseReason::BackoffActive => (true, true),
            scoring::PanelCauseReason::QuotaExhausted => {
                let briefly = soon.contains(&cause.subject)
                    || matches!(&cause.subject, PanelSubject::Route(route)
                        if route.variant().is_none() && soon.contains(&PanelSubject::Capacity(route.capacity().clone())));
                (briefly, true)
            }
            _ => (false, false),
        };
        Rejected {
            cause: candidate,
            refillable: false,
            returns_soon,
            out_of_quota,
        }
    }));
    if providers.unusable() {
        let refusal = providers::unusable();
        for rejected in &mut rejected {
            if !rejected.cause.model.is_empty() {
                *rejected =
                    Rejected::for_good(project::rejected(rejected.cause.model.clone(), &refusal));
            }
        }
    }
    Ok((
        panel,
        package_blocked,
        rejected,
        context.canonical_ids,
        catalog,
    ))
}

#[derive(Default)]
struct VariantLimits {
    exact: HashMap<RouteId, PackageLimits>,
    first: HashMap<CapacityId, PackageLimits>,
}

impl VariantLimits {
    fn get(&self, route: RouteId<&str>) -> Option<PackageLimits> {
        self.exact
            .get(&route as &dyn RouteLookup)
            .or_else(|| self.first.get(route.capacity() as &dyn CapacityLookup))
            .copied()
    }
}

fn limit_variants(
    facts: &[striatum_core::ModelFact],
    fit: &mut ContextFit<'_>,
    check_limits: bool,
) -> VariantLimits {
    // When the catalog lists distinct reasoning variants, a seat may pin a
    // different variant than the one that supplied its score. Use the pinned
    // variant's price and limits without scanning the catalog for every seat.
    if !check_limits || !facts.iter().any(|fact| fact.variant.is_some()) {
        return VariantLimits::default();
    }
    let mut variants = VariantLimits::default();
    for fact in facts {
        let route = fact.route_id();
        let limits = PackageLimits::from_resolved(&fit.resolve(fact, fact.context_window));
        // A catalog can declare an effort without maintaining a separate row
        // for it. Select then uses the first priced row for the model.
        variants
            .first
            .entry(route.capacity().to_owned_id())
            .or_insert(limits);
        variants.exact.entry(route.to_owned_id()).or_insert(limits);
    }
    variants
}

#[cfg(test)]
#[path = "panel_identity_tests.rs"]
mod panel_identity_tests;

#[cfg(test)]
#[path = "panels_cost_tests.rs"]
mod panels_cost_tests;

#[cfg(test)]
#[path = "panel_recovery_tests.rs"]
mod panel_recovery_tests;

#[cfg(test)]
mod in_memory_tests {
    use super::super::{efforts, panels_tests, select};
    use super::*;
    use cortexkit_role_routing::select::{RouteRef, RunnerRef};
    use cortexkit_role_routing_conformance::fixture;
    use striatum_core::ModelFact;

    pub(super) struct Fixture {
        pub(super) harness: Arc<super::super::conformance_tests::Harness>,
        pub(super) credentials: crate::SharedBrocaCredentials,
    }

    impl Fixture {
        pub(super) fn new() -> Self {
            let harness = panels_tests::in_memory_panel_harness();
            let credentials = harness.credentials();
            Self {
                harness,
                credentials,
            }
        }

        pub(super) fn deps(&self) -> Deps<'_> {
            Deps {
                quota_cache: self.harness.quota_cache_for_test(),
                store: self.harness.store(),
                settings: crate::request_settings::RequestSettings::read(
                    &self.harness.config_path_for_test(),
                ),
                broca_credentials: &self.credentials,
            }
        }
    }

    pub(super) fn colliding_facts() -> [ModelFact; 2] {
        [
            panels_tests::in_memory_fact("p", "team", Some("small")),
            panels_tests::in_memory_fact("p", "team/small", None),
        ]
    }

    pub(super) fn request() -> SelectPanelRequest {
        parse_select_panel_request_serving(
            &json!({"consumer":fixture::SUMMARY,"class":"audit","seed":"fixed"}),
            super::super::describe::CAPABILITIES,
        )
        .unwrap()
    }

    pub(super) fn inputs(deps: &Deps<'_>, facts: &[ModelFact]) -> select::RequestInputs {
        let config = operator_config(deps);
        let mut inputs = select::RequestInputs::for_page(
            deps,
            config.clone(),
            super::super::consumers::effective(&config),
            deps.store.get_selection_catalog().unwrap(),
            facts.to_vec(),
        );
        Arc::make_mut(&mut inputs.efforts.models)
            .insert("p/team".into(), efforts::test_graded("small", &["small"]));
        inputs
    }

    pub(super) fn rank(
        request: &SelectPanelRequest,
        served_history: &BTreeSet<String>,
        deps: &Deps<'_>,
        dry: &DryRun<'_>,
        facts: &[ModelFact],
        read_canonical_ids: impl FnOnce() -> Result<HashMap<RouteId, String>, Refusal>,
    ) -> (scoring::SelectedPanel, Vec<Rejected>, CatalogSeats) {
        rank_with_standing(
            request,
            served_history,
            &[],
            deps,
            dry,
            facts,
            read_canonical_ids,
        )
    }

    pub(super) fn rank_with_standing(
        request: &SelectPanelRequest,
        served_history: &BTreeSet<String>,
        standing: &[&PanelSeat],
        deps: &Deps<'_>,
        dry: &DryRun<'_>,
        facts: &[ModelFact],
        read_canonical_ids: impl FnOnce() -> Result<HashMap<RouteId, String>, Refusal>,
    ) -> (scoring::SelectedPanel, Vec<Rejected>, CatalogSeats) {
        rank_as(
            request,
            served_history,
            standing,
            deps,
            dry,
            facts,
            read_canonical_ids,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn rank_as(
        request: &SelectPanelRequest,
        served_history: &BTreeSet<String>,
        standing: &[&PanelSeat],
        deps: &Deps<'_>,
        dry: &DryRun<'_>,
        facts: &[ModelFact],
        read_canonical_ids: impl FnOnce() -> Result<HashMap<RouteId, String>, Refusal>,
        alfonso: Option<&str>,
    ) -> (scoring::SelectedPanel, Vec<Rejected>, CatalogSeats) {
        let shared = dry.inputs;
        let consumers = shared.consumers();
        let policy = shared.operator_config.consumer_policy(
            &request.consumer,
            &Default::default(),
            &consumers.policies,
        );
        let metered = crate::select_policy::priced_per_token(
            &policy,
            crate::select_policy::Consumer::from_id(&request.consumer),
        );
        let mut prepared = shared
            .priced(deps, Some(dry.accounts), metered, None)
            .unwrap();
        // A rendered route key is unique in SQLite. Supply both rows directly
        // instead of letting the store replace one with the other.
        prepared.facts = Arc::new(facts.to_vec());
        let (panel, _, rejected, _, catalog) = candidates_with_inputs(
            request,
            &[],
            served_history,
            standing,
            deps,
            Some(dry),
            shared,
            &consumers,
            &Default::default(),
            alfonso,
            &policy,
            metered,
            prepared,
            read_canonical_ids,
            Default::default(),
        )
        .unwrap();
        (panel, rejected, catalog)
    }

    fn rank_with_standing_identity(
        route: RouteRef,
        facts: &[ModelFact],
        ids: HashMap<RouteId, String>,
        aliases: std::collections::BTreeMap<String, String>,
    ) -> (scoring::SelectedPanel, Vec<Rejected>) {
        let fixture = Fixture::new();
        let deps = fixture.deps();
        let runner = &fixture.harness.operator_config().v1_runners()[0].module;
        let models: Vec<_> = facts.iter().map(|fact| &fact.model_id).collect();
        super::super::conformance_tests::publish_runner_serves(
            &mut fixture.credentials.lock().unwrap(),
            runner,
            &json!({"generation":"standing-identity","entries":[
                {"provider":"p","models":models,"login":"none"}
            ]}),
        );
        let mut shared = inputs(&deps, facts);
        shared.catalog_targets = aliases;
        let accounts = crate::account_selection::Sweep::capture(deps.store).unwrap();
        let dry = DryRun {
            accounts: &accounts,
            inputs: &shared,
            profile_lookup: &select::live_profile_lookup,
        };
        let family = Some(route.model.clone());
        assert!(facts.iter().all(|fact| fact.family != family));
        let answer = SelectAnswer::new(
            "standing",
            route.clone(),
            RunnerRef::new(runner.clone(), route),
            200_000,
            32_000,
            1,
            "standing fixture",
        );
        let mut seat = PanelSeat::new(0, PanelPhase::Top, answer);
        seat.family = family;
        let (panel, rejected, _) = rank_with_standing(
            &request(),
            &BTreeSet::new(),
            &[&seat],
            &deps,
            &dry,
            facts,
            || Ok(ids),
        );
        (panel, rejected)
    }

    #[test]
    fn standing_seat_without_id_does_not_exclude_literal_colon_model() {
        let route = RouteRef {
            provider: "p".into(),
            model: "team".into(),
            variant: Some("small".into()),
        };
        let facts = [panels_tests::in_memory_fact("p", "team:small", None)];
        assert_eq!(route.pin(), facts[0].route_id().legacy_route_key());
        let ids = HashMap::from([(facts[0].route_id().to_owned_id(), "literal-id".into())]);
        let (panel, rejected) = rank_with_standing_identity(route, &facts, ids, Default::default());
        assert!(
            !rejected.iter().any(|r| r.cause.reason == "model_duplicate"),
            "a seat without an ID must not inherit the literal model's ID"
        );
        assert_eq!(panel.members.len(), 1);
        assert_eq!(panel.members[0].route_id.as_view(), facts[0].route_id());
    }

    #[test]
    fn standing_seat_uses_real_canonical_id_through_provider_alias() {
        let route = RouteRef {
            provider: "p-alias".into(),
            model: "team/Release:Preview".into(),
            variant: Some("small".into()),
        };
        let facts = [
            panels_tests::in_memory_fact("p", "team/Release:Preview:small", None),
            panels_tests::in_memory_fact("p", "team/release:Preview", None),
            panels_tests::in_memory_fact("p", "duplicate", None),
        ];
        let ids = HashMap::from([
            (
                RouteId::from_parts("p", route.model.as_str(), None).to_owned_id(),
                "seat-id".into(),
            ),
            (facts[0].route_id().to_owned_id(), "literal-id".into()),
            (
                facts[1].route_id().to_owned_id(),
                "different-case-id".into(),
            ),
            (facts[2].route_id().to_owned_id(), "seat-id".into()),
        ]);
        let aliases = [("p-alias".into(), "p".into())].into();
        let (panel, rejected) = rank_with_standing_identity(route, &facts, ids, aliases);
        let causes: Vec<_> = rejected
            .iter()
            .map(|r| (r.cause.model.as_str(), r.cause.reason.as_str()))
            .collect();
        assert_eq!(causes, [("p/duplicate", "model_duplicate")]);
        let seated: BTreeSet<_> = panel.members.iter().map(|m| m.route_id.as_view()).collect();
        assert_eq!(seated, facts[..2].iter().map(ModelFact::route_id).collect());
    }

    #[tokio::test]
    async fn panel_seat_keeps_ranked_model_when_its_pin_text_names_another_model() {
        let fixture = Fixture::new();
        let deps = fixture.deps();
        let [mut effort, path] = colliding_facts();
        effort.context_window = Some(240_000.0);
        effort.scores.elo += 200.0;
        let colon = panels_tests::in_memory_fact("p", "team:small", None);
        let facts = [path, colon, effort];
        let shared = inputs(&deps, &facts);
        let accounts = crate::account_selection::Sweep::capture(deps.store).unwrap();
        let dry = DryRun {
            accounts: &accounts,
            inputs: &shared,
            profile_lookup: &select::live_profile_lookup,
        };
        let request = request();
        let (panel, _, _) = rank(&request, &BTreeSet::new(), &deps, &dry, &facts, || {
            Ok(HashMap::new())
        });
        let member = &panel.members[0];
        assert_eq!(member.context_window, Some(240_000));
        let pinned = seat_select(&request, member).unwrap();
        assert_eq!(pinned.0["pin"], "p/team:small");
        let caller = fixture
            .harness
            .bind(
                super::super::conformance_tests::reserved("prefrontal"),
                None,
            )
            .await;
        let caller = caller.caller_for_test();
        let scope = Scope::unscoped();
        let policy = PassPolicy::ordinary(&scope);
        let SeatAdmission::Seated((live, _)) = admit_seat(
            pinned.clone(),
            &request,
            member,
            0,
            2,
            &caller,
            &deps,
            &shared,
            policy.seat(&member.route_id, PanelPhase::Top, false),
        )
        .await
        .unwrap() else {
            panic!("the live ranked seat must be admitted");
        };
        let SeatAdmission::Seated(evaluated) = evaluate_seat(
            pinned,
            member,
            0,
            2,
            None,
            &caller,
            &deps,
            &dry,
            &shared,
            None,
            policy.seat(&member.route_id, PanelPhase::Top, false),
        )
        .await
        .unwrap() else {
            panic!("the evaluated ranked seat must be admitted");
        };
        let routes = [live.answer.route, evaluated.answer.route];
        assert_eq!(
            routes.map(|route| (route.provider, route.model, route.variant)),
            [
                ("p".into(), "team".into(), Some("small".into())),
                ("p".into(), "team".into(), Some("small".into()))
            ]
        );
    }

    #[test]
    fn served_history_uses_the_effort_resolved_for_this_panel() {
        let fixture = Fixture::new();
        let deps = fixture.deps();
        let facts = [
            panels_tests::in_memory_fact("p", "team", None),
            panels_tests::in_memory_fact("p", "team:small", None),
        ];
        let accounts = crate::account_selection::Sweep::capture(deps.store).unwrap();
        let history = BTreeSet::from(["p/team:small".to_owned()]);
        for effort in ["small", "large"] {
            let mut shared = inputs(&deps, &facts);
            Arc::make_mut(&mut shared.efforts.models).insert(
                "p/team".into(),
                efforts::test_graded(effort, &["small", "large"]),
            );
            let dry = DryRun {
                accounts: &accounts,
                inputs: &shared,
                profile_lookup: &select::live_profile_lookup,
            };
            let (panel, rejected, _) = rank(&request(), &history, &deps, &dry, &facts, || {
                Ok(HashMap::new())
            });
            let routes: Vec<_> = panel
                .members
                .iter()
                .map(|member| member.route_id.as_view())
                .collect();
            let excluded: BTreeSet<_> = rejected
                .iter()
                .filter(|candidate| candidate.cause.reason == "excluded")
                .map(|candidate| candidate.cause.model.as_str())
                .collect();
            if effort == "small" {
                assert!(routes.is_empty());
                assert_eq!(excluded, BTreeSet::from(["p/team", "p/team:small"]));
            } else {
                assert_eq!(routes, [RouteId::from_parts("p", "team", None)]);
                assert_eq!(panel.members[0].prompt_params["variant"], "large");
                assert_eq!(excluded, BTreeSet::from(["p/team:small"]));
            }
        }
    }

    #[tokio::test]
    async fn a_vanished_ranked_model_is_not_reported_as_its_unserved_colon_sibling() {
        let fixture = Fixture::new();
        let mut catalog = fixture::catalog();
        let runner = catalog.runners.remove(0);
        fixture.harness.publish_runner_serves(
            &runner.module,
            &json!({"generation":"other-model","entries":[
                {"provider":"p","models":["other"],"login":"none"}
            ]}),
        );
        let deps = fixture.deps();
        let facts = [panels_tests::in_memory_fact("p", "team:small", None)];
        let shared = inputs(&deps, &facts);
        let route = fixture
            .harness
            .bind(
                super::super::conformance_tests::reserved("prefrontal"),
                None,
            )
            .await;
        let caller = route.caller_for_test();
        let mut params = serde_json::to_value(request().seat_request(&[])).unwrap();
        params["pin"] = json!("p/team:small");
        let missing = select::panel_seat(
            &params,
            RouteId::from_parts("p", "team", Some("small")),
            &caller,
            &deps,
            &shared,
            true,
        )
        .await
        .unwrap_err();
        assert_eq!(
            missing.detail.get("catalog"),
            Some(&json!({"pin":"p/team:small", "reason":"no_eligible_catalog_row"})),
            "{missing:?}"
        );
        let unserved = select::panel_seat(
            &params,
            RouteId::from_parts("p", "team:small", None),
            &caller,
            &deps,
            &shared,
            true,
        )
        .await
        .unwrap_err();
        assert_eq!(unserved.code, RefusalCode::PinUnavailable, "{unserved:?}");
        assert!(!unserved.detail.contains_key("catalog"));
    }

    #[test]
    fn served_history_excludes_both_catalog_rows_that_spell_the_same_pin() {
        let fixture = Fixture::new();
        let deps = fixture.deps();
        let facts = [
            panels_tests::in_memory_fact("p", "team", Some("small")),
            panels_tests::in_memory_fact("p", "team:small", None),
        ];
        let shared = inputs(&deps, &facts);
        let accounts = crate::account_selection::Sweep::capture(deps.store).unwrap();
        let dry = DryRun {
            accounts: &accounts,
            inputs: &shared,
            profile_lookup: &select::live_profile_lookup,
        };
        let history = BTreeSet::from(["p/team:small".to_owned()]);
        let (panel, rejected, _) = rank(&request(), &history, &deps, &dry, &facts, || {
            Ok(HashMap::new())
        });
        assert!(panel.members.is_empty());
        assert_eq!(
            rejected
                .iter()
                .filter(|candidate| candidate.cause.reason == "excluded")
                .map(|candidate| candidate.cause.model.as_str())
                .collect::<BTreeSet<_>>(),
            BTreeSet::from(["p/team/small", "p/team:small"])
        );
    }

    #[tokio::test]
    async fn panel_creation_and_refill_keep_colliding_routes_separate() {
        for variant in [None, Some("small")] {
            check_creation_and_refill(variant).await;
        }
    }

    async fn check_creation_and_refill(variant: Option<&str>) {
        use super::super::conformance_tests::reserved;

        let harness = panels_tests::mixed_login_panel_harness();
        let fixture = Fixture {
            credentials: harness.credentials(),
            harness,
        };
        let deps = fixture.deps();
        let route = fixture.harness.bind(reserved("prefrontal"), None).await;
        let caller = route.caller_for_test();
        let mut effort = panels_tests::in_memory_fact("p", "team", variant);
        let mut path = panels_tests::in_memory_fact("p", "team/small", None);
        effort.context_window = Some(240_000.0);
        effort.scores.elo = 1800.0;
        path.scores.elo = 1600.0;
        let colon = panels_tests::in_memory_fact("p", "team:small", None);
        let facts = [effort, path, colon];
        let request = request();
        let policy = request_policy(&request, &operator_config(&deps)).unwrap();
        let block = |capacity_key| {
            crate::account_writer::update_route_state(
                deps.store,
                "p/team/small",
                capacity_key,
                &striatum_core::RouteStateUpdate {
                    cooldown_until: Some(super::super::now_ms() as f64 + 60_000.0),
                    unscoped_wall: true,
                    ..Default::default()
                },
            )
            .unwrap();
        };
        let assert_seat =
            |seat: &PanelSeat, expected, elo, runner: &str, credential: Option<&str>| {
                let route = &seat.answer.route;
                assert_eq!(
                    (
                        route.provider.as_str(),
                        route.model.as_str(),
                        route.variant.as_deref(),
                        route.route_key().as_str(),
                    ),
                    expected
                );
                let decision = deps
                    .store
                    .bound_decision(&seat.answer.decision_id)
                    .unwrap()
                    .unwrap();
                assert_eq!(decision.binding.runner_module, runner);
                assert_eq!(decision.facts.login_not_required, credential.is_none());
                let ledger = deps
                    .store
                    .get_decision_by_id(&seat.answer.decision_id)
                    .unwrap()
                    .unwrap();
                assert_eq!(ledger.selected_route_key.as_deref(), Some("p/team/small"));
                let demand: Value = serde_json::from_str(&ledger.requirements_json).unwrap();
                assert_eq!(demand["grade"]["elo"], json!(elo));
                let recorded = deps
                    .store
                    .decision_provider_identity(&seat.answer.decision_id)
                    .unwrap();
                assert_eq!(
                    recorded
                        .and_then(|identity| identity.credential_id)
                        .as_deref(),
                    credential
                );
            };
        block("p/team");
        let shared = inputs(&deps, &facts);
        let mut restricted = request.clone();
        restricted.available_routes = Some(vec!["p/team".into()]);
        let scope = Scope::unscoped();
        let mut eligibility = PassPolicy::ordinary(&scope);
        let unavailable = seat_panel_once(
            &restricted,
            policy,
            &caller,
            &deps,
            None,
            &shared,
            &mut eligibility,
        )
        .await
        .unwrap();
        assert!(unavailable.seats.is_empty());
        let pass = seat_panel_once(
            &request,
            policy,
            &caller,
            &deps,
            None,
            &shared,
            &mut eligibility,
        )
        .await
        .unwrap();
        let [Seat::Live(seat)] = &pass.seats[..] else {
            panic!("the path model should have the only live seat");
        };
        assert_eq!(pass.panel.members[0].context_window, Some(200_000));
        assert_seat(
            seat,
            ("p", "team/small", None, "p/team/small"),
            1600.0,
            "panel-keyless",
            None,
        );

        let id = striatum_store::new_decision_id();
        let state = StoredPanel {
            request: request.clone(),
            answer: SelectPanelAnswer::new(
                &id,
                answer_policy(&request, policy),
                vec![seat.clone()],
            ),
            history: BTreeSet::from(["p/team/small".into()]),
            served_history: BTreeSet::from(["p/team/small".into()]),
            binding: None,
        };
        deps.store
            .v1_create_panel(
                &id,
                &caller.principal,
                &serde_json::to_string(&state).unwrap(),
                super::super::now_ms() as i64,
            )
            .unwrap();

        // The two walls share a spelling but close separate model capacities.
        block("p/team/small");
        let shared = inputs(&deps, &facts);
        let blocked = seat_panel_once(
            &request,
            policy,
            &caller,
            &deps,
            None,
            &shared,
            &mut eligibility,
        )
        .await
        .unwrap();
        assert!(
            blocked.seats.is_empty(),
            "both routes still have active walls"
        );

        // Clear the effort's unambiguous capacity, not the shared spelling.
        crate::account_writer::clear_route_cooldowns(deps.store, "p/team")
            .unwrap()
            .expect("the effort capacity has a cooldown to clear");
        let shared = inputs(&deps, &facts);
        let accounts = crate::account_selection::Sweep::capture(deps.store).unwrap();
        let dry = DryRun {
            accounts: &accounts,
            inputs: &shared,
            profile_lookup: &select::live_profile_lookup,
        };
        let live = seat_panel_once(
            &request,
            policy,
            &caller,
            &deps,
            None,
            &shared,
            &mut eligibility,
        )
        .await
        .unwrap();
        let [Seat::Live(seat)] = &live.seats[..] else {
            panic!("the effort model should have the only live seat");
        };
        assert_eq!(live.panel.members[0].context_window, Some(240_000));
        assert_seat(
            seat,
            ("p", "team", Some("small"), "p/team"),
            1800.0,
            "panel-keyed",
            Some("panel-key"),
        );
        let evaluated = seat_panel_once(
            &request,
            policy,
            &caller,
            &deps,
            Some(&dry),
            &shared,
            &mut eligibility,
        )
        .await
        .unwrap();
        let [Seat::Evaluated(seat)] = &evaluated.seats[..] else {
            panic!("the effort model should have the only evaluated seat");
        };
        let served = &seat.answer.route;
        assert_eq!(
            (
                served.provider.as_str(),
                served.model.as_str(),
                served.variant.as_deref(),
                served.route_key().as_str()
            ),
            ("p", "team", Some("small"), "p/team"),
        );
        let response = replace(PanelReplacementRequest::new(&id, 0), &caller, &deps, || {
            Ok(inputs(&deps, &facts))
        })
        .await
        .unwrap();
        let replacement: PanelReplacement = serde_json::from_value(response).unwrap();
        let seat = replacement
            .seat
            .as_ref()
            .unwrap_or_else(|| panic!("{replacement:?}"));
        assert_seat(
            seat,
            ("p", "team", Some("small"), "p/team"),
            1800.0,
            "panel-keyed",
            Some("panel-key"),
        );
        let retained = deps
            .store
            .v1_panel(&id, &caller.principal)
            .unwrap()
            .unwrap();
        assert!(retained.ends_with(r#""history":["p/team","p/team/small"],"served_history":["p/team/small","p/team:small"]}"#));
    }

    #[tokio::test]
    async fn replacement_from_base_only_history_excludes_only_that_model() {
        let fixture = Fixture::new();
        let deps = fixture.deps();
        let [mut effort, path] = colliding_facts();
        effort.scores.elo += 200.0;
        let mut other_effort = effort.clone();
        other_effort.variant = Some("large".into());
        let facts = [effort, other_effort, path];
        let request = request();
        let policy = request_policy(&request, &operator_config(&deps)).unwrap();
        let caller = fixture
            .harness
            .bind(
                super::super::conformance_tests::reserved("prefrontal"),
                None,
            )
            .await
            .caller_for_test();
        let id = striatum_store::new_decision_id();
        let old_panel = json!({
            "request": request,
            "answer": SelectPanelAnswer::new(&id, answer_policy(&request, policy), vec![]),
            "history": ["p/team"],
        });
        deps.store
            .v1_create_panel(
                &id,
                &caller.principal,
                &old_panel.to_string(),
                super::super::now_ms() as i64,
            )
            .unwrap();
        let reply = replace(PanelReplacementRequest::new(&id, 0), &caller, &deps, || {
            let mut shared = inputs(&deps, &facts);
            Arc::make_mut(&mut shared.efforts.models).insert(
                "p/team".into(),
                efforts::test_graded("small", &["small", "large"]),
            );
            Ok(shared)
        })
        .await
        .unwrap();
        let replacement: PanelReplacement = serde_json::from_value(reply).unwrap();
        let seat = replacement
            .seat
            .as_ref()
            .unwrap_or_else(|| panic!("{replacement:?}"));
        assert_eq!(
            (
                seat.answer.route.provider.as_str(),
                seat.answer.route.model.as_str(),
                seat.answer.route.variant.as_deref(),
                seat.answer.route.route_key().as_str(),
            ),
            ("p", "team/small", None, "p/team/small"),
        );
    }

    #[test]
    fn identity_materialization_budget() {
        use striatum_core::model_facts::FACT_TO_ROUTE_CALLS;
        use striatum_core::{ModelRequirements, RequiredCapabilities, SelectModelRouteInput};

        let fixture = Fixture::new();
        let deps = fixture.deps();
        let facts = [
            panels_tests::in_memory_fact("p", "team", None),
            panels_tests::in_memory_fact("p", "team/small", None),
        ];
        let shared = inputs(&deps, &facts);
        let accounts = crate::account_selection::Sweep::capture(deps.store).unwrap();
        let dry = DryRun {
            accounts: &accounts,
            inputs: &shared,
            profile_lookup: &select::live_profile_lookup,
        };
        let input = || SelectModelRouteInput {
            target_agent: "worker".into(),
            target_is_head: false,
            requirements: ModelRequirements { iq: 0.0, eq: 0.0 },
            available_models: facts
                .iter()
                .map(striatum_core::ModelFact::route_id)
                .collect(),
            facts: facts.to_vec(),
            runtime_snapshot: None,
            exclude_route_keys: Vec::new(),
            computed_operator_exclusions: Vec::new(),
            operator_exclude_keys: Vec::new(),
            required_capabilities: Some(RequiredCapabilities {
                min_context: Some(0.0),
                ..Default::default()
            }),
            is_subscription_route: None,
            min_best_effort_adequacy: None,
            prefer_prompt_cache: false,
            providers_without_prompt_cache: Default::default(),
            providers_without_cache_write_reports: Default::default(),
        };

        FACT_TO_ROUTE_CALLS.with(|count| count.set(0));
        let core = striatum_core::select_model_route(input()).unwrap();
        let core_calls = FACT_TO_ROUTE_CALLS.with(|count| count.replace(0));
        assert_eq!(core.model.provider_id, "p");

        let (panel, _, _) = rank(&request(), &BTreeSet::new(), &deps, &dry, &facts, || {
            Ok(HashMap::new())
        });
        let panel_calls = FACT_TO_ROUTE_CALLS.with(|count| count.replace(0));
        assert_eq!(panel.members.len(), 2);

        let pin = crate::work_model_pin::select(
            "p/team:small",
            input(),
            &striatum_core::DEFAULT_ROUTING_CONFIG,
            None,
            None,
            &Default::default(),
        )
        .unwrap_or_else(|refusal| panic!("{}: {}", refusal.code, refusal.message));
        let pin_calls = FACT_TO_ROUTE_CALLS.with(|count| count.replace(0));
        assert_eq!(pin.route_id.legacy_route_key(), "p/team/small");
        println!("fact_to_route calls: core={core_calls}, panel={panel_calls}, pin={pin_calls}");
        assert!(core_calls <= 2 && panel_calls <= 2 && pin_calls <= 3);

        let parsed = crate::work_model_pin::parse_pin("p/team:small", &facts).unwrap();
        let pin_id = crate::work_model_pin::route_keys(&parsed, &facts);
        assert_eq!(pin_id.capacity(), facts[0].route_id().capacity());
        assert_eq!(pin_id.variant(), Some("small"));
        assert_eq!(FACT_TO_ROUTE_CALLS.with(|count| count.get()), 0);
    }

    #[test]
    fn cached_panel_field_does_not_read_canonical_ids_again() {
        let fixture = Fixture::new();
        let deps = fixture.deps();
        let facts = colliding_facts();
        let shared = inputs(&deps, &facts);
        let accounts = crate::account_selection::Sweep::capture(deps.store)
            .unwrap()
            .sharing_answers();
        let dry = DryRun {
            accounts: &accounts,
            inputs: &shared,
            profile_lookup: &select::live_profile_lookup,
        };
        let history = BTreeSet::new();
        let request = request();
        let first_read = std::cell::Cell::new(false);
        let first = rank(&request, &history, &deps, &dry, &facts, || {
            first_read.set(true);
            Ok(HashMap::new())
        });
        let again = rank(&request, &history, &deps, &dry, &facts, || {
            panic!("a cache hit must not read canonical IDs")
        });
        assert!(first_read.get());
        assert_eq!(first.0.members.len(), 2);
        assert_eq!(again.0.members, first.0.members);
    }

    #[test]
    fn cached_panel_field_resolves_limits_for_each_alfonso() {
        let fixture = Fixture::new();
        fixture.harness.edit_config(|config| {
            config["model_limits"]["alfonsos"]["first-agent"]["p/team/small"] =
                json!({"context_tokens":100_000});
        });
        let deps = fixture.deps();
        let facts = [colliding_facts()[1].clone()];
        let shared = inputs(&deps, &facts);
        let accounts = crate::account_selection::Sweep::capture(deps.store)
            .unwrap()
            .sharing_answers();
        let dry = DryRun {
            accounts: &accounts,
            inputs: &shared,
            profile_lookup: &select::live_profile_lookup,
        };
        let mut request = request();
        request.package_tokens = Some(70_000);
        let history = BTreeSet::new();
        let (small, rejected, _) = rank_as(
            &request,
            &history,
            &[],
            &deps,
            &dry,
            &facts,
            || Ok(HashMap::new()),
            Some("first-agent"),
        );
        assert!(small.members.is_empty());
        assert_eq!(small.policy.largest_package_ceiling, Some(26_000));
        let small = rejected
            .iter()
            .find(|row| row.cause.reason == "package_too_large")
            .unwrap();
        assert_eq!(
            small.cause.typed_detail().unwrap().unwrap().context_window,
            100_000
        );
        let (roomy, _, _) = rank_as(
            &request,
            &history,
            &[],
            &deps,
            &dry,
            &facts,
            || panic!("the second caller must reuse the priced field"),
            Some("second-agent"),
        );
        assert_eq!(roomy.members.len(), 1);
        assert_eq!(roomy.members[0].context_window, Some(200_000));
        assert_eq!(roomy.policy.largest_package_ceiling, Some(76_000));
    }

    #[test]
    fn history_only_pin_excludes_its_own_reading_of_a_slash_collision() {
        let fixture = Fixture::new();
        let deps = fixture.deps();
        let facts = colliding_facts();
        let shared = inputs(&deps, &facts);
        let accounts = crate::account_selection::Sweep::capture(deps.store).unwrap();
        let dry = DryRun {
            accounts: &accounts,
            inputs: &shared,
            profile_lookup: &select::live_profile_lookup,
        };
        let request = request();
        for (history_pin, survivor_model, survivor_effort) in [
            ("p/team:small", "team/small", None),
            ("p/team/small", "team", Some("small")),
        ] {
            let history = BTreeSet::from([history_pin.to_owned()]);
            let (panel, rejected, _) = rank(&request, &history, &deps, &dry, &facts, || {
                Ok(HashMap::new())
            });
            assert_eq!(panel.members.len(), 1, "history pin {history_pin}");
            let (_, seat) = seat_select(&request, &panel.members[0]).unwrap();
            assert_eq!(
                (
                    seat.provider.as_str(),
                    seat.model.as_str(),
                    seat.variant.as_deref()
                ),
                ("p", survivor_model, survivor_effort)
            );
            let excluded: Vec<_> = rejected
                .iter()
                .filter(|candidate| candidate.cause.reason == "excluded")
                .map(|candidate| candidate.cause.model.as_str())
                .collect();
            assert_eq!(excluded, ["p/team/small"], "history pin {history_pin}");
        }
    }
}

#[cfg(test)]
mod rejection_tests {
    use super::super::efforts::{Diagnostics, Rejection};
    use super::*;
    use cortexkit_role_routing::errors::PinUnavailableReason;

    #[test]
    fn a_refused_seat_is_judged_by_its_reason_and_not_by_its_text() {
        let route = cortexkit_role_routing::select::RouteRef {
            provider: "example".into(),
            model: "first".into(),
            variant: None,
        };
        let full = Refusal::no_route(NoRouteReason::ConcurrencyFull, Some(9));
        let mut reworded = full.clone();
        reworded.message = "come back later".into();
        reworded.detail.insert("rejected".into(), json!("none"));
        let quota = PinUnavailableReason::QuotaExhausted;
        for (refusal, passes_on, out_of_quota) in [
            (full, true, true),
            (reworded, true, true),
            (
                Refusal::no_route(NoRouteReason::MissingCapability, None),
                false,
                false,
            ),
            (
                Refusal::pin_unavailable("example/first", quota, Some(9)),
                false,
                true,
            ),
            (Refusal::account_hold(9), false, true),
            (
                Refusal::new(RefusalCode::AuthRequired, "sign in first"),
                false,
                false,
            ),
        ] {
            let candidate = seat_rejection(&route, &refusal).unwrap();
            assert_eq!(candidate.refillable, passes_on, "{refusal}");
            assert_eq!(candidate.returns_soon, passes_on, "{refusal}");
            assert_eq!(candidate.out_of_quota, out_of_quota, "{refusal}");
            assert_eq!(candidate.cause.detail, Some(json!(refusal)));
        }
        let broken = Refusal::invalid_request("class", "no such class");
        assert!(seat_rejection(&route, &broken).is_none());
    }

    #[test]
    fn what_an_answer_says_never_lifts_or_holds_a_mark() {
        let marked = Diagnostics {
            rejected: [(
                RouteId::from_parts("example", "marked", None).to_owned_id(),
                Rejection::WorkloadExcluded {
                    workload: "reason".into(),
                    by_user: false,
                },
            )]
            .into(),
            ..Default::default()
        };
        // The answer says that this model is full and paused, but waiting won't
        // bring it back.
        let mut wording = PanelRejectedCandidate::new("example/first", "backoff_active");
        wording.detail = Some(json!(Refusal::no_route(
            NoRouteReason::ConcurrencyFull,
            Some(9)
        )));
        let gone = Rejected::for_good(wording);
        assert!(marks_give_way(&marked, &[gone]));

        let paused = Rejected {
            returns_soon: true,
            ..Rejected::for_good(PanelRejectedCandidate::new("example/first", "reworded"))
        };
        assert!(!marks_give_way(&marked, &[paused]));
        assert!(!marks_give_way(&Diagnostics::default(), &[]));
    }
}

#[cfg(test)]
mod lock_tests {
    use super::*;

    #[test]
    fn final_admission_shortfall_retains_refusal_without_inventing_diversity() {
        let mut refused = PanelRejectedCandidate::new("example/fourth:xhigh", "auth_required");
        refused.detail =
            Some(json!({"code": "auth_required", "message": "runner requires credentials"}));
        let shortfall = panel_shortfall(
            None,
            3,
            4,
            Some(46_960),
            vec![refused.clone()],
            false,
            false,
        );
        assert_eq!(shortfall.code, ShortfallCode::SizeReduced);
        let decoded: PanelShortfall = serde_json::from_value(json!(shortfall)).unwrap();
        let typed = decoded.typed_detail().unwrap().unwrap();
        assert_eq!(typed.causes, vec![refused.clone()]);
        let detail = shortfall.detail.unwrap();
        assert_eq!(detail["package_tokens"], 46_960);
        assert_eq!(detail["causes"], json!([refused]));
        assert!(detail["message"].as_str().unwrap().contains("3 of 4"));
        let unknown_package = panel_shortfall(None, 0, 4, None, Vec::new(), false, false);
        assert_eq!(
            unknown_package.detail.unwrap()["package_tokens"],
            Value::Null
        );
    }

    #[test]
    fn replacement_lock_registry_reuses_live_locks_and_prunes_dead_entries_on_insert() {
        let first = replacement_lock("lock-registry-first").unwrap();
        let same = replacement_lock("lock-registry-first").unwrap();
        assert!(Arc::ptr_eq(&first, &same));
        let weak = Arc::downgrade(&first);
        drop(first);
        drop(same);
        assert!(weak.upgrade().is_none());
        let second = replacement_lock("lock-registry-second").unwrap();
        assert!(!REPLACEMENT_LOCKS
            .lock()
            .unwrap()
            .contains_key("lock-registry-first"));
        assert!(Arc::ptr_eq(
            &second,
            &replacement_lock("lock-registry-second").unwrap()
        ));
    }
}
