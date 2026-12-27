//! `route.select` for `routing/v1`.
//!
//! The selection itself is routing's existing core: the same facts, quota
//! overlay, configuration overlays, billing-plane prices, credential
//! entitlement fences and operator exclusions every route
//! selection reads ([`crate::prepare_selection_inputs`],
//! [`crate::price_selection_inputs`]), the scorer
//! and the pin admission
//! ([`crate::work_model_pin::select_with_availability`]). What this module
//! adds is the v1 request: which runners can serve, the requirements the
//! scorer has no input for, the consumer's policy, the project's pin and the
//! affinity preference, and the decision binding.
//!
//! What it answers is exactly what runs: the decision it records names the
//! route and runner of the answer, and nothing selects a second time.

use crate::account_selection::admission::preflight_model_for_class_with_reset;
use crate::account_selection::class_context::{AccountBlock, OwnLogin};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::Duration;

use cortexkit_role_routing::errors::{NoRouteReason, PinUnavailableReason, Refusal, RefusalCode};
use cortexkit_role_routing::select::{
    parse_select_request_serving, parse_select_request_with_defaults, Modality, PinFallback,
    PinOrigin, PinOutcome, RouteRef, RunnerAuth, RunnerRef, SelectAnswer, SelectRequest,
    ToolsRequirement, EXPLANATION_MAX_CHARS,
};
use serde_json::{json, Value};
use striatum_core::model_facts::RouteKeys;
use striatum_core::model_router::{
    ModelRouteStateSnapshot, NoRouteError, RejectedRoute, RequiredCapabilities, RouteFailureReason,
    SelectedModelRoute,
};
use striatum_core::provider_model_spec::{ExclusionSpecs, RequestEntry};
use striatum_core::route_state_store::ChosenBy;
use striatum_core::slot_saturation::{ConcurrencySlotState, ConcurrencySlots};
use striatum_core::{fact_route_key, fact_route_keys, ModelFact, ModelRequirements, RoutingConfig};
use striatum_store::{
    BoundServiceTier, DecisionFacts, DecisionKind, SelectionWrite, TaskAttribution, V1Decision,
};

use super::efforts;
use super::{now_ms, operator_config, provider_refusal, store_refusal, Caller, Deps};
use crate::config_overrides::RouteCost;
use crate::config_policy::RunnerPolicy;
use crate::{
    account_selection, config_overrides, key_pool, select_policy, work_model_pin,
    DecisionProvenance, SelectionPolicySources,
};

mod attempt;
mod catalog_input;
mod choose;
#[cfg(test)]
mod consumer_pin_tests;
mod context_fit;
#[cfg(test)]
mod declared_samples_tests;
mod eligible_routes;
#[cfg(test)]
mod eligible_routes_tests;
pub(super) mod keyless;
mod paid_choice;
pub(super) mod prepared;
pub(super) mod preview;
mod price_answer;
#[cfg(test)]
mod price_answer_tests;
mod priced_routes;
pub(crate) mod purchased_credit;
pub(super) mod readiness;
mod refusals;
pub(super) mod route_keys;
mod saved_reset;
#[cfg(test)]
#[path = "../causes/selection_tests.rs"]
mod selection_tests;
mod speed_twin_pin;
mod tier_catalog;
#[cfg(test)]
mod tool_need_tests;
use attempt::Attempt;
use choose::Decided;
pub(super) use prepared::PricedInputs;
#[cfg(test)]
pub(super) use refusals::blocked_pin_reason_for_test;
use refusals::*;

/// The members a v1 select may carry.
const MEMBERS: &[&str] = &[
    "settings",
    "pin_slot",
    "available_routes",
    "eligible_routes",
    "prefer_prompt_cache",
    "consumer",
    "requirements",
    "pin",
    "pin_origin",
    "exclude",
    "exclude_providers",
    "runners",
    "affinity",
    "correlation_id",
    "task_ref",
    "concurrency_slots",
    "detail",
    "harness",
    "hold_ok",
    "hold_wait_max_s",
    "pin_fallback",
    "prefer",
    "service_tier",
    "project_root",
    "workspace_root",
    "tier_consumer",
];

/// How long an answer stays current routing. A report after this is still
/// accepted; running on the decision then is the caller's risk.
const DECISION_TTL_MS: u64 = 10 * 60_000;

/// How long a select waits for the first billing-plane load before refusing.
///
/// Callers time a select at 3 s (core's `CALL_TIMEOUT`), so the wait ends
/// 1500 ms early and the typed `routing_not_ready` refusal reaches the caller
/// instead of a transport timeout that drops the caller's shared connection.
const BILLING_WAIT: Duration = Duration::from_millis(1500);

/// Why the answered route was chosen, for the explanation and the detail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Basis {
    RequestPin,
    ConsumerPin,
    ProjectPin,
    Affinity,
    Preferred,
    Automatic,
}

impl Basis {
    fn as_str(self) -> &'static str {
        match self {
            Basis::RequestPin => "the request's pin",
            Basis::ConsumerPin => "the consumer's operator pin",
            Basis::ProjectPin => "the project's operator pin",
            Basis::Affinity => "affinity with the previous decision",
            Basis::Preferred => "the request's preference among adequate routes",
            Basis::Automatic => "the lowest-cost route that meets the requirements",
        }
    }

    /// Who named the model. A panel fixes a seat's model with an internal pin.
    fn chosen_by(self, panel_seat: bool) -> ChosenBy {
        match self {
            Basis::RequestPin | Basis::ConsumerPin | Basis::ProjectPin if panel_seat => {
                ChosenBy::Panel
            }
            Basis::RequestPin => ChosenBy::Request,
            Basis::ConsumerPin | Basis::ProjectPin => ChosenBy::Settings,
            Basis::Affinity | Basis::Preferred | Basis::Automatic => ChosenBy::Routing,
        }
    }
}

pub(super) async fn select(
    params: &serde_json::Value,
    caller: &Caller,
    deps: &Deps<'_>,
) -> Result<Value, Refusal> {
    super::consumers::record_select("routing/v1", params, &super::operator_config(deps));
    let capabilities = super::describe::capabilities();
    if capabilities.contains(&"select_kind") && capabilities.contains(&"select_media") {
        let config = super::operator_config(deps);
        let consumers = super::consumers::effective(&config);
        let declared = capabilities
            .contains(&"consumer_declarations")
            .then(|| {
                params
                    .get("consumer")
                    .and_then(Value::as_str)
                    .map(|consumer| consumers.defaults_for(consumer))
            })
            .flatten();
        let sent = params
            .get("kind")
            .filter(|kind| !kind.is_null())
            .map(|kind| {
                kind.as_str()
                    .ok_or_else(|| Refusal::invalid_request("kind", "expected a string"))
            })
            .transpose()?;
        // Declaration aliases are catalog spellings, not additional wire kinds.
        if sent.is_some_and(|kind| {
            kind != "llm" && kind != "search" && !super::engines::MEDIA_KINDS.contains(&kind)
        }) {
            return Err(Refusal::invalid_request(
                "kind",
                "kind is not served by select_media",
            ));
        }
        let kind = super::consumers::kind::resolve(
            declared
                .as_ref()
                .and_then(|defaults| defaults.kind.as_ref())
                .map(|kind| kind.as_str()),
            sent,
        )?;
        if kind != "llm" {
            let mut resolved = params.clone();
            resolved
                .as_object_mut()
                .ok_or_else(|| Refusal::invalid_request("params", "expected an object"))?
                .insert("kind".into(), kind.into());
            // Media never enters the LLM billing wait or merges LLM-only defaults.
            if kind == "search" {
                return super::engines::select_search(&resolved, caller, deps);
            }
            return super::engines::select_media(&resolved, caller, deps).map_err(|refusal| {
                readiness::media_not_ready_instead(&refusal, deps).unwrap_or(refusal)
            });
        }
        if params.get("kind").is_some() {
            let mut resolved = params.clone();
            resolved.as_object_mut().unwrap().remove("kind");
            return select_kind(&resolved, caller, deps, false).await;
        }
    }
    select_kind(params, caller, deps, false).await
}

pub(super) async fn panel_seat(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    shared: &RequestInputs,
) -> Result<Value, Refusal> {
    select_with_profile_lookup_kind(
        params,
        caller,
        deps,
        &live_profile_lookup,
        true,
        Some(shared),
    )
    .await
}

async fn select_kind(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    panel_seat: bool,
) -> Result<Value, Refusal> {
    select_with_profile_lookup_kind(params, caller, deps, &live_profile_lookup, panel_seat, None)
        .await
}

pub(super) fn live_profile_lookup(
    workload: &str,
    iq: f64,
    facts: &[ModelFact],
) -> crate::select::TaskProfileLookup {
    let snapshot = crate::task_profile_refresh::cache().snapshot();
    profiles_from(&snapshot, workload, iq, facts)
}

pub(super) fn profiles_from(
    snapshot: &crate::task_profile_refresh::ProfileSnapshot,
    workload: &str,
    iq: f64,
    facts: &[ModelFact],
) -> crate::select::TaskProfileLookup {
    let complete = snapshot.lookup(workload, iq, facts);
    // Resolve each route from one refresh snapshot. The core scorer, which
    // knows the final adequate shortlist, enforces all-or-nothing pricing;
    // an excluded or inadequate route must not prevent the remaining routes
    // from using profile pricing.
    crate::select::TaskProfileLookup {
        profiles: if complete.is_empty() && facts.len() > 1 {
            facts
                .iter()
                .flat_map(|fact| snapshot.lookup(workload, iq, std::slice::from_ref(fact)))
                .collect()
        } else {
            complete
        },
        providers_without_cache_write_reports: snapshot
            .providers_without_cache_write_reports
            .clone(),
    }
}

pub(super) type ProfileLookup =
    dyn Fn(&str, f64, &[ModelFact]) -> crate::select::TaskProfileLookup + Sync;

pub(super) struct Evaluation<'a> {
    pub accounts: &'a crate::account_selection::Sweep,
    pub inputs: &'a RequestInputs,
    pub iq: f64,
    pub eq: Option<f64>,
    pub evidence: std::sync::Mutex<super::what_if::SweepEvidence>,
    pub effort_diagnostics: std::sync::Mutex<efforts::Diagnostics>,
    /// Answer these demands instead of the single `iq` and `eq`.
    pub task: Option<&'a preview::TaskQuery<'a>>,
}

pub(super) async fn evaluate(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    view: &Evaluation<'_>,
    profile_lookup: &ProfileLookup,
) -> Result<Value, Refusal> {
    let shared = RequestInputs::read(deps, Some(view))?;
    evaluate_with_inputs(params, caller, deps, view, profile_lookup, &shared, false).await
}

pub(super) async fn evaluate_with_inputs(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    view: &Evaluation<'_>,
    profile_lookup: &ProfileLookup,
    shared: &RequestInputs,
    panel_seat: bool,
) -> Result<Value, Refusal> {
    let request = if panel_seat {
        let consumers = shared.consumers();
        Some(parse_admitted_request(params, caller, &consumers, true)?)
    } else {
        None
    };
    let (layers, status) = super::scoped_settings(
        request
            .as_ref()
            .and_then(|request| request.settings.as_ref()),
        caller,
        deps,
        &shared.operator_config,
        Some(&shared.project_views),
    )
    .await?;
    let mut inputs =
        prepare_selection(params, caller, deps, shared, &layers, Some(view), false).await?;
    if panel_seat {
        let request = inputs.request.clone();
        return select_with_tier_fallback(
            params,
            caller,
            deps,
            profile_lookup,
            &request,
            &layers,
            status,
            true,
            shared,
            &mut inputs,
            Some(view),
        )
        .await;
    }
    let mut preview_layers = crate::tier_settings::Layers::default();
    preview_layers.model_limits = layers.model_limits;
    select_at_tier(
        params,
        caller,
        deps,
        profile_lookup,
        None,
        OwnLogin::None,
        &mut TierTrace::default(),
        &preview_layers,
        panel_seat,
        Some(view),
        shared,
        &mut inputs,
    )
    .await
}

#[cfg(test)]
pub(super) async fn select_with_profile_lookup(
    params: &serde_json::Value,
    caller: &Caller,
    deps: &Deps<'_>,
    profile_lookup: &ProfileLookup,
) -> Result<Value, Refusal> {
    select_with_profile_lookup_kind(params, caller, deps, profile_lookup, false, None).await
}

fn validate_select_shape(params: &Value) -> Result<(), Refusal> {
    super::refuse_unknown_members(params, MEMBERS)?;
    if super::shapes::NEW_SELECT
        .iter()
        .any(|field| params.get(*field).is_some())
    {
        if let Some(field) = super::shapes::INJECTED
            .iter()
            .find(|field| params.get(**field).is_some())
        {
            return Err(Refusal::invalid_request(
                *field,
                "injected context cannot accompany a contract selection",
            ));
        }
    }
    super::shapes::settings(params)?;
    super::shapes::closed_array(
        params,
        "concurrency_slots",
        &["key", "running", "limit", "queued"],
    )
}

async fn select_with_profile_lookup_kind(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    profile_lookup: &ProfileLookup,
    panel_seat: bool,
    shared: Option<&RequestInputs>,
) -> Result<Value, Refusal> {
    validate_select_shape(params)?;
    let config = shared.map_or_else(
        || operator_config(deps),
        |inputs| inputs.operator_config.clone(),
    );
    let consumers = super::consumers::effective(&config);
    // A task that declares a default difficulty checks ownership during
    // parsing, before the ordinary admission check in admitted_demand.
    let request = parse_admitted_request(params, caller, &consumers, false).map_err(|refusal| {
        if panel_seat {
            refusal
        } else {
            crate::causes::selection::task_admission(refusal)
        }
    })?;
    let (project_layers, project_settings) = super::scoped_settings(
        request.settings.as_ref(),
        caller,
        deps,
        &config,
        shared.map(|inputs| &inputs.project_views),
    )
    .await?;
    let mut effective_request = request.clone();
    let mut result = async {
        let owned;
        let shared = match shared {
            Some(shared) => shared,
            None => {
                owned = RequestInputs::read(deps, None)?;
                &owned
            }
        };
        let mut inputs = prepare_selection(
            params,
            caller,
            deps,
            shared,
            &project_layers,
            None,
            !panel_seat,
        )
        .await?;
        effective_request = inputs.request.clone();
        select_with_tier_fallback(
            params,
            caller,
            deps,
            profile_lookup,
            &request,
            &project_layers,
            project_settings,
            panel_seat,
            shared,
            &mut inputs,
            None,
        )
        .await
    }
    .await;
    if !panel_seat {
        // A panel decides this for all its seats together.
        if let Err(refusal) = &mut result {
            if let Some(not_ready) = readiness::not_ready_instead(refusal, deps) {
                *refusal = not_ready;
            }
        }
    }
    if let (Err(refusal), Some(slot)) = (&mut result, &request.pin_slot) {
        if refusal.code.as_str() == "pin_unavailable" {
            refusal.detail.insert("pin".into(), json!(slot));
        }
    }
    if let Err(refusal) = &result {
        if (effective_request.pin.is_some() || effective_request.pin_slot.is_some())
            && effective_request.pin_fallback != Some(PinFallback::Route)
            // A wait isn't the end of the request.
            && !refusal.detail.contains_key("waiting_for")
            && (matches!(
                refusal.code,
                RefusalCode::NoRoute
                    | RefusalCode::PinUnavailable
                    | RefusalCode::AccountHold
                    | RefusalCode::AuthRequired
            ) || refusal.code.as_str() == "provider_requires_runner_pin")
        {
            // Record the final refusal, not unsuccessful probes of higher tiers.
            // Hard pins bypass scoring, which normally writes the refusal decision.
            let named_by = if panel_seat {
                ChosenBy::Panel
            } else if request.pin.is_some() || request.pin_slot.is_some() {
                ChosenBy::Request
            } else {
                ChosenBy::Settings
            };
            record_pinned_refusal(&effective_request, refusal, named_by, caller, deps);
        }
    }
    result
}

async fn select_with_tier_fallback(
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
struct TierTrace {
    project_settings: Option<cortexkit_role_routing::select::ProjectSettings>,
    attempts: Vec<Value>,
    rejections: Vec<Value>,
    affinity: bool,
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

/// The recorded requirements of a refused classification request.
fn classification_requirements(asked: &impl serde::Serialize, request: &SelectRequest) -> String {
    let mut recorded = json!(asked);
    striatum_store::mark_asked_difficulty(&mut recorded, request.requirements.questions);
    recorded.to_string()
}

fn record_pinned_refusal(
    request: &SelectRequest,
    refusal: &Refusal,
    named_by: ChosenBy,
    caller: &Caller,
    deps: &Deps<'_>,
) {
    let mut recorded_refusal = refusal.clone();
    // Recorded decisions may be replayed by a version that never sent causes.
    recorded_refusal.detail.remove("causes");
    let decision = striatum_core::route_state_store::DecisionInput {
        decision_kind: "single".into(),
        consumer: Some(request.consumer.clone()),
        target_agent: request.consumer.clone(),
        task_id: request.task_ref.clone(),
        harness: request.harness.clone(),
        project_id: caller.scope.as_ref().and_then(|scope| scope.project_id.clone()),
        workdir: caller.scope.as_ref().and_then(|scope| scope.workdir.clone()),
        requirements_json: if super::classifier::matches_consumer(&request.consumer) {
            classification_requirements(&request.requirements, request)
        } else {
            serde_json::to_string(&request.requirements).unwrap()
        },
        score_json: "{}".into(),
        rejected_json: refusal.detail.get("rejected").cloned().unwrap_or_else(|| json!([])).to_string(),
        explanation_json: Some(json!({
            "failureReason": refusal.detail.get("reason").and_then(Value::as_str).unwrap_or(refusal.code.as_str()),
            "refusal": recorded_refusal,
            "pin": request.pin,
            "correlation_id": request.correlation_id,
        }).to_string()),
        model_chosen_by: Some(named_by),
        anchor_version: operator_config(deps).scoring_anchor_version(),
        ..Default::default()
    };
    if let Err(error) =
        deps.store
            .record_decision_with_task_ref(&decision, None, None, request.task_ref.as_deref())
    {
        crate::warn_operator(format!("routing refused a pinned route.select for {} (task {}) and couldn't record the decision: {error}", request.consumer, request.task_ref.as_deref().unwrap_or("-")));
    }
}

/// Catalog/configuration data shared by a tier fallback or all seats of a panel.
/// The account evidence and route state of a live selection are deliberately
/// not retained here: an earlier seat can consume a probe or add an in-flight
/// request. The evaluations of one page change nothing for each other, so they
/// share theirs in `preparations`.
#[derive(Clone)]
pub(super) struct RequestInputs {
    pub(super) live_config: std::sync::Arc<config_overrides::LiveConfig>,
    pub(super) operator_config: std::sync::Arc<config_overrides::LiveConfig>,
    pub(super) project_views: crate::managed_settings::RequestViews,
    pub(super) catalog_snapshot: std::sync::Arc<striatum_store::CatalogFactsSnapshot>,
    fusiform_catalog: Option<std::sync::Arc<crate::fusiform_catalog::CatalogSnapshot>>,
    pub(super) efforts: efforts::Efforts,
    facts: Vec<ModelFact>,
    pub(super) catalog_targets: std::collections::BTreeMap<String, String>,
    policy_memo: std::sync::Arc<config_overrides::SelectionPolicyMemo>,
    captured_consumers: Option<std::sync::Arc<super::consumers::Registry>>,
    /// What the evaluations of one page share. `None` for a live selection.
    preparations: Option<std::sync::Arc<prepared::Preparations>>,
}

impl RequestInputs {
    pub(super) fn read(
        deps: &Deps<'_>,
        evaluation: Option<&Evaluation<'_>>,
    ) -> Result<Self, Refusal> {
        if let Some(view) = evaluation {
            return Ok(view.inputs.clone());
        }
        Self::read_with_config(deps, operator_config(deps), operator_config(deps))
    }

    pub(super) fn read_with_config(
        deps: &Deps<'_>,
        live_config: std::sync::Arc<config_overrides::LiveConfig>,
        operator_config: std::sync::Arc<config_overrides::LiveConfig>,
    ) -> Result<Self, Refusal> {
        let (catalog_snapshot, facts) = deps
            .store
            .get_facts_with_observed_speed_and_generation(now_ms() as f64, live_config.pricing())
            .map_err(store_refusal)?;
        Ok(Self::with_facts(
            deps,
            live_config,
            operator_config,
            catalog_snapshot,
            facts,
        ))
    }

    fn with_facts(
        deps: &Deps<'_>,
        live_config: std::sync::Arc<config_overrides::LiveConfig>,
        operator_config: std::sync::Arc<config_overrides::LiveConfig>,
        catalog_snapshot: std::sync::Arc<striatum_store::CatalogFactsSnapshot>,
        mut facts: Vec<ModelFact>,
    ) -> Self {
        let (catalog_targets, fusiform_catalog) = deps
            .broca_credentials
            .lock()
            .map(|credentials| {
                credentials.catalog_retirements.overlay(&mut facts);
                (
                    credentials.catalog_targets(&facts),
                    credentials.catalog_snapshot.clone(),
                )
            })
            .unwrap_or_default();
        #[cfg(test)]
        count_input_build(&operator_config, 0);
        Self {
            live_config,
            operator_config,
            project_views: Default::default(),
            efforts: efforts::Efforts {
                models: catalog_snapshot.efforts.clone(),
                ..Default::default()
            },
            catalog_snapshot,
            fusiform_catalog,
            facts,
            catalog_targets,
            policy_memo: Default::default(),
            captured_consumers: None,
            preparations: None,
        }
    }

    pub(super) fn for_page(
        deps: &Deps<'_>,
        config: std::sync::Arc<config_overrides::LiveConfig>,
        consumers: std::sync::Arc<super::consumers::Registry>,
        catalog: std::sync::Arc<striatum_store::CatalogFactsSnapshot>,
        mut facts: Vec<ModelFact>,
    ) -> Self {
        for fact in &mut facts {
            config.pricing().overlay_multipliers(fact);
        }
        let mut inputs = Self::with_facts(deps, config.clone(), config, catalog, facts);
        inputs.captured_consumers = Some(consumers);
        inputs.sharing_preparations()
    }

    /// Let the evaluations that read these inputs share the prices, registries
    /// and account state they start from.
    pub(super) fn sharing_preparations(mut self) -> Self {
        self.preparations = Some(Default::default());
        self
    }

    pub(super) fn consumers(&self) -> std::sync::Arc<super::consumers::Registry> {
        self.captured_consumers
            .clone()
            .unwrap_or_else(|| super::consumers::effective(&self.operator_config))
    }

    fn prepare_for_sweep(
        &self,
        deps: &Deps<'_>,
        sweep: Option<&crate::account_selection::Sweep>,
        purchased_credit_provider: Option<&str>,
    ) -> Result<crate::PreparedSelectionInputs, Refusal> {
        let now = now_ms() as i64;
        let now = sweep.map_or(now, |sweep| sweep.time(now)) as f64;
        // Read after the previous seat's admission, before this seat reserves
        // its own probes. Only the immutable catalog is shared between seats.
        let mut snapshot = match sweep {
            Some(sweep) => sweep.route_snapshot(now),
            None => crate::account_state::published(deps.store, now as i64)
                .and_then(|blocks| blocks.route_state_snapshot(now)),
        }
        .map_err(store_refusal)?;
        let (
            windows,
            available,
            refreshed_at_ms,
            retained_degraded_count,
            last_error,
            restored_from_ms,
        ) = match deps.quota_cache.lock() {
            Ok(cache) => (
                cache.windows.clone(),
                cache.available,
                cache.refreshed_at_ms,
                cache.retained_degraded_since_ms.len(),
                cache.last_error.clone(),
                cache.restored_from_ms,
            ),
            Err(_) => (Vec::new(), false, 0, 0, Some("cache poisoned".into()), None),
        };
        let stale_age_ms = (!windows.is_empty())
            .then(|| crate::stale_quota_age_ms(refreshed_at_ms, now as u64))
            .flatten();
        if stale_age_ms.is_none() {
            let rule = purchased_credit::Rule {
                config: &self.operator_config,
                credentials: deps.broca_credentials,
                listed: purchased_credit_provider,
                view: Default::default(),
            };
            crate::select::merge_live_quota_overlay(
                &mut snapshot,
                &windows,
                &self.facts,
                &self.live_config,
                |entry, capacity| rule.decide(entry, capacity),
            );
        }
        crate::subscription_economics::overlay(
            &mut snapshot,
            &self.facts,
            now as i64,
            self.live_config.pricing(),
        );
        let quota_signal_json = crate::select::quota_signal_json(
            &snapshot,
            &crate::select::QuotaSignalView {
                windows: &windows,
                available,
                refreshed_at_ms,
                retained_degraded_count,
                last_error: last_error.as_deref(),
                restored_from_ms,
                stale_age_ms,
            },
        );
        Ok(crate::PreparedSelectionInputs {
            catalog_snapshot: self.catalog_snapshot.clone(),
            now,
            facts: self.facts.clone(),
            snapshot,
            quota_signal_json,
        })
    }
}

#[cfg(test)]
static INPUT_BUILDS: std::sync::Mutex<std::collections::BTreeMap<usize, [usize; 3]>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

#[cfg(test)]
static EVIDENCE_PASSES: std::sync::Mutex<std::collections::BTreeMap<std::path::PathBuf, usize>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

#[cfg(test)]
pub(super) fn evidence_passes(path: &std::path::Path) -> usize {
    *EVIDENCE_PASSES.lock().unwrap().get(path).unwrap_or(&0)
}

// Routes a refusal checked for an account block it may name, by settings path.
#[cfg(test)]
static ACCOUNT_BLOCK_CHECKS: std::sync::Mutex<
    std::collections::BTreeMap<std::path::PathBuf, usize>,
> = std::sync::Mutex::new(std::collections::BTreeMap::new());

#[cfg(test)]
pub(super) fn account_block_checks(path: &std::path::Path) -> usize {
    *ACCOUNT_BLOCK_CHECKS.lock().unwrap().get(path).unwrap_or(&0)
}

#[cfg(test)]
fn count_input_build(config: &std::sync::Arc<config_overrides::LiveConfig>, stage: usize) {
    INPUT_BUILDS
        .lock()
        .unwrap()
        .entry(std::sync::Arc::as_ptr(config) as usize)
        .or_default()[stage] += 1;
}

#[cfg(test)]
pub(super) fn take_input_builds(harness: &super::conformance_tests::Harness) -> [usize; 3] {
    INPUT_BUILDS
        .lock()
        .unwrap()
        .remove(&(std::sync::Arc::as_ptr(&harness.operator_config()) as usize))
        .unwrap_or_default()
}

/// A single selection owns the probe reservation in this pristine baseline.
/// Every tier attempt clones it before applying tier or sticky-account filters.
struct SelectionInputs {
    request: SelectRequest,
    slot_pin: Option<String>,
    /// The consumer's settings pin, for when the request's own pin falls back.
    fallback_pin: Option<String>,
    project_pin: Option<String>,
    twin_pin_tier: Option<cortexkit_role_routing::service_tier::ServiceTier>,
    workload: Option<efforts::Workload>,
    consumer_pinned: bool,
    now: f64,
    facts: std::sync::Arc<Vec<ModelFact>>,
    snapshot: std::sync::Arc<ModelRouteStateSnapshot>,
    priced: crate::select::PricedSelection,
    common: Option<std::sync::Arc<prepared::Common>>,
    registry: std::sync::Arc<super::runners::Registry>,
    runner_diagnostics: super::runners::TaskRunnerDiagnostics,
    runners: Vec<RunnerPolicy>,
    consumer_policy: crate::config_policy::ConsumerPolicy,
    priced_per_token: bool,
    /// The provider whose model this request names, when the settings list the
    /// request's task for its bought credit.
    purchased_credit_provider: Option<String>,
    /// Accounts that this selection uses beyond their readings, after it found
    /// no model without them.
    opened: account_selection::saved_reset::Opened,
    /// A service level leaves out accounts that can't serve now, before the
    /// choice. Set after every level failed, to look at those accounts as well.
    judges_used_up: bool,
}

fn parse_admitted_request(
    params: &Value,
    caller: &Caller,
    consumers: &super::consumers::Registry,
    evaluation: bool,
) -> Result<SelectRequest, Refusal> {
    let capabilities = super::describe::capabilities();
    let params = crate::tier_settings::without_context(params);
    if capabilities
        .iter()
        .any(|cap| *cap == "consumer_declarations")
    {
        if let Some(consumer) = params.get("consumer").and_then(Value::as_str) {
            let mut defaults = consumers.defaults_for(consumer);
            if defaults.iq.is_some() {
                // A declaration relaxes required IQ only for its admitted callers.
                // Requests without a declared IQ default keep using
                // parse_select_request_serving, so their refusals are unchanged.
                if !evaluation {
                    consumers.admit(consumer, caller)?;
                }
                // Keep explicit workload distinguishable from a declaration.
                defaults.workload = None;
                return parse_select_request_with_defaults(&params, &capabilities, &defaults);
            }
        }
    }
    parse_select_request_serving(&params, &capabilities)
}

struct AdmittedDemand {
    request: SelectRequest,
    workload: Option<efforts::Workload>,
    ladder: Option<Vec<String>>,
    placement: Option<cortexkit_role_routing::placement::Placement>,
}

fn validate_request_members(params: &Value) -> Result<(), Refusal> {
    super::refuse_unknown_members(params, MEMBERS)?;
    // An omitted task_ref is valid, but a present value must be a string.
    // Reject null rather than letting the optional-string parser treat it as omitted.
    if params.get("task_ref").is_some_and(|value| {
        value.as_str().is_none_or(|key| {
            key.is_empty()
                || key.len() > 128
                || !key.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
        })
    }) {
        return Err(Refusal::invalid_request(
            "task_ref",
            "task_ref must be 1-128 bytes of printable ASCII (0x21-0x7E)",
        ));
    }
    Ok(())
}

pub(super) fn early_shape_is_valid(params: &Value) -> bool {
    validate_select_shape(params).is_ok()
        && validate_request_members(params).is_ok()
        && parse_select_request_serving(params, &super::describe::capabilities()).is_ok()
}

fn admitted_demand(
    params: &Value,
    caller: &Caller,
    shared: &RequestInputs,
    consumers: &super::consumers::Registry,
    evaluation: bool,
) -> Result<AdmittedDemand, Refusal> {
    validate_request_members(params)?;
    let operator_config = &shared.operator_config;
    let consumer = parse_admitted_request(params, caller, consumers, evaluation)?.consumer;
    if !evaluation {
        consumers.admit(&consumer, caller)?;
    }
    let declared = super::describe::capabilities()
        .contains(&"consumer_declarations")
        .then(|| consumers.defaults_for(&consumer))
        .unwrap_or_default();
    let kind =
        super::consumers::kind::resolve(declared.kind.as_ref().map(|kind| kind.as_str()), None)?;
    if kind != "llm" {
        let mut refusal = Refusal::no_route(NoRouteReason::NoAvailableModel, None);
        refusal.message = format!("consumer kind {kind} must use route.select_engine");
        return Err(refusal);
    }
    let effective_params = consumers.with_defaults(&consumer, params, operator_config);
    let mut request = parse_admitted_request(&effective_params, caller, consumers, evaluation)?;
    shared.refuse_listed_variants(&request)?;
    let workload = shared.efforts.workload(
        &consumer,
        operator_config,
        request.requirements.workload.as_deref(),
        declared.workload.as_deref(),
    );
    // Validate the marker for every caller, but only enrolled principals may
    // use it to spend the pinned model's subscription reserve.
    if !operator_config.honours_pin_origin(&caller.principal) {
        request.pin_origin = None;
    }
    if request.eligible_routes.as_ref().is_some_and(Vec::is_empty) {
        return Err(Refusal::no_route(NoRouteReason::NoAvailableModel, None));
    }
    Ok(AdmittedDemand {
        request,
        workload,
        ladder: declared.ladder,
        placement: declared.placement,
    })
}

async fn prepare_selection(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    shared: &RequestInputs,
    project_layers: &crate::tier_settings::Layers,
    evaluation: Option<&Evaluation<'_>>,
    live_reply: bool,
) -> Result<SelectionInputs, Refusal> {
    let operator_config = &shared.operator_config;
    let consumers = shared.consumers();
    let AdmittedDemand {
        mut request,
        workload,
        ladder,
        placement: declared_placement,
    } = admitted_demand(params, caller, shared, &consumers, evaluation.is_some()).map_err(
        |refusal| {
            if live_reply {
                crate::causes::selection::task_admission(refusal)
            } else {
                refusal
            }
        },
    )?;
    let consumer = request.consumer.clone();
    use crate::broca_credentials::BillingReadiness;
    let billing =
        crate::broca_credentials::billing_readiness(deps.broca_credentials, BILLING_WAIT).await;
    if billing != BillingReadiness::Loaded {
        // Like every other `routing_not_ready` answer: nothing was chosen or
        // admitted, so the caller may simply ask again in a moment.
        let mut refusal = provider_refusal(
            "routing_not_ready",
            "routing pricing is awaiting its first billing-plane load; retry shortly",
        );
        refusal.detail.insert("retryable".into(), json!(true));
        refusal.detail.insert("retry_after_ms".into(), json!(1000));
        if billing == BillingReadiness::Pending {
            use crate::causes::{self, common};
            causes::attach_to_fields(
                &mut refusal.detail,
                common::single(&common::PRICES_PENDING).as_ref(),
            );
        }
        return Err(refusal);
    }

    // Payment class comes only from the resolved consumer policy, not from the
    // consumer's name.
    let legacy_consumer = select_policy::Consumer::from_id(&consumer);
    // Keep the declared ladder separate from settings policy looked up by
    // consumer name: a settings child belonging to another owner must not
    // inherit it.
    let mut consumer_policy = operator_config.consumer_policy(
        &consumer,
        &crate::config_policy::ConsumerPolicy {
            iq: Some(f64::from(request.requirements.iq)),
            eq: request.requirements.eq.map(f64::from),
            mode: ladder
                .as_ref()
                .map(|_| crate::config_policy::ConsumerMode::Ladder),
            ladder,
            ladder_source: Some(crate::config_policy::ConsumerLadderSource::Declaration),
            ..Default::default()
        },
        &consumers.policies,
    );
    let project_candidates = project_layers.runner_candidates(
        &consumer,
        operator_config,
        consumer_policy.runners.as_deref(),
    );
    // An operator's consumer pin is a hard selection, not a one-route ladder:
    // it bypasses automatic pin-only fences but still uses all pin admission
    // and account checks. Never let a caller's fallback preference replace it.
    let mut operator_pin = consumer_policy.pin.as_ref().map(|pin| {
        pin.variant.as_ref().map_or_else(
            || pin.model.clone(),
            |variant| format!("{}:{variant}", pin.model),
        )
    });
    let consumer_pinned =
        request.pin.is_none() && request.pin_slot.is_none() && operator_pin.is_some();
    if consumer_pinned {
        request.pin = operator_pin.take();
        request.pin_fallback = None;
    }
    // A caller's pin that falls back leaves a request without a pin, and the
    // operator's pin decides those.
    let mut fallback_pin =
        operator_pin.filter(|_| request.pin_fallback == Some(PinFallback::Route));
    speed_twin_pin::resolve_fallback(
        &request,
        &mut fallback_pin,
        &shared.facts,
        &shared.catalog_targets,
    )?;
    let mut slot_pin = request
        .pin_slot
        .as_deref()
        .and_then(|slot| operator_config.select_slot_pin(slot));
    let mut project_pin = request
        .settings
        .as_ref()
        .is_none_or(|settings| settings.project_id.is_some())
        .then(|| {
            caller
                .scope
                .as_ref()?
                .project_id
                .as_deref()
                .and_then(|project| operator_config.project_pin(project, &consumer))
                .map(str::to_owned)
        })
        .flatten();
    // A project-level speed-twin pin sets the tier only without a request,
    // slot, or consumer pin. Trying a project pin as a fallback does not
    // change the service tier used to admit the higher-priority pin.
    let settings_pin = if request.pin.is_none() && request.pin_slot.is_none() {
        &mut project_pin
    } else {
        &mut slot_pin
    };
    let twin_pin_tier = speed_twin_pin::resolve(
        &mut request,
        settings_pin,
        &shared.facts,
        &shared.catalog_targets,
    )?;
    let priced_per_token = select_policy::priced_per_token(&consumer_policy, legacy_consumer);
    // The settings can list the tasks that may spend a provider's bought credit.
    // The list is for requests that name one of its models, never for others.
    let purchased_credit_provider = [&request.pin, &slot_pin, &project_pin]
        .into_iter()
        .flatten()
        .next()
        .and_then(|pin| pin.split_once('/'))
        .map(|(provider, _)| provider)
        .filter(|provider| operator_config.purchased_credit_for(provider, &consumer));
    let purchased_credit_provider = purchased_credit_provider.map(str::to_owned);
    let mut start = shared.priced(
        deps,
        evaluation.map(|view| view.accounts),
        priced_per_token,
        purchased_credit_provider.as_deref(),
    )?;
    let now = start.now;
    let facts = start.facts.clone();

    // Runners the caller can send to that reach every tool capability tag the
    // work lists. Tags are matched; a tool provider's module name is not.
    let tags = request
        .requirements
        .tool_capabilities
        .clone()
        .unwrap_or_default();
    let classifier = super::classifier::matches_consumer(&consumer);
    // A snapshot, so that nobody waits for the logins while the runners' reach is
    // worked out.
    let credentials = deps
        .broca_credentials
        .lock()
        .map(|credentials| credentials.snapshot());
    let placement = if declared_placement.is_some() {
        let credentials = credentials.as_ref().map_err(store_refusal)?;
        super::consumers::declared::placement_module(
            declared_placement.as_ref(),
            caller,
            request.runners.as_deref(),
            |module| credentials.runner_declarations.contains_key(module),
        )
        .or_else(|refusal| {
            // A settings client is not the eventual caller. Any enabled
            // runner could ask for this task; an explicit runner filter still applies.
            if evaluation.is_some() && refusal.detail["reason"] == "caller_runner_unresolved" {
                Ok(None)
            } else {
                Err(refusal)
            }
        })
    } else {
        Ok(None)
    };
    let global = operator_config.v1_runners();
    let enrolled = credentials.as_ref().map_or_else(
        |_| global.clone(),
        |credentials| super::runners::enrollment::enrolled(&global, credentials),
    );
    let runner_diagnostics = super::runners::TaskRunnerDiagnostics::prepare(
        &consumer,
        caller.stamped_project(),
        placement.as_ref().ok().and_then(|module| module.as_deref()),
        &mut consumer_policy,
        project_candidates,
        &enrolled,
    );
    let placement = placement.map_err(|refusal| {
        if refusal.detail.get("reason").and_then(Value::as_str) == Some("harness_unavailable") {
            runner_diagnostics.attach(refusal, &request, &Default::default(), "declared_placement")
        } else {
            refusal
        }
    })?;
    let registry = credentials
        .map(|credentials| {
            if classifier {
                if evaluation.is_some() {
                    return super::runners::Registry::classifier_for_preview(
                        &consumers,
                        &consumer,
                        operator_config,
                        &consumer_policy,
                        &credentials,
                        &facts,
                        now as u64,
                    )
                    .into();
                }
                return caller
                    .attested_module()
                    .filter(|_| caller.binding_is_current())
                    .map(|module| {
                        super::runners::Registry::classifier_for_consumer(
                            module,
                            operator_config,
                            &consumer_policy,
                            &credentials,
                            &facts,
                            now as u64,
                        )
                    })
                    .unwrap_or_default()
                    .into();
            }
            shared.task_registry(
                &start,
                &credentials,
                &consumer_policy,
                now as u64,
                request.harness.as_deref(),
                &request.requirements,
            )
        })
        .unwrap_or_default();
    let unavailable = |runners: &[RunnerPolicy], filter| {
        let refusal = runner_diagnostics.attach(
            registry.task_harness_unavailable(&request, runners),
            &request,
            &registry,
            filter,
        );
        choose::with_live_cause(
            live_reply,
            refusal,
            &crate::causes::selection::RUNNER_UNAVAILABLE,
        )
    };
    let runners: Vec<RunnerPolicy> = registry
        .task_policies()
        .into_iter()
        .filter(|runner| {
            consumer_policy
                .runner
                .as_ref()
                .is_none_or(|module| module == &runner.module)
        })
        .collect();
    if runners.is_empty() {
        return Err(if let Some(harness) = &request.harness {
            let mut refusal = unavailable(&runners, "session_start");
            refusal.message = format!("no session-starting runner declares harness {harness}");
            refusal
        } else if request.requirements.harness_capabilities.is_some()
            || (consumer_policy.runners.is_some() && consumer_policy.runner.is_none())
        {
            unavailable(&runners, "session_start")
        } else {
            Refusal::no_route(NoRouteReason::NoAvailableModel, None)
        });
    }
    let runners: Vec<RunnerPolicy> = runners
        .into_iter()
        .filter(|policy| {
            registry.get(policy).is_some_and(|runner| {
                super::runners::placements::usable(policy, runner.wire_declaration())
            })
        })
        .collect();
    if runners.is_empty() {
        return Err(unavailable(&runners, "settings_harness"));
    }
    // Declarations narrow the configured placements before any caller filters.
    let runners: Vec<RunnerPolicy> = runners
        .into_iter()
        .filter(|runner| {
            placement
                .as_ref()
                .is_none_or(|module| module == &runner.module)
        })
        .collect();
    if runners.is_empty() && placement.is_some() {
        return Err(unavailable(&runners, "declared_placement"));
    }
    let runners: Vec<RunnerPolicy> = runners
        .into_iter()
        .filter(|runner| {
            request
                .runners
                .as_ref()
                .is_none_or(|listed| listed.contains(&runner.module))
        })
        .filter(|runner| {
            request.harness.as_deref().is_none_or(|harness| {
                runner
                    .harness
                    .as_deref()
                    .is_none_or(|entry| entry == harness)
                    && registry.get(runner).is_some_and(|runner| {
                        runner.harnesses.iter().any(|hosted| hosted == harness)
                    })
            })
        })
        .collect();
    if runners.is_empty() {
        let mut refusal = unavailable(&runners, "request_harness");
        if let Some(harness) = &request.harness {
            refusal.message = format!("no session-starting runner declares harness {harness}");
        }
        return Err(refusal);
    }
    let hosts_task = |policy: &RunnerPolicy| {
        registry
            .get(policy)
            .is_some_and(|runner| runner.hosts_task(&request.requirements))
    };
    if !runners.iter().any(&hosts_task) {
        return Err(unavailable(&runners, "task_admission"));
    }
    let runners: Vec<RunnerPolicy> = runners
        .into_iter()
        .filter(hosts_task)
        .filter(|runner| {
            tags.iter()
                .all(|tag| runner.tool_capabilities.contains(tag))
        })
        .collect();
    if runners.is_empty() {
        let refusal = Refusal::no_route(NoRouteReason::MissingCapability, None);
        return Err(choose::with_live_cause(
            live_reply,
            refusal,
            &crate::causes::selection::RUNNER_UNAVAILABLE,
        ));
    }
    if let Some(classes) = start
        .priced
        .classes
        .as_mut()
        .filter(|_| evaluation.is_none())
    {
        let keyless_models = keyless::models_without_logins(&facts, &registry, &runners);
        classes
            .reserve_selection_probes_where(deps.store, deps.broca_credentials, |fact| {
                !keyless_models.contains(&(fact.provider_id.as_str(), fact.model_id.as_str()))
            })
            .map_err(store_refusal)?;
    }
    #[cfg(test)]
    count_input_build(&shared.operator_config, 1);
    Ok(SelectionInputs {
        request,
        slot_pin,
        fallback_pin,
        project_pin,
        twin_pin_tier,
        workload,
        consumer_pinned,
        now,
        facts,
        snapshot: start.snapshot,
        priced: start.priced,
        common: start.common,
        registry,
        runner_diagnostics,
        runners,
        consumer_policy,
        priced_per_token,
        purchased_credit_provider,
        opened: Default::default(),
        judges_used_up: false,
    })
}

enum SelectionAttempt {
    Selected(Value),
    ProbeLost(i64),
    /// A capped request can't take this route at its final price.
    PriceRefused(String, price_answer::PriceRefusal),
    /// Try once more with these accounts open.
    Opened(account_selection::saved_reset::Opened),
}

async fn select_at_tier(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    profile_lookup: &ProfileLookup,
    service_tier: Option<cortexkit_role_routing::service_tier::ServiceTier>,
    own_login: OwnLogin<'_>,
    tier_trace: &mut TierTrace,
    tier_settings: &crate::tier_settings::Layers,
    panel_seat: bool,
    evaluation: Option<&Evaluation<'_>>,
    shared: &RequestInputs,
    inputs: &mut SelectionInputs,
) -> Result<Value, Refusal> {
    // A lost binding means another decision already owns this credential's
    // recovery probe. The retry records that owner's probe as held until its
    // deadline, and a held probe makes the credential ineligible for the rest
    // of this request, so each retry has one fewer candidate and the loop ends
    // on its own. The cap is a backstop: if a hold ever failed to exclude its
    // credential, the request answers the timed wait instead of spinning.
    const MAX_LOST_PROBE_RETRIES: usize = 16;
    let mut lost_until: Option<i64> = None;
    let mut lost = 0;
    let mut unpriceable = price_answer::Unpriceable::new();
    loop {
        // A tier attempt carries the scoring and account snapshots across
        // awaits. Keep that state off the stack of the callers that poll it.
        match Box::pin(select_at_tier_attempt(
            params,
            caller,
            deps,
            profile_lookup,
            service_tier,
            own_login,
            tier_trace,
            tier_settings,
            panel_seat,
            evaluation,
            shared,
            inputs,
            &unpriceable,
        ))
        .await
        {
            Ok(SelectionAttempt::Selected(answer)) => return Ok(answer),
            Ok(SelectionAttempt::PriceRefused(route, refused)) => {
                // Each quote retry excludes one candidate from this tier. Fail
                // closed if an ordering path returns an excluded route again.
                if unpriceable.insert(route, refused).is_some() {
                    return Err(refused.refusal());
                }
            }
            Ok(SelectionAttempt::Opened(opened)) => inputs.opened = opened,
            Ok(SelectionAttempt::ProbeLost(until)) => {
                lost_until = Some(lost_until.map_or(until, |prior| prior.min(until)));
                lost += 1;
                if lost >= MAX_LOST_PROBE_RETRIES {
                    return Err(account_limit_refusal(
                        inputs.request.pin.as_deref(),
                        lost_until,
                    ));
                }
            }
            Err(refusal) => {
                if let Some(until) = lost_until.filter(|_| {
                    matches!(
                        refusal.code,
                        RefusalCode::NoRoute | RefusalCode::PinUnavailable
                    )
                }) {
                    return Err(account_limit_refusal(
                        inputs.request.pin.as_deref(),
                        Some(until),
                    ));
                }
                return Err(refusal);
            }
        }
    }
}

async fn select_at_tier_attempt(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    profile_lookup: &ProfileLookup,
    service_tier: Option<cortexkit_role_routing::service_tier::ServiceTier>,
    own_login: OwnLogin<'_>,
    tier_trace: &mut TierTrace,
    tier_settings: &crate::tier_settings::Layers,
    panel_seat: bool,
    evaluation: Option<&Evaluation<'_>>,
    shared: &RequestInputs,
    inputs: &mut SelectionInputs,
    unpriceable: &price_answer::Unpriceable,
) -> Result<SelectionAttempt, Refusal> {
    #[cfg(test)]
    count_input_build(&shared.operator_config, 2);
    tier_trace.rejections.clear();
    let live_config = &shared.live_config;
    let operator_config = &shared.operator_config;
    let catalog_targets = &shared.catalog_targets;
    let sources = SelectionPolicySources {
        live_config,
        operator_config,
        operator_config_path: deps.settings.path(),
        catalog_targets,
    };
    let shares_attempt =
        panel_seat && evaluation.is_some() && service_tier.is_none() && unpriceable.is_empty();
    let common = inputs.common.clone().filter(|_| shares_attempt);
    let mut prepare = || {
        #[cfg(test)]
        if panel_seat && evaluation.is_some() {
            prepared::count_page_build(&shared.operator_config, 2);
        }
        attempt::prepare(
            params,
            caller,
            deps,
            service_tier,
            own_login,
            tier_trace,
            tier_settings,
            evaluation,
            shared,
            inputs,
            unpriceable,
        )
    };
    let mut attempt = match common {
        Some(common) => common.seat_attempt(params, prepare)?,
        None => std::sync::Arc::new(prepare()?),
    };
    let request = &inputs.request;
    let consumer = request.consumer.clone();
    let consumer_policy = &inputs.consumer_policy;
    let operator_policy = operator_config.operator_policy_ref();
    let priced_per_token = inputs.priced_per_token;
    let now = inputs.now;
    let registry = &*inputs.registry;
    let runners = &inputs.runners;
    let classifier = super::classifier::matches_consumer(&consumer);
    let tier_consumer = tier_consumer(params, request);
    let requirements = &request.requirements;
    let vision = requirements
        .modalities
        .as_deref()
        .unwrap_or_default()
        .contains(&Modality::Image);
    let Attempt {
        facts,
        snapshot,
        priced,
        configured_tiers,
        keyless_routes,
        free_routes,
        other_harness_routes,
        statically_available,
        available,
        usable,
        rejections,
        runtime_unavailable,
        account_blocks,
        subscription_keys,
        key_plan_covered,
        paid_over_cap,
    } = &*attempt;
    let at_tier = attempt::AtTier::new(
        registry,
        &inputs.facts,
        priced.classes.as_ref(),
        service_tier,
        configured_tiers,
    );
    let runs = |runner: &RunnerPolicy, route_key: &str, capacity_key: &str| {
        at_tier.runs(runner, route_key, capacity_key)
    };

    // Operator score targets allow fractions; keep them in the internal demand
    // rather than sending them through the integer-only request validator.
    let operator_demand =
        operator_config.consumer_policy(&consumer, &Default::default(), &Default::default());
    let demand_for = |iq: f64, eq: Option<f64>| {
        if classifier {
            // Decision models are ordered before the scorer sees them. It only
            // admits them, at no demand; `asked` keeps the real one.
            return ModelRequirements { iq: 0.0, eq: 0.0 };
        }
        ModelRequirements {
            iq: operator_demand.iq.unwrap_or(iq),
            eq: operator_demand
                .eq
                .or(eq)
                .unwrap_or_else(|| f64::from(requirements.eq.unwrap_or(0))),
        }
    };
    let demand = demand_for(
        evaluation.map_or(f64::from(requirements.iq), |view| view.iq),
        evaluation.and_then(|view| view.eq),
    );
    let asked = classifier.then(|| ModelRequirements {
        iq: f64::from(requirements.iq),
        eq: f64::from(requirements.eq.unwrap_or(0)),
    });
    let required_capabilities = if classifier {
        Some(RequiredCapabilities {
            vision: None,
            min_context: Some(0.0),
        })
    } else {
        match (vision, requirements.context_window) {
            // A task query asks for many demands, zero among them, so it always
            // states the zero context floor below, which rejects no route.
            (false, None)
                if (demand.iq > 0.0 || demand.eq > 0.0)
                    && evaluation.is_none_or(|view| view.task.is_none()) =>
            {
                None
            }
            // The scorer refuses an all-zero demand that names no capability; a
            // zero context floor states "no demand" without adding a constraint.
            (vision, context) => Some(RequiredCapabilities {
                vision: vision.then_some(true),
                min_context: Some(context.map_or(0.0, |floor| floor as f64)),
            }),
        }
    };
    // An entry with a bare provider id covers every route of that provider, so
    // `exclude_providers` joins the request's route-key exclusions in the one
    // list every selection path reads.
    let exclude: Vec<RequestEntry> = [&request.exclude, &request.exclude_providers]
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.as_str().into())
        .collect();
    let consumer_exclude = operator_config.consumer_exclusions(&consumer);
    let consumer_routing_policy = operator_config.routing_policy_for(&consumer);
    let operator_exclude = &consumer_routing_policy.input.exclude;
    let slots = request.concurrency_slots.as_ref().map(|slots| {
        ConcurrencySlots::new(slots.iter().map(|slot| ConcurrencySlotState {
            key: slot.key.clone(),
            running: u32::try_from(slot.running).unwrap_or(u32::MAX),
            limit: u32::try_from(slot.limit).unwrap_or(u32::MAX),
            queued: u32::try_from(slot.queued.unwrap_or(0)).unwrap_or(u32::MAX),
        }))
    });
    let caller_exclusions = || {
        ExclusionSpecs::parse(
            striatum_core::provider_model_spec::ExclusionPolicy::caller_only(&exclude),
        )
    };
    // Whether the settings, the request and the catalog let the task use a
    // decision model. A route or account that is blocked for now still counts.
    let classifier_usable = |exclusions: &ExclusionSpecs, fact: &ModelFact| {
        let route = fact_route_keys(fact);
        let key = &route.route_key;
        !fact.decommissioned
            && !fact.is_deprecated_upstream()
            && fact.mode_of.is_none()
            && exclusions.source_for(key, &route.capacity_key).is_none()
            && !rejections.contains_key(key)
            && operator_config.route_allowed_on_plane(
                &consumer,
                key,
                consumer_policy.operator_order_names(&route),
                RouteCost::of(fact, free_routes.contains(key)),
                key_plan_covered.contains(key),
            )
            && !snapshot
                .by_route
                .get(key)
                .is_some_and(|state| state.statically_routable == Some(false))
    };
    let classifier_routes = classifier.then(|| {
        // A model that the settings don't allow stays in the order: the scorer
        // refuses it, and a refused request names it with its reason.
        let reachable: Vec<_> = facts
            .iter()
            .filter(|fact| available.contains(&fact_route_key(fact)))
            .collect();
        let ladder = consumer_policy.ladder.clone().unwrap_or_default();
        // Only policy- and requirement-eligible grades set the threshold.
        // A temporary route or key block must not lower the required grade.
        let exclusions = caller_exclusions();
        let credentials = deps.broca_credentials.lock().ok();
        super::classifier::OrderableRoutes::new(credentials.as_deref(), reachable, ladder, |fact| {
            !fact.named_only && classifier_usable(&exclusions, fact)
        })
    });
    let classifier_order = classifier_routes
        .as_ref()
        .map(|routes| routes.at(f64::from(requirements.iq)));
    let recoverable = |order: Option<&super::classifier::RankedRoutes>| {
        facts
            .iter()
            .map(fact_route_keys)
            .filter(|route| available.contains(&route.route_key))
            .filter(|route| {
                order.is_none_or(|order| {
                    order.permits_recovery(&route.route_key, &route.capacity_key)
                })
            })
            .map(|route| route.route_key)
            .filter(|key| {
                consumer_policy.mode != Some(crate::config_policy::ConsumerMode::Ladder)
                    || consumer_policy.ladder.iter().flatten().any(|entry| {
                        work_model_pin::parse_pin(entry, facts)
                            .is_some_and(|route| route.route_key() == *key)
                    })
            })
            .collect::<HashSet<String>>()
    };
    let recovery_available = recoverable(classifier_order.as_ref());
    let ledger_pin = request
        .pin
        .as_deref()
        .or(inputs.slot_pin.as_deref())
        .filter(|_| request.pin_fallback != Some(PinFallback::Route))
        .map(|pin| crate::select_concurrency::pin_capacity(pin, facts));
    let concurrency = crate::select_concurrency::capture_with_snapshot(
        deps.store,
        priced.classes.as_ref(),
        facts,
        priced_per_token,
        now as i64,
        evaluation.map(|view| view.accounts.initial.as_ref()),
        |fact| {
            !keyless_routes.contains(&fact_route_key(fact))
                && crate::select_concurrency::considered(fact, available, ledger_pin.as_deref())
                && request.eligible_routes.as_ref().is_none_or(|routes| {
                    routes.iter().any(|route| {
                        route.provider == fact.provider_id && route.model == fact.model_id
                    })
                })
        },
    )
    .map_err(store_refusal)?;
    let use_concurrency = std::cell::Cell::new(!concurrency.full_routes.is_empty());
    let live_effort_diagnostics = std::sync::Mutex::new(efforts::Diagnostics::default());
    let project_pin = inputs.project_pin.as_deref();
    let previous = match &request.affinity {
        Some(key) => deps
            .store
            .v1_affinity_decision(&caller.principal, &consumer, key)
            .map_err(store_refusal)?,
        None => None,
    };
    let continuing = previous
        .as_ref()
        .filter(|previous| {
            request.eligible_routes.as_ref().is_none_or(|routes| {
                routes.contains(&RouteRef {
                    provider: previous.provider.clone(),
                    model: previous.model.clone(),
                    variant: previous.variant.clone(),
                })
            })
        })
        .map(|previous| format!("{}/{}", previous.provider, previous.model));
    let runs: &RunsRoute<'_> = &runs;
    let selection = Selection {
        request,
        consumer_policy,
        consumer_pinned: inputs.consumer_pinned,
        slot_pin: inputs.slot_pin.as_deref(),
        fallback_pin: inputs.fallback_pin.as_deref(),
        project_pin,
        continuing,
        available,
        usable,
        unpriceable,
        other_harness_routes,
        statically_available,
        registry,
        runner_diagnostics: &inputs.runner_diagnostics,
        runners,
        runs,
        private_accounts: evaluation
            .filter(|view| view.task.is_some() || view.accounts.assumes_limits())
            .map(|view| view.accounts.state()),
        preview: None,
        live_reply: !panel_seat && evaluation.is_none(),
        efforts: &shared.efforts,
        workload: inputs.workload,
        effort_diagnostics: evaluation
            .map_or(&live_effort_diagnostics, |view| &view.effort_diagnostics),
        marks_lifted: Default::default(),
        without_paid: Default::default(),
        panel_seat,
        opened: (evaluation.is_none()
            && !panel_seat
            && (service_tier.is_none() || inputs.judges_used_up))
            .then_some(&inputs.opened),
        policy_memo: &shared.policy_memo,
        concurrency: &concurrency,
        use_concurrency: &use_concurrency,
        eligible_routes: request.eligible_routes.as_deref(),
        classifier_order,
        operator_ladder: consumer_policy
            .ladder
            .as_deref()
            .filter(|_| consumer_policy.operator_ladder()),
        prefer_prompt_cache: request.prefer_prompt_cache.unwrap_or(false),
        consumer: &consumer,
        priced_per_token,
        demand,
        asked,
        profile_lookup,
        task_ref: request.task_ref.as_deref(),
        required_capabilities,
        facts,
        snapshot,
        exclude: &exclude,
        operator_exclude,
        consumer_exclude: &consumer_exclude,
        subscription_keys,
        key_plan_covered,
        rejections,
        runtime_unavailable,
        recovery_available,
        account_blocks,
        routing_config: &priced.routing_config,
        slots: slots.as_ref(),
        min_band: live_config.min_band(),
        providers_without_prompt_cache: live_config.providers_without_prompt_cache(),
        deps,
        sources: &sources,
        reasoning: shared.catalog_snapshot.reasoning.as_deref(),
        account_flags: live_config.account_flags(),
        classes: priced.classes.as_ref(),
        keyless_routes,
        free_routes,
        scope: caller.scope.clone(),
        now,
        hold_ok: params
            .get("hold_ok")
            .and_then(Value::as_bool)
            .unwrap_or(true),
        hold_wait_max_s: params.get("hold_wait_max_s").and_then(Value::as_u64),
        conversation_key: request.affinity.as_deref().unwrap_or("select"),
    };

    if let Some(query) = evaluation.and_then(|view| view.task) {
        // Every demand reuses the state prepared above. Only what a demand
        // changes is set again before each choice.
        let exclusions = caller_exclusions();
        let classifier_recoverable = |order: &_| recoverable(Some(order));
        let usable = |fact: &ModelFact| classifier_usable(&exclusions, fact);
        let decisions = classifier_routes
            .as_ref()
            .map(|routes| preview::DecisionModels {
                routes,
                recoverable: &classifier_recoverable,
                usable: &usable,
                prepared: Default::default(),
            });
        query.answer(selection, demand_for, decisions);
        return Ok(SelectionAttempt::Selected(Value::Null));
    }

    // route.select_panel pins each member to an already ranked route; it never
    // reads the quality bar, adequate routes, or exclusions from this scorer.
    // Ordinary route.what_if model previews still return all three diagnostics.
    let record_evidence = |view: &Evaluation<'_>| {
        let mut evidence = view.evidence.lock().unwrap();
        *evidence = Default::default();
        let scoring = Some(&mut evidence.scoring);
        let _ = selection.score_candidates_evaluated(usable, false, None, None, scoring);
        evidence.annotate(
            &operator_config,
            &consumer,
            facts,
            keyless_routes,
            free_routes,
            key_plan_covered,
        );
    };
    if let Some(view) = evaluation.filter(|_| !panel_seat) {
        record_evidence(view);
    }

    let decided = selection.decide(
        // The refusal of the last service level is recorded already.
        (evaluation.is_none() && !inputs.judges_used_up).then_some(&priced.provenance),
    );
    if let Some(view) = evaluation.filter(|_| {
        !panel_seat
            && (selection.marks_lifted.get() != MarksLifted::None || selection.without_paid.get())
    }) {
        // Show the candidates that this answer was chosen from.
        record_evidence(view);
    }
    let Decided {
        mut selected,
        basis,
        explicit_variant,
        request_pin,
        pin_reason,
        pin_outcome,
        respects_keep_free,
    } = match decided {
        Ok(decided) => decided,
        Err(choose::Undecided::Instead(saved_reset::Instead::Open(opened))) => {
            if service_tier.is_none() {
                inputs.priced.classes = attempt::take_classes(&mut attempt);
            }
            return Ok(SelectionAttempt::Opened(opened));
        }
        Err(failure) => {
            return Err(price_answer::name_cap(
                selection.refusal(failure),
                *paid_over_cap,
            ))
        }
    };
    if consumer_policy.operator_ladder() {
        selection.check_ladder_variant(&selected, explicit_variant.as_deref())?;
    }
    let (catalog_choice, selected_fact) =
        selection.catalog_choice(&selected, basis, explicit_variant.as_deref());
    catalog_choice.apply_selection(&mut selected);
    price_answer::record_rejections(&mut selected.rejected, unpriceable);
    let chosen_tier = service_tier.or_else(|| {
        configured_tiers
            .get(&format!(
                "{}/{}",
                selected.model.provider_id, selected.model.model_id
            ))
            .copied()
    });
    let quote = |tier| {
        price_answer::for_selection(
            &selected,
            &inputs.facts,
            priced.classes.as_ref(),
            live_config,
            priced_per_token,
            request,
            selection.asked_demand().iq,
            tier,
            profile_lookup,
        )
    };
    let required_price =
        if evaluation.is_none() && !panel_seat && requirements.max_cost_usd.is_some() {
            match price_answer::Quote::for_capped(quote(chosen_tier), requirements) {
                Ok(price) => Some(price),
                Err(refused) => {
                    // Do not record or bind a decision the caller cannot send. Put
                    // back the account view taken for this attempt before retrying.
                    if service_tier.is_none() {
                        inputs.priced.classes = attempt::take_classes(&mut attempt);
                    }
                    return Ok(SelectionAttempt::PriceRefused(selected.route_key, refused));
                }
            }
        } else {
            None
        };

    let (runner, keyless) = selection
        .runner(&selected.route_key, &selected.capacity_key)
        .ok_or_else(|| Refusal::no_route(NoRouteReason::NoAvailableModel, None))?;

    if evaluation.is_some() {
        let mut preview = json!({
            "route": selected.route_key,
            "variant": selected.prompt_params.variant,
            "cost_usd": selected.score.objective.task_pricing.as_ref().filter(|price| price.price_unit == "task").and_then(|price| price.final_cost_usd),
        });
        catalog_choice.append_to(&mut preview);
        if !panel_seat {
            preview["billing"] = super::what_if::pick_billing(selected_fact, &selected, keyless);
        }
        if selected
            .explanation
            .iter()
            .any(|line| line == PINNED_KEEP_FREE_EXPLANATION)
        {
            preview["explanation"] = json!(PINNED_KEEP_FREE_EXPLANATION);
        }
        if panel_seat {
            let route = RouteRef {
                provider: selected.model.provider_id.clone(),
                model: selected.model.model_id.clone(),
                variant: selected.prompt_params.variant.clone(),
            };
            let fact = facts
                .iter()
                .filter(|fact| fact.provider_id == route.provider && fact.model_id == route.model)
                .min_by_key(|fact| u8::from(fact.variant != route.variant));
            let mut runner_ref = RunnerRef::new(runner.module.clone(), route.clone());
            // An estimate can describe the pool but cannot acquire a key or
            // promise a credential. The actual selection owns that reservation.
            if !keyless
                && key_pool::is_pool_provider(&catalog_targets, &route.provider)
                && !fact.is_some_and(|fact| {
                    fact.billing_plane
                        .as_ref()
                        .is_some_and(|plane| plane.auth_method == "gateway")
                })
            {
                runner_ref = runner_ref.with_auth(RunnerAuth {
                    pool: Some(route.provider.clone()),
                    credential_id: None,
                });
            }
            if let Some(harness) = registry.get(runner).and_then(|runner| {
                runner.harness_for_route(
                    request.harness.as_deref(),
                    &selected.route_key,
                    &selected.capacity_key,
                )
            }) {
                runner_ref = runner_ref.with_harness(harness);
            }
            let explanation = clamp_sentence(format!(
                "{} on {} for consumer {consumer}, chosen by {}.",
                route.pin(),
                runner.module,
                basis.as_str()
            ));
            let mut selection = cortexkit_role_routing::panel::PanelEstimateSelection::new(
                route,
                runner_ref,
                fact.and_then(|fact| fact.context_window)
                    .map_or(0, |window| window as u64),
                fact.and_then(|fact| fact.max_output_tokens).unwrap_or(0),
                now_ms() + DECISION_TTL_MS,
                explanation,
            );
            selection.service_tier_chosen = service_tier.map(|tier| tier.as_str().to_owned());
            selection.price = quote(service_tier).map(|quote| quote.price);
            selection.detail = (request.detail == Some(true)).then(|| json!({
                "basis": basis.as_str(), "explanation": selected.explanation,
                "rejected": selected.rejected, "score": selected.score, "reasoning": catalog_choice,
            }));
            selection.project_settings = tier_trace.project_settings.clone();
            preview["selection"] = serde_json::to_value(selection).map_err(store_refusal)?;
        }
        return Ok(SelectionAttempt::Selected(preview));
    }

    // Record the decision in the ledger every selection writes, then bind it.
    let mut decision = crate::decision_input_for(
        &consumer,
        &selection.asked_demand(),
        Some(&selected),
        None,
        &crate::SelectParams {
            scope: caller.scope.clone(),
            ..crate::SelectParams::for_record()
        },
        Some(&priced.provenance),
        Some(&crate::policy_sources_line(&operator_policy)),
    );
    decision.consumer = Some(consumer.clone());
    let chosen_by = basis.chosen_by(panel_seat);
    decision.model_chosen_by = Some(chosen_by);
    // Selection chooses the route; account_for enforces its hold. Preserve the
    // effective wait cap so later policy edits cannot widen this decision.
    let max_hold_s = operator_config
        .allocator_policy_ref(&selected.model.provider_id)
        .max_hold_s;
    let hold_cap = request
        .hold_wait_max_s
        .unwrap_or(account_selection::DEFAULT_HOLD_WAIT_S)
        .min(max_hold_s);
    let mut input: Value =
        serde_json::from_str(&decision.requirements_json).map_err(store_refusal)?;
    if classifier {
        striatum_store::mark_asked_difficulty(&mut input, requirements.questions);
    }
    catalog_choice.append_to(&mut input);
    let workload_exclusions: Vec<_> = live_effort_diagnostics
        .lock()
        .unwrap()
        .exclusions()
        .collect();
    if !workload_exclusions.is_empty() {
        input["workload_exclusions"] = json!(workload_exclusions);
    }
    input["hold_wait_max_s"] = json!(hold_cap);
    if keyless {
        // The bound decision remains keyless even if a later describe changes
        // the harness's login requirement or the runner stops advertising it.
        input["login_not_required"] = json!(true);
    }
    let requested_tier = tier_settings.resolve(
        &operator_config,
        tier_consumer,
        &selected.model.provider_id,
        &selected.model.model_id,
        request.service_tier,
    );
    if let Some(requested) = requested_tier {
        input["service_tier_requested"] = json!(requested);
    }
    if let Some((requested, chosen)) = requested_tier
        .zip(service_tier)
        .filter(|(requested, chosen)| requested > chosen)
    {
        // Keep failed tier probes with the successful decision's input snapshot,
        // so a downgrade does not require reconstructing earlier account state.
        input["service_tier_fallback"] = json!({
            "requested": requested.as_str(),
            "chosen": chosen.as_str(),
            "affinity": tier_trace.affinity,
            "attempts": tier_trace.attempts,
        });
    }
    decision.requirements_json = input.to_string();
    if !keyless {
        decision.allowed_account_class =
            striatum_core::accounts::AllowedAccountClass::from_pay_per_token(priced_per_token);
    }
    let decision_id = striatum_store::new_decision_id();
    decision.decision_id = Some(decision_id.clone());
    let probe_identity = if let Some(classes) = priced.classes.as_ref().filter(|_| !keyless) {
        match classes
            .bind_selected_probe(
                deps.store,
                &selected.model.provider_id,
                &selected.model.model_id,
                priced_per_token,
                &decision_id,
            )
            .map_err(store_refusal)?
        {
            account_selection::ProbeBinding::Bound(identity) => identity,
            account_selection::ProbeBinding::Lost { retry_at } => {
                // Retry the same tier with the lost credential held. Each conflict
                // removes a credential from this request's remaining candidates.
                if let Some(original) = &inputs.priced.classes {
                    original.remember_probe_holds(classes);
                } else {
                    inputs.priced.classes = attempt::take_classes(&mut attempt);
                }
                return Ok(SelectionAttempt::ProbeLost(retry_at));
            }
        }
    } else {
        None
    };
    let service_tier = chosen_tier;
    let now_ms = now_ms();
    let expires_at_ms = now_ms + DECISION_TTL_MS;
    let route = RouteRef {
        provider: selected.model.provider_id.clone(),
        model: selected.model.model_id.clone(),
        variant: selected.prompt_params.variant.clone(),
    };
    let binding = V1Decision {
        decision_id: decision_id.clone(),
        principal: caller.principal.clone(),
        consumer: consumer.clone(),
        allowed_account_class: decision.allowed_account_class,
        project_id: caller
            .scope
            .as_ref()
            .and_then(|scope| scope.project_id.clone()),
        provider: route.provider.clone(),
        model: route.model.clone(),
        variant: route.variant.clone(),
        runner_module: runner.module.clone(),
        affinity: request.affinity.clone(),
        created_at_ms: now_ms as i64,
        expires_at_ms: expires_at_ms as i64,
    };

    let (fact, limits) = context_fit::ContextFit::new(
        live_config.model_limits(),
        tier_settings.model_limits.as_deref(),
        priced.classes.as_ref(),
        &consumer,
        caller,
    )
    .for_answer(facts, &inputs.facts, &route);
    let explanation = clamp_sentence(format!(
        "{} on {} for consumer {consumer}, chosen by {}.",
        route.pin(),
        runner.module,
        basis.as_str()
    ));
    // The runner knows the model under the route's own names: a route is only
    // eligible when the runner lists that provider. That also holds for an API
    // key whose provider borrows its models from another one, such as
    // `openai-platform`; the other name would start the wrong provider.
    let mut runner_ref = RunnerRef::new(runner.module.clone(), route.clone());
    // Gateways borrow catalog rows too, but the runner uses the gateway
    // credential's endpoint directly; they are not API-key pools.
    if !keyless
        && key_pool::is_pool_provider(&catalog_targets, &route.provider)
        && !fact.is_some_and(|fact| {
            fact.billing_plane
                .as_ref()
                .is_some_and(|plane| plane.auth_method == "gateway")
        })
    {
        let runner_admits_keys = registry.get(runner).is_some_and(|runner| {
            runner
                .routed_accounts
                .iter()
                .any(|method| method == "apikey")
        });
        let mut auth = RunnerAuth {
            pool: Some(route.provider.clone()),
            credential_id: None,
        };
        // The account admission owns the lease of a runner that admits keys
        // itself. Select then supplies only the pool hint, so selecting work
        // never counts as a second active run.
        if !runner_admits_keys {
            let allowed_credentials = priced
                .classes
                .as_ref()
                .map(|classes| {
                    let class = classes.class(selected_fact, priced_per_token);
                    // A legacy runner skips account admission and the Spending
                    // Tracker. Do not hand it a plan key that would use bought credit.
                    let withhold_credit = class.subscription
                        || (inputs.purchased_credit_provider.as_deref()
                            != Some(route.provider.as_str())
                            && operator_config.limits_purchased_credit(&route.provider));
                    class
                        .rows
                        .into_iter()
                        .filter(|row| {
                            !withhold_credit
                                || !classes.spends_bought_credit(&row.id, selected_fact)
                        })
                        .map(|row| row.id.clone())
                        .collect()
                })
                .unwrap_or_default();
            let session = format!(
                "v1:{}:{}:{}",
                caller.principal.len(),
                caller.principal,
                request
                    .affinity
                    .as_deref()
                    .or(request.task_ref.as_deref())
                    .unwrap_or(&decision_id),
            );
            #[cfg(test)]
            super::key_pool_tests::before_select_lease(deps.store, &route.provider, now_ms as i64);
            let grant = key_pool::acquire_with_class(
                &key_pool::PoolCtx {
                    config: Some(&super::operator_config(deps)),
                    store: deps.store,
                    credentials: deps.broca_credentials,
                    catalog_targets: &catalog_targets,
                    now_ms: now_ms as i64,
                },
                &route.provider,
                &route.model,
                route.variant.as_deref(),
                &session,
                Some(&allowed_credentials),
            )
            .map_err(|refusal| {
                let pin = match basis {
                    Basis::RequestPin | Basis::ConsumerPin => {
                        request.pin_slot.as_deref().or(request_pin.as_deref())
                    }
                    Basis::ProjectPin => project_pin,
                    _ => None,
                };
                pool_select_refusal(refusal, pin, now as u64)
            })?;
            auth.credential_id = Some(grant.credential_id);
        }
        runner_ref = runner_ref.with_auth(auth);
    }
    if let Some(harness) = registry.get(runner).and_then(|runner| {
        runner.harness_for_route(
            request.harness.as_deref(),
            &selected.route_key,
            &selected.capacity_key,
        )
    }) {
        runner_ref = runner_ref.with_harness(harness);
    }
    let mut answer = SelectAnswer::new(
        decision_id,
        route.clone(),
        runner_ref,
        limits.context_tokens.unwrap_or(0),
        limits.output_tokens.unwrap_or(0),
        expires_at_ms,
        explanation,
    )
    .with_limits(limits);
    if let Some(tier) = service_tier {
        answer = answer.with_service_tier_chosen(tier);
    }
    let price = required_price.or_else(|| quote(service_tier).map(|quote| quote.price));
    let facts = DecisionFacts {
        kind: DecisionKind::Model,
        chosen_by,
        service_tier: service_tier.map(|tier| BoundServiceTier {
            tier: tier.as_str().to_owned(),
            logins: priced
                .classes
                .as_ref()
                .map(|classes| {
                    classes.service_tier_accounts(
                        &selected.model.provider_id,
                        &selected.model.model_id,
                    )
                })
                .unwrap_or_default(),
        }),
        login_not_required: keyless,
        respects_keep_free,
        hold_wait_max_s: Some(hold_cap),
        estimated_task_usd: price
            .as_ref()
            .and_then(|price| price.estimated_task_usd.as_ref())
            .and_then(|cost| cost.as_f64()),
        task: request.task_ref.clone().map(|task_id| TaskAttribution {
            task_id,
            workload: consumer.clone(),
        }),
    };
    if let Some(price) = price {
        answer = answer.with_price(price);
    }
    let mut detail = (request.detail == Some(true)).then(|| {
        json!({
            "basis": basis.as_str(),
            "explanation": selected.explanation,
            "rejected": selected.rejected,
            "score": selected.score,
            "reasoning": catalog_choice,
        })
    });
    // A fell-back answer always says why the pin was skipped, asked or not.
    if let Some(reason) = pin_reason {
        detail.get_or_insert_with(|| json!({}))["pin_reason"] = json!(reason);
    }
    if let Some(detail) = detail {
        answer = answer.with_detail(detail);
    }
    // A panel's policy chose this route. The internal pin fixes the scorer's
    // candidate, but is not an operator/caller pin on the public panel request.
    if !panel_seat {
        if let Some(outcome) = pin_outcome {
            answer = answer.with_pin_outcome(outcome);
        }
    }
    if let Some(status) = &tier_trace.project_settings {
        answer = answer.with_project_settings(status.clone());
    }
    let value = serde_json::to_value(answer)
        .map_err(|error| provider_refusal("internal_error", error.to_string()))?;
    let known_identity = if registry
        .get(runner)
        .is_some_and(|runner| runner.follows_account_choice)
    {
        // The decision stands without the serving identity: an outcome for
        // it is then recorded as for a route with several credentials.
        crate::serving_identity(deps.store, &selected, deps.broca_credentials).unwrap_or_else(
            |error| {
                crate::warn_operator(format!(
                    "[striatum] WARN: v1 decision {} for {} has no remembered serving identity: {error}",
                    binding.decision_id, selected.route_key
                ));
                None
            },
        )
    } else {
        None
    };
    crate::account_writer::v1_record_selection(
        deps.store,
        &SelectionWrite {
            ledger: &decision,
            selected_harness: Some(&runner.module),
            provider_identity: known_identity.as_ref().or(probe_identity.as_ref()),
            binding: &binding,
            facts: &facts,
            answer_json: &value.to_string(),
        },
    )
    .map_err(store_refusal)?;
    Ok(SelectionAttempt::Selected(value))
}

/// The consumer whose tier settings apply to a request.
fn tier_consumer<'a>(params: &'a Value, request: &'a SelectRequest) -> &'a str {
    request
        .settings
        .as_ref()
        .and_then(|settings| settings.tier_consumer.as_deref())
        .or_else(|| params.get("tier_consumer").and_then(Value::as_str))
        .or(request.pin_slot.as_deref())
        .unwrap_or(&request.consumer)
}

fn concurrency_rejected_routes(refusal: &Refusal) -> Vec<String> {
    refusal
        .detail
        .get("rejected")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|route| route["reason"] == "concurrency_full")
        .filter_map(|route| route["routeKey"].as_str().map(str::to_owned))
        .collect()
}

/// Whether a runner can run a route, by its route and capacity keys.
type RunsRoute<'a> = dyn Fn(&RunnerPolicy, &str, &str) -> bool + 'a;

/// The models whose workload marks are lifted, among those that the catalog's
/// publisher marked. See [`Selection::decide`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
enum MarksLifted {
    #[default]
    None,
    /// A pay-per-use key could take the job. Its own marks stay, so that its
    /// strongest models don't raise the quality bar for the plans' models.
    OfPlans,
    /// The request would end without a model.
    All,
}

/// Everything one select's automatic and pinned attempts share.
struct Selection<'a> {
    request: &'a SelectRequest,
    consumer_policy: &'a crate::config_policy::ConsumerPolicy,
    /// The request's pin comes from the consumer's settings.
    consumer_pinned: bool,
    slot_pin: Option<&'a str>,
    /// The consumer's settings pin, for when the request's own pin falls back.
    fallback_pin: Option<&'a str>,
    project_pin: Option<&'a str>,
    /// The model of the conversation this request continues.
    continuing: Option<String>,
    available: &'a HashSet<String>,
    /// The available routes that an account can serve right now.
    usable: &'a HashSet<String>,
    unpriceable: &'a price_answer::Unpriceable,
    /// Routes a runner serves only outside the requested harness.
    other_harness_routes: &'a HashSet<String>,
    statically_available: &'a HashSet<String>,
    registry: &'a super::runners::Registry,
    runner_diagnostics: &'a super::runners::TaskRunnerDiagnostics,
    runners: &'a [RunnerPolicy],
    runs: &'a RunsRoute<'a>,
    /// The account state of a task query, which may assume exhausted accounts.
    private_accounts: Option<std::sync::Arc<crate::account_state::AccountState>>,
    /// Scoring shared by the demands of a task query.
    preview: Option<&'a preview::Prepared>,
    live_reply: bool,
    efforts: &'a efforts::Efforts,
    workload: Option<efforts::Workload>,
    effort_diagnostics: &'a std::sync::Mutex<efforts::Diagnostics>,
    marks_lifted: std::cell::Cell<MarksLifted>,
    /// Whether the demand being decided leaves out the pay-per-use routes,
    /// because the plans can answer it. See [`Selection::decide`].
    without_paid: std::cell::Cell<bool>,
    panel_seat: bool,
    /// Accounts opened beyond their readings, `None` where a refusal must not
    /// lead to a saved reset: in previews, for a panel's seat, and while other
    /// service levels are still to be tried.
    opened: Option<&'a account_selection::saved_reset::Opened>,
    policy_memo: &'a config_overrides::SelectionPolicyMemo,
    concurrency: &'a striatum_core::concurrency_availability::ConcurrencyAvailability,
    use_concurrency: &'a std::cell::Cell<bool>,
    eligible_routes: Option<&'a [RouteRef]>,
    classifier_order: Option<super::classifier::RankedRoutes>,
    /// The ladder a person wrote in the settings, never one a module declared.
    operator_ladder: Option<&'a [String]>,
    prefer_prompt_cache: bool,
    hold_ok: bool,
    hold_wait_max_s: Option<u64>,
    conversation_key: &'a str,
    consumer: &'a str,
    priced_per_token: bool,
    /// What the scorer admits and ranks by. Zero for decision models.
    demand: ModelRequirements,
    /// What the caller of a classification asked for. `None` for other tasks,
    /// where `demand` says it. A task query, which asks for many difficulties
    /// but reads no task price of a decision model, leaves it as it is.
    asked: Option<ModelRequirements>,
    profile_lookup: &'a ProfileLookup,
    task_ref: Option<&'a str>,
    required_capabilities: Option<RequiredCapabilities>,
    facts: &'a [ModelFact],
    snapshot: &'a ModelRouteStateSnapshot,
    exclude: &'a [RequestEntry],
    operator_exclude: &'a [String],
    consumer_exclude: &'a [String],
    subscription_keys: &'a HashSet<String>,
    key_plan_covered: &'a HashSet<String>,
    /// Route-local refusals, by route key.
    rejections: &'a HashMap<String, String>,
    runtime_unavailable: &'a HashSet<String>,
    recovery_available: HashSet<String>,
    account_blocks: &'a HashMap<String, AccountBlock>,
    routing_config: &'a RoutingConfig,
    slots: Option<&'a ConcurrencySlots>,
    min_band: Option<f64>,
    providers_without_prompt_cache: Vec<String>,
    deps: &'a Deps<'a>,
    sources: &'a SelectionPolicySources<'a>,
    reasoning: Option<&'a striatum_store::ReasoningCatalog>,
    account_flags: config_overrides::AccountSelectionFlags,
    classes: Option<&'a account_selection::ClassContext>,
    keyless_routes: &'a HashSet<String>,
    free_routes: &'a HashSet<String>,
    /// The scope the selecting route is bound under, recorded with a refusal
    /// the same way a decision records it.
    scope: Option<crate::DecisionScope>,
    now: f64,
}

impl<'a> Selection<'a> {
    fn requested_harness_emptied_routes(&self) -> bool {
        // Static admission reads no demand, so one answer holds for a preview.
        match self.prepared() {
            Some(preview) => preview.harness_emptied(|| self.harness_emptied_routes()),
            None => self.harness_emptied_routes(),
        }
    }

    fn harness_emptied_routes(&self) -> bool {
        let excluded = self.other_harness_routes;
        let hostable = self.statically_available;
        if excluded.is_empty() {
            return false;
        }
        let allowed = excluded
            .union(hostable)
            .filter(|key| {
                self.sources
                    .operator_config
                    .route_allowed(self.consumer, key, false)
            })
            .cloned()
            .collect();
        let mut input = self.pass().input(&allowed, Default::default());
        let variants = self.catalog_scoring(&mut input, false, None, None, false);
        let rejections = self.eligible_rejections(&input.facts, &variants);
        // Reuse static admission so exclusions cannot hide a policy or capability
        // refusal. Ignore quota walls, blocks and cooldowns here: a hostable route
        // behind a cooldown still belongs to ranking and keeps the scorer's timed
        // refusal.
        let admission = striatum_core::model_router::admit_routes_with_score_policy(
            &input.facts,
            None,
            striatum_core::provider_model_spec::ExclusionPolicy {
                operator: &input.operator_exclude_keys,
                caller: &input.exclude_route_keys,
            },
            self.consumer_exclude,
            input.required_capabilities,
            &input.available_models,
            &input.requirements,
            &self.pass().routing_config(),
            &rejections,
            self.classifier_order.is_some(),
        );
        !admission
            .admitted
            .iter()
            .any(|entry| hostable.contains(&entry.route.route_key))
            && admission
                .admitted
                .iter()
                .any(|entry| excluded.contains(&entry.route.route_key))
    }

    fn score(&self, available: &HashSet<String>) -> Result<SelectedModelRoute, NoRouteError> {
        if let Some(order) = &self.classifier_order {
            let mut failure: Option<NoRouteError> = None;
            let mut rejected = Vec::new();
            let mut blockers = std::collections::BTreeMap::new();
            let mut earliest = None;
            // Classifier order uses input price, not chat workload profiles or
            // output price. The ordinary scorer still admits each candidate,
            // preserving exclusions, quotas and account fences.
            for (route, exact) in order.entries() {
                match self.score_decision_models(available, route, exact) {
                    Ok(mut selected) => match self.account_check(&selected) {
                        Ok(()) => {
                            if let Some(error) = failure
                                .filter(|error| error.reason == RouteFailureReason::ConcurrencyFull)
                            {
                                selected.rejected.extend(error.rejected);
                            }
                            return Ok(selected);
                        }
                        Err(refusal) => {
                            let reason = refusal
                                .detail
                                .get("reason")
                                .and_then(Value::as_str)
                                .unwrap_or_else(|| refusal.code.as_str());
                            rejected.push(striatum_core::model_router::RejectedRoute {
                                route_key: selected.route_key,
                                reason: reason.into(),
                                detail: None,
                                credential_ids: Vec::new(),
                            });
                        }
                    },
                    Err(mut error) => {
                        let named: HashSet<String> = if exact {
                            HashSet::from([route.to_owned()])
                        } else {
                            select_policy::routes_named(self.facts, route).collect()
                        };
                        error.rejected.retain(|row| named.contains(&row.route_key));
                        error.adequate_blockers.retain(|key, _| named.contains(key));
                        if let Some(at) = error.earliest_reset {
                            if earliest.as_ref().is_none_or(|(previous, _)| at < *previous) {
                                earliest = Some((at, error.earliest_reset_route.clone()));
                            }
                        }
                        rejected.extend(error.rejected.iter().cloned());
                        blockers.extend(error.adequate_blockers.clone());
                        if failure.as_ref().is_none_or(|previous| {
                            (previous.reason != RouteFailureReason::ConcurrencyFull
                                && error.reason == RouteFailureReason::ConcurrencyFull)
                                || (previous.reason == RouteFailureReason::NoAvailableModel
                                    && error.reason != RouteFailureReason::NoAvailableModel)
                        }) {
                            failure = Some(error);
                        }
                    }
                }
            }
            let mut error = match failure {
                Some(error) => error,
                None => match self.score_candidates(&HashSet::new()) {
                    Ok(selected) => return Ok(selected),
                    Err(error) => error,
                },
            };
            error.rejected = rejected;
            error.adequate_blockers = blockers;
            if let Some((at, route)) = earliest {
                error.earliest_reset = Some(at);
                error.earliest_reset_route = route;
            }
            return Err(error);
        }
        self.score_candidates(available)
    }

    /// Score one entry of the order of decision models.
    fn score_decision_models(
        &self,
        available: &HashSet<String>,
        route: &str,
        exact: bool,
    ) -> Result<SelectedModelRoute, NoRouteError> {
        let only = if exact {
            available.get(route).into_iter().cloned().collect()
        } else {
            select_policy::routes_matching(available, self.facts, route)
        };
        self.score_candidates_evaluated(&only, false, None, Some(route), None)
    }

    fn score_candidates(
        &self,
        available: &HashSet<String>,
    ) -> Result<SelectedModelRoute, NoRouteError> {
        self.score_candidates_evaluated(available, false, None, None, None)
    }

    fn score_ladder(
        &self,
        available: &HashSet<String>,
        policy: &crate::config_policy::ConsumerPolicy,
        variant: Option<&str>,
        key: Option<&str>,
    ) -> Result<SelectedModelRoute, NoRouteError> {
        if policy.operator_ladder() {
            self.score_candidates_evaluated(available, true, variant, key, None)
        } else {
            self.score(available)
        }
    }

    fn reasoning_catalog(&self) -> Option<std::borrow::Cow<'_, striatum_store::ReasoningCatalog>> {
        #[cfg(test)]
        if let Some(catalog) =
            config_overrides::reasoning_catalog_for(self.sources.operator_config_path)
        {
            return Some(std::borrow::Cow::Owned(catalog));
        }
        self.reasoning.map(std::borrow::Cow::Borrowed).or_else(|| {
            config_overrides::reasoning_catalog_for(self.sources.operator_config_path)
                .map(std::borrow::Cow::Owned)
        })
    }

    fn check_ladder_variant(
        &self,
        selected: &SelectedModelRoute,
        variant: Option<&str>,
    ) -> Result<(), Refusal> {
        let Some(variant) = variant else {
            return Ok(());
        };
        let pin = format!(
            "{}/{}:{variant}",
            selected.model.provider_id, selected.model.model_id
        );
        work_model_pin::validate_variant(
            &pin,
            &selected.model.provider_id,
            &selected.model.model_id,
            Some(variant),
            self.reasoning_catalog().as_deref(),
            self.sources.catalog_targets,
        )
        .map(|_| ())
        .map_err(|_| {
            let refusal =
                Refusal::pin_unavailable(&pin, PinUnavailableReason::InvalidVariant, None);
            self.with_cause(refusal, || {
                crate::causes::selection::for_provider(
                    &crate::causes::selection::EFFORT_UNAVAILABLE,
                    Some(&selected.model.provider_id),
                )
            })
        })
    }

    fn scoring_snapshot(&self, pinned: bool) -> ModelRouteStateSnapshot {
        let mut snapshot = clone_scoring_snapshot(self.snapshot);
        // Pay-per-use routes that an attempt leaves out still set the bar, or a
        // plan's model could pass for good enough only because they are gone.
        let left_out = self
            .available
            .iter()
            .filter(|key| self.without_paid.get() && !self.rejections.contains_key(*key));
        for key in self.runtime_unavailable.iter().chain(left_out) {
            // Account availability cannot lower the maximum model scores used to
            // interpret IQ. Operator exclusions still can, including not_for rules.
            if self
                .sources
                .operator_config
                .route_allowed(self.consumer, key, pinned)
            {
                snapshot
                    .by_route
                    .entry(key.clone())
                    .or_default()
                    .statically_routable
                    .get_or_insert(true);
            }
        }
        snapshot
    }

    fn score_candidates_evaluated(
        &self,
        available: &HashSet<String>,
        pinned: bool,
        explicit_variant: Option<&str>,
        recovery_key: Option<&str>,
        evaluation: Option<&mut striatum_core::model_router::RouteEvaluation>,
    ) -> Result<SelectedModelRoute, NoRouteError> {
        #[cfg(test)]
        if evaluation.is_some() {
            *EVIDENCE_PASSES
                .lock()
                .unwrap()
                .entry(self.sources.operator_config_path.to_path_buf())
                .or_default() += 1;
        }
        if let Some(preview) = self.prepared() {
            return preview.score(self, available, pinned, explicit_variant, recovery_key);
        }
        let (input, keep_free_exempt) =
            self.scoring_input(available, pinned, explicit_variant, recovery_key);
        let result = self
            .score_input_evaluated(
                input,
                self.consumer_exclude,
                explicit_variant,
                pinned,
                recovery_key,
                evaluation,
            )
            .map_err(select_policy::describe_filter_refusal)
            .map_err(|mut error| {
                if matches!(
                    error.reason,
                    RouteFailureReason::InvalidRequirements | RouteFailureReason::ConcurrencyFull
                ) {
                    return error;
                }
                let mut recoveries = self.account_recoveries(pinned, recovery_key);
                name_account_blocks(&mut error.rejected, &recoveries);
                for row in &error.rejected {
                    if !refusals::is_quota_blocker(&row.reason) {
                        continue;
                    }
                    let Some(block) = recoveries.get_mut(&row.route_key) else {
                        continue;
                    };
                    if let (Some(slot), Some(reset)) = (
                        error.adequate_blockers.get_mut(&row.route_key),
                        block.quota_reset_at_ms,
                    ) {
                        *slot = Some(reset as f64);
                    }
                    if row.reason == "subscription_reserve" {
                        // The end of a pause or a recheck doesn't restore the
                        // keep-free share. Every other row keeps its earliest
                        // recovery, so callers don't wait longer than needed.
                        block.reset_at_ms = block.quota_reset_at_ms;
                    }
                }
                recoveries.retain(|_, block| block.reset_at_ms.is_some());
                let (input, rejections, resets) =
                    self.recovery_input(pinned, explicit_variant, recovery_key, &recoveries);
                (error.earliest_reset, error.earliest_reset_route) =
                    striatum_core::model_router::earliest_admissible_recovery(
                        &input,
                        &self.attempt_config(pinned, recovery_key),
                        self.consumer_exclude,
                        &rejections,
                        &resets,
                        self.classifier_order.is_some(),
                    );
                self.name_stored_route(&mut error, explicit_variant);
                error
            });
        let mut result = select_policy::explain_dotted_exclusions(
            result,
            self.sources.operator_config,
            self.consumer,
        );
        if keep_free_exempt {
            if let Ok(selected) = &mut result {
                selected
                    .explanation
                    .push(PINNED_KEEP_FREE_EXPLANATION.into());
            }
        }
        result
    }

    /// The scorer's input for one candidate set, and whether the keep-free
    /// margin of a pinned route was lifted in it.
    fn scoring_input(
        &self,
        available: &HashSet<String>,
        pinned: bool,
        explicit_variant: Option<&str>,
        recovery_key: Option<&str>,
    ) -> (striatum_core::SelectModelRouteInput<'static>, bool) {
        let named = self.names_model(pinned, recovery_key);
        let allowed = available
            .iter()
            .filter(|route| {
                self.sources
                    .operator_config
                    .route_allowed(self.consumer, route, named)
            })
            .cloned()
            .collect();
        let mut snapshot = self.scoring_snapshot(named);
        let keep_free_exempt =
            pinned && recovery_key.is_some_and(|key| exempt_pinned_keep_free(&mut snapshot, key));
        let mut input = self.attempt_input(&allowed, snapshot, pinned, recovery_key);
        select_policy::apply_explicit_variant(&mut input, explicit_variant);
        (input, keep_free_exempt)
    }

    /// When the accounts behind each refused route recover, for routes whose
    /// recovery is known.
    fn account_recoveries(
        &self,
        pinned: bool,
        recovery_key: Option<&str>,
    ) -> HashMap<String, AccountBlock> {
        // Every route reads the same recovery view: building it clones
        // the whole class context, so it is built at most once per
        // refusal, and only when a route needs it.
        let recovery_view = std::cell::OnceCell::new();
        let head = self.sources.operator_config.is_head_agent(self.consumer);
        let named = self.names_model(pinned, recovery_key);
        self.facts
            .iter()
            .filter_map(|fact| {
                let route = fact_route_keys(fact);
                let key = &route.route_key;
                if self.keyless_routes.contains(key)
                    || !self.recovery_available.contains(key)
                    || recovery_key.is_some_and(|only| {
                        !select_policy::names_route(only, key, &route.capacity_key)
                    })
                    || !self
                        .sources
                        .operator_config
                        .route_allowed(self.consumer, key, named)
                {
                    return None;
                }
                let keep_free = if self.preview.is_some()
                    || head
                    || (pinned && recovery_key == Some(route.capacity_key.as_str()))
                    || !select_policy::subscription_covered(
                        self.priced_per_token,
                        self.subscription_keys,
                        &route.route_key,
                        &route.capacity_key,
                    ) {
                    0.0
                } else {
                    self.snapshot
                        .by_capacity
                        .get(&route.capacity_key)
                        .and_then(|state| state.subscription_pool.as_ref())
                        .filter(|pool| !pool.available(pool.keep_free_percent, head))
                        .map_or(0.0, |pool| pool.keep_free_percent)
                };
                let probe = |keep_free| {
                    self.classes.and_then(|classes| {
                        recovery_view
                            .get_or_init(|| classes.recovery_view())
                            .account_recovery(
                                &fact.provider_id,
                                &fact.model_id,
                                self.priced_per_token,
                                keep_free,
                            )
                    })
                };
                let mut block = probe(0.0).or_else(|| self.account_blocks.get(key).cloned());
                if keep_free > 0.0 {
                    // A reset cannot release quota when settings reserve all of it.
                    let reserve = (keep_free < 100.0).then(|| probe(keep_free)).flatten();
                    if let Some(block) = &mut block {
                        // The model's margin changes its quota clock, not the
                        // allocator's classification of an existing block.
                        block.quota_reset_at_ms = reserve.and_then(|block| block.quota_reset_at_ms);
                    } else if let Some(mut reserve) = reserve {
                        // The allocator would admit this route without the margin.
                        // Only the provider's quota reset can end the reserve hold.
                        reserve.reset_at_ms = reserve.quota_reset_at_ms;
                        reserve.lifetime = striatum_core::blocks::LifetimeClass::Quota;
                        reserve.account_limit = false;
                        reserve.credential_code = None;
                        block = Some(reserve);
                    }
                }
                let block = block?;
                block.reset_at_ms.or(block.quota_reset_at_ms)?;
                Some((route.route_key, block))
            })
            .collect()
    }

    /// The scorer's input as it would be once those accounts recover, with the
    /// route rejections that remain and the time each account returns.
    fn recovery_input(
        &self,
        pinned: bool,
        explicit_variant: Option<&str>,
        recovery_key: Option<&str>,
        recoveries: &HashMap<String, AccountBlock>,
    ) -> (
        striatum_core::SelectModelRouteInput<'static>,
        std::borrow::Cow<'_, HashMap<String, String>>,
        HashMap<String, f64>,
    ) {
        // The scorer looks a route up with the effort that the ladder entry
        // names, and the recoveries are stored without it.
        let mut recoveries = std::borrow::Cow::Borrowed(recoveries);
        if let Some(effort) = explicit_variant.filter(|_| !recoveries.is_empty()) {
            for fact in self.facts {
                if let Some(block) = recoveries.get(&fact_route_key(fact)).cloned() {
                    recoveries
                        .to_mut()
                        .insert(route_at_effort(fact, effort), block);
                }
            }
        }
        let account_resets: HashMap<_, _> = recoveries
            .iter()
            .filter_map(|(key, block)| block.retry_at_ms().map(|reset| (key.clone(), reset as f64)))
            .collect();
        let of_entry = recovery_key
            .map(|only| select_policy::routes_matching(&self.recovery_available, self.facts, only));
        let named = self.names_model(pinned, recovery_key);
        let mut recovery_available: HashSet<_> = of_entry
            .as_ref()
            .unwrap_or(&self.recovery_available)
            .iter()
            .filter(|key| {
                self.sources
                    .operator_config
                    .route_allowed(self.consumer, key, named)
                    && (!self.account_blocks.contains_key(*key)
                        || account_resets.contains_key(*key))
            })
            .cloned()
            .collect();
        recovery_available.extend(account_resets.keys().cloned());
        let mut recovery_snapshot = self.scoring_snapshot(named);
        for fact in self.facts {
            let route = fact_route_keys(fact);
            if recoveries.get(&route.route_key).is_some_and(|block| {
                block
                    .credential_code
                    .as_deref()
                    .is_some_and(crate::credential_fences::is_billing_code)
            }) {
                for state in [
                    recovery_snapshot.by_route.get_mut(&route.route_key),
                    recovery_snapshot.by_capacity.get_mut(&route.capacity_key),
                ]
                .into_iter()
                .flatten()
                {
                    // Only the recovery diagnostic may lift the credential
                    // wall whose typed account block supplies this deadline.
                    state.credential_refusal = None;
                }
            }
        }
        if pinned {
            if let Some(key) = recovery_key {
                exempt_pinned_keep_free(&mut recovery_snapshot, key);
            }
        }
        let mut recovery_input =
            self.attempt_input(&recovery_available, recovery_snapshot, pinned, recovery_key);
        select_policy::apply_explicit_variant(&mut recovery_input, explicit_variant);
        let variants = self.catalog_scoring(
            &mut recovery_input,
            pinned,
            recovery_key,
            explicit_variant,
            false,
        );
        let mut recovery_rejections = self.eligible_rejections(&recovery_input.facts, &variants);
        recovery_rejections.to_mut().retain(|key, reason| {
            !recoveries.get(key).is_some_and(|block| {
                block
                    .credential_code
                    .as_deref()
                    .is_some_and(crate::credential_fences::is_billing_code)
                    && matches!(
                        reason.as_str(),
                        "credential_billing_exhausted" | "credential_unentitled"
                    )
            })
        });
        (recovery_input, recovery_rejections, account_resets)
    }

    /// Everything that reads the refused route knows it by its stored key, and
    /// the scorer names it with the effort of the ladder entry.
    fn name_stored_route(&self, error: &mut NoRouteError, explicit_variant: Option<&str>) {
        let (Some(key), Some(effort)) = (&mut error.earliest_reset_route, explicit_variant) else {
            return;
        };
        if let Some(fact) = self
            .facts
            .iter()
            .find(|fact| route_at_effort(fact, effort) == *key)
        {
            *key = fact_route_key(fact);
        }
    }

    fn score_input(
        &self,
        input: striatum_core::SelectModelRouteInput<'_>,
        consumer_exclude: &[String],
        explicit_variant: Option<&str>,
    ) -> Result<SelectedModelRoute, NoRouteError> {
        self.score_input_evaluated(input, consumer_exclude, explicit_variant, true, None, None)
    }

    fn score_input_evaluated(
        &self,
        mut input: striatum_core::SelectModelRouteInput<'_>,
        consumer_exclude: &[String],
        explicit_variant: Option<&str>,
        pinned: bool,
        pinned_route: Option<&str>,
        evaluation: Option<&mut striatum_core::model_router::RouteEvaluation>,
    ) -> Result<SelectedModelRoute, NoRouteError> {
        let catalog_variants = self.catalog_scoring(
            &mut input,
            pinned,
            pinned_route,
            explicit_variant,
            evaluation.is_some() || !pinned,
        );
        let rejections = self.eligible_rejections(&input.facts, &catalog_variants);
        let shortlist = ProfileShortlist::new(&input, &catalog_variants);
        let (profiles, silent_providers) = self.profiles(&shortlist, evaluation.is_none());
        input.providers_without_cache_write_reports = silent_providers;
        striatum_core::model_router::evaluate_model_route_with_concurrency(
            input,
            &self.attempt_config(pinned, pinned_route),
            self.slots,
            consumer_exclude,
            &rejections,
            &profiles,
            evaluation,
            self.use_concurrency.get().then_some(self.concurrency),
            self.classifier_order.is_some(),
        )
    }

    /// The demand to record and to find finished tasks of the same difficulty by.
    fn asked_demand(&self) -> ModelRequirements {
        self.asked.unwrap_or(self.demand)
    }

    /// Task profiles for this demand's iq, with the providers whose usage never
    /// reports cache writes. `ranks` when the scorer picks a route by them.
    fn profiles(
        &self,
        shortlist: &ProfileShortlist,
        ranks: bool,
    ) -> (
        striatum_core::model_router::RouteTaskProfiles,
        HashSet<String>,
    ) {
        // The order of decision models depends on their input prices and grades,
        // never on what tasks of one difficulty used. An entry of that order can
        // stand for several routes, and the scorer then picks one by its cost,
        // so there the profiles must not follow the difficulty.
        let iq = if ranks && shortlist.served.len() > 1 {
            self.demand.iq
        } else {
            self.asked_demand().iq
        };
        // The lookup reads a refresh snapshot, never task history on the select path.
        let lookup = (self.profile_lookup)(self.consumer, iq, &shortlist.served);
        let profiles = shortlist
            .identities
            .iter()
            .filter_map(|(route, served)| {
                lookup
                    .profiles
                    .get(served)
                    .map(|profile| (route.clone(), profile.clone()))
            })
            .collect();
        (profiles, lookup.providers_without_cache_write_reports)
    }

    /// The effort the chosen route runs at, and its catalog row.
    fn catalog_choice(
        &self,
        selected: &SelectedModelRoute,
        basis: Basis,
        explicit_variant: Option<&str>,
    ) -> (efforts::Choice, &'a ModelFact) {
        let fact = self
            .facts
            .iter()
            .filter(|fact| {
                fact.provider_id == selected.model.provider_id
                    && fact.model_id == selected.model.model_id
            })
            .min_by_key(|fact| fact_route_key(fact) != selected.route_key)
            .expect("selection has a model fact");
        let pinned = !self.panel_seat
            && (matches!(
                basis,
                Basis::RequestPin | Basis::ConsumerPin | Basis::ProjectPin
            ) || (self.classifier_order.is_none()
                && matches!(basis, Basis::Automatic)
                && self.consumer_policy.operator_ladder()));
        let explicit = explicit_variant.filter(|_| !self.panel_seat);
        let choice = self
            .effort(fact, pinned, explicit)
            .expect("the catalog scorer removed workload-ineligible models");
        (choice, fact)
    }

    /// The runner for a chosen route, and whether it needs no login for it.
    fn runner(&self, route_key: &str, capacity_key: &str) -> Option<(&'a RunnerPolicy, bool)> {
        let runner = select_policy::choose_runner(
            self.runners,
            self.consumer_policy.runner.as_deref(),
            route_key,
            capacity_key,
            self.runs,
        )?;
        let keyless = self
            .registry
            .get(runner)
            .is_some_and(|runner| runner.keyless(route_key, capacity_key));
        Some((runner, keyless))
    }

    fn effort(
        &self,
        fact: &ModelFact,
        pinned: bool,
        explicit: Option<&str>,
    ) -> Result<efforts::Choice, efforts::Rejection> {
        self.efforts.resolve_lifting(
            fact,
            self.sources.catalog_targets,
            self.workload,
            pinned,
            explicit,
            self.efforts.marks_lifted
                || match self.marks_lifted.get() {
                    MarksLifted::None => false,
                    MarksLifted::OfPlans => self.plan_covers(fact),
                    MarksLifted::All => true,
                },
        )
    }

    fn catalog_scoring(
        &self,
        input: &mut striatum_core::SelectModelRouteInput<'_>,
        pinned: bool,
        pinned_route: Option<&str>,
        explicit_variant: Option<&str>,
        record: bool,
    ) -> HashMap<String, Option<String>> {
        let mut diagnostics = record.then(|| self.effort_diagnostics.lock().unwrap());
        let mut variants = HashMap::new();
        let available = &input.available_models;
        input.facts.retain_mut(|fact| {
            let route = fact_route_keys(fact);
            let pinned = pinned
                && !self.panel_seat
                && pinned_route.is_none_or(|key| route.capacity_key == key);
            let explicit = pinned.then_some(explicit_variant).flatten();
            match self.effort(fact, pinned, explicit) {
                Ok(choice) => {
                    if available.contains(&route.route_key)
                        || available.contains(&route.capacity_key)
                    {
                        if let Some(diag) = &mut diagnostics {
                            if choice.minimum_unverified.is_some()
                                && fact.score_provenance != striatum_core::ScoreProvenance::Unscored
                            {
                                diag.minimum_unverified
                                    .insert(route.route_key.clone(), route.capacity_key);
                            }
                        }
                        variants.insert(route.route_key, choice.variant.clone());
                    }
                    choice.apply_scores(fact);
                    true
                }
                Err(reason) => {
                    if let Some(diag) = &mut diagnostics {
                        diag.rejected.insert(route.route_key, reason);
                    }
                    false
                }
            }
        });
        variants
    }

    fn pass(&self) -> select_policy::SelectionPass<'_> {
        select_policy::SelectionPass {
            consumer: self.consumer,
            target_agent: self.consumer,
            requirements: self.demand,
            facts: self.facts,
            exclude: self.exclude,
            operator_exclude: self.operator_exclude,
            required_capabilities: self.required_capabilities,
            subscription_keys: self.subscription_keys,
            key_plan_covered: self.key_plan_covered,
            free_routes: self.free_routes,
            priced_per_token: self.priced_per_token,
            min_band: self.min_band,
            prefer_prompt_cache: self.prefer_prompt_cache,
            providers_without_prompt_cache: &self.providers_without_prompt_cache,
            config: self.routing_config,
            operator_config: self.sources.operator_config,
            policy_memo: self.policy_memo,
        }
    }

    /// Whether a person chose this attempt's model by name: a pin, or an entry
    /// of the ladder in their settings. Classifier attempts never set `pinned`,
    /// so their ladder is checked here.
    fn names_model(&self, pinned: bool, route: Option<&str>) -> bool {
        pinned
            || (self.classifier_order.is_some()
                && self
                    .operator_ladder
                    .zip(route)
                    .is_some_and(|(ladder, route)| ladder.iter().any(|entry| entry == route)))
    }

    fn attempt_config(&self, pinned: bool, route: Option<&str>) -> RoutingConfig {
        let config = self.pass().routing_config();
        let without_paid = self.without_paid.get() && !pinned;
        RoutingConfig {
            admit_named_only: self.names_model(pinned, route),
            paid_after_plans: self.plans_come_first() && !pinned,
            without_paid,
            // A plan's model that isn't good enough keeps no key from the job.
            allow_best_effort: config.allow_best_effort && !without_paid,
            ..config
        }
    }

    /// Whether a pay-per-use key waits until no plan can do the job. An order
    /// already says which model comes first, and decision models are tried one by
    /// one in an order of their own.
    fn plans_come_first(&self) -> bool {
        self.routing_config.paid_after_plans && !self.laddered() && self.classifier_order.is_none()
    }

    /// The input for scoring one attempt. When the attempt names a model, the
    /// other catalog-marked variants leave it: naming one admits no other, and
    /// none may raise the quality bar.
    fn attempt_input(
        &self,
        available: &HashSet<String>,
        snapshot: ModelRouteStateSnapshot,
        pinned: bool,
        route: Option<&str>,
    ) -> striatum_core::SelectModelRouteInput<'static> {
        let named = self.names_model(pinned, route);
        let mut input = self.pass().input_with_policy(available, snapshot, named);
        if named {
            input.facts.retain(|fact| {
                !fact.named_only
                    || route.is_none_or(|wanted| {
                        let route = fact_route_keys(fact);
                        route.capacity_key == wanted || route.route_key == wanted
                    })
            });
        }
        input
    }

    /// A named model, through the same pin admission a work run's `model=`
    /// takes: hard admission only, never a quality ranking.
    fn pin(
        &self,
        pin: &str,
        available: &HashSet<String>,
        keep_free_exempt: bool,
        answer: bool,
    ) -> Result<SelectedModelRoute, Refusal> {
        use crate::causes::{local_cause, selection as facts};

        let parsed = work_model_pin::parse_pin(pin, self.facts).ok_or_else(|| {
            let refusal = Refusal::pin_unavailable(pin, PinUnavailableReason::Invalid, None);
            self.with_pin_cause(answer, refusal, || {
                local_cause(
                    &facts::MODEL_CHOICE_INVALID,
                    [("field", cortexkit_causes::Value::choice("pin"))],
                )
            })
        })?;
        if self.facts.iter().any(|fact| {
            fact.decommissioned
                && fact.provider_id == parsed.provider
                && fact.model_id == parsed.model
        }) {
            return Err(Refusal::pin_unavailable(
                pin,
                PinUnavailableReason::parse("decommissioned"),
                None,
            ));
        }
        if self
            .exclude
            .iter()
            .any(|entry| entry.covers(&parsed.provider, &parsed.model))
            || !self
                .sources
                .operator_config
                .route_allowed(self.consumer, &parsed.route_key(), true)
        {
            return Err(Refusal::pin_unavailable(
                pin,
                PinUnavailableReason::Excluded,
                None,
            ));
        }
        let variant = parsed.variant.as_deref();
        let (pin_key, pin_capacity) = work_model_pin::route_keys(&parsed, self.facts);
        if let Some(refused) = self.unpriceable.get(&pin_key) {
            return Err(refused.refusal());
        }
        let mut snapshot = self.snapshot.clone();
        let keep_free_exempt =
            keep_free_exempt && exempt_pinned_keep_free(&mut snapshot, &pin_capacity);
        let refused = |code: &str, cause: Option<String>, message, provider| {
            if code == "login_condition" || cause.as_deref() == Some("login_condition") {
                if let Some(detail) = self.classes.and_then(|classes| {
                    classes.login_condition_detail(
                        &parsed.provider,
                        &parsed.model,
                        self.priced_per_token,
                    )
                }) {
                    let refusal = Refusal::with(
                        RefusalCode::AuthRequired,
                        "The vault lists a provider condition that requires action on the pinned route's logins.",
                        &detail.detail(),
                    );
                    return self.with_pin_cause(answer, refusal, || {
                        choose::verification_cause(&detail, provider)
                    });
                }
            }
            let reserve_limited =
                code == "subscription_reserve" || cause.as_deref() == Some("subscription_reserve");
            let (mut reason, mut reset) =
                pin_reason(code, &snapshot, &pin_key, &pin_capacity, self.now);
            let mut window = self.account_blocks.get(&pin_key).and_then(|block| {
                (block.reset_at_ms.and_then(|at| u64::try_from(at).ok()) == reset)
                    .then_some(block.limit_window)
                    .flatten()
            });
            let unknown = reason == PinUnavailableReason::NotAvailable;
            let mut quota_time = true;
            let mut account_recovery = None;
            if !self.keyless_routes.contains(&pin_key)
                && ((unknown
                    && matches!(
                        code,
                        "not_available" | "no_eligible_account" | "no_available_model"
                    ))
                    || matches!(
                        code,
                        "credential_billing_exhausted" | "credential_unentitled"
                    )
                    || reserve_limited)
            {
                let recovery = self.pin_account_recovery(
                    &pin_key,
                    &pin_capacity,
                    variant,
                    available,
                    &snapshot,
                );
                if let Some(block) = recovery {
                    reason = account_block_pin_reason(&block);
                    quota_time = block.lifetime == striatum_core::blocks::LifetimeClass::Quota;
                    window = block.limit_window;
                    reset = block
                        .reset_at_ms
                        .and_then(|reset| u64::try_from(reset).ok());
                    account_recovery = Some(block);
                } else if reserve_limited {
                    reason = PinUnavailableReason::QuotaExhausted;
                }
            }
            let pause_until = reset;
            if reason == PinUnavailableReason::QuotaExhausted && quota_time {
                reset = super::quota_retry_hint(reset, self.now as u64);
            }
            if reason == PinUnavailableReason::QuotaExhausted
                && purchased_credit::is_withheld(&snapshot, &pin_capacity)
            {
                return purchased_credit::name_setting(
                    Refusal::pin_unavailable(pin, reason, None),
                    crate::select::provider_of(&pin_capacity),
                    purchased_credit::is_unread(&snapshot, &pin_capacity),
                );
            }
            let mut refusal = Refusal::pin_unavailable(pin, reason.clone(), reset);
            if unknown {
                // Availability's specific cause lives in the private refusal's
                // message, not its generic code. Keep it even without a retry time.
                refusal.message = message;
            }
            let refusal = account_selection::limit_window::attach(refusal, window);
            self.with_pin_cause(answer, refusal, || {
                self.pin_cause(
                    reason,
                    provider,
                    &pin_key,
                    account_recovery.as_ref(),
                    reserve_limited.then_some((&snapshot, pin_capacity.as_str())),
                    code == "quota_exhausted",
                    pause_until,
                )
            })
        };
        let catalog = self.reasoning_catalog();
        let mut selected = work_model_pin::select_with_availability(
            pin,
            self.pass().input(available, snapshot.clone()),
            self.routing_config,
            self.slots,
            catalog.as_deref(),
            self.sources.catalog_targets,
            self.rejections,
            self.classifier_order.is_some(),
            self.request.requirements.tools == Some(ToolsRequirement::Required),
        )
        .map_err(|refusal| {
            let provider = choose::checked_pin_provider(&parsed.provider, &refusal.code);
            refused(&refusal.code, refusal.cause, refusal.message, provider)
        })?;
        self.check_eligible_pin(pin, &selected, variant)?;
        // Hard pin admission remains shared with legacy selection. Reprice only
        // the admitted route, retaining its real demand's profile bucket.
        let mut fact = self
            .facts
            .iter()
            .find(|fact| {
                fact.provider_id == selected.model.provider_id
                    && fact.model_id == selected.model.model_id
                    && fact.variant == selected.prompt_params.variant
            })
            .or_else(|| {
                self.facts.iter().find(|fact| {
                    fact.provider_id == selected.model.provider_id
                        && fact.model_id == selected.model.model_id
                        && fact.variant.is_none()
                })
            })
            .or_else(|| {
                self.facts.iter().find(|fact| {
                    fact.provider_id == selected.model.provider_id
                        && fact.model_id == selected.model.model_id
                })
            })
            .expect("pin admission selected a catalog fact")
            .clone();
        fact.variant = selected.prompt_params.variant.clone();
        let mut input = select_policy::SelectionPass {
            facts: &[fact],
            ..self.pass()
        }
        .input(available, snapshot.clone());
        input.operator_exclude_keys.clear();
        input.requirements = ModelRequirements { iq: 0.0, eq: 0.0 };
        input
            .required_capabilities
            .get_or_insert_with(Default::default)
            .min_context = Some(0.0);
        let mut priced = self.score_input(input, &[], variant).map_err(|error| {
            if error.reason == RouteFailureReason::ConcurrencyFull {
                let refusal = no_route_refusal(&error, self.now);
                let deadline = refusal.wait_until_ms();
                self.with_pin_cause(answer, refusal, || {
                    facts::timed(&facts::CONCURRENT_LIMIT, None, deadline, self.now as u64)
                })
            } else {
                refused(
                    error.reason.as_str(),
                    error
                        .rejected
                        .first()
                        .map(|rejected| rejected.reason.clone()),
                    error.refusal_message(),
                    Some(selected.model.provider_id.as_str()),
                )
            }
        })?;
        priced.score.adequacy = selected.score.adequacy;
        priced.score.raw_adequacy = selected.score.raw_adequacy;
        priced.score.metrics = selected.score.metrics;
        selected.score = priced.score;
        selected.priced_with_basket = priced.priced_with_basket;
        selected.explanation.extend(priced.explanation);
        if let Err(refusal) = self.account_check(&selected) {
            if refusal.code.as_str() != "account_hold" {
                let block = self.classes.and_then(|classes| {
                    classes.blocked_account(
                        &selected.model.provider_id,
                        &selected.model.model_id,
                        self.priced_per_token,
                    )
                });
                return Err(self.pin_account_refusal(
                    pin,
                    refusal,
                    block.as_ref(),
                    &selected.model.provider_id,
                    answer,
                ));
            }
        }
        if keep_free_exempt {
            selected
                .explanation
                .push(PINNED_KEEP_FREE_EXPLANATION.into());
        }
        Ok(selected)
    }

    fn pin_account_recovery(
        &self,
        pin_key: &str,
        pin_capacity: &str,
        variant: Option<&str>,
        available: &HashSet<String>,
        snapshot: &ModelRouteStateSnapshot,
    ) -> Option<AccountBlock> {
        if ![pin_key, pin_capacity]
            .iter()
            .any(|key| available.contains(*key) || self.runtime_unavailable.contains(*key))
        {
            return None;
        }
        let mut fact = self
            .facts
            .iter()
            .find(|fact| fact_route_key(fact) == pin_key)
            .or_else(|| {
                self.facts
                    .iter()
                    .find(|fact| fact_route_keys(fact).capacity_key == pin_capacity)
            })?
            .clone();
        if let Some(variant) = variant {
            fact.variant = Some(variant.into());
        }
        let mut input = self.pass().input(available, snapshot.clone());
        let keep_free = [
            snapshot.by_route.get(pin_key),
            snapshot.by_capacity.get(pin_capacity),
        ]
        .into_iter()
        .flatten()
        .find_map(|state| state.subscription_pool.as_ref())
        .filter(|pool| !pool.available(pool.keep_free_percent, input.target_is_head))
        .map_or(0.0, |pool| {
            if input.target_is_head {
                0.0
            } else {
                pool.keep_free_percent
            }
        });
        let account_recovery = self.classes.and_then(|classes| {
            classes.account_recovery_with_keep_free(
                &fact.provider_id,
                &fact.model_id,
                self.priced_per_token,
                keep_free,
            )
        });
        let mut block = account_recovery
            .clone()
            .or_else(|| self.account_blocks.get(pin_key).cloned())?;
        let reset = block.retry_at_ms()?;
        if account_recovery.is_some() {
            let snapshot = input.runtime_snapshot.as_mut()?;
            for state in [
                snapshot.by_route.get_mut(pin_key),
                snapshot.by_capacity.get_mut(pin_capacity),
            ]
            .into_iter()
            .flatten()
            {
                // A dated account recovery can lift a billing refusal for the
                // recovery probe. Its stored class still controls the public reason.
                if state.credential_refusal.as_ref().is_some_and(|mark| {
                    mark.reason == "credential_billing_exhausted"
                        || (block.credential_code.is_some()
                            && block.lifetime == striatum_core::blocks::LifetimeClass::NonQuota
                            && mark.reason == "credential_unentitled")
                }) {
                    state.credential_refusal = None;
                }
            }
        }
        input.facts = vec![fact];
        input.available_models.insert(pin_key.into());
        input.operator_exclude_keys.clear();
        // A pin bypasses quality ranking, but its recovery must still pass hard
        // admission. Narrowing to the pinned fact prevents an unrelated route's
        // earlier reset from becoming a promise that this pin can be served.
        input.requirements = ModelRequirements { iq: 0.0, eq: 0.0 };
        input
            .required_capabilities
            .get_or_insert_with(Default::default)
            .min_context
            .get_or_insert(0.0);
        let account_resets = HashMap::from([(pin_key.into(), reset as f64)]);
        let (reset, _) = striatum_core::model_router::earliest_admissible_recovery(
            &input,
            &self.attempt_config(true, None),
            &[],
            self.rejections,
            &account_resets,
            self.classifier_order.is_some(),
        );
        block.reset_at_ms = reset.map(|reset| reset as i64);
        block.reset_at_ms.map(|_| block)
    }

    /// The first `prefer` entry, in list order, that would itself be an
    /// adequate answer to this request among the `usable` routes: it clears the
    /// adequacy floor, and it does not queue on a full concurrency slot unless
    /// the `normal` answer queues too. `None` keeps the normal answer.
    fn preferred(
        &self,
        usable: &HashSet<String>,
        prefer: &[String],
        normal: &SelectedModelRoute,
    ) -> Option<SelectedModelRoute> {
        let normal_queues = normal
            .slot_saturation
            .as_ref()
            .is_some_and(|saturation| saturation.queued_on.is_some());
        prefer.iter().find_map(|entry| {
            let entry = RequestEntry::from(entry.as_str());
            let only: HashSet<String> = self
                .facts
                .iter()
                .filter(|fact| entry.covers(&fact.provider_id, &fact.model_id))
                .map(fact_route_key)
                .filter(|key| usable.contains(key))
                .collect();
            if only.is_empty() {
                return None;
            }
            let listed = self.score(&only).ok()?;
            let queues = listed
                .slot_saturation
                .as_ref()
                .is_some_and(|saturation| saturation.queued_on.is_some());
            (listed.below_floor.is_none() && (normal_queues || !queues)).then_some(listed)
        })
    }

    fn account_check(&self, selected: &SelectedModelRoute) -> Result<(), Refusal> {
        if self.keyless_routes.contains(&selected.route_key) {
            return Ok(());
        }
        let policy = self
            .sources
            .operator_config
            .allocator_policy_ref(&selected.model.provider_id);
        if let Some(classes) = self.classes {
            let wait_limit = self
                .hold_wait_max_s
                .unwrap_or(account_selection::DEFAULT_HOLD_WAIT_S);
            let wait_limit = self
                .sources
                .operator_config
                .select_hold_threshold_s(&selected.model.provider_id)
                .map_or(wait_limit, |threshold| wait_limit.min(threshold));
            let hold = |until: i64, retry_after_s: u64| {
                let mut refusal = Refusal::account_hold(until.max(0) as u64);
                refusal
                    .detail
                    .insert("retry_after_s".into(), json!(retry_after_s));
                refusal.detail.insert("reset_at_ms".into(), json!(until));
                refusal
            };
            let (provider, model) = (&selected.model.provider_id, &selected.model.model_id);
            match classes
                .probe(
                    provider,
                    model,
                    self.priced_per_token,
                    true,
                    Some(wait_limit),
                    self.conversation_key,
                )
                .outcome
            {
                striatum_core::accounts::Outcome::Admit(_) => return Ok(()),
                striatum_core::accounts::Outcome::Hold(held) => {
                    return Err(hold(held.reset_at_ms, held.retry_after_s));
                }
                _ => {}
            }
            // The allocator never saw these logins, so it can't offer the wait.
            if let Some((until, retry_after_s)) = classes.limit_hold(
                provider,
                model,
                self.priced_per_token,
                wait_limit,
                self.conversation_key,
            ) {
                return Err(hold(until, retry_after_s));
            }
        }
        let ctx = account_selection::Ctx {
            store: self.deps.store,
            accounts: crate::ACCOUNT_QUOTA.get(),
            flags: self.account_flags,
            policy: &policy,
            now_ms: self
                .classes
                .map_or((self.now * 1000.0) as i64, |classes| classes.now_ms),
            classes: self.classes.cloned(),
        };
        preflight_model_for_class_with_reset(
            &ctx,
            &selected.model.provider_id,
            &selected.model.model_id,
            self.priced_per_token,
            self.private_accounts.as_ref(),
        )
        .map_err(|refusal| {
            if matches!(
                refusal.code.as_str(),
                "no_eligible_account"
                    | "quota_exhausted"
                    | "account_pool_exhausted"
                    | "account_pool_reserve_limited"
            ) {
                let block = self.classes.and_then(|classes| {
                    classes.blocked_account(
                        &selected.model.provider_id,
                        &selected.model.model_id,
                        self.priced_per_token,
                    )
                });
                let reset = refusal.reset_at_ms;
                let refusal = if block.as_ref().is_some_and(|block| {
                    block.lifetime == striatum_core::blocks::LifetimeClass::NonQuota
                }) {
                    account_limit_refusal(None, reset)
                } else {
                    quota_account_limit_refusal(None, reset, self.now as u64)
                };
                account_selection::limit_window::attach(
                    refusal,
                    block.and_then(|block| block.limit_window),
                )
            } else {
                provider_refusal(&refusal.code, refusal.message)
            }
        })
    }

    /// Record a refused selection in the ledger, as every selection does.
    fn record_refusal(&self, no_route: &NoRouteError, provenance: &DecisionProvenance) {
        let mut decision = crate::decision_input_for(
            self.consumer,
            &self.asked_demand(),
            None,
            Some(no_route),
            &crate::SelectParams {
                scope: self.scope.clone(),
                task_id: self.task_ref.map(str::to_owned),
                ..crate::SelectParams::for_record()
            },
            Some(provenance),
            None,
        );
        decision.consumer = Some(self.consumer.to_owned());
        // A request that named its model records its refusal itself, see
        // `record_pinned_refusal`. This one is routing's own.
        decision.model_chosen_by = Some(ChosenBy::Routing);
        if self.asked.is_some() {
            decision.requirements_json =
                classification_requirements(&self.asked_demand(), self.request);
        }
        crate::record_failed_selection_decision(self.deps.store.as_ref(), &decision);
    }
}

/// The routes whose task profiles price one candidate set.
struct ProfileShortlist {
    /// Each route's key, with the key of the variant that will run.
    identities: Vec<(String, String)>,
    served: Vec<ModelFact>,
}

impl ProfileShortlist {
    fn new(
        input: &striatum_core::SelectModelRouteInput<'_>,
        catalog_variants: &HashMap<String, Option<String>>,
    ) -> Self {
        let mut identities = Vec::new();
        let mut served_facts = Vec::new();
        for fact in &input.facts {
            let route = fact_route_keys(fact);
            if !input.available_models.contains(&route.route_key)
                && !input.available_models.contains(&route.capacity_key)
            {
                continue;
            }
            let variant = catalog_variants.get(&route.route_key).cloned().flatten();
            let mut served = fact.clone();
            served.variant = variant;
            // Profiles follow the variant that will run, while routing keeps
            // the original keys for exclusions, availability and reservations.
            identities.push((route.route_key, fact_route_key(&served)));
            served_facts.push(served);
        }
        Self {
            identities,
            served: served_facts,
        }
    }
}

fn route_at_effort(fact: &ModelFact, effort: &str) -> String {
    striatum_core::make_route_key(&fact.provider_id, &fact.model_id, Some(effort))
}

/// Give refused routes the reason of the account block behind them, when the
/// block is known and isn't quota.
fn name_account_blocks(rows: &mut [RejectedRoute], recoveries: &HashMap<String, AccountBlock>) {
    for rejected in rows {
        if let Some(block) = recoveries.get(&rejected.route_key) {
            if block.reset_at_ms.is_some()
                && !block.out_of_quota()
                && matches!(
                    rejected.reason.as_str(),
                    "no_eligible_account"
                        | "not_available"
                        | "credential_billing_exhausted"
                        | "credential_unentitled"
                )
            {
                rejected.reason = match account_block_pin_reason(block) {
                    PinUnavailableReason::Backoff => "backoff_active".into(),
                    reason => reason.as_str().into(),
                };
            }
        }
    }
}

const PINNED_KEEP_FREE_EXPLANATION: &str = "pinned: keep-free margin not applied";

fn request_pin_is_keep_free_exempt(
    pin: Option<&str>,
    policy: &crate::config_policy::ConsumerPolicy,
    facts: &[ModelFact],
) -> bool {
    let Some(requested) = pin.and_then(|pin| work_model_pin::parse_pin(pin, facts)) else {
        return false;
    };
    // Repeating the consumer's inherited settings choice is still an operator
    // pin. Match the whole route so a different model or effort keeps its reserve.
    let matches = |configured: &str| {
        work_model_pin::parse_pin(configured, facts)
            .is_some_and(|configured| requested == configured)
    };
    // Module-declared ladders do not express an operator's model choice.
    policy.pin.as_ref().is_some_and(|pin| {
        matches(&pin.variant.as_ref().map_or_else(
            || pin.model.clone(),
            |variant| format!("{}:{variant}", pin.model),
        ))
    }) || (policy.operator_ladder() && policy.ladder.iter().flatten().any(|step| matches(step)))
}

fn exempt_pinned_keep_free(snapshot: &mut ModelRouteStateSnapshot, capacity: &str) -> bool {
    let Some(pool) = snapshot
        .by_capacity
        .get_mut(capacity)
        .and_then(|state| state.subscription_pool.as_mut())
    else {
        return false;
    };
    if pool.keep_free_percent <= 0.0 {
        return false;
    }
    // Copy only the chosen model's pool. Automatic fallbacks and other models
    // retain their reserve. Quota usage, account blocks and the allocator's
    // minimum spare quota are unchanged.
    std::sync::Arc::make_mut(pool).keep_free_percent = 0.0;
    true
}

fn clone_scoring_snapshot(snapshot: &ModelRouteStateSnapshot) -> ModelRouteStateSnapshot {
    #[cfg(test)]
    tests::SCORING_SNAPSHOT_COPIES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    snapshot.clone()
}

#[cfg(test)]
mod tests {
    use striatum_core::fact_to_route;
    mod account_reset_tests;
    mod quota_retry_tests;
    use super::super::{
        conformance_tests::{install_catalog, reserved, Harness},
        dispatch_tests::configured,
    };
    use super::*;
    use cortexkit_role_routing_conformance::fixture;
    use striatum_core::RouteStateStore;

    pub(super) static SCORING_SNAPSHOT_COPIES: std::sync::atomic::AtomicUsize =
        std::sync::atomic::AtomicUsize::new(0);

    #[tokio::test]
    async fn successful_select_does_not_copy_a_recovery_snapshot() {
        let _clock = crate::InjectedClock::set(RECOVERY_NOW);
        let (_, route) = configured().await;
        SCORING_SNAPSHOT_COPIES.store(0, std::sync::atomic::Ordering::Relaxed);
        let reply = route
            .call(
                "route.select",
                &json!({"consumer":fixture::SUMMARY, "requirements":{"iq":50}}),
            )
            .await;
        assert_eq!(reply.0, subc_protocol::FrameType::Response, "{reply:?}");
        let copies = SCORING_SNAPSHOT_COPIES.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(
            copies, 1,
            "only the existing scoring copy is needed; recovery must stay lazy"
        );
    }

    const RECOVERY_NOW: u64 = 1_800_000_000_000;

    #[tokio::test]
    async fn tier_fallback_builds_inputs_once_and_preserves_both_fixture_picks() {
        use super::super::request_cpu_bench::{
            production_fixture, representative_fixture, FixtureCounts,
        };
        let _clock = crate::InjectedClock::set(RECOVERY_NOW);
        for fixture in [
            production_fixture(),
            representative_fixture(FixtureCounts {
                subscription_rules: 10,
                exclusion_rules: 103,
                runner_route_rules: 0,
                catalog_facts: 836,
                listed_credentials: 39,
            }),
        ] {
            let route = fixture
                .harness
                .bind(reserved(fixture::CONSUMER), None)
                .await;
            let request = json!({"consumer":fixture::SUMMARY,"requirements":{"iq":50},"pin":"cpu-provider-0/model-0"});
            let before = route.call("route.select", &request).await;
            assert_eq!(before.0, subc_protocol::FrameType::Response, "{before:?}");
            let mut fallback = request;
            fallback["service_tier"] = json!("ultrafast");
            take_input_builds(&fixture.harness);
            let after = route.call("route.select", &fallback).await;
            assert_eq!(after.0, subc_protocol::FrameType::Response, "{after:?}");
            assert!(!after.1["result"]["route"].is_null());
            assert!(!after.1["result"]["runner"].is_null());
            assert_eq!(after.1["result"]["route"], before.1["result"]["route"]);
            assert_eq!(after.1["result"]["runner"], before.1["result"]["runner"]);
            assert_eq!(after.1["result"]["service_tier_chosen"], "standard");
            assert_eq!(take_input_builds(&fixture.harness), [1, 1, 3]);
        }
    }

    #[tokio::test]
    async fn affinity_sticky_failure_retries_same_tier_with_another_credential() {
        use crate::broca_credentials::BrocaCredentials;
        use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
        let _clock = crate::InjectedClock::set(RECOVERY_NOW);
        let harness = Harness::new("shared-tier-affinity");
        let model = "gpt-6.1-sol";
        let mut fact = crate::tests::fact("openai", model);
        fact.auth_methods = Some(vec!["oauth".into()]);
        harness.install_facts(&[fact.clone()]);
        let served: Value = serde_json::from_str(include_str!(
            "../../fixtures/service-tier-v1/fusiform-served-payloads.json"
        ))
        .unwrap();
        let wires = [(format!("openai/{model}"), "openai.responses".into())]
            .into_iter()
            .collect();
        let mut credentials = BrocaCredentials::default();
        let mut rows: Vec<_> = (0..2)
            .map(|i| ListedCredential {
                id: format!("oauth:{i}"),
                account_id: Some(format!("account-{i}")),
                state: "active".into(),
                categories: vec!["llm-provider".into()],
                provider_ids: vec!["openai".into()],
                serves: vec!["openai".into()],
                credential_type: "oauth".into(),
                auth_method: Some("oauth".into()),
                plan_tier: Some("pro_200".into()),
                ..Default::default()
            })
            .collect();
        // Start with only one account so the persisted affinity has an
        // unambiguous credential, then make only the other account fast-eligible.
        credentials.apply_listing(
            &ScopedCredentialListing {
                view: "first".into(),
                credentials: rows[..1].to_vec(),
                ..Default::default()
            },
            RECOVERY_NOW,
        );
        credentials.publish_billing_catalog(
            crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&[fact])
                .with_test_catalog(
                    &serde_json::to_vec(
                        &served["catalog.get — provider default endpoint"]["response"],
                    )
                    .unwrap(),
                )
                .with_wire_apis(&wires),
        );
        credentials.wire_apis = wires.into();
        credentials.publish_plan_prices(&served["plan.prices — every curated row"]["response"]);
        credentials.runner_declarations.insert(
            "tier-runner".into(),
            super::super::runners::parse_declaration(&json!({"runner":{
                "follows_account_choice":true
            }}))
            .unwrap()
            .unwrap(),
        );
        super::super::conformance_tests::publish_runner_serves(
            &mut credentials,
            "tier-runner",
            &json!({
                "generation":"tier-affinity-fixture", "entries":[{"provider":"openai","models":["gpt-6.1-sol"]}]
            }),
        );
        credentials.runner_service_tiers.insert("tier-runner".into(), super::super::runners::service_tiers_from_describe(&json!({
            "capabilities":["service_tier"],"service_tiers":{"openai.responses":{"levels":["fast"],"served":"reported"}}
        })).unwrap());
        harness.set_credentials(credentials.clone());
        harness.edit_config(|config| {
            config["runners"] = json!([{"module":"tier-runner","via_vault":true}]);
            config["providers"]["openai"]["subscription"] = json!(true);
            config["consumers"] = json!({"mason":{"owner":"tier-owner","mode":"demand"}});
        });
        let route = harness.bind(reserved("tier-owner"), None).await;
        let request = json!({"consumer":"mason","requirements":{"iq":30},"service_tier":"fast","affinity":"conversation"});
        let first = route.call("route.select", &request).await;
        assert_eq!(first.0, subc_protocol::FrameType::Response, "{first:?}");
        let first_id = first.1["result"]["decision_id"].as_str().unwrap();
        assert_eq!(
            harness
                .store()
                .decision_provider_identity(first_id)
                .unwrap()
                .unwrap()
                .credential_id
                .as_deref(),
            Some("oauth:0")
        );
        rows[0].plan_tier = Some("unknown".into());
        credentials.apply_listing(
            &ScopedCredentialListing {
                view: "second".into(),
                credentials: rows,
                ..Default::default()
            },
            RECOVERY_NOW,
        );
        harness.set_credentials(credentials);
        take_input_builds(&harness);
        let second = route.call("route.select", &request).await;
        assert_eq!(second.0, subc_protocol::FrameType::Response, "{second:?}");
        assert_eq!(second.1["result"]["service_tier_chosen"], "fast");
        assert_eq!(second.1["result"]["route"], first.1["result"]["route"]);
        let id = second.1["result"]["decision_id"].as_str().unwrap();
        let (_, accounts) = harness.store().decision_service_tier(id).unwrap().unwrap();
        assert_eq!(accounts, vec!["oauth:1".to_owned()]);
        assert_eq!(take_input_builds(&harness), [1, 1, 2]);
    }

    #[tokio::test]
    async fn panel_builds_catalog_once_but_each_seat_owns_its_probe() {
        for quota in [false, true] {
            panel_shared_probe_case(quota).await;
        }
    }

    async fn panel_shared_probe_case(quota: bool) {
        use super::super::conformance_tests::install_panel_families;
        let _clock = crate::InjectedClock::set(RECOVERY_NOW);
        let harness = Harness::new("shared-panel-probes");
        let mut catalog = fixture::catalog();
        // Two different families use the same subscription account. A due
        // account fence permits exactly one decision to own its recovery probe.
        catalog
            .models
            .retain(|model| model.provider == fixture::SUBSCRIPTION_PROVIDER);
        assert_eq!(catalog.models.len(), 2);
        for (i, model) in catalog.models.iter_mut().enumerate() {
            model.family = Some(format!("family-{i}"));
        }
        catalog.accounts.truncate(1);
        install_catalog(&harness, &catalog);
        install_panel_families(&harness, &catalog);
        harness.edit_config(|config| {
            config["panels"]["audit"] = json!({"top_k":2,"by":"iq","extra":0,"floor":0});
            config["consumers"][fixture::SUMMARY] = json!({"owner":"prefrontal"});
        });
        let route = harness.bind(reserved("prefrontal"), None).await;
        let routes: Vec<_> = catalog
            .models
            .iter()
            .map(|model| model.route_key())
            .collect();
        let request = json!({"class":"audit","consumer":fixture::SUMMARY,"seed":"fixed","available_routes":routes});
        take_input_builds(&harness);
        let baseline = route.call("route.select_panel", &request).await;
        assert_eq!(
            baseline.0,
            subc_protocol::FrameType::Response,
            "{baseline:?}"
        );
        assert_eq!(baseline.1["result"]["seats"].as_array().unwrap().len(), 2);
        assert_eq!(take_input_builds(&harness), [1, 2, 2]);
        if quota {
            *crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap() = Default::default();
            let at = RECOVERY_NOW as i64 - 900_001;
            let scope = striatum_core::accounts::FenceScope::General(
                striatum_core::accounts::GeneralWindow::FiveHour,
            );
            let fence = striatum_core::accounts::Fence {
                account_id: catalog.accounts[0].account_id.clone(),
                pool: Some(scope.clone().into()),
                recovery_set: Vec::new(),
                observed_at_ms: at,
                reset: striatum_core::accounts::ResetTime::At(RECOVERY_NOW as i64 + 5 * 86_400_000),
                retry_hint_ms: None,
                source: striatum_core::accounts::ConfirmationSource::BrocaAccountLimit,
            };
            harness
                .store()
                .account_transaction(|tx| {
                    tx.insert_fence(&striatum_store::AccountFenceRow {
                        fence_id: "shared-panel-quota".into(),
                        provider: fixture::SUBSCRIPTION_PROVIDER.into(),
                        account_id: fence.account_id.clone(),
                        scope_json: serde_json::to_string(&scope).unwrap(),
                        fence_json: serde_json::to_string(&fence).unwrap(),
                        source: "broca_limit_exhausted".into(),
                        observed_at: at,
                        principal: "test".into(),
                        admission_id: None,
                        observation_id: None,
                        created_at: at,
                        cleared_at: None,
                        cleared_reason: None,
                    })
                })
                .unwrap();
        } else {
            crate::credential_fences::record(
                harness.store(),
                &harness.credentials(),
                &striatum_core::route_state_store::CredentialRefusal {
                    provider_id: fixture::SUBSCRIPTION_PROVIDER.into(),
                    credential_id: catalog.accounts[0].credential_id.clone(),
                    code: "billing_exhausted".into(),
                },
                RECOVERY_NOW as i64 - crate::credential_fences::FENCE_PROBE_RECHECK_MS - 1,
            )
            .unwrap();
        }
        take_input_builds(&harness);
        let probe = route.call("route.select_panel", &request).await;
        assert_eq!(probe.0, subc_protocol::FrameType::Response, "{probe:?}");
        let seats = probe.1["result"]["seats"].as_array().unwrap();
        assert_eq!(
            seats.len(),
            1,
            "only one seat can own the due probe: {probe:?}"
        );
        assert!(!seats[0]["answer"]["route"].is_null());
        assert_eq!(
            seats[0]["answer"]["route"],
            baseline.1["result"]["seats"][0]["answer"]["route"]
        );
        assert_eq!(take_input_builds(&harness), [1, 2, 2]);
        if !quota {
            return;
        }
        let decision = seats[0]["answer"]["decision_id"].clone();
        let _later_panel = crate::InjectedClock::set(RECOVERY_NOW + 120_000);
        let later = route.call("route.select_panel", &request).await;
        assert_eq!(later.0, subc_protocol::FrameType::Response, "{later:?}");
        assert_eq!(
            later.1["result"]["seats"].as_array().unwrap().len(),
            0,
            "a later panel cannot reuse the same quota probe: {later:?}"
        );
        let _failure = crate::InjectedClock::set(RECOVERY_NOW + 200_000);
        let reported = route
            .call(
                "route.report",
                &json!({"decision_id":decision,"outcome":"failed"}),
            )
            .await;
        assert_eq!(
            reported.0,
            subc_protocol::FrameType::Response,
            "{reported:?}"
        );
        let _old_interval = crate::InjectedClock::set(RECOVERY_NOW + 900_000);
        harness.refresh_catalog_fixture_serves(&catalog);
        let waiting = route.call("route.select_panel", &request).await;
        assert_eq!(
            waiting.1["result"]["seats"].as_array().unwrap().len(),
            0,
            "{waiting:?}"
        );
        let _next_interval = crate::InjectedClock::set(RECOVERY_NOW + 1_100_000);
        let credentials = harness.credentials();
        let mut credentials = credentials.lock().unwrap();
        let rows = credentials.listed_credentials().to_vec();
        credentials.apply_listing(
            &cortexkit_claustrum_client::ScopedCredentialListing {
                view: "next-panel-interval".into(),
                credentials: rows,
                ..Default::default()
            },
            RECOVERY_NOW + 1_100_000,
        );
        drop(credentials);
        harness.refresh_catalog_fixture_serves(&catalog);
        let next = route.call("route.select_panel", &request).await;
        assert_eq!(
            next.1["result"]["seats"].as_array().unwrap().len(),
            1,
            "{next:?}"
        );
    }

    /// A quota route fence whose recheck has been overdue for days, with no
    /// reading to contradict it, is claimed by the panel seat that serves its
    /// route: the seat's decision owns the recovery probe, so a runner that
    /// sends without account admission still sends it exactly once.
    #[tokio::test]
    async fn panel_seat_claims_an_overdue_never_claimed_route_fence_recheck() {
        use super::super::conformance_tests::install_panel_families;
        let _clock = crate::InjectedClock::set(RECOVERY_NOW);
        let harness = Harness::new("panel-route-fence-probe");
        let mut catalog = fixture::catalog();
        catalog
            .models
            .retain(|model| model.provider == fixture::SUBSCRIPTION_PROVIDER);
        for (i, model) in catalog.models.iter_mut().enumerate() {
            model.family = Some(format!("family-{i}"));
        }
        catalog.accounts.truncate(1);
        install_catalog(&harness, &catalog);
        install_panel_families(&harness, &catalog);
        harness.edit_config(|config| {
            config["panels"]["audit"] = json!({"top_k":2,"by":"iq","extra":0,"floor":0});
            config["consumers"][fixture::SUMMARY] = json!({"owner":"prefrontal"});
        });
        *crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap() = Default::default();
        let fenced = &catalog.models[0];
        let reported = RECOVERY_NOW as i64 - 3 * 86_400_000;
        harness
            .store()
            .record_account_route_fence(&striatum_store::AccountRouteFence {
                provider: fenced.provider.clone(),
                credential_id: catalog.accounts[0].credential_id.clone(),
                model: fenced.model.clone(),
                until_ms: RECOVERY_NOW as i64 + 2 * 86_400_000,
                decision_id: "quota-report".into(),
                recorded_at: reported,
            })
            .unwrap();
        let route = harness.bind(reserved("prefrontal"), None).await;
        let routes: Vec<_> = catalog
            .models
            .iter()
            .map(|model| model.route_key())
            .collect();
        let panel = route
            .call(
                "route.select_panel",
                &json!({"class":"audit","consumer":fixture::SUMMARY,"seed":"fixed","available_routes":routes}),
            )
            .await;
        assert_eq!(panel.0, subc_protocol::FrameType::Response, "{panel:?}");
        let seat = panel.1["result"]["seats"]
            .as_array()
            .unwrap()
            .iter()
            .find(|seat| {
                let route = &seat["answer"]["route"];
                *route == fenced.route_key().as_str() || route["model"] == fenced.model.as_str()
            })
            .unwrap_or_else(|| panic!("the fenced route is seated as its probe: {panel:?}"));
        let decision = seat["answer"]["decision_id"].as_str().unwrap();
        let recheck = harness
            .store()
            .fence_rechecks()
            .unwrap()
            .into_iter()
            .find(|origin| origin.kind == "account_route")
            .expect("the route fence keeps its recheck clock");
        assert_eq!(
            recheck.claim_owner.as_deref(),
            Some(decision),
            "{recheck:?}"
        );
        assert_eq!(
            recheck.last_claimed_at,
            Some(RECOVERY_NOW as i64),
            "{recheck:?}"
        );
    }

    const ACCOUNT_RESET: u64 = RECOVERY_NOW + 600_000;
    const DISTANT_WALL: u64 = RECOVERY_NOW + 864_000_000;
    const ACCOUNT_ROUTE: &str = "example-subscription/model-c";
    const MANUAL_ROUTE: &str = "example-subscription/model-d";
    const WALL_ROUTE: &str = "example-provider/model-a";

    fn subscription_recovery_catalog(harness: &Harness) {
        let mut catalog = fixture::catalog();
        for model in &mut catalog.models {
            model.priced_per_token = false;
        }
        let mut cheap_account = catalog.accounts[0].clone();
        cheap_account.provider = fixture::PRICED_PROVIDER.into();
        cheap_account.credential_id = "cheap-credential".into();
        cheap_account.account_id = "cheap-account".into();
        catalog.accounts.push(cheap_account);
        install_catalog(harness, &catalog);
    }

    fn fence_recovery_accounts(harness: &Harness) {
        for (index, account) in fixture::catalog().accounts.into_iter().enumerate() {
            if index == 1 {
                let fingerprint = match harness
                    .credentials()
                    .lock()
                    .unwrap()
                    .listing_fingerprint(&account.credential_id)
                {
                    crate::broca_credentials::ListingLookup::Listed(fingerprint) => fingerprint,
                    _ => panic!("fixture credential must be listed"),
                };
                harness
                    .store()
                    .record_account_eligibility(&striatum_store::AccountEligibilityFact {
                        provider: fixture::SUBSCRIPTION_PROVIDER.into(),
                        credential_id: account.credential_id,
                        model: String::new(),
                        listing_fingerprint: Some(fingerprint),
                        code: "ineligible".into(),
                        observed_at: RECOVERY_NOW as i64,
                    })
                    .unwrap();
                continue;
            }
            crate::credential_fences::record(
                harness.store(),
                &harness.credentials(),
                &striatum_core::route_state_store::CredentialRefusal {
                    provider_id: fixture::SUBSCRIPTION_PROVIDER.into(),
                    credential_id: account.credential_id,
                    code: "billing_exhausted".into(),
                },
                RECOVERY_NOW as i64,
            )
            .unwrap();
        }
    }

    fn recovery_wall(harness: &Harness, key: &str, until: u64) {
        harness
            .store()
            .update_route_state(
                key,
                key,
                &striatum_core::RouteStateUpdate {
                    cooldown_until: Some(until as f64),
                    observed_at_ms: Some(RECOVERY_NOW as i64 + 1),
                    wall_class: Some(striatum_core::RouteWallClass::Quota),
                    last_error: Some("quota exhausted".into()),
                    ..Default::default()
                },
            )
            .unwrap();
    }

    fn exhaust_recovery_accounts(reset: Option<u64>) {
        let mut quota = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
        for reading in quota.readings.readings.values_mut() {
            if reading.entry["apiProvider"] != fixture::SUBSCRIPTION_PROVIDER {
                continue;
            }
            reading.received_at_ms = RECOVERY_NOW as i64;
            reading.entry["fetchedAt"] =
                json!(crate::account_selection::rfc3339(RECOVERY_NOW as i64));
            for name in ["primary", "secondary"] {
                if let Some(window) = reading.entry["usage"][name].as_object_mut() {
                    window.insert("usedPercent".into(), json!(100.0));
                    match reset {
                        Some(reset) => {
                            window.insert(
                                "resetsAt".into(),
                                json!(crate::account_selection::rfc3339(reset as i64)),
                            );
                        }
                        None => {
                            window.remove("resetsAt");
                        }
                    }
                }
            }
        }
    }

    async fn recovery_reply(policy: Value, exhaust: bool) -> Refusal {
        let _clock = crate::InjectedClock::set(RECOVERY_NOW);
        let (harness, route) = configured().await;
        subscription_recovery_catalog(&harness);
        harness.edit_config(|config| {
            config["models"][MANUAL_ROUTE] = policy;
        });
        recovery_wall(&harness, MANUAL_ROUTE, DISTANT_WALL);
        if exhaust {
            exhaust_recovery_accounts(Some(ACCOUNT_RESET));
            fence_recovery_accounts(&harness);
            recovery_wall(&harness, WALL_ROUTE, ACCOUNT_RESET + 900_000);
        } else {
            recovery_wall(&harness, ACCOUNT_ROUTE, ACCOUNT_RESET);
        }
        let available = if exhaust {
            vec![ACCOUNT_ROUTE, MANUAL_ROUTE, WALL_ROUTE]
        } else {
            vec![ACCOUNT_ROUTE, MANUAL_ROUTE]
        };
        let reply = route
            .call(
                "route.select",
                &json!({
                    "consumer":fixture::SUMMARY, "requirements":{"iq":50},
                    "available_routes":available, "hold_wait_max_s":0
                }),
            )
            .await;
        assert_eq!(reply.1["code"], "no_route", "{reply:?}");
        serde_json::from_value(reply.1).unwrap()
    }

    #[tokio::test]
    async fn no_route_recovery_ignores_pin_only_wall_for_account_reset() {
        let reply = recovery_reply(json!({"pin_only":true}), true).await;
        assert_eq!(reply.detail["reason"], "quota_or_cooldown", "{reply:?}");
        assert!(
            reply.detail["rejected"]
                .as_array()
                .unwrap()
                .iter()
                .any(|route| route["routeKey"] == ACCOUNT_ROUTE
                    && route["reason"] == "no_eligible_account"),
            "{reply:?}"
        );
        assert_eq!(reply.wait_until_ms(), Some(ACCOUNT_RESET), "{reply:?}");
    }

    #[tokio::test]
    async fn no_route_recovery_uses_admissible_wall_with_other_routes_excluded() {
        let reply = recovery_reply(json!({"not_for":[fixture::SUMMARY]}), false).await;
        assert_eq!(reply.wait_until_ms(), Some(ACCOUNT_RESET), "{reply:?}");
    }

    #[tokio::test]
    async fn no_route_recovery_message_names_the_account_route_and_reset() {
        let reply = recovery_reply(json!({"pin_only":true}), true).await;
        assert!(
            reply.message.contains(&format!(
                "Earliest route wall expiry: {ACCOUNT_ROUTE} (until_ms={ACCOUNT_RESET})"
            )),
            "{reply:?}"
        );
        assert!(
            !reply
                .message
                .contains(&format!("Earliest route wall expiry: {MANUAL_ROUTE}")),
            "{reply:?}"
        );
    }

    #[tokio::test]
    async fn no_route_recovery_only_operator_excluded_walls_is_untimed() {
        let _clock = crate::InjectedClock::set(RECOVERY_NOW);
        let (harness, route) = configured().await;
        harness.edit_config(|config| {
            config["providers"][fixture::SUBSCRIPTION_PROVIDER]["pin_only"] = json!(true);
        });
        recovery_wall(&harness, ACCOUNT_ROUTE, ACCOUNT_RESET);
        recovery_wall(&harness, MANUAL_ROUTE, DISTANT_WALL);
        let reply = route
            .call(
                "route.select",
                &json!({
                    "consumer":fixture::SUMMARY, "requirements":{"iq":50},
                    "available_routes":[ACCOUNT_ROUTE, MANUAL_ROUTE]
                }),
            )
            .await;
        assert_eq!(reply.1["code"], "no_route", "{reply:?}");
        let refusal: Refusal = serde_json::from_value(reply.1).unwrap();
        assert_eq!(refusal.wait_until_ms(), None, "{refusal:?}");
        assert!(
            !refusal.message.contains("Earliest route wall expiry"),
            "{refusal:?}"
        );
    }

    #[tokio::test]
    async fn no_route_recovery_all_inadequate_waits_for_adequate_accounts() {
        let _clock = crate::InjectedClock::set(RECOVERY_NOW);
        let (harness, route) = configured().await;
        subscription_recovery_catalog(&harness);
        harness.edit_config(|config| {
            config["consumers"][fixture::SUMMARY]["below_bar"] = json!("refuse");
        });
        for mut fact in harness.store().get_facts().unwrap() {
            fact.scores.elo = if fact.provider_id == fixture::SUBSCRIPTION_PROVIDER {
                2000.0
            } else {
                400.0
            };
            harness
                .store()
                .upsert_fact(
                    &fact,
                    striatum_core::route_state_store::FactSource::Override,
                )
                .unwrap();
        }
        exhaust_recovery_accounts(Some(ACCOUNT_RESET));
        fence_recovery_accounts(&harness);
        let reply = route
            .call(
                "route.select",
                &json!({
                    "consumer":fixture::SUMMARY, "requirements":{"iq":100}, "hold_wait_max_s":0
                }),
            )
            .await;
        assert_eq!(reply.1["detail"]["reason"], "all_inadequate", "{reply:?}");
        let refusal: Refusal = serde_json::from_value(reply.1).unwrap();
        assert_eq!(refusal.wait_until_ms(), Some(ACCOUNT_RESET), "{refusal:?}");
    }

    #[tokio::test]
    async fn no_route_recovery_accounts_blocked_keeps_a_known_reset_despite_an_unknown_account() {
        let _clock = crate::InjectedClock::set(RECOVERY_NOW);
        let (_, route) = configured().await;
        exhaust_recovery_accounts(Some(ACCOUNT_RESET));
        {
            let mut quota = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
            let reading = quota.readings.readings.values_mut().next().unwrap();
            for name in ["primary", "secondary"] {
                reading.entry["usage"][name]
                    .as_object_mut()
                    .unwrap()
                    .remove("resetsAt");
            }
        }
        let reply = route
            .call(
                "route.select",
                &json!({"consumer":fixture::SUMMARY,
            "requirements":{"iq":50}, "available_routes":[ACCOUNT_ROUTE], "hold_wait_max_s":0}),
            )
            .await;
        assert_eq!(reply.1["detail"]["reason"], "accounts_blocked", "{reply:?}");
        let refusal: Refusal = serde_json::from_value(reply.1).unwrap();
        assert_eq!(refusal.wait_until_ms(), Some(ACCOUNT_RESET), "{refusal:?}");
    }

    #[tokio::test]
    async fn no_route_recovery_accounts_blocked_without_known_resets_is_untimed() {
        let _clock = crate::InjectedClock::set(RECOVERY_NOW);
        let (_, route) = configured().await;
        exhaust_recovery_accounts(None);
        let reply = route
            .call(
                "route.select",
                &json!({"consumer":fixture::SUMMARY,
            "requirements":{"iq":50}, "available_routes":[ACCOUNT_ROUTE], "hold_wait_max_s":0}),
            )
            .await;
        assert_eq!(reply.1["detail"]["reason"], "accounts_blocked", "{reply:?}");
        let refusal: Refusal = serde_json::from_value(reply.1).unwrap();
        assert_eq!(refusal.wait_until_ms(), None, "{refusal:?}");
    }

    #[test]
    fn a_long_explanation_is_clamped_to_one_bounded_sentence() {
        let long = "x".repeat(EXPLANATION_MAX_CHARS + 50);
        let clamped = clamp_sentence(long);
        assert_eq!(clamped.chars().count(), EXPLANATION_MAX_CHARS);
        assert!(clamped.ends_with('.'));
    }

    #[test]
    fn known_recoveries_time_quota_and_quality_refusals() {
        let refusal = |reason, reset| NoRouteError {
            adequate_blockers: Default::default(),
            quality_scale: None,
            candidates: Vec::new(),
            reason,
            message: "m".into(),
            rejected: Vec::new(),
            requirements: None,
            best_rejected: None,
            earliest_reset: reset,
            earliest_reset_route: Some("provider/model".into()),
        };
        let timed = no_route_refusal(
            &refusal(RouteFailureReason::QuotaOrCooldownExhausted, Some(2_000.0)),
            1_000.0,
        );
        assert_eq!(timed.wait_until_ms(), Some(2_000));
        assert!(timed.message.contains("provider/model (until_ms=2000)"));
        let past = no_route_refusal(
            &refusal(RouteFailureReason::QuotaOrCooldownExhausted, Some(500.0)),
            1_000.0,
        );
        assert_eq!(past.wait_until_ms(), None);
        assert!(!past.message.contains("Earliest route wall expiry"));
        let quality = no_route_refusal(
            &refusal(RouteFailureReason::AllRoutesInadequate, Some(2_000.0)),
            1_000.0,
        );
        assert_eq!(quality.wait_until_ms(), Some(2_000));
        let untimed = no_route_refusal(
            &refusal(RouteFailureReason::AllRoutesInadequate, None),
            1_000.0,
        );
        assert_eq!(untimed.wait_until_ms(), None);
    }

    #[test]
    fn no_route_reply_keeps_full_rejections_and_routings_cause_groups() {
        let mut error = NoRouteError {
            candidates: Vec::new(),
            reason: RouteFailureReason::QuotaOrCooldownExhausted,
            message: "no admissible model route for requirements".into(),
            rejected: Vec::new(),
            requirements: Some(ModelRequirements {
                iq: 100.0,
                eq: 100.0,
            }),
            best_rejected: None,
            earliest_reset: None,
            earliest_reset_route: None,
            adequate_blockers: Default::default(),
            quality_scale: None,
        };
        error
            .rejected
            .push(striatum_core::model_router::RejectedRoute {
                route_key: "openai/gpt-6.1-sol".into(),
                reason: "backoff_active".into(),
                detail: Some("three failed sends".into()),
                credential_ids: Vec::new(),
            });
        error
            .adequate_blockers
            .insert("openai/gpt-6.1-sol".into(), Some(2_000.0));
        let reply = no_route_refusal(&error, 1_000.0);
        assert_eq!(reply.detail["rejected"], json!(error.rejected));
        assert_eq!(
            reply.detail["blockingCauses"],
            json!(error.blocking_causes())
        );
        let decision = crate::decision_input_for(
            "mason",
            &ModelRequirements {
                iq: 100.0,
                eq: 100.0,
            },
            None,
            Some(&error),
            &crate::SelectParams::for_record(),
            None,
            None,
        );
        assert_eq!(
            serde_json::from_str::<Value>(&decision.rejected_json).unwrap(),
            reply.detail["rejected"]
        );
        let explanation: Value =
            serde_json::from_str(decision.explanation_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            explanation["blockingCauses"],
            reply.detail["blockingCauses"]
        );
    }
    #[test]
    fn key_pool_acquire_refusals_preserve_only_known_resets() {
        for pin in [Some("pool/model"), None] {
            for reset in [Some(1_800_000_600_000_i64), None] {
                let refusal = pool_select_refusal(
                    key_pool::PoolRefusal {
                        code: striatum_core::key_pool::EXPLICIT_PROVIDER_POOL_EXHAUSTED.into(),
                        message: "private message is not a retry protocol".into(),
                        detail: Some(json!({"earliestResetAtMs":reset})),
                    },
                    pin,
                    1_800_000_000_000,
                );
                assert_eq!(refusal.wait_until_ms(), reset.map(|reset| reset as u64));
                let expected = match pin {
                    Some(pin) => Refusal::pin_unavailable(
                        pin,
                        PinUnavailableReason::QuotaExhausted,
                        reset.map(|reset| reset as u64),
                    ),
                    None => Refusal::no_route(
                        NoRouteReason::parse("accounts_blocked"),
                        reset.map(|reset| reset as u64),
                    ),
                };
                assert_eq!(refusal.code, expected.code);
                assert_eq!(refusal.detail, expected.detail);
            }
        }
    }

    #[test]
    fn pool_select_names_only_the_billing_key_that_sets_the_reset() {
        for (billing, rate_limited, expected) in
            [(2_000, 3_000, Some("credit")), (3_000, 2_000, None)]
        {
            let refusal = pool_select_refusal(
                key_pool::PoolRefusal {
                    code: striatum_core::key_pool::EXPLICIT_PROVIDER_POOL_EXHAUSTED.into(),
                    message: String::new(),
                    detail: Some(json!({"earliestResetAtMs":2_000, "keys":[
                        {"reason":"billing_exhausted", "resetAtMs":billing},
                        {"reason":"rate_limited", "resetAtMs":rate_limited},
                    ]})),
                },
                Some("pool/model"),
                1_000,
            );
            assert_eq!(refusal.limit_window(), expected);
            assert_eq!(refusal.wait_until_ms(), Some(2_000));
        }
    }
}
