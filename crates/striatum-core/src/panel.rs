//! Panel selection over the shared route admission boundary.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet, VecDeque};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crate::model_facts::{
    make_capacity_key, ModelFact, ModelRequirements, ModelRoute, FAST_SUFFIX,
};
use crate::model_router::{
    admit_routes_with_availability, compute_objective, normalized_metered_cost, CostBasis,
    ModelRouteStateSnapshot, RequiredCapabilities, REASON_DEPRECATED_UPSTREAM, REASON_EXCLUDED,
    REASON_EXCLUDED_BY_OPERATOR, REASON_NOT_AVAILABLE,
};
use crate::package_ceiling::seat_package_ceiling;
use crate::provider_model_spec::{ExclusionPolicy, RequestEntry};
use crate::routing_config::{
    demand_bar, QualityScaleRecord, RoutingConfig, DEFAULT_ROUTING_CONFIG,
};
use crate::subscription::free_before_reset::FreeResetKey;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PanelSelection {
    #[default]
    Roster,
    NPick,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PanelDiversity {
    None,
    Family,
}

/// Whose availability list a panel's seats were judged against.
///
/// A seat is only real if the thing that will SEND to it can resolve the route.
/// Panel legs do not all send through the same place: an Athena or spec consult
/// sends through Broca, while a host-run worker sends through the caller's own
/// provider list. Judging a Broca-bound seat against the caller's host list
/// rejected models Broca resolves perfectly well (the whole Kimi roster sat
/// `unavailable` for a day after its provider was renamed host-side), so the
/// substrate that sends picks the list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AvailabilitySubstrate {
    /// The caller's host provider list, which is what a host-run leg can send to.
    #[default]
    Host,
    /// Broca's send surface, with Broca's reach known for every served route.
    Broca,
    /// Broca's send surface, judged against every route the model catalog still
    /// serves because routing does not know Broca's reach for at least one of
    /// them. Unknown reach is admitted rather than refused: the served catalog
    /// excludes only routes nobody serves, and a seat Broca then fails to send
    /// is replaced when it dies, like any other dead seat.
    BrocaServedCatalog,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PanelClass {
    Audit,
    DesignReview,
    Evaluate,
    Diagnose,
    Explain,
    Spec,
    #[serde(alias = "lab")]
    Lab,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PanelOrder {
    #[default]
    Iq,
    Eq,
    Cost,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PanelExtraOrder {
    Random,
    Iq,
    Eq,
    Cost,
}

/// A complete class policy. Callers replace this value rather than merging fields
/// into a built-in default; an absent floor means there is no quality bar.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClassPanelPolicy {
    pub top_k: usize,
    pub by: PanelOrder,
    pub extra: usize,
    pub extra_by: Option<PanelExtraOrder>,
    pub floor: Option<u8>,
}

impl ClassPanelPolicy {
    pub fn default_for_class(class: PanelClass) -> Self {
        use PanelClass::*;
        use PanelExtraOrder as Extra;
        use PanelOrder as By;
        let (top_k, by, extra, extra_by, floor) = match class {
            Audit => (2, By::Iq, 1, Some(Extra::Random), Some(80)),
            Spec => (3, By::Iq, 1, Some(Extra::Random), Some(80)),
            Diagnose => (3, By::Iq, 0, None, Some(80)),
            DesignReview => (3, By::Eq, 0, None, Some(70)),
            Evaluate => (2, By::Iq, 1, Some(Extra::Eq), Some(70)),
            Explain => (1, By::Cost, 0, None, Some(70)),
            Lab => (4, By::Iq, 0, None, None),
        };
        Self {
            top_k,
            by,
            extra,
            extra_by,
            floor,
        }
    }

    pub fn width(self) -> usize {
        self.top_k + self.extra
    }

    fn validate(self) -> Result<(), InvalidPanelRequest> {
        if self.top_k == 0
            || self
                .top_k
                .checked_add(self.extra)
                .is_none_or(|width| width > 8)
            || (self.extra > 0 && self.extra_by.is_none())
            || self.floor.is_some_and(|floor| floor > 100)
        {
            return Err(InvalidPanelRequest("invalid class panel policy".into()));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PanelSpec {
    pub size: usize,
    pub iq_floor: f64,
    pub diversity: PanelDiversity,
    pub class: PanelClass,
    #[serde(default)]
    pub temperature_spread: Option<Vec<f64>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PanelRosterEntry {
    pub model: String,
    #[serde(default)]
    pub prompt_params: Map<String, Value>,
}

pub struct SelectPanelInput<'a> {
    /// Whole evidence package size, estimated by the caller. Never a request to
    /// truncate evidence or enlarge a model's budget.
    pub package_tokens: Option<usize>,
    pub panel_spec: PanelSpec,
    pub selection: PanelSelection,
    pub roster: Vec<PanelRosterEntry>,
    pub facts: Vec<ModelFact>,
    pub runtime_snapshot: Option<ModelRouteStateSnapshot>,
    pub exclude_route_keys: Vec<RequestEntry>,
    /// The operator's standing exclude list. Applied to automatic (n_pick)
    /// admission only; an explicit roster is a pin and pins bypass exclusion.
    pub operator_exclude_keys: Vec<String>,
    pub required_capabilities: Option<RequiredCapabilities>,
    /// The routes the sending substrate can reach. Which substrate that is comes
    /// from `availability_substrate`; `availability_label` labels every
    /// rejection here.
    pub available_models: HashSet<String>,
    /// The substrate whose availability `available_models` describes.
    pub availability_substrate: AvailabilitySubstrate,
    /// The text every availability rejection carries, naming the list that
    /// was consulted, so a reader of a recorded rejection can tell a route the
    /// sender cannot reach from one merely missing from the caller's host list.
    /// The caller names its substrate; routing core never names a runner.
    pub availability_label: String,
    pub is_subscription_route: Option<Box<dyn Fn(&ModelRoute) -> bool + 'a>>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PanelMember {
    pub route_key: String,
    pub prompt_params: Map<String, Value>,
    pub family: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u64>,
    /// The route's context window from the catalog fact. The consult sizes its
    /// evidence package from the smallest window among the seated members, so
    /// the window travels with the seat instead of being looked up again.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PanelRunnerUp {
    pub route_key: String,
    pub prompt_params: Map<String, Value>,
    pub family: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
    #[serde(default)]
    pub phase: PanelPhase,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum PanelPhase {
    #[default]
    #[serde(rename = "topK")]
    TopK,
    #[serde(rename = "extra")]
    Extra,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PanelSeat {
    pub slot: usize,
    pub route_key: String,
    pub reason: PanelPhase,
    pub rank: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PanelSynthesizerPin {
    pub model: String,
    pub variant: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct PanelPins {
    pub synthesizer: Option<PanelSynthesizerPin>,
}

/// Request metadata for reproducible extra draws and the stored synthesizer pin.
/// The request handler must supply the task ID when no explicit seed was sent,
/// so retries of the same task draw the same routes from unchanged candidates.
#[derive(Debug, Clone, Default)]
pub struct PanelSelectionContext {
    pub seed: String,
    pub pins: PanelPins,
    /// Fusiform's canonical model id per route key. Routes with the same id
    /// serve the same weights, so an automatic panel seats at most one of them
    /// even when their `family` labels differ. Routes absent from the map have
    /// no stated identity and are governed by the family rule alone.
    pub canonical_ids: HashMap<String, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PanelCauseReason {
    PackageTooLarge,
    PackageExceedsCeiling,
    /// Rejected by a caller-supplied exclusion for this panel request.
    Excluded,
    /// Rejected by the operator's standing exclude list. Separate from `Excluded`
    /// because the fix is different: one is loosening a config file, the other is
    /// changing what this call asked for.
    ExcludedByOperator,
    UnscoredAwaitingPlacement,
    Unavailable,
    QuotaExhausted,
    BackoffActive,
    Capability,
    BelowIqFloor,
    MissingFact,
    FamilyUnlabeled,
    FamilyDuplicate,
    /// The upstream catalog marks the route deprecated: the provider no longer
    /// serves it, so it is never seated.
    DeprecatedUpstream,
    Decommissioned,
    /// Pay-per-use, and routes that a plan covers took the seats.
    AfterPlans,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PanelCause {
    pub model: String,
    pub reason: PanelCauseReason,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// Known quota/cooldown reset in epoch milliseconds, independent of display text.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reset_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PanelShortfallCode {
    PackageUnmeetable,
    IqFloorUnmeetable,
    DiversityUnmeetable,
    SizeReduced,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PanelShortfall {
    pub code: PanelShortfallCode,
    pub detail: String,
    pub causes: Vec<PanelCause>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub funnel: Option<PanelCandidateFunnel>,
}

/// Cumulative route counts at the actual admission gates, not estimates of lost
/// seats. Earlier rejections are not tested against later gates. Adequacy counts
/// retained siblings clearing the floor plus IQ top-K seats admitted below it;
/// below-floor alternatives cannot fill an extra seat. `distinct_families`
/// counts unique family labels;
/// `initially_admitted` counts selected seats.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PanelCandidateFunnel {
    pub catalog: usize,
    pub scored: usize,
    pub operator_admitted: usize,
    pub caller_admitted: usize,
    pub reachable: usize,
    pub capability_eligible: usize,
    pub quota_eligible: usize,
    pub package_fit: usize,
    pub adequacy_eligible: usize,
    pub distinct_families: usize,
    pub initially_admitted: usize,
    pub gate_order: Vec<&'static str>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SeatedSiblingVariant {
    Base,
    Pro,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SeatedVariant {
    pub slot: usize,
    pub route_key: String,
    pub variant: SeatedSiblingVariant,
    /// The reasoning variant the seat runs at, once the routing module has
    /// applied the operator's variant overrides.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_variant: Option<String>,
    /// Which rule chose `reasoning_variant`: `pin`, `consumer`, `all` or `curated`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_variant_source: Option<String>,
    /// Overrides skipped because the catalog no longer publishes their variant.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub reasoning_variant_fallbacks: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SiblingCollapse {
    pub model: String,
    pub retained_route_key: String,
    pub collapsed_route_keys: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PanelPolicy {
    pub selection: String,
    pub class: String,
    pub top_k: usize,
    pub by: PanelOrder,
    pub extra: usize,
    pub extra_by: Option<PanelExtraOrder>,
    pub floor: Option<u8>,
    pub width: usize,
    pub seed: Option<String>,
    pub seats: Vec<PanelSeat>,
    pub pins: PanelPins,
    pub seated_variants: Vec<SeatedVariant>,
    pub sibling_collapses: Vec<SiblingCollapse>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub package_tokens: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub largest_package_ceiling: Option<usize>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub replacements: Vec<PackageSeatReplacement>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub funnel: Option<PanelCandidateFunnel>,
    /// The scale the class floor was drawn on; recorded only when
    /// `quality_at_100` is set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quality_scale: Option<QualityScaleRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PackageSeatReplacement {
    pub slot: usize,
    pub replaced_route_key: String,
    pub replacement_route_key: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SelectedPanel {
    pub candidates: Vec<crate::model_router::CandidateQualityScore>,
    pub members: Vec<PanelMember>,
    pub runner_up: Vec<PanelRunnerUp>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shortfall: Option<PanelShortfall>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub policy: Option<PanelPolicy>,
    /// Route-local availability refusals survive even when every seat is filled.
    #[serde(skip)]
    pub availability_rejections: Vec<PanelCause>,
    /// Admission evidence remains available after the scorer fills the panel,
    /// because the sender's later runner-availability or credential checks may
    /// still remove seats.
    #[serde(skip)]
    pub rejected_causes: Vec<PanelCause>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidPanelRequest(pub String);

struct Candidate {
    /// Each request costs money, and plans come first.
    paid: bool,
    price_unknown: bool,
    route: ModelRoute,
    prompt_params: Map<String, Value>,
    selection_cost: f64,
    free_reset: Option<FreeResetKey>,
    speed_score: f64,
    metered_cost: f64,
}

pub fn validate_panel_spec(spec: &PanelSpec) -> Result<(), InvalidPanelRequest> {
    if !(1..=8).contains(&spec.size) {
        return Err(InvalidPanelRequest(
            "panelSpec.size must be in 1..=8".into(),
        ));
    }
    if !spec.iq_floor.is_finite() || !(0.0..=100.0).contains(&spec.iq_floor) {
        return Err(InvalidPanelRequest(
            "panelSpec.iqFloor must be a finite number in 0..=100".into(),
        ));
    }
    if spec.temperature_spread.as_ref().is_some_and(|spread| {
        spread
            .iter()
            .any(|value| !value.is_finite() || !(0.0..=2.0).contains(value))
    }) {
        return Err(InvalidPanelRequest(
            "panelSpec.temperatureSpread values must be finite numbers in 0..=2".into(),
        ));
    }
    Ok(())
}

pub fn select_panel(input: SelectPanelInput<'_>) -> Result<SelectedPanel, InvalidPanelRequest> {
    select_panel_with_config(input, &DEFAULT_ROUTING_CONFIG)
}

pub fn select_panel_with_config(
    input: SelectPanelInput<'_>,
    config: &RoutingConfig,
) -> Result<SelectedPanel, InvalidPanelRequest> {
    let policy = ClassPanelPolicy::default_for_class(input.panel_spec.class);
    select_panel_with_policy(input, config, &policy)
}

pub fn select_panel_with_policy(
    input: SelectPanelInput<'_>,
    config: &RoutingConfig,
    class_policy: &ClassPanelPolicy,
) -> Result<SelectedPanel, InvalidPanelRequest> {
    select_panel_with_policy_context(
        input,
        config,
        class_policy,
        &PanelSelectionContext::default(),
    )
}

pub fn select_panel_with_policy_context(
    input: SelectPanelInput<'_>,
    config: &RoutingConfig,
    class_policy: &ClassPanelPolicy,
    context: &PanelSelectionContext,
) -> Result<SelectedPanel, InvalidPanelRequest> {
    select_panel_with_availability(input, config, class_policy, context, &HashMap::new())
}

/// Panels share route-local availability refusals with singular selections.
pub fn select_panel_with_availability(
    input: SelectPanelInput<'_>,
    config: &RoutingConfig,
    class_policy: &ClassPanelPolicy,
    context: &PanelSelectionContext,
    availability_rejections: &HashMap<String, String>,
) -> Result<SelectedPanel, InvalidPanelRequest> {
    class_policy.validate()?;
    if input.selection != PanelSelection::Roster || input.package_tokens.is_none() {
        return select_panel_admitted(
            &input,
            config,
            class_policy,
            context,
            availability_rejections,
        );
    }
    let tokens = input.package_tokens.unwrap();
    let mut panel = select_panel_admitted(
        &input,
        config,
        class_policy,
        context,
        availability_rejections,
    )?;
    let oversized = panel
        .members
        .iter()
        .enumerate()
        .filter_map(|(slot, member)| {
            let ceiling = seat_package_ceiling(
                &member.route_key,
                member.context_window,
                member.max_output_tokens,
            );
            (tokens > ceiling.tokens).then_some((slot, ceiling))
        })
        .collect::<Vec<_>>();
    if oversized.is_empty() {
        return Ok(panel);
    }
    let package_causes = oversized
        .iter()
        .map(|(slot, ceiling)| PanelCause {
            model: panel.members[*slot].route_key.clone(),
            reason: PanelCauseReason::PackageExceedsCeiling,
            reset_at_ms: None,
            detail: Some(package_cause_detail(
                tokens,
                ceiling,
                panel.members[*slot].max_output_tokens,
            )),
        })
        .collect::<Vec<_>>();
    let package_limits = oversized
        .iter()
        .map(|(_, ceiling)| (ceiling.route_key.clone(), ceiling.tokens))
        .collect::<Vec<_>>();
    // Keep the fitting pins, but replacements are automatic choices: the same
    // admission, adequacy, sibling ordering and lineage rules as n_pick apply.
    let required_seats = input.panel_spec.size;
    let automatic = SelectPanelInput {
        selection: PanelSelection::NPick,
        roster: Vec::new(),
        is_subscription_route: input.is_subscription_route,
        ..input
    };
    let spares = select_panel_admitted(
        &automatic,
        config,
        class_policy,
        context,
        availability_rejections,
    )?;
    let mut policy = spares.policy.expect("automatic selection records policy");
    // The spare search is not the admission funnel of the pinned roster.
    policy.funnel = None;
    let mut candidates = spares
        .members
        .into_iter()
        .chain(spares.runner_up.into_iter().map(|spare| PanelMember {
            route_key: spare.route_key,
            prompt_params: spare.prompt_params,
            family: spare.family,
            temperature: None,
            max_output_tokens: spare.max_output_tokens,
            context_window: spare.context_window,
        }))
        .collect::<Vec<_>>();
    let mut used = panel
        .members
        .iter()
        .map(|member| member.route_key.clone())
        .collect::<HashSet<_>>();
    let mut families = panel
        .members
        .iter()
        .enumerate()
        .filter(|(slot, _)| !oversized.iter().any(|(small, _)| small == slot))
        .filter_map(|(_, member)| member.family.clone())
        .collect::<HashSet<_>>();
    let mut unfilled = false;
    for (slot, ceiling) in oversized {
        let spare = candidates.iter().position(|candidate| {
            !used.contains(&candidate.route_key)
                && (automatic.panel_spec.diversity != PanelDiversity::Family
                    || candidate
                        .family
                        .as_ref()
                        .is_some_and(|family| !families.contains(family)))
        });
        let Some(index) = spare else {
            unfilled = true;
            continue;
        };
        let mut replacement = candidates.remove(index);
        replacement.temperature = panel.members[slot].temperature;
        policy.replacements.push(PackageSeatReplacement {
            slot,
            replaced_route_key: panel.members[slot].route_key.clone(),
            replacement_route_key: replacement.route_key.clone(),
            reason: format!(
                "package {tokens} tokens exceeds {} ceiling {} tokens",
                ceiling.route_key, ceiling.tokens
            ),
        });
        used.insert(replacement.route_key.clone());
        families.extend(replacement.family.clone());
        panel.members[slot] = replacement;
    }
    panel.runner_up = candidates
        .into_iter()
        .filter(|candidate| !used.contains(&candidate.route_key))
        .map(|candidate| PanelRunnerUp {
            route_key: candidate.route_key,
            prompt_params: candidate.prompt_params,
            family: candidate.family,
            max_output_tokens: candidate.max_output_tokens,
            context_window: candidate.context_window,
            phase: PanelPhase::TopK,
        })
        .collect();
    if unfilled {
        let mut causes = panel
            .shortfall
            .take()
            .map(|shortfall| shortfall.causes)
            .unwrap_or_default();
        causes.extend(package_causes);
        // No oversized pin is a sendable seat, even on a refused decision.
        panel.members.retain(|member| {
            seat_package_ceiling(
                &member.route_key,
                member.context_window,
                member.max_output_tokens,
            )
            .tokens
                >= tokens
        });
        panel.shortfall = Some(PanelShortfall {
            code: PanelShortfallCode::PackageUnmeetable,
            detail: package_refusal(tokens, panel.members.len(), required_seats, &package_limits),
            causes,
            funnel: None,
        });
    }
    policy.seated_variants = panel
        .members
        .iter()
        .enumerate()
        .map(|(slot, member)| SeatedVariant {
            slot,
            route_key: member.route_key.clone(),
            variant: sibling_variant(&member.route_key),
            reasoning_variant: None,
            reasoning_variant_source: None,
            reasoning_variant_fallbacks: Vec::new(),
        })
        .collect();
    panel.policy = Some(policy);
    Ok(panel)
}

/// A large single-seat ceiling does not mean enough independent seats can fit.
/// Report how many seats fit out of the required width, alongside each rejected
/// route's package budget.
fn package_refusal(
    tokens: usize,
    fitting: usize,
    required: usize,
    too_small: &[(String, usize)],
) -> String {
    let readers = if fitting == 0 {
        format!("none of the {required}")
    } else {
        format!("only {fitting} of the {required}")
    };
    let mut sentences = vec![format!(
        "The evidence package is {} tokens; {readers} panel seats can read that much.",
        grouped_token_count(tokens)
    )];
    // Show the closest fits first so a nearly sufficient budget is not hidden
    // behind smaller catalog entries when the message is shortened.
    let mut too_small = too_small.to_vec();
    too_small.sort_by(|a, b| b.1.cmp(&a.1));
    sentences.extend(too_small.iter().take(4).map(|(route, budget)| {
        format!(
            "{route} can read up to {} tokens.",
            grouped_token_count(*budget)
        )
    }));
    if too_small.len() > 4 {
        sentences.push(format!("{} more seats are too small.", too_small.len() - 4));
    }
    sentences.push("A seat gives evidence half of its context window after reserving room for its answer and prompt; the other half is kept for the panel's discussion. Narrow the evidence (line ranges or fewer includes) or lower the number of models for this kind of panel in the AI Model Routing settings. Nothing was sent to a model and no evidence was cut.".to_string());
    sentences.join(" ")
}

fn grouped_token_count(tokens: usize) -> String {
    let digits = tokens.to_string();
    let mut grouped = String::new();
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index) % 3 == 0 {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    grouped
}

fn package_cause_detail(
    tokens: usize,
    ceiling: &crate::package_ceiling::PackageCeiling,
    max_output_tokens: Option<u64>,
) -> String {
    use crate::package_ceiling::{
        PACKAGE_OUTPUT_RESERVE_TOKENS, SEAT_PROMPT_RESERVE_TOKENS, UNKNOWN_SEAT_OUTPUT_TOKENS,
    };
    let output = max_output_tokens
        .unwrap_or(UNKNOWN_SEAT_OUTPUT_TOKENS)
        .min(PACKAGE_OUTPUT_RESERVE_TOKENS);
    format!(
        "package {tokens} tokens exceeds {} ceiling {} tokens (window {}{}; output reserve {output}; prompt reserve {SEAT_PROMPT_RESERVE_TOKENS}; half of remaining window reserved for discussion)",
        ceiling.route_key, ceiling.tokens, ceiling.context_window,
        if ceiling.context_window_known { "" } else { " assumed: no catalog window" },
    )
}

fn select_panel_admitted(
    input: &SelectPanelInput<'_>,
    config: &RoutingConfig,
    class_policy: &ClassPanelPolicy,
    context: &PanelSelectionContext,
    availability_rejections: &HashMap<String, String>,
) -> Result<SelectedPanel, InvalidPanelRequest> {
    select_panel_admitted_inner(
        input,
        config,
        class_policy,
        context,
        availability_rejections,
        input.package_tokens,
        true,
    )
}

fn select_panel_admitted_inner(
    input: &SelectPanelInput<'_>,
    config: &RoutingConfig,
    class_policy: &ClassPanelPolicy,
    context: &PanelSelectionContext,
    availability_rejections: &HashMap<String, String>,
    package_tokens: Option<usize>,
    explain_shortfall: bool,
) -> Result<SelectedPanel, InvalidPanelRequest> {
    // Class policy owns automatic panel width and quality, so panel_spec.size
    // and panel_spec.iq_floor cannot invalidate it. The family rule below also
    // comes from class policy, not panel_spec.diversity. Legacy rosters still
    // validate and use their requested settings.
    let mut validated_spec = input.panel_spec.clone();
    let automatic = input.selection == PanelSelection::NPick;
    if automatic {
        validated_spec.size = class_policy.width();
        validated_spec.iq_floor = 0.0;
    }
    validate_panel_spec(&validated_spec)?;
    let width = validated_spec.size;

    let mut prompt_params: HashMap<String, VecDeque<Map<String, Value>>> = HashMap::new();
    let mut causes = Vec::new();
    let considered_facts = match input.selection {
        PanelSelection::Roster => roster_facts(input, &mut prompt_params, &mut causes),
        PanelSelection::NPick => input.facts.clone(),
    };

    // Explicit roster pins BYPASS BOTH exclusion lists by design: the operator's
    // model_routing.exclude reserves scarce models (kimi, anthropic/fable) from
    // automatic routing precisely SO they remain usable via deliberate roster
    // pins. Applying the list here silently shrank pinned audit panels to the
    // unexcluded seats. Availability, quota/cooldown, and capability gates
    // still apply to pins: only the exclusion predicate is roster-exempt.
    let effective_exclusions = match input.selection {
        PanelSelection::Roster => ExclusionPolicy::none(),
        PanelSelection::NPick => ExclusionPolicy {
            operator: &input.operator_exclude_keys,
            caller: &input.exclude_route_keys,
        },
    };
    // A roster pin also names its model, so it may use a catalog-marked variant.
    let config = &RoutingConfig {
        admit_named_only: input.selection == PanelSelection::Roster,
        ..*config
    };
    // Panel selection has no adequacy fallback. The zero requirements are only an
    // unused scoring input to the shared hard-admission implementation.
    let admission = admit_routes_with_availability(
        &considered_facts,
        input.runtime_snapshot.as_ref(),
        effective_exclusions,
        &[],
        input.required_capabilities,
        &input.available_models,
        &ModelRequirements { iq: 0.0, eq: 0.0 },
        config,
        availability_rejections,
    );
    let quality_scale = admission.quality_scale;
    // Shared admission is first-match. Subtract each disjoint gate population
    // in that same order, rather than calling all rejected catalog rows outages.
    let rejected_count = |reasons: &[&str]| {
        admission
            .rejected
            .iter()
            .filter(|row| reasons.contains(&row.reason.as_str()))
            .count()
    };
    let scored = considered_facts.len().saturating_sub(rejected_count(&[
        "decommissioned",
        REASON_DEPRECATED_UPSTREAM,
        "unscored_awaiting_placement",
    ]));
    let operator_admitted = scored.saturating_sub(rejected_count(&[REASON_EXCLUDED_BY_OPERATOR]));
    let caller_admitted = operator_admitted.saturating_sub(rejected_count(&[REASON_EXCLUDED]));
    let reachable = caller_admitted.saturating_sub(rejected_count(&[REASON_NOT_AVAILABLE]));
    let mut funnel = PanelCandidateFunnel {
        catalog: considered_facts.len(),
        scored,
        operator_admitted,
        caller_admitted,
        reachable,
        capability_eligible: reachable
            .saturating_sub(rejected_count(&["missing_vision", "context_too_small"])),
        gate_order: vec![
            "deprecated_upstream",
            "unscored_awaiting_placement",
            "excluded_by_operator",
            "excluded",
            "unavailable",
            "capability",
            "quota_or_backoff",
            "package_fit",
            "sibling_collapse",
            "family_labeled",
            "phase_adequacy",
            "distinct_families",
            "initially_admitted",
        ],
        ..Default::default()
    };
    let availability_label = input.availability_label.clone();
    let reset_facts = std::cell::OnceCell::new();
    causes.extend(admission.rejected.into_iter().map(|rejected| {
        // Use the same merged route/capacity deadlines as admission. Display text
        // may change independently, and must not become a retry protocol.
        let reset_at_ms = matches!(
            rejected.reason.as_str(),
            "quota_exhausted" | "cooldown_active"
        )
        .then(|| {
            reset_facts
                .get_or_init(|| {
                    let mut by_key = HashMap::new();
                    for fact in &considered_facts {
                        let key = crate::model_facts::make_route_key(
                            &fact.provider_id,
                            &fact.model_id,
                            fact.variant.as_deref(),
                        );
                        by_key.entry(key).or_insert(fact);
                    }
                    by_key
                })
                .get(&rejected.route_key)
        })
        .flatten()
        .and_then(|fact| {
            let route = crate::model_facts::fact_to_route(fact);
            let runtime =
                crate::model_router::merged_runtime_state(&route, input.runtime_snapshot.as_ref());
            if rejected.reason == "quota_exhausted" {
                runtime.quota_exhausted_until
            } else {
                runtime.cooldown_until
            }
        })
        .filter(|until| until.is_finite() && *until > 0.0)
        .map(|until| until.ceil() as i64);
        PanelCause {
            reason: match rejected.reason.as_str() {
                "decommissioned" => PanelCauseReason::Decommissioned,
                REASON_EXCLUDED => PanelCauseReason::Excluded,
                REASON_EXCLUDED_BY_OPERATOR => PanelCauseReason::ExcludedByOperator,
                REASON_DEPRECATED_UPSTREAM => PanelCauseReason::DeprecatedUpstream,
                "unscored_awaiting_placement" => PanelCauseReason::UnscoredAwaitingPlacement,
                "quota_exhausted" | "cooldown_active" => PanelCauseReason::QuotaExhausted,
                "backoff_active" => PanelCauseReason::BackoffActive,
                "missing_vision" | "context_too_small" => PanelCauseReason::Capability,
                _ => PanelCauseReason::Unavailable,
            },
            // An availability rejection names the substrate whose list was consulted.
            // Without it, a reader of a recorded rejection cannot tell a route the
            // sender genuinely cannot reach from one that is merely missing from the
            // caller's host list, and the two have different fixes.
            detail: if rejected.reason == REASON_NOT_AVAILABLE && rejected.detail.is_none() {
                Some(availability_label.clone())
            } else {
                rejected.detail
            },
            model: rejected.route_key,
            reset_at_ms,
        }
    }));
    let availability_causes = causes
        .iter()
        .filter(|cause| {
            cause.reason == PanelCauseReason::Unavailable
                && availability_rejections.contains_key(&cause.model)
        })
        .cloned()
        .collect();

    // Reserved subscription headroom is an admission wall, not an IQ failure.
    // Apply it before counting survivors so an entirely reserved panel reports
    // each route's quota cause even when a pinned roster has no IQ bar.
    let admitted = admission
        .admitted
        .into_iter()
        .filter_map(|admitted| {
            let is_subscription = crate::model_router::subscription_route_covered(
                &admitted.route,
                input.is_subscription_route.as_deref(),
            );
            if is_subscription
                && !crate::model_router::subscription_budget_available(&admitted.runtime, false)
            {
                causes.push(PanelCause {
                    model: admitted.route.capacity_key.clone(),
                    reason: PanelCauseReason::QuotaExhausted,
                    detail: Some(
                        "no live account has weekly quota above its keep-free margin".into(),
                    ),
                    reset_at_ms: reserved_headroom_reset_at_ms(&admitted.runtime),
                });
                None
            } else {
                Some((admitted, is_subscription))
            }
        })
        .collect::<Vec<_>>();
    let admitted_count = admitted.len();
    funnel.quota_eligible = admitted_count;

    let iq_bar = class_policy
        .floor
        .filter(|_| automatic)
        .map(|floor| demand_bar(quality_scale.elo, f64::from(floor), config.demand_exponent));
    let mut candidates = Vec::new();
    let mut largest_package_ceiling = None;
    let mut package_limits = Vec::new();
    for (admitted, is_subscription) in admitted {
        let model = admitted.route.capacity_key.clone();
        if input.selection == PanelSelection::NPick && package_tokens.is_some() {
            let ceiling = seat_package_ceiling(
                &admitted.route.route_key,
                context_window_tokens(&admitted.route.fact),
                admitted.route.fact.max_output_tokens,
            );
            largest_package_ceiling = Some(
                largest_package_ceiling
                    .unwrap_or(0usize)
                    .max(ceiling.tokens),
            );
            if package_tokens.unwrap() > ceiling.tokens {
                // A larger context window cannot make a below-floor route a
                // usable seat, so do not suggest it as a package-size remedy.
                if iq_bar.is_none_or(|bar| admitted.route.fact.scores.elo >= bar) {
                    package_limits.push((ceiling.route_key.clone(), ceiling.tokens));
                }
                causes.push(PanelCause {
                    model,
                    reason: PanelCauseReason::PackageTooLarge,
                    reset_at_ms: None,
                    detail: Some(package_cause_detail(
                        package_tokens.unwrap(),
                        &ceiling,
                        admitted.route.fact.max_output_tokens,
                    )),
                });
                continue;
            }
        }
        let params = match input.selection {
            PanelSelection::Roster => prompt_params
                .get_mut(&model)
                .and_then(VecDeque::pop_front)
                .unwrap_or_default(),
            PanelSelection::NPick => fact_prompt_params(&admitted.route.fact),
        };
        let paid = config.paid_after_plans
            && crate::model_router::route_is_paid(
                &admitted.route,
                is_subscription,
                input.runtime_snapshot.as_ref(),
            );
        let (objective, _) = compute_objective(
            &admitted.route,
            &admitted.runtime,
            is_subscription,
            CostBasis::OutputOnly,
            false,
            true,
        );
        candidates.push(Candidate {
            paid,
            price_unknown: objective.price_unknown,
            metered_cost: normalized_metered_cost(&admitted.route.fact),
            route: admitted.route,
            prompt_params: params,
            selection_cost: objective.selection_cost,
            free_reset: objective
                .subscription_pricing
                .as_ref()
                .and_then(|p| p.free_reset_key()),
            speed_score: objective.speed_score,
        });
    }
    funnel.package_fit = candidates.len();
    let (mut candidates, sibling_collapses) = if input.selection == PanelSelection::NPick {
        collapse_siblings(
            candidates,
            &considered_facts,
            input.panel_spec.class,
            f64::from(class_policy.floor.unwrap_or(0)),
        )
    } else {
        (candidates, Vec::new())
    };

    let enforce_family_diversity = automatic;
    // A catalog without lineage still supplies one family for diversity: `other`.
    for candidate in &mut candidates {
        candidate
            .route
            .fact
            .family
            .get_or_insert_with(|| "other".into());
    }

    if automatic {
        order_candidates(&mut candidates, class_policy.by);
        // Plans fill the seats first. A stable sort keeps the class's order
        // among them and among the paid routes that take the seats left over.
        candidates.sort_by_key(|candidate| candidate.paid);
    } else {
        candidates.sort_by(iq_cost_order);
    }
    let clears_bar =
        |candidate: &Candidate| iq_bar.is_none_or(|bar| candidate.route.fact.scores.elo >= bar);
    let mut selected = Vec::new();
    let mut seats = Vec::new();
    let mut selected_families = HashSet::new();
    // The canonical model ids already seated. Two routes of one model (a
    // maker's listing and a reseller's, say) can carry different family labels,
    // so the family rule alone could seat the same weights twice.
    let mut selected_models: HashSet<&str> = HashSet::new();
    let canonical_of = |candidate: &Candidate| {
        context
            .canonical_ids
            .get(&candidate.route.route_key)
            .map(String::as_str)
            .filter(|id| !id.trim().is_empty())
    };
    let model_seated = |candidate: &Candidate, seated: &HashSet<&str>| {
        canonical_of(candidate).is_some_and(|id| seated.contains(id))
    };
    let top_k_candidates = candidates
        .iter()
        .enumerate()
        .filter_map(|(index, candidate)| {
            if automatic && !clears_bar(candidate) {
                causes.push(below_bar_cause(candidate));
                None
            } else {
                Some(index)
            }
        })
        .collect::<Vec<_>>();
    for (rank, &index) in top_k_candidates.iter().enumerate() {
        if selected.len() == if automatic { class_policy.top_k } else { width } {
            break;
        }
        let candidate = &candidates[index];
        if enforce_family_diversity && model_seated(candidate, &selected_models) {
            continue;
        }
        if !enforce_family_diversity
            || selected_families.insert(candidate.route.fact.family.clone().unwrap())
        {
            if enforce_family_diversity {
                selected_models.extend(canonical_of(candidate));
            }
            seats.push(PanelSeat {
                slot: selected.len(),
                route_key: candidate.route.route_key.clone(),
                reason: PanelPhase::TopK,
                rank: Some(rank + 1),
            });
            selected.push(index);
        }
    }

    let mut extra_candidates = Vec::new();
    let mut random_drawn = false;
    if automatic && class_policy.extra > 0 {
        let mut extras = (0..candidates.len())
            .filter(|index| {
                !selected_families.contains(candidates[*index].route.fact.family.as_ref().unwrap())
                    && !model_seated(&candidates[*index], &selected_models)
            })
            .collect::<Vec<_>>();
        // The top-seat scan already recorded every below-floor rejection.
        extras.retain(|index| clears_bar(&candidates[*index]));
        let extra_order = class_policy.extra_by.unwrap();
        order_extras(&mut extras, &candidates, extra_order);
        let random = extra_order == PanelExtraOrder::Random;
        if random {
            extras = draw_extras(extras, &candidates, &context.seed);
        } else {
            extras.sort_by_key(|index| candidates[*index].paid);
        }
        let mut seated_extras = 0;
        for (rank, &index) in extras.iter().enumerate() {
            if seated_extras == class_policy.extra {
                break;
            }
            if model_seated(&candidates[index], &selected_models) {
                continue;
            }
            if selected_families.insert(candidates[index].route.fact.family.clone().unwrap()) {
                selected_models.extend(canonical_of(&candidates[index]));
                seats.push(PanelSeat {
                    slot: selected.len(),
                    route_key: candidates[index].route.route_key.clone(),
                    reason: PanelPhase::Extra,
                    rank: (!random).then_some(rank + 1),
                });
                selected.push(index);
                seated_extras += 1;
                random_drawn |= random;
            }
        }
        extra_candidates = extras;
    }

    if enforce_family_diversity {
        for (index, candidate) in candidates.iter().enumerate() {
            if selected.contains(&index) {
                continue;
            }
            if selected_families.contains(candidate.route.fact.family.as_ref().unwrap()) {
                causes.push(PanelCause {
                    model: candidate.route.capacity_key.clone(),
                    reason: PanelCauseReason::FamilyDuplicate,
                    reset_at_ms: None,
                    detail: None,
                });
            } else if let Some(id) =
                canonical_of(candidate).filter(|id| selected_models.contains(id))
            {
                causes.push(PanelCause {
                    model: candidate.route.capacity_key.clone(),
                    reason: PanelCauseReason::FamilyDuplicate,
                    reset_at_ms: None,
                    detail: Some(format!("same model as a seated route (canonical id {id})")),
                });
            } else if candidate.paid
                && clears_bar(candidate)
                && selected.iter().any(|&index| !candidates[index].paid)
            {
                causes.push(PanelCause {
                    model: candidate.route.capacity_key.clone(),
                    reason: PanelCauseReason::AfterPlans,
                    reset_at_ms: None,
                    detail: Some("plans filled the seats, and paid use comes after plans".into()),
                });
            }
        }
    }

    let eligible = candidates
        .iter()
        .enumerate()
        .filter(|(index, candidate)| selected.contains(index) || clears_bar(candidate))
        .map(|(_, candidate)| candidate)
        .collect::<Vec<_>>();
    funnel.adequacy_eligible = eligible.len();
    funnel.distinct_families = eligible
        .iter()
        .filter_map(|candidate| candidate.route.fact.family.as_ref())
        .collect::<HashSet<_>>()
        .len();

    // Preserve phase order even when an extra ranks ahead of a topK seat under
    // a different ordering. Temperatures are assigned after slot order is fixed.
    let mut members = selected
        .iter()
        .map(|&index| {
            let candidate = &candidates[index];
            PanelMember {
                route_key: candidate.route.route_key.clone(),
                prompt_params: candidate.prompt_params.clone(),
                family: candidate.route.fact.family.clone(),
                temperature: None,
                max_output_tokens: candidate.route.fact.max_output_tokens,
                context_window: context_window_tokens(&candidate.route.fact),
            }
        })
        .collect::<Vec<_>>();
    let runner_up = top_k_candidates
        .into_iter()
        .map(|index| (index, PanelPhase::TopK))
        .chain(
            extra_candidates
                .into_iter()
                .map(|index| (index, PanelPhase::Extra)),
        )
        .filter(|(index, _)| !selected.contains(index))
        .map(|(index, phase)| {
            let candidate = &candidates[index];
            PanelRunnerUp {
                route_key: candidate.route.route_key.clone(),
                prompt_params: candidate.prompt_params.clone(),
                family: candidate.route.fact.family.clone(),
                max_output_tokens: candidate.route.fact.max_output_tokens,
                context_window: context_window_tokens(&candidate.route.fact),
                phase,
            }
        })
        .collect();
    if let Some(spread) = &input.panel_spec.temperature_spread {
        for (member, temperature) in members.iter_mut().zip(spread.iter().copied()) {
            member.temperature = Some(temperature);
        }
    }

    let size_reduced = || {
        (
            PanelShortfallCode::SizeReduced,
            format!(
                "only {} of {} requested panel slots can be served",
                members.len(),
                width
            ),
        )
    };
    // A rejected route is not necessarily a lost seat: it may share a seated
    // family or fail the class floor even with an unlimited package budget.
    // Probe the same selector without recursively probing diagnostics. Package
    // fit is binding only if removing that gate adds seats. Otherwise test the
    // floor on the package-unconstrained pool, so a route blocked by both gates
    // does not turn an adequacy shortage into an invented diversity shortage.
    let package_blocked = package_tokens.is_some()
        && members.len() < width
        && causes
            .iter()
            .any(|cause| cause.reason == PanelCauseReason::PackageTooLarge)
        && (!explain_shortfall
            || select_panel_admitted_inner(
                input,
                config,
                class_policy,
                context,
                availability_rejections,
                None,
                false,
            )?
            .members
            .len()
                > members.len());
    let floor_blocked = !package_blocked
        && members.len() < width
        && iq_bar.is_some()
        && (!explain_shortfall
            || select_panel_admitted_inner(
                input,
                config,
                &ClassPanelPolicy {
                    floor: None,
                    ..*class_policy
                },
                context,
                availability_rejections,
                None,
                false,
            )?
            .members
            .len()
                > members.len());
    let shortfall_kind = if package_blocked {
        Some((
            PanelShortfallCode::PackageUnmeetable,
            package_refusal(
                package_tokens.unwrap(),
                members.len(),
                width,
                &package_limits,
            ),
        ))
    } else if admitted_count == 0 {
        Some(size_reduced())
    } else if let Some(bar) = iq_bar.filter(|_| floor_blocked) {
        Some((
            PanelShortfallCode::IqFloorUnmeetable,
            format!(
                "only {} of {width} requested panel slots can be filled with demand bar {bar:.2}",
                members.len()
            ),
        ))
    } else if enforce_family_diversity && members.len() < width {
        Some((
            PanelShortfallCode::DiversityUnmeetable,
            format!(
                "only {} distinct labeled families can fill {} requested slots",
                members.len(),
                width
            ),
        ))
    } else if members.len() < width {
        Some(size_reduced())
    } else {
        None
    };

    funnel.initially_admitted = members.len();
    let shortfall = shortfall_kind.map(|(code, detail)| {
        let missing_causes = if automatic {
            width
                .saturating_sub(members.len())
                .saturating_sub(causes.len())
        } else {
            usize::from(causes.is_empty())
        };
        for _ in 0..missing_causes {
            causes.push(PanelCause {
                model: "<unfilled-slot>".into(),
                reset_at_ms: None,
                reason: PanelCauseReason::Unavailable,
                detail: None,
            });
        }
        PanelShortfall {
            code,
            detail,
            // Withdrawn models cannot help fill a missing seat. Keep their
            // rejection for explain, not among the shortfall's alternatives.
            causes: causes
                .iter()
                .filter(|cause| cause.reason != PanelCauseReason::Decommissioned)
                .cloned()
                .collect(),
            funnel: automatic.then(|| funnel.clone()),
        }
    });

    for collapse in &sibling_collapses {
        causes.extend(
            collapse
                .collapsed_route_keys
                .iter()
                .map(|route| PanelCause {
                    model: route.clone(),
                    reason: PanelCauseReason::FamilyDuplicate,
                    reset_at_ms: None,
                    detail: Some(format!(
                        "same model as retained sibling {}",
                        collapse.retained_route_key
                    )),
                }),
        );
    }

    let policy = (input.selection == PanelSelection::NPick).then(|| PanelPolicy {
        funnel: Some(funnel),
        package_tokens,
        largest_package_ceiling,
        replacements: Vec::new(),
        selection: "class_policy".into(),
        class: match input.panel_spec.class {
            PanelClass::Audit => "audit",
            PanelClass::DesignReview => "design_review",
            PanelClass::Evaluate => "evaluate",
            PanelClass::Diagnose => "diagnose",
            PanelClass::Explain => "explain",
            PanelClass::Spec => "spec",
            PanelClass::Lab => "lab",
        }
        .into(),
        top_k: class_policy.top_k,
        by: class_policy.by,
        extra: class_policy.extra,
        extra_by: class_policy.extra_by.filter(|_| class_policy.extra > 0),
        floor: class_policy.floor,
        width,
        seed: random_drawn.then(|| context.seed.clone()),
        seats,
        pins: context.pins.clone(),
        seated_variants: members
            .iter()
            .enumerate()
            .map(|(slot, member)| SeatedVariant {
                slot,
                route_key: member.route_key.clone(),
                variant: sibling_variant(&member.route_key),
                reasoning_variant: None,
                reasoning_variant_source: None,
                reasoning_variant_fallbacks: Vec::new(),
            })
            .collect(),
        sibling_collapses,
        quality_scale: QualityScaleRecord::for_config(quality_scale, config),
    });

    let eligible_keys: HashSet<_> = eligible
        .iter()
        .map(|c| c.route.route_key.as_str())
        .collect();
    let mut quality_candidates = considered_facts
        .iter()
        .filter(|fact| !fact.decommissioned)
        .map(|fact| {
            let key = crate::model_facts::make_route_key(
                &fact.provider_id,
                &fact.model_id,
                fact.variant.as_deref(),
            );
            crate::model_router::CandidateQualityScore::from_fact(
                fact,
                eligible_keys.contains(key.as_str()),
            )
        })
        .collect::<Vec<_>>();
    quality_candidates.sort_by(|a, b| a.route_key.cmp(&b.route_key));
    Ok(SelectedPanel {
        candidates: quality_candidates,
        availability_rejections: availability_causes,
        rejected_causes: causes,
        members,
        runner_up,
        shortfall,
        policy,
    })
}

fn reserved_headroom_reset_at_ms(runtime: &crate::model_router::RouteRuntimeState) -> Option<i64> {
    // Reserved quota is unavailable to panel seats even though it is not a hard
    // wall. Preserve the known weekly reset separately from the display wording.
    runtime.subscription_pool.as_ref().and_then(|pool| {
        pool.plans
            .iter()
            .flat_map(|plan| &plan.accounts)
            .map(|account| account.hours_to_reset)
            .filter(|hours| hours.is_finite() && *hours > 0.0)
            .reduce(f64::min)
            .map(|hours| {
                pool.now_ms
                    .saturating_add((hours * 3_600_000.0).ceil() as i64)
            })
    })
}

#[cfg(test)]
mod reset_tests {
    use super::*;

    #[test]
    fn panel_static_rejections_do_not_copy_the_catalog_for_each_rejection() {
        use crate::model_facts::FACT_TO_ROUTE_CALLS;
        use sha2::{Digest, Sha256};
        let example = crate::model_facts_seed::model_facts_seed()
            .iter()
            .find(|fact| {
                !fact.decommissioned
                    && fact.score_provenance != crate::ScoreProvenance::Unscored
                    && fact.model_kind.is_none()
            })
            .unwrap();
        let facts: Vec<_> = (0..1000)
            .map(|i| {
                let mut fact = example.clone();
                fact.provider_id = "p".into();
                fact.model_id = format!("model-{i:04}");
                fact.variant = None;
                fact.family = Some(format!("family-{i}"));
                fact
            })
            .collect();
        let now = 1_800_000_000_000.0;
        let mut snapshot = ModelRouteStateSnapshot {
            now,
            ..Default::default()
        };
        snapshot
            .by_route
            .entry("p/model-0999".into())
            .or_default()
            .cooldown_until = Some(now + 1_000.0);
        FACT_TO_ROUTE_CALLS.with(|count| count.set(0));
        let panel = select_panel(SelectPanelInput {
            package_tokens: None,
            panel_spec: PanelSpec {
                class: PanelClass::Audit,
                size: 3,
                iq_floor: 0.0,
                diversity: PanelDiversity::Family,
                temperature_spread: None,
            },
            selection: PanelSelection::NPick,
            roster: Vec::new(),
            available_models: facts
                .iter()
                .skip(900)
                .map(|fact| make_capacity_key(&fact.provider_id, &fact.model_id))
                .collect(),
            facts,
            runtime_snapshot: Some(snapshot),
            exclude_route_keys: Vec::new(),
            operator_exclude_keys: Vec::new(),
            required_capabilities: None,
            availability_substrate: AvailabilitySubstrate::Host,
            availability_label: "host".into(),
            is_subscription_route: None,
        })
        .unwrap();
        assert_eq!(panel.members.len(), 3);
        assert!(panel
            .rejected_causes
            .iter()
            .any(|cause| cause.model == "p/model-0999"
                && cause.reset_at_ms == Some(now as i64 + 1_000)));
        let digest = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&(&panel, &panel.rejected_causes)).unwrap())
        );
        assert_eq!(
            digest,
            "a5fe7776d3bb4348b8342fa5db56390b6cba9d95d75534b42af44d71a5fdec7c"
        );
        let calls = FACT_TO_ROUTE_CALLS.with(|count| count.get());
        println!("panel_fact_copies={calls}; diagnostic_sha256={digest}");
        assert!(
            calls < 10_000,
            "{calls} full route copies; diagnostic bytes sha256={digest}"
        );
    }

    #[test]
    fn reserved_headroom_shortfall_retains_earliest_known_weekly_reset() {
        use crate::subscription::{QuotaAccount, SubscriptionPlan, SubscriptionPool};
        let account = |hours_to_reset| QuotaAccount {
            weekly_used: 99.0,
            weekly_remaining_fraction: 0.01,
            hours_to_reset,
            short_walled: false,
            short_windows: vec![],
            banked_resets: 0,
            banked_expires_at_ms: None,
            banked_credit_expiries_ms: Vec::new(),
            banked_kind_expiries_ms: Vec::new(),
            scoped_windows: Vec::new(),
            prepaid_credits: false,
        };
        let runtime = crate::model_router::RouteRuntimeState {
            subscription_pool: Some(std::sync::Arc::new(SubscriptionPool {
                now_ms: 1791682778812,
                plans: vec![SubscriptionPlan {
                    tier: None,
                    plan: None,
                    measured: None,
                    fee_usd: 0.0,
                    accounts: vec![account(2.0), account(1.0), account(f64::NAN)],
                }],
                ..Default::default()
            })),
            ..Default::default()
        };
        let cause = PanelCause {
            model: "anthropic/claude-opus-5-5".into(),
            reason: PanelCauseReason::QuotaExhausted,
            detail: Some("no live account has weekly quota above its keep-free margin".into()),
            reset_at_ms: reserved_headroom_reset_at_ms(&runtime),
        };
        assert_eq!(cause.reset_at_ms, Some(1791686378812));
        let wire = serde_json::to_value(&cause).unwrap();
        assert_eq!(wire["reset_at_ms"], 1791686378812i64);
        assert_eq!(
            wire["detail"],
            "no live account has weekly quota above its keep-free margin"
        );
        let unknown = PanelCause {
            reset_at_ms: reserved_headroom_reset_at_ms(&Default::default()),
            ..cause
        };
        assert!(serde_json::to_value(&unknown)
            .unwrap()
            .get("reset_at_ms")
            .is_none());
    }
}

/// A catalog context window as whole tokens; absent, non-finite or non-positive
/// windows read as unknown so the caller applies its own conservative default.
fn context_window_tokens(fact: &ModelFact) -> Option<u64> {
    fact.context_window
        .filter(|window| window.is_finite() && *window >= 1.0)
        .map(|window| window as u64)
}

fn roster_facts(
    input: &SelectPanelInput<'_>,
    prompt_params: &mut HashMap<String, VecDeque<Map<String, Value>>>,
    causes: &mut Vec<PanelCause>,
) -> Vec<ModelFact> {
    let facts_by_model: HashMap<String, &ModelFact> = input
        .facts
        .iter()
        .map(|fact| (make_capacity_key(&fact.provider_id, &fact.model_id), fact))
        .collect();
    let mut matched_facts = Vec::new();
    for entry in &input.roster {
        match facts_by_model.get(&entry.model) {
            Some(fact) => {
                matched_facts.push((*fact).clone());
                prompt_params
                    .entry(entry.model.clone())
                    .or_default()
                    .push_back(entry.prompt_params.clone());
            }
            None => causes.push(PanelCause {
                model: entry.model.clone(),
                reason: PanelCauseReason::MissingFact,
                reset_at_ms: None,
                detail: None,
            }),
        }
    }
    matched_facts
}

fn fact_prompt_params(fact: &ModelFact) -> Map<String, Value> {
    fact.prompt_defaults
        .as_ref()
        .and_then(|defaults| serde_json::to_value(defaults).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default()
}

fn below_bar_cause(candidate: &Candidate) -> PanelCause {
    PanelCause {
        model: candidate.route.capacity_key.clone(),
        reason: PanelCauseReason::BelowIqFloor,
        reset_at_ms: None,
        detail: None,
    }
}

fn order_candidates(candidates: &mut [Candidate], order: PanelOrder) {
    candidates.sort_by(|a, b| candidate_order(a, b, order));
}

fn candidate_order(a: &Candidate, b: &Candidate, order: PanelOrder) -> Ordering {
    match order {
        PanelOrder::Iq => iq_lineage_order(a, b),
        PanelOrder::Eq => b
            .route
            .fact
            .scores
            .eq
            .total_cmp(&a.route.fact.scores.eq)
            .then_with(|| iq_lineage_order(a, b)),
        PanelOrder::Cost => cost_primary_order(a, b),
    }
}

fn order_extras(indices: &mut [usize], candidates: &[Candidate], order: PanelExtraOrder) {
    indices.sort_by(|a, b| {
        let (a, b) = (&candidates[*a], &candidates[*b]);
        match order {
            PanelExtraOrder::Random => a.route.route_key.cmp(&b.route.route_key),
            PanelExtraOrder::Iq => candidate_order(a, b, PanelOrder::Iq),
            PanelExtraOrder::Eq => candidate_order(a, b, PanelOrder::Eq),
            PanelExtraOrder::Cost => candidate_order(a, b, PanelOrder::Cost),
        }
    });
}

/// Draw both the initial extra seats and all their replacement spares now, so a
/// resumed consult needs no random cursor. The pool arrives sorted by route key;
/// removing every route in the winning family leaves the remaining order intact.
///
/// A draw keeps one route of its family, so the routes that a plan covers are
/// drawn first. A paid route can then only stand for a family without a plan.
fn draw_extras(pool: Vec<usize>, candidates: &[Candidate], seed: &str) -> Vec<usize> {
    let family = |index: usize| &candidates[index].route.fact.family;
    let (covered, paid): (Vec<usize>, Vec<usize>) =
        pool.into_iter().partition(|index| !candidates[*index].paid);
    let mut draws: Vec<usize> = Vec::new();
    for mut pool in [covered, paid] {
        pool.retain(|index| draws.iter().all(|drawn| family(*drawn) != family(*index)));
        while !pool.is_empty() {
            let digest = Sha256::digest(format!("{seed}\n{}", draws.len()).as_bytes());
            let value = u64::from_be_bytes(digest[..8].try_into().unwrap());
            let winner = pool[(value % pool.len() as u64) as usize];
            draws.push(winner);
            pool.retain(|index| family(*index) != family(winner));
        }
    }
    draws
}

fn iq_cost_order(a: &Candidate, b: &Candidate) -> Ordering {
    b.route
        .fact
        .scores
        .elo
        .total_cmp(&a.route.fact.scores.elo)
        .then_with(|| price_order(a, b))
        .then_with(|| b.speed_score.total_cmp(&a.speed_score))
        .then_with(|| a.metered_cost.total_cmp(&b.metered_cost))
        .then_with(|| a.route.route_key.cmp(&b.route.route_key))
}

fn iq_lineage_order(a: &Candidate, b: &Candidate) -> Ordering {
    b.route
        .fact
        .scores
        .elo
        .total_cmp(&a.route.fact.scores.elo)
        .then_with(|| price_order(a, b))
        .then_with(|| b.speed_score.total_cmp(&a.speed_score))
        .then_with(|| a.metered_cost.total_cmp(&b.metered_cost))
        .then_with(|| a.route.fact.family.cmp(&b.route.fact.family))
        .then_with(|| a.route.route_key.cmp(&b.route.route_key))
}

fn cost_primary_order(a: &Candidate, b: &Candidate) -> Ordering {
    price_order(a, b)
        .then_with(|| b.speed_score.total_cmp(&a.speed_score))
        .then_with(|| a.metered_cost.total_cmp(&b.metered_cost))
        .then_with(|| a.route.route_key.cmp(&b.route.route_key))
}

fn price_order(a: &Candidate, b: &Candidate) -> Ordering {
    a.price_unknown
        .cmp(&b.price_unknown)
        .then_with(|| a.selection_cost.total_cmp(&b.selection_cost))
        .then_with(|| FreeResetKey::compare(a.free_reset, b.free_reset))
}

fn sibling_group_key(route: &ModelRoute, capacity_keys: &HashSet<String>) -> String {
    for suffix in [FAST_SUFFIX, "-pro"] {
        if let Some(base_model) = route.model_id.strip_suffix(suffix) {
            let base_key = make_capacity_key(&route.provider_id, base_model);
            if capacity_keys.contains(&base_key) {
                return base_key;
            }
        }
    }
    route.capacity_key.clone()
}

fn collapse_siblings(
    candidates: Vec<Candidate>,
    known_facts: &[ModelFact],
    class: PanelClass,
    floor: f64,
) -> (Vec<Candidate>, Vec<SiblingCollapse>) {
    let prefer_pro = matches!(
        class,
        PanelClass::Diagnose | PanelClass::Audit | PanelClass::Spec
    ) && floor >= 80.0;
    let capacity_keys: HashSet<String> = known_facts
        .iter()
        .map(|fact| make_capacity_key(&fact.provider_id, &fact.model_id))
        .collect();
    let mut groups: Vec<(String, Vec<Candidate>)> = Vec::new();
    let mut indices = HashMap::new();
    for candidate in candidates {
        let group_key = sibling_group_key(&candidate.route, &capacity_keys);
        let index = *indices.entry(group_key.clone()).or_insert_with(|| {
            groups.push((group_key, Vec::new()));
            groups.len() - 1
        });
        groups[index].1.push(candidate);
    }

    let mut collapsed_candidates = Vec::new();
    let mut collapses = Vec::new();

    for (base_key, mut group) in groups {
        // A paid sibling never takes the place of one that a plan covers,
        // whichever of them the class would rather have.
        let has_covered = group.iter().any(|candidate| !candidate.paid);
        let may_stay = |candidate: &Candidate| !(has_covered && candidate.paid);
        let pro_key = format!("{base_key}-pro");
        let has_pro = group
            .iter()
            .any(|candidate| may_stay(candidate) && candidate.route.capacity_key == pro_key);
        let preferred_key = if prefer_pro && has_pro {
            pro_key.as_str()
        } else {
            base_key.as_str()
        };
        let selected_index = group
            .iter()
            .enumerate()
            .filter(|(_, candidate)| {
                may_stay(candidate) && candidate.route.capacity_key == preferred_key
            })
            .min_by(|(_, a), (_, b)| {
                let a_is_variant = a.route.route_key != a.route.capacity_key;
                let b_is_variant = b.route.route_key != b.route.capacity_key;
                a_is_variant
                    .cmp(&b_is_variant)
                    .then_with(|| a.route.route_key.cmp(&b.route.route_key))
            })
            .map(|(index, _)| index)
            .or_else(|| group.iter().position(may_stay));
        let Some(selected_index) = selected_index else {
            continue;
        };
        let retained = group.remove(selected_index);
        let retained_route_key = retained.route.route_key.clone();
        let collapsed_route_keys: Vec<String> = group
            .iter()
            .map(|candidate| candidate.route.route_key.clone())
            .collect();
        if !collapsed_route_keys.is_empty() {
            collapses.push(SiblingCollapse {
                model: base_key,
                retained_route_key,
                collapsed_route_keys,
            });
        }
        collapsed_candidates.push(retained);
    }

    (collapsed_candidates, collapses)
}

fn sibling_variant(route_key: &str) -> SeatedSiblingVariant {
    // The key may end in a variant, and a model's own id may hold slashes.
    if route_key
        .split('/')
        .skip(1)
        .any(|part| part.ends_with("-pro"))
    {
        SeatedSiblingVariant::Pro
    } else {
        SeatedSiblingVariant::Base
    }
}
