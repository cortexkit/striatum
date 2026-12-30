//! Panel selection over the shared route admission boundary.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize, Serializer};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crate::model_facts::{ModelFact, ModelRoute, FAST_SUFFIX};
use crate::model_identity::compare_legacy_route_keys;
use crate::model_router::{
    compute_objective, normalized_metered_cost, CostBasis, ModelRouteStateSnapshot,
    RequiredCapabilities, REASON_DEPRECATED_UPSTREAM, REASON_EXCLUDED, REASON_EXCLUDED_BY_OPERATOR,
    REASON_NOT_AVAILABLE,
};
use crate::package_ceiling::seat_package_ceiling;
use crate::provider_model_spec::{ExclusionPolicy, RequestEntry};
use crate::routing_config::{demand_bar, QualityScaleRecord, RoutingConfig};
use crate::subscription::free_before_reset::FreeResetKey;
use crate::{CapacityId, RouteId};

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
    pub class: PanelClass,
    #[serde(default)]
    pub temperature_spread: Option<Vec<f64>>,
}

pub struct SelectPanelInput<'a> {
    /// Whole evidence package size, estimated by the caller. Never a request to
    /// truncate evidence or enlarge a model's budget.
    pub package_tokens: Option<usize>,
    pub panel_spec: PanelSpec,
    pub facts: Vec<ModelFact>,
    pub runtime_snapshot: Option<ModelRouteStateSnapshot>,
    pub exclude_route_keys: Vec<RequestEntry>,
    /// The operator's standing exclude list.
    pub operator_exclude_keys: Vec<String>,
    pub computed_operator_exclusions: Vec<RouteId>,
    pub required_capabilities: Option<RequiredCapabilities>,
    /// The routes the sending substrate can reach. Which substrate that is comes
    /// from `availability_substrate`; `availability_label` labels every
    /// rejection here.
    pub available_models: crate::RouteSet,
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
    #[serde(rename = "routeKey", serialize_with = "serialize_panel_key")]
    pub route_id: RouteId,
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

impl PanelMember {
    pub fn legacy_route_key(&self) -> String {
        self.route_id.legacy_route_key()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", bound(serialize = "K: PanelKey"))]
pub struct PanelRunnerUp<K = RouteId> {
    #[serde(rename = "routeKey", serialize_with = "serialize_panel_key")]
    pub route: K,
    pub prompt_params: Map<String, Value>,
    pub family: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
    #[serde(default)]
    pub phase: PanelPhase,
}

impl PanelRunnerUp {
    pub fn legacy_route_key(&self) -> String {
        self.route.legacy_route_key()
    }
}

/// A runner-up read from legacy JSON carries wire text, not a ranked route ID.
pub type WirePanelRunnerUp = PanelRunnerUp<String>;

trait PanelKey {
    fn serialize_key<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error>;
}

impl PanelKey for RouteId {
    fn serialize_key<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.legacy_route_key())
    }
}

impl PanelKey for String {
    fn serialize_key<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self)
    }
}

fn serialize_panel_key<K: PanelKey, S: Serializer>(
    key: &K,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    key.serialize_key(serializer)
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
    #[serde(rename = "routeKey", serialize_with = "serialize_panel_key")]
    pub route_id: RouteId,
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
    /// serve the same weights, so a panel seats at most one of them
    /// even when their `family` labels differ. Routes absent from the map have
    /// no stated identity and are governed by the family rule alone.
    pub canonical_ids: HashMap<RouteId, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PanelCauseReason {
    PackageTooLarge,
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
    #[serde(rename = "model", serialize_with = "serialize_panel_key")]
    pub subject: PanelSubject,
    pub reason: PanelCauseReason,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// Known quota/cooldown reset in epoch milliseconds, independent of display text.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reset_at_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PanelSubject {
    Route(RouteId),
    Capacity(CapacityId),
    None,
}

impl PanelSubject {
    pub fn legacy_model(&self) -> String {
        match self {
            Self::Route(route) => route.legacy_route_key(),
            Self::Capacity(capacity) => capacity.legacy_capacity_key(),
            Self::None => "<unfilled-slot>".into(),
        }
    }
}

impl PanelKey for PanelSubject {
    fn serialize_key<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.legacy_model())
    }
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
    pub funnel: PanelCandidateFunnel,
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
    #[serde(rename = "model", serialize_with = "serialize_panel_key")]
    pub capacity: CapacityId,
    #[serde(rename = "retainedRouteKey", serialize_with = "serialize_panel_key")]
    pub retained_route: RouteId,
    #[serde(
        rename = "collapsedRouteKeys",
        serialize_with = "serialize_collapsed_routes"
    )]
    pub collapsed_routes: Vec<RouteId>,
}

impl PanelKey for CapacityId {
    fn serialize_key<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.legacy_capacity_key())
    }
}

fn serialize_collapsed_routes<S: Serializer>(
    routes: &[RouteId],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(routes.iter().map(RouteId::legacy_route_key))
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
    pub funnel: PanelCandidateFunnel,
    /// The scale the class floor was drawn on; recorded only when
    /// `quality_at_100` is set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quality_scale: Option<QualityScaleRecord>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SelectedPanel {
    pub candidates: Vec<crate::model_router::CandidateQualityScore>,
    pub members: Vec<PanelMember>,
    pub runner_up: Vec<PanelRunnerUp>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shortfall: Option<PanelShortfall>,
    pub policy: PanelPolicy,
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

fn validate_panel_spec(spec: &PanelSpec) -> Result<(), InvalidPanelRequest> {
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

/// Panels share route-local availability refusals with singular selections.
pub fn select_panel_with_availability(
    input: SelectPanelInput<'_>,
    config: &RoutingConfig,
    class_policy: &ClassPanelPolicy,
    context: &PanelSelectionContext,
    availability_rejections: &crate::AvailabilityRejections,
) -> Result<SelectedPanel, InvalidPanelRequest> {
    class_policy.validate()?;
    select_panel_admitted(
        &input,
        config,
        class_policy,
        context,
        availability_rejections,
        input.package_tokens,
        true,
    )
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
    availability_rejections: &crate::AvailabilityRejections,
    package_tokens: Option<usize>,
    explain_shortfall: bool,
) -> Result<SelectedPanel, InvalidPanelRequest> {
    validate_panel_spec(&input.panel_spec)?;
    let width = class_policy.width();

    let mut causes = Vec::new();
    let considered_facts = &input.facts;
    // Panel selection ranks by phase after the shared hard-admission checks.
    let admission = crate::model_router::admit_without_demand(
        considered_facts,
        input.runtime_snapshot.as_ref(),
        ExclusionPolicy {
            operator: &input.operator_exclude_keys,
            computed_operator: &input.computed_operator_exclusions,
            caller: &input.exclude_route_keys,
        },
        &[],
        input.required_capabilities,
        &input.available_models,
        config,
        availability_rejections,
        false,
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
    let mut availability_causes = Vec::new();
    for rejected in admission.rejected {
        let route = rejected.route_id;
        // Use the same merged route/capacity deadlines as admission. Display text
        // may change independently, and must not become a retry protocol.
        let reset_at_ms = matches!(
            rejected.reason.as_str(),
            "quota_exhausted" | "cooldown_active"
        )
        .then(|| {
            let runtime = crate::model_router::merged_runtime_state(
                route.as_view(),
                input.runtime_snapshot.as_ref(),
            );
            if rejected.reason == "quota_exhausted" {
                runtime.quota_exhausted_until
            } else {
                runtime.cooldown_until
            }
        })
        .flatten()
        .filter(|until| until.is_finite() && *until > 0.0)
        .map(|until| until.ceil() as i64);
        let cause = PanelCause {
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
            subject: PanelSubject::Route(route.clone()),
            reset_at_ms,
        };
        if cause.reason == PanelCauseReason::Unavailable
            && (availability_rejections
                .exact_reason(route.as_view())
                .is_some()
                || (route.variant().is_none()
                    && availability_rejections
                        .chat_classification(route.as_view())
                        .is_some()))
        {
            availability_causes.push(cause.clone());
        }
        causes.push(cause);
    }

    // Reserved subscription headroom is an admission wall, not an IQ failure.
    // Apply it before counting survivors so an entirely reserved panel reports
    // each route's quota cause even when its class has no IQ bar.
    let admitted = admission
        .admitted
        .into_iter()
        .filter_map(|(route, runtime)| {
            let is_subscription = crate::model_router::subscription_route_covered(
                &route,
                input.is_subscription_route.as_deref(),
            );
            if is_subscription
                && !crate::model_router::subscription_budget_available(&runtime, false)
            {
                let unread = runtime
                    .subscription_pool
                    .as_ref()
                    .is_some_and(|pool| pool.quota_is_unknown());
                causes.push(PanelCause {
                    subject: PanelSubject::Capacity(route.id().capacity().clone()),
                    reason: PanelCauseReason::QuotaExhausted,
                    detail: Some(if unread {
                        crate::subscription::QUOTA_UNKNOWN.into()
                    } else {
                        "no live account has weekly quota above its keep-free margin".into()
                    }),
                    reset_at_ms: reserved_headroom_reset_at_ms(&runtime),
                });
                None
            } else {
                Some((route, runtime, is_subscription))
            }
        })
        .collect::<Vec<_>>();
    let admitted_count = admitted.len();
    funnel.quota_eligible = admitted_count;

    let iq_bar = class_policy
        .floor
        .map(|floor| demand_bar(quality_scale.elo, f64::from(floor), config.demand_exponent));
    let mut candidates = Vec::new();
    let mut largest_package_ceiling = None;
    let mut package_limits = Vec::new();
    for (route, runtime, is_subscription) in admitted {
        if let Some(tokens) = package_tokens {
            let mut ceiling = seat_package_ceiling(
                "",
                context_window_tokens(&route.fact),
                route.fact.max_output_tokens,
            );
            largest_package_ceiling = Some(
                largest_package_ceiling
                    .unwrap_or(0usize)
                    .max(ceiling.tokens),
            );
            if tokens > ceiling.tokens {
                ceiling.route_key = route.id().legacy_route_key();
                // A larger context window cannot make a below-floor route a
                // usable seat, so do not suggest it as a package-size remedy.
                if iq_bar.is_none_or(|bar| route.fact.scores.elo >= bar) {
                    package_limits.push((ceiling.route_key.clone(), ceiling.tokens));
                }
                causes.push(PanelCause {
                    subject: PanelSubject::Capacity(route.id().capacity().clone()),
                    reason: PanelCauseReason::PackageTooLarge,
                    reset_at_ms: None,
                    detail: Some(package_cause_detail(
                        tokens,
                        &ceiling,
                        route.fact.max_output_tokens,
                    )),
                });
                continue;
            }
        }
        let paid = config.paid_after_plans
            && crate::model_router::route_is_paid(
                &route,
                is_subscription,
                input.runtime_snapshot.as_ref(),
            );
        let (objective, _) = compute_objective(
            &route,
            &runtime,
            is_subscription,
            CostBasis::OutputOnly,
            false,
            true,
        );
        candidates.push(Candidate {
            paid,
            price_unknown: objective.price_unknown,
            metered_cost: normalized_metered_cost(&route.fact),
            prompt_params: fact_prompt_params(&route.fact),
            route,
            selection_cost: objective.selection_cost,
            free_reset: objective
                .subscription_pricing
                .as_ref()
                .and_then(|p| p.free_reset_key()),
            speed_score: objective.speed_score,
        });
    }
    funnel.package_fit = candidates.len();
    let (mut candidates, sibling_collapses) = collapse_siblings(
        candidates,
        considered_facts,
        input.panel_spec.class,
        f64::from(class_policy.floor.unwrap_or(0)),
        iq_bar,
    );

    // A catalog without lineage still supplies one family for diversity: `other`.
    for candidate in &mut candidates {
        candidate
            .route
            .fact
            .family
            .get_or_insert_with(|| "other".into());
    }

    order_candidates(&mut candidates, class_policy.by);
    // Plans fill the seats first. A stable sort keeps the class's order
    // among them and among the paid routes that take the seats left over.
    candidates.sort_by_key(|candidate| candidate.paid);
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
            .get(candidate.route.id())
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
            if clears_bar(candidate) {
                Some(index)
            } else {
                causes.push(below_bar_cause(candidate));
                None
            }
        })
        .collect::<Vec<_>>();
    for (rank, &index) in top_k_candidates.iter().enumerate() {
        if selected.len() == class_policy.top_k {
            break;
        }
        let candidate = &candidates[index];
        if model_seated(candidate, &selected_models) {
            continue;
        }
        if selected_families.insert(candidate.route.fact.family.clone().unwrap()) {
            selected_models.extend(canonical_of(candidate));
            seats.push(PanelSeat {
                slot: selected.len(),
                route_id: candidate.route.id().clone(),
                reason: PanelPhase::TopK,
                rank: Some(rank + 1),
            });
            selected.push(index);
        }
    }

    let mut extra_candidates = Vec::new();
    let mut random_drawn = false;
    if class_policy.extra > 0 {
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
                    route_id: candidates[index].route.id().clone(),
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

    for (index, candidate) in candidates.iter().enumerate() {
        if selected.contains(&index) {
            continue;
        }
        if selected_families.contains(candidate.route.fact.family.as_ref().unwrap()) {
            causes.push(PanelCause {
                subject: PanelSubject::Capacity(candidate.route.id().capacity().clone()),
                reason: PanelCauseReason::FamilyDuplicate,
                reset_at_ms: None,
                detail: None,
            });
        } else if let Some(id) = canonical_of(candidate).filter(|id| selected_models.contains(id)) {
            causes.push(PanelCause {
                subject: PanelSubject::Capacity(candidate.route.id().capacity().clone()),
                reason: PanelCauseReason::FamilyDuplicate,
                reset_at_ms: None,
                detail: Some(format!("same model as a seated route (canonical id {id})")),
            });
        } else if candidate.paid
            && clears_bar(candidate)
            && selected.iter().any(|&index| !candidates[index].paid)
        {
            causes.push(PanelCause {
                subject: PanelSubject::Capacity(candidate.route.id().capacity().clone()),
                reason: PanelCauseReason::AfterPlans,
                reset_at_ms: None,
                detail: Some("plans filled the seats, and paid use comes after plans".into()),
            });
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
                route_id: candidate.route.id().clone(),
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
                route: candidate.route.id().clone(),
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
            || select_panel_admitted(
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
            || select_panel_admitted(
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
        Some((
            PanelShortfallCode::SizeReduced,
            format!(
                "only {} of {width} requested panel slots can be served",
                members.len()
            ),
        ))
    } else if let Some(bar) = iq_bar.filter(|_| floor_blocked) {
        Some((
            PanelShortfallCode::IqFloorUnmeetable,
            format!(
                "only {} of {width} requested panel slots can be filled with demand bar {bar:.2}",
                members.len()
            ),
        ))
    } else if members.len() < width {
        Some((
            PanelShortfallCode::DiversityUnmeetable,
            format!(
                "only {} distinct labeled families can fill {} requested slots",
                members.len(),
                width
            ),
        ))
    } else {
        None
    };

    funnel.initially_admitted = members.len();
    let shortfall = shortfall_kind.map(|(code, detail)| {
        let missing_causes = width
            .saturating_sub(members.len())
            .saturating_sub(causes.len());
        for _ in 0..missing_causes {
            causes.push(PanelCause {
                subject: PanelSubject::None,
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
            funnel: funnel.clone(),
        }
    });

    for collapse in &sibling_collapses {
        causes.extend(collapse.collapsed_routes.iter().map(|route| PanelCause {
            subject: PanelSubject::Route(route.clone()),
            reason: PanelCauseReason::FamilyDuplicate,
            reset_at_ms: None,
            detail: Some(format!(
                "same model as retained sibling {}",
                collapse.retained_route.legacy_route_key()
            )),
        }));
    }

    let policy = PanelPolicy {
        funnel,
        package_tokens,
        largest_package_ceiling,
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
        seated_variants: selected
            .iter()
            .enumerate()
            .map(|(slot, &index)| SeatedVariant {
                slot,
                route_key: members[slot].legacy_route_key(),
                variant: sibling_variant(candidates[index].route.id()),
                reasoning_variant: None,
                reasoning_variant_source: None,
                reasoning_variant_fallbacks: Vec::new(),
            })
            .collect(),
        sibling_collapses,
        quality_scale: QualityScaleRecord::for_config(quality_scale, config),
    };

    let eligible_keys: HashSet<_> = eligible.iter().map(|c| c.route.id().as_view()).collect();
    let mut quality_facts: Vec<_> = considered_facts
        .iter()
        .filter(|fact| !fact.decommissioned)
        .collect();
    quality_facts.sort_by(|a, b| compare_legacy_route_keys(&a.route_id(), &b.route_id()));
    let quality_candidates = quality_facts
        .into_iter()
        .map(|fact| {
            crate::model_router::CandidateQualityScore::from_fact(
                fact,
                eligible_keys.contains(&fact.route_id()),
            )
        })
        .collect();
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
            .entry(crate::RouteId::from_parts("p", "model-0999", None).to_owned_id())
            .or_default()
            .cooldown_until = Some(now + 1_000.0);
        FACT_TO_ROUTE_CALLS.with(|count| count.set(0));
        let input = SelectPanelInput {
            package_tokens: None,
            panel_spec: PanelSpec {
                class: PanelClass::Audit,
                temperature_spread: None,
            },
            available_models: facts.iter().skip(900).map(ModelFact::route_id).collect(),
            facts,
            runtime_snapshot: Some(snapshot),
            exclude_route_keys: Vec::new(),
            operator_exclude_keys: Vec::new(),
            computed_operator_exclusions: Vec::new(),
            required_capabilities: None,
            availability_substrate: AvailabilitySubstrate::Host,
            availability_label: "host".into(),
            is_subscription_route: None,
        };
        let panel = select_panel_with_availability(
            input,
            &crate::routing_config::DEFAULT_ROUTING_CONFIG,
            &ClassPanelPolicy::default_for_class(PanelClass::Audit),
            &PanelSelectionContext::default(),
            &Default::default(),
        )
        .unwrap();
        assert_eq!(panel.members.len(), 3);
        assert!(panel
            .rejected_causes
            .iter()
            .any(|cause| cause.subject.legacy_model() == "p/model-0999"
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
            subject: PanelSubject::Capacity(
                CapacityId::from_parts("anthropic", "claude-opus-5-5").to_owned_id(),
            ),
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

fn fact_prompt_params(fact: &ModelFact) -> Map<String, Value> {
    fact.prompt_defaults
        .as_ref()
        .and_then(|defaults| serde_json::to_value(defaults).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default()
}

fn below_bar_cause(candidate: &Candidate) -> PanelCause {
    PanelCause {
        subject: PanelSubject::Capacity(candidate.route.id().capacity().clone()),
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
            PanelExtraOrder::Random => compare_legacy_route_keys(a.route.id(), b.route.id()),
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
        .then_with(|| compare_legacy_route_keys(a.route.id(), b.route.id()))
}

fn cost_primary_order(a: &Candidate, b: &Candidate) -> Ordering {
    price_order(a, b)
        .then_with(|| b.speed_score.total_cmp(&a.speed_score))
        .then_with(|| a.metered_cost.total_cmp(&b.metered_cost))
        .then_with(|| compare_legacy_route_keys(a.route.id(), b.route.id()))
}

fn price_order(a: &Candidate, b: &Candidate) -> Ordering {
    a.price_unknown
        .cmp(&b.price_unknown)
        .then_with(|| a.selection_cost.total_cmp(&b.selection_cost))
        .then_with(|| FreeResetKey::compare(a.free_reset, b.free_reset))
}

fn sibling_group_key<'a>(
    route: &'a ModelRoute,
    capacity_keys: &HashSet<CapacityId<&str>>,
) -> CapacityId<&'a str> {
    let capacity = route.id().capacity();
    for suffix in [FAST_SUFFIX, "-pro"] {
        if let Some(base_model) = capacity.model().strip_suffix(suffix) {
            let base_key = CapacityId::from_parts(capacity.provider(), base_model);
            if capacity_keys.contains(&base_key) {
                return base_key;
            }
        }
    }
    capacity.as_view()
}

fn collapse_siblings(
    candidates: Vec<Candidate>,
    known_facts: &[ModelFact],
    class: PanelClass,
    floor: f64,
    iq_bar: Option<f64>,
) -> (Vec<Candidate>, Vec<SiblingCollapse>) {
    let prefer_pro = matches!(
        class,
        PanelClass::Diagnose | PanelClass::Audit | PanelClass::Spec
    ) && floor >= 80.0;
    let capacity_keys: HashSet<_> = known_facts
        .iter()
        .map(|fact| *fact.route_id().capacity())
        .collect();
    let mut groups: Vec<(CapacityId, Vec<Candidate>)> = Vec::new();
    let mut indices = HashMap::new();
    for candidate in candidates {
        let group_key = sibling_group_key(&candidate.route, &capacity_keys);
        let group_key = CapacityId::from_parts(
            group_key.provider().to_owned(),
            group_key.model().to_owned(),
        );
        let index = *indices.entry(group_key.clone()).or_insert_with(|| {
            groups.push((group_key, Vec::new()));
            groups.len() - 1
        });
        groups[index].1.push(candidate);
    }

    let mut collapsed_candidates = Vec::new();
    let mut collapses = Vec::new();

    for (base_key, mut group) in groups {
        // A paid sibling never takes the place of one that a plan covers and
        // that is good enough for a seat, whichever of them the class would
        // rather have.
        let has_covered = group.iter().any(|candidate| {
            !candidate.paid && iq_bar.is_none_or(|bar| candidate.route.fact.scores.elo >= bar)
        });
        let may_stay = |candidate: &Candidate| !(has_covered && candidate.paid);
        let pro_model = format!("{}-pro", base_key.model());
        let pro_key = CapacityId::from_parts(base_key.provider(), pro_model.as_str());
        let has_pro = group.iter().any(|candidate| {
            may_stay(candidate) && candidate.route.id().capacity().as_view() == pro_key
        });
        let preferred_key = if prefer_pro && has_pro {
            pro_key
        } else {
            base_key.as_view()
        };
        let selected_index = group
            .iter()
            .enumerate()
            .filter(|(_, candidate)| {
                may_stay(candidate) && candidate.route.id().capacity().as_view() == preferred_key
            })
            .min_by(|(_, a), (_, b)| {
                let a_is_variant = a.route.id().variant().is_some();
                let b_is_variant = b.route.id().variant().is_some();
                a_is_variant
                    .cmp(&b_is_variant)
                    .then_with(|| compare_legacy_route_keys(a.route.id(), b.route.id()))
            })
            .map(|(index, _)| index)
            .or_else(|| group.iter().position(may_stay));
        let Some(selected_index) = selected_index else {
            continue;
        };
        let retained = group.remove(selected_index);
        if !group.is_empty() {
            collapses.push(SiblingCollapse {
                capacity: base_key,
                retained_route: retained.route.id().clone(),
                collapsed_routes: group
                    .iter()
                    .map(|candidate| candidate.route.id().clone())
                    .collect(),
            });
        }
        collapsed_candidates.push(retained);
    }

    (collapsed_candidates, collapses)
}

fn sibling_variant(route: &RouteId) -> SeatedSiblingVariant {
    // The historical check ignored the first slash component. Normally that
    // is the whole provider; a model ID or effort can hold several components.
    let capacity = route.capacity();
    if capacity
        .provider()
        .split('/')
        .skip(1)
        .chain(capacity.model().split('/'))
        .chain(
            route
                .variant()
                .into_iter()
                .flat_map(|value| value.split('/')),
        )
        .any(|part| part.ends_with("-pro"))
    {
        SeatedSiblingVariant::Pro
    } else {
        SeatedSiblingVariant::Base
    }
}
