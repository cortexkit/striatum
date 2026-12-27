//! Model router: pure selection core (no persistence, no host calls).
//!
//! Ported from the Alfonso TS plugin (`src/features/model-routing/model-router.ts`).
//!
//! Pipeline (quality THRESHOLD + cost/quota/speed OBJECTIVE):
//!   1. hard admission filters (availability, capability, context, cooldown,
//!      confirmed quota exhaustion)
//!   2. quality adequacy score (saturating: meeting the bar = ~1, no over-bonus)
//!   3. unknown-fact confidence penalty (in `score_adequacy`)
//!   4. adequacy GATE: keep models clearing `ADEQUACY_FLOOR`; graceful fallback
//!      to the relative top when nothing clears (extreme demand)
//!   5. OBJECTIVE among cleared models: minimize cost + quota pressure, maximize
//!      speed (tie-break) → lowest selection cost wins
//!   6. deterministic tie-break
//!
//! Runtime state is an explicit input here; persistence lands in a later slice.
//! This module stays deterministic and unit-testable in isolation.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::model_facts::{
    fact_to_route, BasketDimension, ModelFact, ModelMetric, ModelRequirements, ModelRoute,
    ScoreProvenance, CLASSIFIER_SERVING_KINDS,
};
use crate::provider_model_spec::{ExclusionPolicy, ExclusionSource, ExclusionSpecs, RequestEntry};
use crate::route_scoring::{score_adequacy, AdequacyScore, MetricFit};
use crate::routing_config::{
    demand_bar, demand_for_score, QualityScale, QualityScaleRecord, RoutingConfig,
    TopRoutableScores, ADEQUACY_FLOOR, COST_REFERENCE_PER_MTOK, DEFAULT_ROUTING_CONFIG,
    EFFECTIVELY_FREE_SELECTION_COST, MIN_BEST_EFFORT_ADEQUACY, OBJECTIVE_WEIGHT_QUOTA,
    RELATIVE_SHORTLIST_DELTA, SPEED_CEILING_TPS, SPEED_FLOOR_TPS,
};
use crate::slot_saturation::{
    pick_unsaturated, ConcurrencySlots, SlotSaturation, REASON_PROVIDER_SATURATED,
};
use crate::subscription::free_before_reset::{FreeResetKey, ResetProjection};
use crate::subscription::QUOTA_UNKNOWN;
use crate::task_profile::{TaskProfile, TokenVector};

mod admitted_keys;
use admitted_keys::AdmittedKeys;
mod runtime_state;
pub use runtime_state::{
    resolve_legacy_route_ids, resolve_legacy_route_states, LegacyRouteState,
    ModelRouteStateSnapshot,
};

/// Profiles resolved for one select's workload and intelligence-demand bucket,
/// keyed by exact route key. The caller supplies a single in-memory refresh snapshot; selection
/// never loads or recomputes task statistics.
pub type RouteTaskProfiles = HashMap<crate::RouteId, TaskProfile>;

/// A route the operator's standing policy fences off. Distinct from [`REASON_EXCLUDED`]
/// so a reader of a rejection can tell "the machine owner said never" from "this
/// attempt skipped it". Both the producer and every consumer that maps rejection
/// reasons use these constants, so renaming one cannot silently split the mapping.
pub const REASON_EXCLUDED_BY_OPERATOR: &str = "excluded_by_operator";
/// Rejection detail for a model the catalog marks with `model.variant_of`.
/// It shares the reason code of settings that require a pin, but no setting
/// causes it and none can lift it.
pub const NAMED_ONLY_DETAIL: &str = "the catalog marks this model as an interruptible or regional variant, so it runs only when named";
/// A route the CALLER excluded for this attempt: the route that just failed on a
/// reroute, or a consult's `exclude_route_keys`.
pub const REASON_EXCLUDED: &str = "excluded";
/// A route missing from the available-model set this selection was given. Which
/// set that was is a property of the caller, so consumers that can name it
/// attach it as the rejection's detail.
pub const REASON_NOT_AVAILABLE: &str = "not_available";
/// A route the upstream catalog marks `deprecated` (Fusiform's `model.status`):
/// the provider no longer serves it, so no selection, panel seat or pin may
/// use it. Checked before every other fence, because no policy can make a
/// withdrawn model servable.
pub const REASON_DEPRECATED_UPSTREAM: &str = "deprecated_upstream";
/// Every credential that would serve this route got a permanent entitlement or
/// authorization refusal from the provider. The rejection names those
/// credentials in `credential_ids`; it carries no prose.
pub const REASON_CREDENTIAL_UNENTITLED: &str = "credential_unentitled";
/// Every credential that would serve this route ran out of paid balance (the
/// provider's permanent `billing_exhausted`). Named like
/// [`REASON_CREDENTIAL_UNENTITLED`], in `credential_ids`.
pub const REASON_CREDENTIAL_BILLING_EXHAUSTED: &str = "credential_billing_exhausted";

/// The permanently refused credentials that leave a route with no usable one.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CredentialRefusalMark {
    /// [`REASON_CREDENTIAL_UNENTITLED`] or [`REASON_CREDENTIAL_BILLING_EXHAUSTED`].
    pub reason: &'static str,
    pub credential_ids: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct RouteRuntimeState {
    /// Request-local reachability independent of runtime availability. A known
    /// runner and catalog match still anchors quality when its accounts cannot
    /// send; missing credentials do not. None uses the caller's availability set/map.
    /// This affects quality normalization only, never candidate admission.
    pub statically_routable: Option<bool>,
    /// Slow-refresh account economics, shared by every route on this provider.
    pub subscription_pool: Option<std::sync::Arc<crate::subscription::SubscriptionPool>>,
    /// Confirmed cooldown/retry-after; route inadmissible until this time (ms epoch).
    pub cooldown_until: Option<f64>,
    /// Confirmed quota exhaustion until this time (ms epoch).
    pub quota_exhausted_until: Option<f64>,
    /// Every account is out of quota, and those that waiting won't bring back
    /// still hold bought credit that the settings keep from this request. Then
    /// `quota_exhausted_until` closes the route but isn't a time it recovers.
    pub needs_purchased_credit: bool,
    /// With [`Self::needs_purchased_credit`]: no reading says what the keys
    /// hold, so their credit counts as bought.
    pub purchased_credit_unread: bool,
    /// Provider reset for this selection's consumer and serving identity.
    pub provider_reset_until: Option<f64>,
    /// The vault credentials that would serve this route, all of which the
    /// provider refused permanently, so automatic selection rejects the route.
    /// Explicit pins clear it.
    pub credential_refusal: Option<CredentialRefusalMark>,
    /// Typed cause of the hard wall. None preserves legacy/unclassified behavior.
    pub wall_class: Option<crate::route_state_store::RouteWallClass>,
    /// Last provider error associated with the wall, retained for no-route diagnostics.
    pub last_error: Option<String>,
    /// Route-local short backoff after repeated unclassified terminal send failures.
    pub failure_backoff_until: Option<f64>,
    /// Operator-facing reason containing the consecutive count and last send error.
    pub failure_backoff_reason: Option<String>,
    /// 0..1, lower = worse recent reliability. None = unknown (neutral).
    pub success_ema: Option<f64>,
    /// Soft quota pressure 0..1 (e.g. pace projection). None = unknown.
    pub quota_pressure: Option<f64>,
    /// The pace model that produced `quota_pressure`, retained for decision audit.
    pub quota_window_model: Option<crate::quota_pace::PaceWindowModel>,
    /// Perishable quota headroom relative to time remaining. None is neutral.
    pub quota_abundance: Option<f64>,
    /// Window identity that produced `quota_abundance`.
    pub quota_abundance_window: Option<String>,
    pub latency_ema_ms: Option<f64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RequiredCapabilities {
    #[serde(default)]
    pub vision: Option<bool>,
    #[serde(default)]
    pub min_context: Option<f64>,
}

pub(crate) fn capability_rejection_reason(
    fact: &ModelFact,
    caps: Option<RequiredCapabilities>,
) -> Option<&'static str> {
    if caps.and_then(|c| c.vision) == Some(true) && fact.supports_vision != Some(true) {
        return Some("missing_vision");
    }
    if let Some(min_context) = caps.and_then(|c| c.min_context) {
        if min_context > 0.0
            && fact
                .context_window
                .is_none_or(|context_window| context_window < min_context)
        {
            return Some("context_too_small");
        }
    }
    None
}

/// Input to [`select_model_route`]. `is_subscription_route` supplies legacy
/// subscription-policy coverage; a resolved quota-proxy billing plane also
/// establishes coverage independently of the launching host's auth metadata.
/// Covered routes use subscription economics when a runtime pool is available,
/// including the fixed keep-free margin for workers, rather than treating quota as free.
pub struct SelectModelRouteInput<'a> {
    pub target_agent: String,
    /// Whether the target agent is a head, an operator-facing session listed
    /// under the operator config's `head_agents`. A head may spend a
    /// subscription's kept-free reserve and is priced as one.
    pub target_is_head: bool,
    pub requirements: ModelRequirements,
    /// Set of available routeKeys AND/OR capacityKeys the caller is logged into.
    pub available_models: crate::RouteSet,
    pub facts: Vec<ModelFact>,
    pub runtime_snapshot: Option<ModelRouteStateSnapshot>,
    /// Per-attempt exclusions supplied by the caller (a route that just failed).
    pub exclude_route_keys: Vec<RequestEntry>,
    /// The operator's standing exclude list, applied as the baseline under the
    /// caller's. Union only: see [`ExclusionPolicy`]. Automatic selection passes
    /// the operator's list here; a selection that names its model passes none.
    pub operator_exclude_keys: Vec<String>,
    pub computed_operator_exclusions: Vec<crate::RouteId>,
    pub required_capabilities: Option<RequiredCapabilities>,
    pub is_subscription_route: Option<Box<dyn Fn(&ModelRoute) -> bool + 'a>>,
    /// Sanity band for best-effort selection. When no route clears the adequacy
    /// floor (0.9), the router will still return a route if its adequacy is ≥
    /// this value (default 0.6). Routes below the band trigger an
    /// `AllRoutesInadequate` error. `None` uses the module default.
    pub min_best_effort_adequacy: Option<f64>,
    /// Prefer providers with prompt caching for high-input-volume seats. The
    /// preference is a partition after adequacy gating, never a denial or a
    /// score adjustment.
    pub prefer_prompt_cache: bool,
    /// Provider IDs that do not offer prompt caching, loaded by the routing
    /// module from its live configuration.
    pub providers_without_prompt_cache: HashSet<String>,
    /// Empty by default; the usage-window profile refresh adds providers whose rows never report a cache-write counter.
    pub providers_without_cache_write_reports: HashSet<String>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ObjectiveBreakdown {
    /// No usable price for the comparison unit. Cost comparisons put priced routes first,
    /// even when a known price clamps to the maximum or has quota surcharges.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub price_unknown: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscription_pricing: Option<crate::subscription::SubscriptionPricing>,
    /// Normalized economic cost; quota-priced subscriptions may exceed one.
    pub cost: f64,
    /// Soft quota pressure component (0..1 · weight).
    pub quota: f64,
    /// Normalized speed (0..1, higher = faster). Tie-break only, NOT in selectionCost.
    pub speed_score: f64,
    /// cost + quota + overqualification; lower is a better pick. Speed breaks ties.
    pub selection_cost: f64,
    /// Over-qualification term already included in `selection_cost`: how far the
    /// route sits above the request's iq demand beyond the configured threshold
    /// (see `OverqualificationConfig`). Zero, and absent from the record, when
    /// the route is not over-qualified or the request has no iq demand.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub overqualification: f64,
    /// Whether the route is served under a flat subscription. Account-economics
    /// snapshots price the quota consumed; legacy snapshots retain free buckets.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub subscription_covered: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quota_abundance: Option<f64>,
    /// Owned audit identity carried into the decision record. This allocates once
    /// per scored candidate; shortlists are normally tens of routes. If they grow
    /// by an order of magnitude, sharing provider window keys with `Arc<str>` is
    /// preferable to repeating these short strings.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quota_abundance_window: Option<String>,
    /// Task economics, including the cold-start basis when no profile serves.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_pricing: Option<TaskRoutePricing>,
}

/// Per-candidate evidence for the economic cost, before over-qualification.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskRoutePricing {
    /// None means cold start, with zero supporting tasks. A served profile
    /// includes its level, task count, transfer and blending metadata.
    pub profile: Option<TaskProfile>,
    /// None only for the cold-start million-output-token comparison unit.
    pub tokens: Option<TokenVector>,
    pub price_unit: &'static str,
    pub list_cost_usd: Option<f64>,
    pub value_multiplier: f64,
    pub value_source: String,
    pub pressure: f64,
    /// Weekly pressure for subscription pricing, absent on metered routes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub weekly_pressure: Option<f64>,
    /// The highest pressure from a short-window pool with under 25% left.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub short_window_pressure: Option<f64>,
    pub final_cost_usd: Option<f64>,
    pub normalized_cost: f64,
    pub omitted_dimensions: Vec<String>,
    pub unpriced_dimensions: Vec<String>,
}

impl TaskRoutePricing {
    fn explanation_json(&self) -> String {
        // Keep the established explanation-line JSON shape stable by leaving
        // the pacing breakdown to the decision's structured pricing objects.
        if self.weekly_pressure.is_none() && self.short_window_pressure.is_none() {
            return serde_json::to_string(self).expect("task pricing contains finite numbers");
        }
        let mut legacy = self.clone();
        legacy.weekly_pressure = None;
        legacy.short_window_pressure = None;
        serde_json::to_string(&legacy).expect("task pricing contains finite numbers")
    }
}

/// The unit a whole selection was priced in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PricingMode {
    /// Every shortlisted route priced on a token basket.
    Basket,
    /// Every shortlisted route priced on its output $/Mtok ladder.
    OutputOnly,
}

impl PricingMode {
    pub fn as_str(self) -> &'static str {
        match self {
            PricingMode::Basket => "basket",
            PricingMode::OutputOnly => "output_only",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RejectedRoute {
    pub route_id: crate::RouteId,
    pub reason: String,
    pub detail: Option<String>,
    /// The refused credentials behind a `credential_unentitled` rejection.
    pub credential_ids: Vec<String>,
}

impl serde::Serialize for RejectedRoute {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut wire = serializer.serialize_struct(
            "RejectedRoute",
            2 + usize::from(self.detail.is_some()) + usize::from(!self.credential_ids.is_empty()),
        )?;
        wire.serialize_field("routeKey", &self.route_id.legacy_route_key())?;
        wire.serialize_field("reason", &self.reason)?;
        if let Some(detail) = &self.detail {
            wire.serialize_field("detail", detail)?;
        }
        if !self.credential_ids.is_empty() {
            wire.serialize_field("credentialIds", &self.credential_ids)?;
        }
        wire.end()
    }
}

impl RejectedRoute {
    /// Whether the catalog's variant mark, not a setting, refused this route.
    pub fn is_named_only(&self) -> bool {
        self.reason == REASON_EXCLUDED_BY_OPERATOR
            && self.detail.as_deref() == Some(NAMED_ONLY_DETAIL)
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct SelectedModel {
    #[serde(rename = "providerID")]
    pub provider_id: String,
    #[serde(rename = "modelID")]
    pub model_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptParams {
    #[serde(rename = "providerID")]
    pub provider_id: String,
    #[serde(rename = "modelID")]
    pub model_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SelectedRouteScore {
    pub candidates: Vec<CandidateQualityScore>,
    pub adequacy: f64,
    pub raw_adequacy: f64,
    pub selection_cost: f64,
    pub metrics: BTreeMap<ModelMetric, MetricFit>,
    pub objective: ObjectiveBreakdown,
    /// Other routes that cleared the quality gate, in this decision's ranking order.
    /// Persist even an empty list so old, unrecorded shortlists remain distinguishable.
    pub also_adequate: Vec<String>,
    /// The unit the whole selection was priced in.
    pub pricing_mode: PricingMode,
    /// Why the selection priced output-only, when it did.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pricing_fallback: Option<String>,
    /// The scale the bars were drawn on; recorded only when `quality_at_100` is set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quality_scale: Option<QualityScaleRecord>,
}

/// Effective quality and its source for every candidate, including routes
/// rejected before ranking. Eligibility records the decision's admission gate.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CandidateQualityScore {
    pub route_key: String,
    pub model: String,
    pub elo: f64,
    pub eq: f64,
    pub elo_source: &'static str,
    pub eq_source: &'static str,
    pub eligible: bool,
}

impl CandidateQualityScore {
    pub fn from_fact(fact: &ModelFact, eligible: bool) -> Self {
        let route = fact.route_id();
        Self {
            model: route.capacity().legacy_capacity_key(),
            eligible,
            route_key: route.legacy_route_key(),
            elo: fact.scores.elo,
            eq: fact.scores.eq,
            elo_source: match fact.score_provenance {
                ScoreProvenance::OperatorGrade => "operator_grade",
                ScoreProvenance::EloOverride => "override",
                ScoreProvenance::Unscored if eligible => "unscored",
                _ => "curated",
            },
            eq_source: match fact.eq_source.as_deref() {
                Some("operator_grade") => "operator_grade",
                Some("override") => "override",
                _ if eligible && fact.score_provenance == ScoreProvenance::Unscored => "unscored",
                _ => "curated",
            },
        }
    }
}

/// The scores of every route that isn't decommissioned, ordered by route key.
fn candidate_quality_scores(
    facts: &[ModelFact],
    admitted: &AdmittedKeys<'_>,
) -> Vec<CandidateQualityScore> {
    let mut candidates = facts
        .iter()
        .filter(|fact| !fact.decommissioned)
        .collect::<Vec<_>>();
    candidates.sort_by(|a, b| {
        crate::model_identity::compare_legacy_route_keys(&a.route_id(), &b.route_id())
    });
    candidates
        .into_iter()
        .map(|fact| CandidateQualityScore::from_fact(fact, admitted.contains(fact.route_id())))
        .collect()
}

fn admitted_keys(admitted: &[AdmittedRoute]) -> AdmittedKeys<'_> {
    admitted
        .iter()
        .map(|entry| entry.route.id().as_view())
        .collect()
}

#[derive(Debug, Clone, PartialEq)]
pub struct SelectedModelRoute {
    pub model: SelectedModel,
    pub route_id: crate::RouteId,
    pub score: SelectedRouteScore,
    pub prompt_params: PromptParams,
    pub rejected: Vec<RejectedRoute>,
    pub explanation: Vec<String>,
    /// Present when the selected route clears the best-effort band but not the
    /// adequacy floor (adequacy in [band, floor)). The caller MUST surface this
    /// warning; it is NOT optional noise.
    pub below_floor: Option<BelowFloorWarning>,
    /// Whether this selection priced its shortlist by the token basket (the
    /// whole-selection verdict) rather than today's output-price ladder. Carried
    /// so a later re-pricing of the same selection, the fast-variant upgrade,
    /// stays in the units the selection was made in, and so a decision record
    /// names its unit without re-deriving it from the explanation text.
    pub priced_with_basket: bool,
    /// Present when the caller's concurrency slot counts changed this decision:
    /// a full slot was passed over, or every adequate candidate was full and
    /// the normal winner will queue. Absent when no counts were sent or they
    /// changed nothing.
    pub slot_saturation: Option<SlotSaturation>,
    /// Plans come first and every plan route good enough for the job is at a
    /// limit on simultaneous requests, so buying it now would jump the queue.
    /// The selected route can be a free one with room. Not serialized.
    pub plans_busy: bool,
}

impl serde::Serialize for SelectedModelRoute {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;

        let mut wire = serializer.serialize_struct(
            "SelectedModelRoute",
            9 + usize::from(self.slot_saturation.is_some()),
        )?;
        wire.serialize_field("model", &self.model)?;
        wire.serialize_field("routeKey", &self.route_id.legacy_route_key())?;
        wire.serialize_field(
            "capacityKey",
            &self.route_id.capacity().legacy_capacity_key(),
        )?;
        wire.serialize_field("score", &self.score)?;
        wire.serialize_field("promptParams", &self.prompt_params)?;
        wire.serialize_field("rejected", &self.rejected)?;
        wire.serialize_field("explanation", &self.explanation)?;
        wire.serialize_field("belowFloor", &self.below_floor)?;
        wire.serialize_field("pricedWithBasket", &self.priced_with_basket)?;
        if let Some(saturation) = &self.slot_saturation {
            wire.serialize_field("slotSaturation", saturation)?;
        }
        wire.end()
    }
}

/// One shortlisted route priced in the selection it actually sat in.
#[derive(Debug, Clone, PartialEq)]
pub struct PricedShortlistEntry {
    pub route_id: crate::RouteId,
    pub route_key: String,
    /// Cost component of the objective (clamped 0..1), not including quota.
    pub cost: f64,
    /// Economic selection cost (cost + quota + overqualification) used by the
    /// free-bucket gate.
    pub selection_cost: f64,
    /// Over-qualification term included in `selection_cost`.
    pub overqualification: f64,
    /// Cached-read term in list dollars: `cached_read * cache_read_rate / 1e6`.
    pub cached_read_term_usd: Option<f64>,
    pub task_pricing: Option<TaskRoutePricing>,
}

/// The shortlist `select_model_route` would price, with the whole-selection
/// basket verdict. A route is effectively free in a replay when its
/// `selection_cost` here is at or below [`EFFECTIVELY_FREE_SELECTION_COST`].
#[derive(Debug, Clone, PartialEq)]
pub struct PricedShortlist {
    pub use_basket: bool,
    /// First route named by `pricing_fallback` when the shortlist uses output pricing.
    pub degraded_by: Option<String>,
    /// Why the selection priced output-only, when it did.
    pub pricing_fallback: Option<String>,
    pub routes: Vec<PricedShortlistEntry>,
}

/// Carried on a `SelectedModelRoute` when best-effort selection picked a route
/// whose adequacy is below the quality floor but within the sanity band.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BelowFloorWarning {
    pub adequacy: f64,
    pub floor: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteFailureReason {
    ConcurrencyFull,
    NoAvailableModel,
    MissingRequiredCapability,
    ContextTooSmall,
    QuotaOrCooldownExhausted,
    NoAdequateRoute,
    InvalidRequirements,
    /// Every admissible route's adequacy is below `min_best_effort_adequacy`
    /// (the sanity band). The router refuses to return a dangerously weak route.
    AllRoutesInadequate,
}

impl RouteFailureReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::ConcurrencyFull => "concurrency_full",
            RouteFailureReason::NoAvailableModel => "no_available_model",
            RouteFailureReason::MissingRequiredCapability => "missing_required_capability",
            RouteFailureReason::ContextTooSmall => "context_too_small",
            RouteFailureReason::QuotaOrCooldownExhausted => "quota_or_cooldown_exhausted",
            RouteFailureReason::NoAdequateRoute => "no_adequate_route",
            RouteFailureReason::InvalidRequirements => "invalid_requirements",
            RouteFailureReason::AllRoutesInadequate => "all_routes_inadequate",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct NoRouteError {
    pub candidates: Vec<CandidateQualityScore>,
    pub reason: RouteFailureReason,
    pub message: String,
    pub rejected: Vec<RejectedRoute>,
    pub requirements: Option<ModelRequirements>,
    /// For a quality refusal: the highest-adequacy survivor, so the caller can
    /// surface which route was closest to the required floor or sanity band.
    pub best_rejected: Option<RejectedCandidate>,
    /// Earliest known recovery of a route that otherwise passes this request's
    /// admission and adequacy gates (millisecond epoch).
    pub earliest_reset: Option<f64>,
    pub earliest_reset_route: Option<crate::RouteId>,
    /// Routes that clear the quality gate despite their admission fence, with
    /// the effective wall expiry when the fence is timed.
    pub adequate_blockers: BTreeMap<crate::RouteId, Option<f64>>,
    /// The scale the bars were drawn on, when `quality_at_100` is set and the
    /// refusal came after scoring.
    pub quality_scale: Option<QualityScaleRecord>,
    /// The same as [`SelectedModelRoute::plans_busy`]. False when the full plan
    /// routes were only the closest ones below the quality floor.
    pub plans_busy: bool,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AdequateBlocker {
    pub route_key: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reset_at_ms: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BlockingCause {
    pub reason: String,
    pub count: usize,
    pub routes: Vec<RejectedRoute>,
    pub adequate_routes: Vec<AdequateBlocker>,
}

impl NoRouteError {
    pub fn blocking_causes(&self) -> Vec<BlockingCause> {
        let mut groups = std::collections::BTreeMap::<String, Vec<RejectedRoute>>::new();
        for route in &self.rejected {
            groups
                .entry(route.reason.clone())
                .or_default()
                .push(route.clone());
        }
        let mut causes: Vec<_> = groups
            .into_iter()
            .map(|(reason, routes)| BlockingCause {
                reason,
                count: routes.len(),
                adequate_routes: routes
                    .iter()
                    .filter_map(|route| {
                        self.adequate_blockers
                            .get(&route.route_id)
                            .map(|reset| AdequateBlocker {
                                route_key: route.route_id.legacy_route_key(),
                                reset_at_ms: *reset,
                            })
                    })
                    .collect(),
                routes,
            })
            .collect();
        // Callers read the first group as the cause, and some show only the first
        // few models. Groups blocking adequate routes come first, and among them
        // what ends by itself (quota, reserve, pauses) before what someone chose.
        // Within each part the order stays alphabetical.
        causes.sort_by_key(|cause| {
            (
                cause.adequate_routes.is_empty(),
                excluded_on_purpose(&cause.reason),
            )
        });
        causes
    }

    /// Report every reason selection is blocked. A keep-free margin or operator
    /// exclusion can still prevent selection after a quota/cooldown wall expires.
    pub fn refusal_message(&self) -> String {
        if self.reason != RouteFailureReason::QuotaOrCooldownExhausted {
            let mut message = self.message.clone();
            self.append_recovery(&mut message);
            self.append_unread_plans(&mut message);
            return message;
        }
        let groups = self
            .blocking_causes()
            .into_iter()
            .flat_map(|group| {
                let (unread, others): (Vec<_>, Vec<_>) =
                    group.routes.into_iter().partition(plan_is_unread);
                let label = match group.reason.as_str() {
                    "excluded_by_operator" => "excluded by operator",
                    "subscription_reserve" => "below keep-free margin",
                    "quota_exhausted" => "out of credit",
                    "excluded" => "excluded for this item/caller",
                    "cooldown_active" => "cooldown active",
                    "backoff_active" => "backoff active",
                    REASON_AFTER_PLANS => "paid, used only when no plan can do the job",
                    other => other,
                };
                [
                    (label.to_string(), others),
                    ("keep-free margin can't be checked".to_string(), unread),
                ]
            })
            .filter(|(_, routes)| !routes.is_empty())
            .map(|(label, routes)| {
                let mut details = std::collections::BTreeSet::new();
                for route in &routes {
                    let provider = route.route_id.capacity().provider();
                    let mut detail = provider.to_string();
                    if let Some(raw) = &route.detail {
                        if let Some(until) = raw
                            .split("until_ms=")
                            .nth(1)
                            .and_then(|tail| tail.split([',', ')']).next())
                        {
                            detail =
                                format!("{}, until_ms={until}", route.route_id.legacy_route_key());
                        }
                    }
                    details.insert(detail);
                }
                format!(
                    "{label}: {} ({})",
                    routes.len(),
                    details.into_iter().collect::<Vec<_>>().join(", ")
                )
            })
            .collect::<Vec<_>>();
        let mut message = self.message.clone();
        self.append_recovery(&mut message);
        if !groups.is_empty() {
            message.push_str(&format!(" {}.", groups.join("; ")));
        }
        self.append_unread_plans(&mut message);
        message
    }

    /// Say which plans are held back only because nobody can read their quota.
    /// A quality refusal names the cause beside each model that it lists.
    fn append_unread_plans(&self, message: &mut String) {
        if matches!(
            self.reason,
            RouteFailureReason::NoAdequateRoute | RouteFailureReason::AllRoutesInadequate
        ) {
            return;
        }
        let plans: std::collections::BTreeSet<_> = self
            .rejected
            .iter()
            .filter(|route| plan_is_unread(route))
            .map(|route| route.route_id.capacity().provider())
            .collect();
        if plans.is_empty() {
            return;
        }
        if !message.ends_with('.') {
            message.push('.');
        }
        let plans = plans.into_iter().collect::<Vec<_>>().join(", ");
        message.push_str(&format!(" {plans}: {QUOTA_UNKNOWN}"));
    }

    fn append_recovery(&self, message: &mut String) {
        if let (Some(until), Some(route)) = (self.earliest_reset, &self.earliest_reset_route) {
            let route = route.legacy_route_key();
            if self.reason != RouteFailureReason::NoAdequateRoute || !message.ends_with('.') {
                message.push('.');
            }
            message.push_str(&format!(" Earliest route wall expiry: {route} (until_ms={until:.0}); other fences may remain."));
        }
    }
}

/// The best route rejected by the adequacy band, carrying its route key and
/// adequacy score so the caller can name the closest survivor in the error.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct RejectedCandidate {
    pub route_key: String,
    pub adequacy: f64,
}

impl std::fmt::Display for NoRouteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for NoRouteError {}

pub(crate) fn requirements_are_valid(req: &ModelRequirements) -> bool {
    for v in [req.iq, req.eq] {
        if v.is_nan() || v < 0.0 || v > 100.0 {
            return false;
        }
    }
    true
}

pub(crate) fn all_zero(req: &ModelRequirements) -> bool {
    req.iq == 0.0 && req.eq == 0.0
}

/// The subscription subsidy multiplier in effect for a route's fact: how much
/// cheaper than list price the subscription makes it. Defaults to 1.0 ("no
/// subsidy known"). Configured values are validated to be finite and strictly
/// positive before they reach the fact, so division by the multiplier is safe;
/// anything absent, non-positive, or non-finite falls back to 1.0 rather than
/// dividing by zero or flipping the price negative.
fn subscription_multiplier(fact: &ModelFact) -> f64 {
    match fact.subscription_multiplier {
        Some(multiplier) if multiplier.is_finite() && multiplier > 0.0 => multiplier,
        _ => 1.0,
    }
}

/// Effective output $/Mtok after any subscription subsidy: the list price divided
/// by the subscription multiplier. `None` when the route has no known list price
/// (an absent price is NOT treated as free).
fn effective_cost_per_m_tok_out(fact: &ModelFact) -> Option<f64> {
    fact.basket_rate(crate::model_facts::BasketDimension::OutputExcludingReasoning)
        .map(|list_price| list_price / subscription_multiplier(fact))
}

/// Normalized metered cost (0..1) of a route REGARDLESS of subscription status:
/// a capped residual tie-break, not the primary cost comparison. The price is
/// the EFFECTIVE price (list ÷ subscription multiplier), so a subsidized route is
/// priced below its list price while an unsubsidized one sits at list. Unknown
/// metered price maps to the max (1), NOT 0: "unknown" must not masquerade as
/// "cheapest" and win the tie-break over a genuinely cheap, known-priced model.
pub(crate) fn normalized_metered_cost(fact: &ModelFact) -> f64 {
    if let Some(per_m_tok) = effective_cost_per_m_tok_out(fact) {
        return (per_m_tok / COST_REFERENCE_PER_MTOK).clamp(0.0, 1.0);
    }
    if let Some(cost_tier) = fact.cost_tier.filter(|_| fact.billing_plane.is_none()) {
        return (cost_tier / 6.0).min(1.0);
    }
    1.0
}

pub(crate) fn latest_deadline(a: Option<f64>, b: Option<f64>) -> Option<f64> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (Some(value), None) | (None, Some(value)) => Some(value),
        (None, None) => None,
    }
}

/// `until` and `now` are epoch milliseconds as f64. Rendered as a remaining
/// duration plus both raw values so a unit mismatch is visible at a glance.
fn wall_detail(until: f64, now: f64) -> String {
    let remaining_s = ((until - now) / 1000.0).round();
    format!("wall for {remaining_s}s more (until_ms={until:.0}, now_ms={now:.0})")
}

pub(crate) fn merged_runtime_state(
    route: crate::RouteId<&str>,
    snapshot: Option<&ModelRouteStateSnapshot>,
) -> RouteRuntimeState {
    let Some(snapshot) = snapshot else {
        return RouteRuntimeState::default();
    };
    let by_route = snapshot
        .by_route
        .get(&route as &dyn crate::model_identity::RouteLookup);
    let by_capacity = snapshot.capacity_state(*route.capacity());
    let mut merged = by_capacity.cloned().unwrap_or_default();
    if let Some(route_state) = by_route {
        merged.statically_routable =
            match (merged.statically_routable, route_state.statically_routable) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), _) | (_, Some(true)) => Some(true),
                _ => None,
            };
        // Hard blocks compose across both scopes: a stale route deadline cannot
        // shorten a live capacity-wide block. The wall's typed cause and error text
        // are not merged here, because no selection arm reads the merged copy.
        merged.cooldown_until = latest_deadline(merged.cooldown_until, route_state.cooldown_until);
        merged.quota_exhausted_until = latest_deadline(
            merged.quota_exhausted_until,
            route_state.quota_exhausted_until,
        );
        merged.provider_reset_until = latest_deadline(
            merged.provider_reset_until,
            route_state.provider_reset_until,
        );
        if merged.credential_refusal.is_none() {
            merged.credential_refusal = route_state.credential_refusal.clone();
        }
        merged.failure_backoff_until = route_state.failure_backoff_until;
        merged.failure_backoff_reason = route_state.failure_backoff_reason.clone();
        // Soft telemetry remains route-specific when present.
        if route_state.success_ema.is_some() {
            merged.success_ema = route_state.success_ema;
        }
        if route_state.quota_pressure.is_some() {
            merged.quota_pressure = route_state.quota_pressure;
            merged.quota_window_model = route_state.quota_window_model;
        }
        if route_state.latency_ema_ms.is_some() {
            merged.latency_ema_ms = route_state.latency_ema_ms;
        }
    }
    if snapshot
        .keyless_mixed_routes
        .contains(&route as &dyn crate::model_identity::RouteLookup)
    {
        merged.clear_account_state();
    }
    if let Some(unresolved) = snapshot.unresolved_route_state(route) {
        // Restriction deadlines compose without lending this opaque source's
        // telemetry or eligibility flags to either typed identity.
        merged.cooldown_until = latest_deadline(merged.cooldown_until, unresolved.cooldown_until);
        merged.quota_exhausted_until = latest_deadline(
            merged.quota_exhausted_until,
            unresolved.quota_exhausted_until,
        );
        if unresolved.failure_backoff_until.is_some_and(|until| {
            merged
                .failure_backoff_until
                .is_none_or(|current| until > current)
        }) {
            merged.failure_backoff_until = unresolved.failure_backoff_until;
            merged.failure_backoff_reason = unresolved.failure_backoff_reason.clone();
        }
    }
    merged
}

impl RouteRuntimeState {
    pub fn clear_account_state(&mut self) {
        self.credential_refusal = None;
        self.quota_exhausted_until = None;
        self.needs_purchased_credit = false;
        self.purchased_credit_unread = false;
        self.quota_pressure = None;
        self.quota_window_model = None;
        self.quota_abundance = None;
        self.quota_abundance_window = None;
        self.subscription_pool = None;
    }
}

/// When a route that admission rejects for a timed wall (`cooldown_active`,
/// `quota_exhausted`, `backoff_active`) becomes admissible again: the latest
/// still-future deadline among the walls admission checks, read from the route
/// and its capacity the way admission merges them. `None` when no wall is live,
/// so nothing names a time the route recovers.
pub fn route_wall_until(
    snapshot: &ModelRouteStateSnapshot,
    route: crate::RouteId<&str>,
) -> Option<f64> {
    let by_route = snapshot
        .by_route
        .get(&route as &dyn crate::model_identity::RouteLookup);
    let by_capacity = snapshot.capacity_state(*route.capacity());
    let unresolved = snapshot.unresolved_route_state(route);
    let keyless = snapshot
        .keyless_mixed_routes
        .contains(&route as &dyn crate::model_identity::RouteLookup);
    if !keyless && by_capacity.is_some_and(|capacity| capacity.needs_purchased_credit) {
        return None;
    }
    // Admission composes the hard walls of both scopes and reads the failure
    // backoff from the route when it has state (see `merged_runtime_state`).
    let backoff = match by_route {
        Some(route) => route.failure_backoff_until,
        None => by_capacity.and_then(|capacity| capacity.failure_backoff_until),
    };
    [by_route, by_capacity]
        .into_iter()
        .flatten()
        .flat_map(|state| {
            [
                state.cooldown_until,
                (!keyless).then_some(state.quota_exhausted_until).flatten(),
                state.provider_reset_until,
            ]
        })
        .chain([backoff])
        .chain(unresolved.into_iter().flat_map(|state| {
            [
                state.cooldown_until,
                state.quota_exhausted_until,
                state.failure_backoff_until,
            ]
        }))
        .flatten()
        .filter(|until| *until > snapshot.now)
        .max_by(f64::total_cmp)
}

#[derive(Debug, Clone)]
pub struct AdmittedRoute {
    pub route: ModelRoute,
    pub adequacy: AdequacyScore,
    pub runtime: RouteRuntimeState,
}

#[derive(Debug, Clone)]
pub struct AdmissionResult {
    pub admitted: Vec<AdmittedRoute>,
    pub rejected: Vec<RejectedRoute>,
    /// The strongest admitted scores, whatever the scale is.
    pub top_routable: TopRoutableScores,
    /// What demand 100 stands for in this request; every bar uses it.
    pub quality_scale: QualityScale,
}

/// Apply the shared hard-admission boundary used by singular, panel, and seat routing.
/// The maximum quality scores exclude unreachable routes and capability
/// mismatches, but not runtime availability, quota or cooldown state.
pub fn admit_routes(
    facts: &[ModelFact],
    runtime_snapshot: Option<&ModelRouteStateSnapshot>,
    exclusions: ExclusionPolicy<'_>,
    required_capabilities: Option<RequiredCapabilities>,
    available_models: &crate::RouteSet,
    requirements: &ModelRequirements,
    config: &RoutingConfig,
) -> AdmissionResult {
    admit_routes_with_operator_group(
        facts,
        runtime_snapshot,
        exclusions,
        &[],
        required_capabilities,
        available_models,
        requirements,
        config,
    )
}

/// Admit routes using both the operator's global exclusions and a consumer's
/// exclusions. Each list is resolved separately, so neither can lift the other.
pub fn admit_routes_with_operator_group(
    facts: &[ModelFact],
    runtime_snapshot: Option<&ModelRouteStateSnapshot>,
    exclusions: ExclusionPolicy<'_>,
    operator_group: &[String],
    required_capabilities: Option<RequiredCapabilities>,
    available_models: &crate::RouteSet,
    requirements: &ModelRequirements,
    config: &RoutingConfig,
) -> AdmissionResult {
    admit_routes_with_availability(
        facts,
        runtime_snapshot,
        exclusions,
        operator_group,
        required_capabilities,
        available_models,
        requirements,
        config,
        &Default::default(),
    )
}

/// The `availability_rejections` map uses exact route keys. A key in that map
/// is rejected as `not_available` even when its route or capacity key is
/// available; the map's value becomes the rejection detail.
/// A capacity key covers every variant of a model, but a route-local refusal
/// must still be able to deny one variant without denying its siblings.
pub fn admit_routes_with_availability(
    facts: &[ModelFact],
    runtime_snapshot: Option<&ModelRouteStateSnapshot>,
    exclusions: ExclusionPolicy<'_>,
    operator_group: &[String],
    required_capabilities: Option<RequiredCapabilities>,
    available_models: &crate::RouteSet,
    requirements: &ModelRequirements,
    config: &RoutingConfig,
    availability_rejections: &crate::AvailabilityRejections,
) -> AdmissionResult {
    admit_routes_with_score_policy(
        facts,
        runtime_snapshot,
        exclusions,
        operator_group,
        required_capabilities,
        available_models,
        requirements,
        config,
        availability_rejections,
        false,
    )
}

fn unscored_requires_placement(fact: &ModelFact, allow_unscored_decisions: bool) -> bool {
    // Classifiers rank decision models on a separate catalog grade. These rows
    // need not have chat Elo, and their chat score provenance stays unscored.
    fact.score_provenance == ScoreProvenance::Unscored
        && !(allow_unscored_decisions
            && fact
                .model_kind
                .as_deref()
                .is_some_and(|kind| CLASSIFIER_SERVING_KINDS.contains(&kind)))
}

/// Apply the usual admission checks with an explicit opt-in for decision rows.
/// Routing opts in for the classifier path, where the daemon verifies the
/// calling module and routing uses that module's own `classifier/v1` listing.
pub fn admit_routes_with_score_policy(
    facts: &[ModelFact],
    runtime_snapshot: Option<&ModelRouteStateSnapshot>,
    exclusions: ExclusionPolicy<'_>,
    operator_group: &[String],
    required_capabilities: Option<RequiredCapabilities>,
    available_models: &crate::RouteSet,
    requirements: &ModelRequirements,
    config: &RoutingConfig,
    availability_rejections: &crate::AvailabilityRejections,
    allow_unscored_decisions: bool,
) -> AdmissionResult {
    let HardAdmission {
        admitted,
        rejected,
        top_routable,
        quality_scale,
    } = admit_without_demand(
        facts,
        runtime_snapshot,
        exclusions,
        operator_group,
        required_capabilities,
        available_models,
        config,
        availability_rejections,
        allow_unscored_decisions,
    );
    AdmissionResult {
        admitted: admitted
            .into_iter()
            .map(|(route, runtime)| AdmittedRoute {
                adequacy: score_adequacy(&route.fact, requirements, quality_scale, config),
                route,
                runtime,
            })
            .collect(),
        rejected,
        top_routable,
        quality_scale,
    }
}

/// Admission before any quality demand is applied. It holds for every demand
/// of one task, so a preview of many demands computes it once.
pub(crate) struct HardAdmission {
    pub admitted: Vec<(ModelRoute, RouteRuntimeState)>,
    pub rejected: Vec<RejectedRoute>,
    pub top_routable: TopRoutableScores,
    pub quality_scale: QualityScale,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn admit_without_demand(
    facts: &[ModelFact],
    runtime_snapshot: Option<&ModelRouteStateSnapshot>,
    exclusions: ExclusionPolicy<'_>,
    operator_group: &[String],
    required_capabilities: Option<RequiredCapabilities>,
    available_models: &crate::RouteSet,
    config: &RoutingConfig,
    availability_rejections: &crate::AvailabilityRejections,
    allow_unscored_decisions: bool,
) -> HardAdmission {
    let now = runtime_snapshot.map(|s| s.now).unwrap_or_else(now_millis);
    let exclusion_specs = ExclusionSpecs::parse(exclusions).with_operator_group(operator_group);
    let mut static_candidates = Vec::new();
    let mut top_routable = TopRoutableScores::default();
    let mut rejected = Vec::new();

    for fact in facts {
        if fact.mode_of.is_some() {
            continue;
        }
        let route = fact_to_route(fact);
        let id = route.id().as_view();
        // Operator withdrawal is a hard wall, before scores or availability:
        // neither a high grade nor an explicit pin can make it routable.
        if fact.decommissioned {
            rejected.push(RejectedRoute {
                detail: None,
                route_id: id.to_owned_id(),
                reason: "decommissioned".into(),
                credential_ids: Vec::new(),
            });
            continue;
        }
        if fact.is_deprecated_upstream() {
            rejected.push(RejectedRoute {
                detail: Some(format!(
                    "{} is marked deprecated upstream; the provider no longer serves it",
                    id.legacy_route_key()
                )),
                route_id: id.to_owned_id(),
                reason: REASON_DEPRECATED_UPSTREAM.to_string(),
                credential_ids: Vec::new(),
            });
            continue;
        }
        // Catalog-role refusals are structural, not account availability. Keep
        // their reason even for an ungraded model or a route with no account.
        if let Some(reason) =
            crate::model_facts::llm_classification_rejection(fact, allow_unscored_decisions)
                .or_else(|| {
                    availability_rejections
                        .chat_classification(id)
                        .map(str::to_owned)
                })
        {
            rejected.push(RejectedRoute {
                route_id: id.to_owned_id(),
                reason,
                detail: None,
                credential_ids: Vec::new(),
            });
            continue;
        }
        if unscored_requires_placement(fact, allow_unscored_decisions) {
            rejected.push(RejectedRoute {
                route_id: id.to_owned_id(),
                reason: "unscored_awaiting_placement".to_string(),
                detail: None,
                credential_ids: Vec::new(),
            });
            continue;
        }
        // Refuse before the quality bar is computed: a model that can't be
        // picked must not raise the bar for the models that can.
        if fact.named_only && !config.admit_named_only {
            rejected.push(RejectedRoute {
                route_id: id.to_owned_id(),
                reason: REASON_EXCLUDED_BY_OPERATOR.to_string(),
                detail: Some(NAMED_ONLY_DETAIL.into()),
                credential_ids: Vec::new(),
            });
            continue;
        }
        // Exclusion is checked BEFORE availability so an operator-fenced route
        // reports the fence as its reason. The fence also filters the caller's
        // available-model set upstream, and "not_available" there would hide why.
        if let Some(source) = exclusion_specs.source_for(id) {
            rejected.push(RejectedRoute {
                route_id: id.to_owned_id(),
                reason: match source {
                    ExclusionSource::Operator => REASON_EXCLUDED_BY_OPERATOR.to_string(),
                    ExclusionSource::Caller => REASON_EXCLUDED.to_string(),
                },
                detail: None,
                credential_ids: Vec::new(),
            });
            continue;
        }
        let runtime = merged_runtime_state(route.id().as_view(), runtime_snapshot);
        let availability_reason = availability_rejections.exact_reason(id);
        let unavailable = availability_reason.is_some() || !available_models.contains(id);
        let capability_rejection = capability_rejection_reason(fact, required_capabilities);
        // Preserve availability's rejection precedence, while computing quality
        // against every statically routable model, even when its accounts cannot send.
        if runtime.statically_routable.unwrap_or(!unavailable) && capability_rejection.is_none() {
            top_routable.include(fact.scores);
        }
        if unavailable {
            let refusal = runtime.credential_refusal.as_ref();
            rejected.push(RejectedRoute {
                detail: if refusal.is_some() {
                    None
                } else {
                    availability_reason.map(str::to_owned)
                },
                route_id: id.to_owned_id(),
                reason: refusal
                    .map_or(REASON_NOT_AVAILABLE, |mark| mark.reason)
                    .to_string(),
                credential_ids: refusal.map_or_else(Vec::new, |mark| mark.credential_ids.clone()),
            });
            continue;
        }
        if let Some(reason) = capability_rejection {
            rejected.push(RejectedRoute {
                route_id: id.to_owned_id(),
                reason: reason.to_string(),
                detail: None,
                credential_ids: Vec::new(),
            });
            continue;
        }
        static_candidates.push((fact, route));
    }

    let mut admitted = Vec::new();
    for (_, route) in static_candidates {
        let runtime = merged_runtime_state(route.id().as_view(), runtime_snapshot);
        match wall_rejection(&route, &runtime, now) {
            Some(wall) => rejected.push(wall),
            None => admitted.push((route, runtime)),
        }
    }

    HardAdmission {
        admitted,
        rejected,
        top_routable,
        quality_scale: QualityScale::for_request(top_routable, config),
    }
}

/// The runtime wall that keeps an otherwise eligible route from being used.
pub(crate) fn wall_rejection(
    route: &ModelRoute,
    runtime: &RouteRuntimeState,
    now: f64,
) -> Option<RejectedRoute> {
    // A refused credential is not a wall with a deadline: nothing but a change
    // to the credential's vault listing can lift it, so it is checked first.
    if let Some(mark) = runtime.credential_refusal.as_ref() {
        return Some(RejectedRoute {
            route_id: route.id().clone(),
            reason: mark.reason.to_string(),
            detail: None,
            credential_ids: mark.credential_ids.clone(),
        });
    }
    // A wall rejection names the deadline it was compared against. Without it a
    // recorded decision reading `quota_exhausted` could come from a stale stored
    // wall, from a current usage reading, or from a clock in the wrong unit, and
    // nothing explains why the usage page still shows free capacity.
    if let Some(until) = runtime.cooldown_until.filter(|until| *until > now) {
        return Some(RejectedRoute {
            route_id: route.id().clone(),
            reason: "cooldown_active".to_string(),
            detail: Some(wall_detail(until, now)),
            credential_ids: Vec::new(),
        });
    }
    let quota_until = latest_deadline(runtime.quota_exhausted_until, runtime.provider_reset_until);
    if let Some(until) = quota_until.filter(|until| *until > now) {
        return Some(RejectedRoute {
            route_id: route.id().clone(),
            reason: "quota_exhausted".to_string(),
            detail: Some(wall_detail(until, now)),
            credential_ids: Vec::new(),
        });
    }
    runtime
        .failure_backoff_until
        .is_some_and(|until| until > now)
        .then(|| RejectedRoute {
            route_id: route.id().clone(),
            reason: "backoff_active".to_string(),
            detail: runtime.failure_backoff_reason.clone(),
            credential_ids: Vec::new(),
        })
}

/// The keep-free margin that holds back a subscription route, if it does.
pub(crate) fn reserve_rejection(
    route: &ModelRoute,
    runtime: &RouteRuntimeState,
    input: &SelectModelRouteInput<'_>,
) -> Option<RejectedRoute> {
    let covered = subscription_route_covered(route, input.is_subscription_route.as_deref());
    (covered && !subscription_budget_available(runtime, input.target_is_head)).then(|| {
        RejectedRoute {
            route_id: route.id().clone(),
            reason: "subscription_reserve".into(),
            detail: runtime
                .subscription_pool
                .as_ref()
                .map(|pool| pool.reserve_diagnostic(pool.keep_free_percent, input.target_is_head)),
            credential_ids: Vec::new(),
        }
    })
}

/// The rejection of a pay-per-use route, when this attempt leaves such routes
/// out.
pub(crate) fn paid_rejection(
    route: &ModelRoute,
    input: &SelectModelRouteInput<'_>,
    config: &RoutingConfig,
) -> Option<RejectedRoute> {
    let covered = subscription_route_covered(route, input.is_subscription_route.as_deref());
    (config.without_paid && route_is_paid(route, covered, input.runtime_snapshot.as_ref()))
        .then(|| after_plans(route.id().clone()))
}

/// Normalized speed 0..1 over the fixed tie-break range.
fn normalized_speed(speed: f64) -> f64 {
    ((speed - SPEED_FLOOR_TPS) / (SPEED_CEILING_TPS - SPEED_FLOOR_TPS)).clamp(0.0, 1.0)
}

/// The comparison unit for one route, decided for the whole selection.
#[derive(Debug, Clone, Copy)]
pub(crate) enum CostBasis<'v> {
    /// The output $/Mtok ladder (effective price, tier, unpriced rule).
    OutputOnly,
    TaskProfile {
        profile: &'v TaskProfile,
        omit_cache_write: bool,
    },
}

/// The output-only ladder: effective output price, then tier, then the
/// unpriced-route rule.
pub fn selection_cost(fact: &ModelFact) -> f64 {
    effective_cost_per_m_tok_out(fact).map_or_else(
        || normalized_metered_cost(fact),
        |rate| (rate / COST_REFERENCE_PER_MTOK).clamp(0.0, f64::INFINITY),
    )
}

fn output_price_unknown(fact: &ModelFact) -> bool {
    effective_cost_per_m_tok_out(fact).is_none()
}

pub(crate) fn compute_objective(
    route: &ModelRoute,
    runtime: &RouteRuntimeState,
    is_subscription: bool,
    basis: CostBasis<'_>,
    head: bool,
    allow_free_before_reset: bool,
) -> (ObjectiveBreakdown, Vec<String>) {
    if let CostBasis::TaskProfile {
        profile,
        omit_cache_write,
    } = basis
    {
        return compute_profile_objective(
            route,
            runtime,
            is_subscription,
            profile,
            omit_cache_write,
            head,
            allow_free_before_reset,
        );
    }
    let mut notes: Vec<String> = Vec::new();

    let multiplier = subscription_multiplier(&route.fact);
    let coverage = if is_subscription {
        "subscription-covered"
    } else {
        "metered"
    };
    let cost = selection_cost(&route.fact);
    let detail = output_only_detail(route, is_subscription, multiplier, coverage);
    notes.push(format!("cost +{cost:.2} ({detail})"));
    if let Some(plane) = &route.fact.billing_plane {
        notes.push(format!(
            "billing plane: {}/{} ({}, serving method: {})",
            plane.provider_id, plane.auth_method, plane.kind, plane.selection_reason
        ));
    }

    let (mut objective, mut notes) = objective_tail(route, runtime, is_subscription, cost, notes);
    objective.price_unknown = output_price_unknown(&route.fact);
    if is_subscription {
        if let Some(pool) = &runtime.subscription_pool {
            // The pool starts from list dollars per million output tokens.
            if let Some(list_usd) = route
                .fact
                .basket_rate(BasketDimension::OutputExcludingReasoning)
            {
                if let Some(mut pricing) = pool.price_with_reset_rule(
                    list_usd,
                    route.fact.subscription_multiplier,
                    pool.keep_free_percent,
                    head,
                    allow_free_before_reset,
                ) {
                    pricing.price_unit = "million output tokens";
                    notes.retain(|note| {
                        !note.starts_with("cost +")
                            && !note.starts_with("quota +")
                            && !note.starts_with("quota signal:")
                            && !note.starts_with("quota abundance")
                    });
                    notes.push(pricing.explanation());
                    objective.cost = pricing.dollars() / COST_REFERENCE_PER_MTOK;
                    objective.quota = 0.0;
                    objective.selection_cost = objective.cost;
                    objective.subscription_pricing = Some(pricing);
                    objective.price_unknown = false;
                }
            }
        }
    }
    if objective.price_unknown {
        notes.push(price_unknown_note(route));
    }
    (objective, notes)
}

fn profile_list_price(
    fact: &ModelFact,
    tokens: TokenVector,
    omit_cache_write: bool,
) -> (Option<f64>, Vec<String>, Vec<String>) {
    let mut dollars = 0.0;
    let mut omitted = Vec::new();
    let mut unpriced = Vec::new();
    for dimension in BasketDimension::ALL {
        // A transferred profile may contain cache writes, but cannot establish
        // consumption when the provider's usage window never reports that counter.
        if dimension == BasketDimension::CacheWrite && omit_cache_write {
            omitted.push(dimension.as_str().to_string());
            continue;
        }
        let quantity = tokens.dimension(dimension);
        if !quantity.is_finite() || quantity < 0.0 {
            unpriced.push(dimension.as_str().to_string());
        } else if quantity > 0.0 {
            if let Some(rate) = fact
                .basket_rate(dimension)
                .filter(|r| r.is_finite() && *r >= 0.0)
            {
                dollars += quantity * rate / 1_000_000.0;
            } else {
                unpriced.push(dimension.as_str().to_string());
            }
        }
    }
    (
        (unpriced.is_empty() && dollars.is_finite()).then_some(dollars),
        omitted,
        unpriced,
    )
}

fn compute_profile_objective(
    route: &ModelRoute,
    runtime: &RouteRuntimeState,
    is_subscription: bool,
    profile: &TaskProfile,
    omit_cache_write: bool,
    head: bool,
    allow_free_before_reset: bool,
) -> (ObjectiveBreakdown, Vec<String>) {
    let (list_cost_usd, omitted_dimensions, unpriced_dimensions) =
        profile_list_price(&route.fact, profile.tokens, omit_cache_write);
    // The empty pool uses the same multiplier resolver and pressure=1 path as an account
    // snapshot with no economics, rather than restoring the legacy free bucket.
    let empty_pool = crate::subscription::SubscriptionPool::default();
    let pool = runtime.subscription_pool.as_deref().unwrap_or(&empty_pool);
    let pricing = if is_subscription {
        list_cost_usd.and_then(|list| {
            pool.price_with_reset_rule(
                list,
                route.fact.subscription_multiplier,
                pool.keep_free_percent,
                head,
                allow_free_before_reset,
            )
        })
    } else {
        None
    };
    let final_cost_usd = if is_subscription {
        pricing.as_ref().map(|p| p.dollars())
    } else {
        list_cost_usd
    };
    let cost = final_cost_usd
        .map(|dollars| dollars / crate::routing_config::BASKET_REFERENCE_COST_PER_MESSAGE)
        .unwrap_or(1.0);
    let (mut objective, mut notes) =
        objective_tail(route, runtime, is_subscription, cost, Vec::new());
    // Plan pressure is already in the dollar price. No independent legacy quota
    // surcharge applies to a task estimate, including one with no account pool.
    objective.quota = 0.0;
    objective.selection_cost = cost;
    objective.price_unknown = final_cost_usd.is_none();
    notes.retain(|note| !note.starts_with("quota +") && !note.starts_with("quota signal:"));
    let (value_multiplier, value_source, pressure) = pricing
        .as_ref()
        .map(|p| (p.value_multiplier, p.value_source.clone(), p.plan_pressure))
        .unwrap_or_else(|| {
            if is_subscription {
                let (value, source) = pool
                    .price(
                        0.0,
                        route.fact.subscription_multiplier,
                        pool.keep_free_percent,
                        head,
                    )
                    .map(|p| (p.value_multiplier, p.value_source))
                    .unwrap_or_else(|| {
                        crate::subscription::resolve_value(
                            route.fact.subscription_multiplier,
                            None,
                            pool.now_ms,
                        )
                    });
                (value, source, 1.0)
            } else {
                (1.0, "pay-per-token".to_string(), 1.0)
            }
        });
    objective.subscription_pricing = pricing.map(|mut p| {
        p.price_unit = "task";
        p
    });
    objective.task_pricing = Some(TaskRoutePricing {
        profile: Some(profile.clone()),
        tokens: Some(profile.tokens),
        price_unit: "task",
        list_cost_usd,
        value_multiplier,
        value_source,
        pressure,
        weekly_pressure: objective
            .subscription_pricing
            .as_ref()
            .map(|p| p.weekly_pressure),
        short_window_pressure: objective
            .subscription_pricing
            .as_ref()
            .and_then(|p| p.short_window_pressure),
        final_cost_usd,
        normalized_cost: cost,
        omitted_dimensions,
        unpriced_dimensions,
    });
    if let Some(plane) = &route.fact.billing_plane {
        notes.push(format!(
            "billing plane: {}/{} ({}, serving method: {})",
            plane.provider_id, plane.auth_method, plane.kind, plane.selection_reason
        ));
    }
    if objective.price_unknown {
        notes.push(price_unknown_note(route));
    }
    (objective, notes)
}

fn record_cold_start_pricing(
    objective: &mut ObjectiveBreakdown,
    fact: &ModelFact,
    is_subscription: bool,
) {
    let list_cost_usd = fact.basket_rate(BasketDimension::OutputExcludingReasoning);
    let (value_multiplier, value_source, pressure) =
        if let Some(p) = &objective.subscription_pricing {
            (p.value_multiplier, p.value_source.clone(), p.plan_pressure)
        } else {
            (
                subscription_multiplier(fact),
                "cold-start effective rate".to_string(),
                1.0,
            )
        };
    let final_cost_usd = objective
        .subscription_pricing
        .as_ref()
        .map(|pricing| pricing.dollars())
        .or_else(|| {
            list_cost_usd
                .filter(|_| !objective.price_unknown)
                .map(|list| (list / value_multiplier).clamp(0.0, f64::INFINITY))
        });
    objective.task_pricing = Some(TaskRoutePricing {
        profile: None,
        tokens: None,
        price_unit: "million output tokens",
        list_cost_usd,
        value_multiplier,
        value_source: if is_subscription {
            value_source
        } else {
            "cold-start effective rate".to_string()
        },
        pressure,
        weekly_pressure: objective
            .subscription_pricing
            .as_ref()
            .map(|p| p.weekly_pressure),
        short_window_pressure: objective
            .subscription_pricing
            .as_ref()
            .and_then(|p| p.short_window_pressure),
        final_cost_usd,
        normalized_cost: objective.cost,
        omitted_dimensions: Vec::new(),
        unpriced_dimensions: Vec::new(),
    });
}

/// Why a route has no known price, in the words a decision reader needs.
///
/// On a plan whose serving credential Fusiform publishes no rates for (the
/// `no_coverage` fallback plane on a non-apikey method), the price is unknown
/// only because nothing states what the plan bills: the route is then priced at
/// list rates when its provider has an operator-configured subscription
/// multiplier, and unpriced otherwise.
fn price_unknown_note(route: &ModelRoute) -> String {
    let uncovered_plan =
        route.fact.billing_plane.as_ref().is_some_and(|plane| {
            plane.kind == "no_coverage fallback" && plane.auth_method != "apikey"
        });
    if uncovered_plan {
        format!(
            "price_unknown: {} has no plan pricing and no subscription multiplier; ranked after known prices",
            route.fact.provider_id
        )
    } else {
        "price_unknown: no effective price; ranked after known prices".into()
    }
}

/// The cost line's detail on the output-only ladder.
fn output_only_detail(
    route: &ModelRoute,
    _is_subscription: bool,
    multiplier: f64,
    coverage: &str,
) -> String {
    if let Some(list_price) = route
        .fact
        .basket_rate(crate::model_facts::BasketDimension::OutputExcludingReasoning)
    {
        let effective = list_price / multiplier;
        let mut detail = format!(
            "output $/Mtok: effective ${}/Mtok, list ${}/Mtok",
            fmt_num(effective),
            fmt_num(list_price)
        );
        if (multiplier - 1.0).abs() > f64::EPSILON {
            detail.push_str(&format!(", x{} subsidy", fmt_num(multiplier)));
        }
        detail.push_str(&format!(", {coverage}"));
        detail
    } else if let Some(tier) = route
        .fact
        .cost_tier
        .filter(|_| route.fact.billing_plane.is_none())
    {
        format!("tier {}, {coverage}", fmt_num(tier))
    } else {
        // An unpriced metered route is ranked at the MAXIMUM cost (see
        // `selection_cost`), never as free. Say so on the line: a route losing
        // every cost comparison because nobody knows its price looks identical
        // to one losing because it is genuinely expensive.
        format!("price unknown (ranked as max), {coverage}")
    }
}

pub(crate) fn subscription_budget_available(runtime: &RouteRuntimeState, head: bool) -> bool {
    runtime
        .subscription_pool
        .as_ref()
        .is_none_or(|pool| pool.available(pool.keep_free_percent, head))
}

/// A quota-proxy billing plane identifies the subscription credential that
/// actually serves the route. A launching host's missing OAuth metadata must
/// not turn that shared quota into metered capacity and bypass the keep-free margin.
/// The policy predicate still covers subscriptions without a resolved plane.
pub(crate) fn subscription_route_covered(
    route: &ModelRoute,
    predicate: Option<&dyn Fn(&ModelRoute) -> bool>,
) -> bool {
    crate::billing::plan_pays(
        route.fact.billing_plane.as_ref(),
        predicate.is_some_and(|pred| pred(route)),
    )
}

/// Everything in the objective after the cost line: quota terms, abundance,
/// and the speed tie-break.
fn objective_tail(
    route: &ModelRoute,
    runtime: &RouteRuntimeState,
    is_subscription: bool,
    cost: f64,
    mut notes: Vec<String>,
) -> (ObjectiveBreakdown, Vec<String>) {
    // A subscription route with NO pressure reading must say so, or a decision
    // reader cannot tell "known to be idle" from "nothing was measured" - and
    // both land on the same 0.0 in the term below.
    //
    // This used to key on a `governing_window` that nothing in production ever
    // wrote, so it fired on every subscription route including the ones whose
    // pressure was known: 411 of 411 decisions in 24h printed it, several while
    // carrying a real pressure value from the same signal. It also named a cause
    // ("source stale/down") that absence cannot establish - never instrumented,
    // a gapped feed, and a refused projection are three different reasons and
    // this side sees none of them. Say only what the reading shows.
    if is_subscription && runtime.quota_pressure.is_none() {
        notes.push("quota signal: none (no reading)".to_string());
    }

    let quota = runtime.quota_pressure.unwrap_or(0.0) * OBJECTIVE_WEIGHT_QUOTA;
    if quota > 0.0 {
        notes.push(format!("quota +{:.2}", quota));
    }

    let quota_abundance = runtime.quota_abundance;
    let quota_abundance_window = runtime.quota_abundance_window.clone();
    if let (Some(abundance), Some(window)) = (quota_abundance, quota_abundance_window.as_deref()) {
        notes.push(format!("quota abundance {abundance:.4} (window {window})"));
    }

    let speed_score = normalized_speed(route.fact.scores.speed);

    let selection_cost = cost + quota;
    let speed_note = if let Some(mult) = route.fact.speed_multiplier {
        if (mult - 1.0).abs() > f64::EPSILON {
            format!(
                "speed {:.2} (x{} configured) (tiebreak)",
                speed_score,
                fmt_num(mult)
            )
        } else {
            format!("speed {:.2} (tiebreak)", speed_score)
        }
    } else {
        format!("speed {:.2} (tiebreak)", speed_score)
    };
    notes.push(speed_note);
    (
        ObjectiveBreakdown {
            price_unknown: false,
            subscription_pricing: None,
            cost,
            quota,
            speed_score,
            selection_cost,
            overqualification: 0.0,
            subscription_covered: is_subscription,
            quota_abundance,
            quota_abundance_window,
            task_pricing: None,
        },
        notes,
    )
}

fn now_millis() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as f64)
        .unwrap_or(0.0)
}

fn is_zero(value: &f64) -> bool {
    *value == 0.0
}

/// Adds the over-qualification term to one priced route. The route's iq is its
/// elo expressed on the request's own 0..100 demand scale: the inverse of the
/// bar mapping on the same quality scale. A route at or above the scale is 100,
/// so a route stronger than a fixed `quality_at_100` pays no more than one
/// exactly at it. A request with no iq demand has no iq bar to be above, so
/// it carries no term.
fn apply_overqualification(
    objective: &mut ObjectiveBreakdown,
    notes: &mut Vec<String>,
    route: &ModelRoute,
    requirements: &ModelRequirements,
    quality_scale: QualityScale,
    config: &RoutingConfig,
) {
    let Some(Overqualification {
        surplus,
        term,
        surcharge,
    }) = overqualification(objective, &route.fact, requirements, quality_scale, config)
    else {
        return;
    };
    objective.overqualification = surcharge;
    objective.selection_cost += surcharge;
    // Keep the multiplier beside the economic cost it scales.
    let at = notes.len().min(1);
    notes.insert(
        at,
        if config.overqualification.mode == crate::routing_config::OverqualificationMode::CostScaled
        {
            format!(
                "overqualified x{:.3} (+{surcharge:.2}; surplus {surplus:.0} over {:.0})",
                1.0 + term,
                requirements.iq
            )
        } else {
            format!(
                "overqualified +{term:.2} (surplus {surplus:.0} over {:.0})",
                requirements.iq
            )
        },
    );
}

pub(crate) struct Overqualification {
    surplus: f64,
    term: f64,
    pub surcharge: f64,
}

/// How far a model's IQ is above the request's and the over-qualification term
/// for it, or `None` when the model isn't far enough above to have one.
pub(crate) fn surplus_term(
    fact: &ModelFact,
    requirements: &ModelRequirements,
    quality_scale: QualityScale,
    config: &RoutingConfig,
) -> Option<(f64, f64)> {
    if requirements.iq <= 0.0 {
        return None;
    }
    let model_iq = demand_for_score(quality_scale.elo, fact.scores.elo, config.demand_exponent);
    let surplus = model_iq - requirements.iq;
    let term = config.overqualification.term(surplus);
    (term > 0.0).then_some((surplus, term))
}

/// The surcharge on a route priced by [`price_route`], or `None` when the
/// request leaves its price as it is.
pub(crate) fn overqualification(
    objective: &ObjectiveBreakdown,
    fact: &ModelFact,
    requirements: &ModelRequirements,
    quality_scale: QualityScale,
    config: &RoutingConfig,
) -> Option<Overqualification> {
    let (surplus, term) = surplus_term(fact, requirements, quality_scale, config)?;
    // An additive surcharge would make a zero price nonzero before
    // the reset tie-break. Quality has already decided which routes qualify.
    if objective
        .subscription_pricing
        .as_ref()
        .is_some_and(|price| price.free_reset_key().is_some())
    {
        return None;
    }
    let cost_scaled =
        config.overqualification.mode == crate::routing_config::OverqualificationMode::CostScaled;
    Some(Overqualification {
        surplus,
        term,
        surcharge: if cost_scaled {
            objective.selection_cost * term
        } else {
            term
        },
    })
}

/// Select the best model route for a task. Pure and deterministic.
/// Returns `Err(NoRouteError)` with a typed reason when nothing is
/// admissible/adequate.
pub fn select_model_route(
    input: SelectModelRouteInput<'_>,
) -> Result<SelectedModelRoute, NoRouteError> {
    select_model_route_with_config(input, &DEFAULT_ROUTING_CONFIG)
}

struct Scored {
    idx: usize,
    objective: ObjectiveBreakdown,
    objective_notes: Vec<String>,
    /// Cached-read term in list dollars for task-profile pricing.
    cached_read_term_usd: Option<f64>,
}

struct PricedAdmission {
    admissible: Vec<AdmittedRoute>,
    rejected: Vec<RejectedRoute>,
    scored: Vec<Scored>,
    use_basket: bool,
    degraded_by: Option<String>,
    pricing_fallback: Option<String>,
    best_effort: bool,
    cleared_count: usize,
    quality_scale: Option<QualityScaleRecord>,
}

/// What the quality bar makes of the admitted routes.
pub(crate) struct QualityGate {
    /// Indices of the routes that are priced against each other.
    pub shortlist: Vec<usize>,
    /// No route clears the bar, so the closest ones compete instead.
    pub best_effort: bool,
    pub cleared_count: usize,
    pub max_adequacy: f64,
    pub refusal: Option<RouteFailureReason>,
}

/// Models that genuinely clear the bar. Speed and cost optimize ONLY within
/// these, so speed can never pull a sub-bar model in. `fits` holds each admitted
/// route's adequacy and whether it clears the adequacy floor.
pub(crate) fn quality_gate(
    fits: impl Iterator<Item = (f64, bool)> + Clone,
    allow_best_effort: bool,
    min_band: f64,
) -> QualityGate {
    let max_adequacy = fits
        .clone()
        .map(|(adequacy, _)| adequacy)
        .fold(f64::NEG_INFINITY, f64::max);
    let cleared_count = fits.clone().filter(|(_, clears)| *clears).count();
    let best_effort = cleared_count == 0;
    // Sanity band for best-effort: if no route clears the floor, the highest-
    // adequacy survivor must still reach `min_best_effort_adequacy` (default
    // 0.6). Below that band, refuse selection with AllRoutesInadequate so the
    // caller never silently routes to a dangerously weak model.
    let refusal = if best_effort && !allow_best_effort {
        Some(RouteFailureReason::NoAdequateRoute)
    } else if best_effort && max_adequacy < min_band {
        Some(RouteFailureReason::AllRoutesInadequate)
    } else {
        None
    };
    let shortlist = if refusal.is_some() {
        Vec::new()
    } else {
        fits.enumerate()
            .filter(|(_, (adequacy, clears))| {
                if best_effort {
                    *adequacy >= max_adequacy - RELATIVE_SHORTLIST_DELTA
                } else {
                    *clears
                }
            })
            .map(|(idx, _)| idx)
            .collect()
    };
    QualityGate {
        shortlist,
        best_effort,
        cleared_count,
        max_adequacy,
        refusal,
    }
}

/// The rejection of a pay-per-use route that could do the job but isn't
/// needed, because a plan covers it.
pub const REASON_AFTER_PLANS: &str = "after_plans";

pub(crate) fn after_plans(route_id: crate::RouteId) -> RejectedRoute {
    RejectedRoute {
        route_id,
        reason: REASON_AFTER_PLANS.into(),
        detail: Some("a plan covers this job, and paid use comes after plans".into()),
        credential_ids: Vec::new(),
    }
}

/// Whether each request to the route costs money. A route without a login, or
/// one whose prices are stated as zero, costs nothing.
pub(crate) fn route_is_paid(
    route: &ModelRoute,
    covered: bool,
    snapshot: Option<&ModelRouteStateSnapshot>,
) -> bool {
    !covered
        && !route.fact.states_free_rates()
        && !snapshot.is_some_and(|snapshot| snapshot.keyless_routes.contains(route.id()))
}

/// Take the pay-per-use routes out of a shortlist while a plan covers another
/// route on it, and return them. `billing` says whether a plan covers the route
/// and whether it is paid. Capacity is applied later: a full plan still holds
/// back metered routes, but another suitable route with room can be picked.
pub(crate) fn hold_back_paid(
    gate: &mut QualityGate,
    config: &RoutingConfig,
    billing: impl Fn(usize) -> (bool, bool),
) -> Vec<usize> {
    // Below the bar, no plan does the job well enough either.
    if !config.paid_after_plans
        || gate.best_effort
        || !gate.shortlist.iter().any(|&idx| billing(idx).0)
    {
        return Vec::new();
    }
    let (held, kept) = gate.shortlist.iter().partition(|&&idx| billing(idx).1);
    gate.shortlist = kept;
    held
}

/// Whether plans could do the job well enough but have no room for it now.
/// `billing` says for each route of the shortlist whether a plan covers it and
/// whether it is at a limit on simultaneous requests.
pub(crate) fn plans_busy(
    config: &RoutingConfig,
    best_effort: bool,
    mut billing: impl Iterator<Item = (bool, bool)>,
) -> bool {
    if !config.paid_after_plans || best_effort {
        return false;
    }
    let mut any = false;
    let room = billing.any(|(covered, full)| {
        any |= covered;
        covered && !full
    });
    any && !room
}

/// A shortlist uses task prices only when every candidate has a profile.
/// Otherwise the whole shortlist compares output prices per million tokens.
pub(crate) fn shortlist_has_task_profiles(
    shortlist: &[usize],
    has_profile: impl Fn(usize) -> bool,
) -> bool {
    !shortlist.is_empty() && shortlist.iter().all(|&idx| has_profile(idx))
}

/// How one route of the shortlist is priced in that unit. `profile` is present
/// exactly when the whole shortlist is priced by task profiles.
pub(crate) fn cost_basis<'v>(
    route: &ModelRoute,
    profile: Option<&'v TaskProfile>,
    providers_without_cache_write_reports: &HashSet<String>,
) -> CostBasis<'v> {
    if let Some(profile) = profile {
        CostBasis::TaskProfile {
            profile,
            omit_cache_write: providers_without_cache_write_reports
                .contains(route.id().capacity().provider()),
        }
    } else {
        CostBasis::OutputOnly
    }
}

/// One route's economics before the over-qualification term, the only part of a
/// price that depends on the demanded iq once the pricing basis is known.
pub(crate) fn price_route(
    route: &ModelRoute,
    runtime: &RouteRuntimeState,
    is_subscription: bool,
    basis: CostBasis<'_>,
    head: bool,
    best_effort: bool,
) -> (ObjectiveBreakdown, Vec<String>) {
    let (mut breakdown, notes) = compute_objective(
        route,
        runtime,
        is_subscription,
        basis,
        head,
        // Expiring quota must not change which below-bar route wins.
        !best_effort,
    );
    if !matches!(basis, CostBasis::TaskProfile { .. }) {
        record_cold_start_pricing(&mut breakdown, &route.fact, is_subscription);
    }
    (breakdown, notes)
}

/// Evidence from the same admission and pricing pass that selects the winner.
/// Kept separate from decision scores so diagnostic reads do not change ledger bytes.
#[derive(Debug, Default, serde::Serialize)]
pub struct RouteEvaluation {
    pub bar: BTreeMap<String, f64>,
    /// The strongest admitted scores, which `bar` is not drawn from when
    /// `quality_scale` is present.
    pub top_routable: BTreeMap<String, f64>,
    /// The scale `bar` was drawn on; present only when `quality_at_100` is set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quality_scale: Option<QualityScale>,
    pub adequate: Vec<EvaluatedRoute>,
    pub excluded: Vec<RejectedRoute>,
}

#[derive(Debug, serde::Serialize)]
pub struct EvaluatedRoute {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub free_before_reset: Option<Box<ResetProjection>>,
    #[serde(rename = "route", serialize_with = "serialize_evaluated_route_id")]
    pub route_id: crate::RouteId,
    pub billing: crate::billing::RouteBilling,
    pub fit: BTreeMap<ModelMetric, MetricFit>,
    pub adequacy: f64,
    pub cost_usd: Option<f64>,
    pub normalized_cost: f64,
    /// The scorer's own task economics for this route (token profile, list
    /// cost, the subscription value multiplier, and plan pressure: the
    /// scarcity factor from the plan's remaining quota and time to reset),
    /// so an operator can check the arithmetic behind `cost_usd`.
    pub task_pricing: Option<TaskRoutePricing>,
    /// The per-million-token rate the scorer applied for each token kind
    /// (fresh input, cached read, cache write, output, reasoning); `None`
    /// marks a kind with no rate.
    pub rates_per_mtok: BTreeMap<&'static str, Option<f64>>,
}

fn serialize_evaluated_route_id<S: serde::Serializer>(
    route: &crate::RouteId,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&route.legacy_route_key())
}

fn admit_and_price_shortlist(
    input: &SelectModelRouteInput<'_>,
    config: &RoutingConfig,
    operator_group: &[String],
    availability_rejections: &crate::AvailabilityRejections,
    profiles: &RouteTaskProfiles,
    mut evaluation: Option<&mut RouteEvaluation>,
    allow_unscored_decisions: bool,
) -> Result<PricedAdmission, NoRouteError> {
    let requirements = input.requirements;

    if !requirements_are_valid(&requirements)
        || !config.demand_exponent.is_finite()
        || config.demand_exponent <= 0.0
    {
        return Err(NoRouteError {
            candidates: candidate_quality_scores(&input.facts, &AdmittedKeys::default()),
            reason: RouteFailureReason::InvalidRequirements,
            message: "model_requirements must be numbers in 0..100".to_string(),
            rejected: Vec::new(),
            requirements: Some(requirements),
            best_rejected: None,
            earliest_reset: None,
            earliest_reset_route: None,
            adequate_blockers: Default::default(),
            quality_scale: None,
            plans_busy: false,
        });
    }
    let capability_only = all_zero(&requirements);
    let caps = input.required_capabilities;
    let has_required_cap = caps
        .map(|c| c.vision == Some(true) || c.min_context.is_some())
        .unwrap_or(false);
    if capability_only && !has_required_cap {
        return Err(NoRouteError {
            candidates: candidate_quality_scores(&input.facts, &AdmittedKeys::default()),
            reason: RouteFailureReason::InvalidRequirements,
            message: "all-zero model_requirements require a required capability (e.g. vision)"
                .to_string(),
            rejected: Vec::new(),
            requirements: Some(requirements),
            best_rejected: None,
            earliest_reset: None,
            earliest_reset_route: None,
            adequate_blockers: Default::default(),
            quality_scale: None,
            plans_busy: false,
        });
    }

    // `quality_scale` is what the demand bar was drawn against; the
    // over-qualification term maps each route back onto that same scale.
    let AdmissionResult {
        admitted: mut admissible,
        mut rejected,
        top_routable,
        quality_scale,
    } = admit_routes_with_score_policy(
        &input.facts,
        input.runtime_snapshot.as_ref(),
        ExclusionPolicy {
            operator: &input.operator_exclude_keys,
            computed_operator: &input.computed_operator_exclusions,
            caller: &input.exclude_route_keys,
        },
        operator_group,
        caps,
        &input.available_models,
        &requirements,
        config,
        availability_rejections,
        allow_unscored_decisions,
    );
    let recorded_scale = QualityScaleRecord::for_config(quality_scale, config);
    if let Some(view) = evaluation.as_deref_mut() {
        view.quality_scale = recorded_scale.map(|record| record.scale);
        view.top_routable = BTreeMap::from([
            ("elo".into(), top_routable.elo),
            ("eq".into(), top_routable.eq),
        ]);
        view.bar = BTreeMap::from([
            (
                "elo".into(),
                demand_bar(quality_scale.elo, requirements.iq, config.demand_exponent),
            ),
            (
                "eq".into(),
                demand_bar(quality_scale.eq, requirements.eq, config.demand_exponent),
            ),
        ]);
    }

    admissible.retain(|a| {
        let held_back = reserve_rejection(&a.route, &a.runtime, input)
            .or_else(|| paid_rejection(&a.route, input, config));
        let permitted = held_back.is_none();
        rejected.extend(held_back);
        permitted
    });
    if let Some(view) = evaluation.as_deref_mut() {
        view.excluded = rejected.clone();
        view.excluded.extend(
            admissible
                .iter()
                .filter(|a| !a.adequacy.clears_adequacy_floor())
                .map(|a| RejectedRoute {
                    route_id: a.route.id().clone(),
                    reason: "below_floor".into(),
                    detail: None,
                    credential_ids: Vec::new(),
                }),
        );
    }

    if admissible.is_empty() {
        let (earliest_reset, earliest_reset_route) = earliest_admissible_recovery(
            input,
            config,
            operator_group,
            availability_rejections,
            &HashMap::new(),
            allow_unscored_decisions,
        );
        return Err(NoRouteError {
            candidates: candidate_quality_scores(&input.facts, &admitted_keys(&admissible)),
            reason: classify_empty_admission(&rejected),
            message: "no admissible model route for requirements".to_string(),
            adequate_blockers: adequate_blockers(
                input,
                config,
                quality_scale,
                &rejected,
                allow_unscored_decisions,
            ),
            rejected,
            requirements: Some(requirements),
            best_rejected: None,
            earliest_reset,
            earliest_reset_route,
            quality_scale: recorded_scale,
            plans_busy: false,
        });
    }

    let min_band = input
        .min_best_effort_adequacy
        .unwrap_or(MIN_BEST_EFFORT_ADEQUACY);
    let mut gate = quality_gate(
        admissible
            .iter()
            .map(|a| (a.adequacy.adequacy, a.adequacy.clears_adequacy_floor())),
        config.allow_best_effort,
        min_band,
    );
    let covered = |route: &ModelRoute| {
        subscription_route_covered(route, input.is_subscription_route.as_deref())
    };
    let held_back = hold_back_paid(&mut gate, config, |idx| {
        let route = &admissible[idx].route;
        let covered = covered(route);
        (
            covered,
            route_is_paid(route, covered, input.runtime_snapshot.as_ref()),
        )
    });
    let held_back: Vec<_> = held_back
        .into_iter()
        .map(|idx| admissible[idx].route.id().clone())
        .collect();
    let QualityGate {
        shortlist,
        best_effort,
        cleared_count,
        max_adequacy,
        refusal,
    } = gate;
    if let Some(reason) = refusal {
        let refuse_below_bar = reason == RouteFailureReason::NoAdequateRoute;
        // Find the highest-adequacy survivor rejected by the quality policy.
        // A route whose adequacy is not a number has no rank, so it is never
        // reported as the closest survivor; `max_adequacy` above skips it too.
        let best_below_band = admissible
            .iter()
            .filter(|a| !a.adequacy.adequacy.is_nan())
            .max_by(|a, b| total_f64(a.adequacy.adequacy, b.adequacy.adequacy));
        let best_rejected = best_below_band.map(|a| RejectedCandidate {
            route_key: a.route.id().legacy_route_key(),
            adequacy: a.adequacy.adequacy,
        });
        let (earliest_reset, earliest_reset_route) = earliest_admissible_recovery(
            input,
            config,
            operator_group,
            availability_rejections,
            &HashMap::new(),
            allow_unscored_decisions,
        );

        let adequate_blockers = adequate_blockers(
            input,
            config,
            quality_scale,
            &rejected,
            allow_unscored_decisions,
        );
        let message = if refuse_below_bar {
            let mut message = format!(
                "no route clears the adequacy floor ({ADEQUACY_FLOOR:.2}); best candidate {} has adequacy {max_adequacy:.2}; {}.",
                best_rejected.as_ref().map_or("unknown", |route| route.route_key.as_str()),
                if config.without_paid {
                    "a plan's better model returns soon"
                } else {
                    "best effort disabled by consumer policy"
                },
            );
            append_below_bar_blockers(&mut message, &rejected, &adequate_blockers);
            message
        } else {
            format!(
                "no route clears the adequacy floor ({:.2}); best effort adequacy {:.2} is below the sanity band ({:.2})",
                ADEQUACY_FLOOR, max_adequacy, min_band
            )
        };
        return Err(NoRouteError {
            candidates: candidate_quality_scores(&input.facts, &admitted_keys(&admissible)),
            reason,
            message,
            adequate_blockers,
            rejected,
            requirements: Some(requirements),
            best_rejected,
            earliest_reset,
            earliest_reset_route,
            quality_scale: recorded_scale,
            plans_busy: false,
        });
    }

    let use_basket = shortlist_has_task_profiles(&shortlist, |idx| {
        profiles.contains_key(admissible[idx].route.id())
    });
    let degraded_by = if use_basket {
        None
    } else {
        shortlist
            .first()
            .map(|&idx| admissible[idx].route.id().legacy_route_key())
    };
    // Keep the existing output-price fallback text in selection explanations.
    let pricing_fallback = if use_basket {
        None
    } else if let Some(route_key) = &degraded_by {
        Some(format!(
            "{route_key} has no usable ephemeral vector of its own and no fleet ephemeral vector"
        ))
    } else {
        Some("empty shortlist".to_string())
    };

    let scored: Vec<Scored> = shortlist
        .into_iter()
        .map(|idx| {
            let a = &admissible[idx];
            let is_sub = covered(&a.route);
            let basis = cost_basis(
                &a.route,
                use_basket.then(|| &profiles[a.route.id()]),
                &input.providers_without_cache_write_reports,
            );
            let cached_read_term = if let CostBasis::TaskProfile { profile, .. } = basis {
                a.route
                    .fact
                    .basket_rate(BasketDimension::CachedRead)
                    .map(|rate| profile.tokens.cached_read * rate / 1_000_000.0)
            } else {
                None
            };
            let (mut breakdown, mut notes) = price_route(
                &a.route,
                &a.runtime,
                is_sub,
                basis,
                input.target_is_head,
                best_effort,
            );
            apply_overqualification(
                &mut breakdown,
                &mut notes,
                &a.route,
                &requirements,
                quality_scale,
                config,
            );
            Scored {
                idx,
                objective: breakdown,
                objective_notes: notes,
                cached_read_term_usd: cached_read_term,
            }
        })
        .collect();

    let after_plans: Vec<RejectedRoute> = held_back.into_iter().map(after_plans).collect();
    if let Some(view) = evaluation {
        view.excluded.extend(after_plans.iter().cloned());
        view.adequate = scored
            .iter()
            .filter_map(|s| {
                let a = &admissible[s.idx];
                a.adequacy.clears_adequacy_floor().then(|| EvaluatedRoute {
                    free_before_reset: s
                        .objective
                        .subscription_pricing
                        .as_ref()
                        .and_then(|p| p.free_before_reset.as_ref())
                        .filter(|reset| {
                            reset.window.is_some() || !reset.binding_short_windows.is_empty()
                        })
                        .cloned(),
                    route_id: a.route.id().clone(),
                    billing: crate::billing::RouteBilling::from_priced_fact(
                        &a.route.fact,
                        s.objective.subscription_covered,
                    ),
                    fit: a.adequacy.metrics.clone(),
                    adequacy: a.adequacy.adequacy,
                    cost_usd: s
                        .objective
                        .task_pricing
                        .as_ref()
                        .filter(|p| p.price_unit == "task")
                        .and_then(|p| p.final_cost_usd),
                    normalized_cost: s.objective.cost,
                    task_pricing: s.objective.task_pricing.clone(),
                    rates_per_mtok: BasketDimension::ALL
                        .into_iter()
                        .map(|dimension| (dimension.as_str(), a.route.fact.basket_rate(dimension)))
                        .collect(),
                })
            })
            .collect();
    }
    rejected.extend(after_plans);
    Ok(PricedAdmission {
        admissible,
        rejected,
        scored,
        use_basket,
        degraded_by,
        pricing_fallback,
        best_effort,
        cleared_count,
        quality_scale: recorded_scale,
    })
}

/// Prices every shortlisted route the way [`select_model_route`] would, including
/// the selection's pricing mode. The bucket-membership replay uses this so a
/// route is judged free in the selection it was actually priced in.
pub fn price_selection_shortlist(
    input: SelectModelRouteInput<'_>,
    config: &RoutingConfig,
) -> Result<PricedShortlist, NoRouteError> {
    price_selection_shortlist_with_profiles(input, config, &RouteTaskProfiles::new())
}

/// Shortlist replay with the same pre-resolved profile snapshot as selection.
pub fn price_selection_shortlist_with_profiles(
    input: SelectModelRouteInput<'_>,
    config: &RoutingConfig,
    profiles: &RouteTaskProfiles,
) -> Result<PricedShortlist, NoRouteError> {
    let priced = admit_and_price_shortlist(
        &input,
        config,
        &[],
        &Default::default(),
        profiles,
        None,
        false,
    )?;
    Ok(PricedShortlist {
        use_basket: priced.use_basket,
        degraded_by: priced.degraded_by,
        pricing_fallback: priced.pricing_fallback,
        routes: priced
            .scored
            .iter()
            .map(|s| {
                let admitted = &priced.admissible[s.idx];
                PricedShortlistEntry {
                    route_id: admitted.route.id().clone(),
                    route_key: admitted.route.id().legacy_route_key(),
                    cost: s.objective.cost,
                    selection_cost: s.objective.selection_cost,
                    overqualification: s.objective.overqualification,
                    cached_read_term_usd: s.cached_read_term_usd,
                    task_pricing: s.objective.task_pricing.clone(),
                }
            })
            .collect(),
    })
}

pub fn select_model_route_with_config(
    input: SelectModelRouteInput<'_>,
    config: &RoutingConfig,
) -> Result<SelectedModelRoute, NoRouteError> {
    select_model_route_with_slots(input, config, None)
}

/// [`select_model_route_with_config`] with the caller's concurrency slot counts.
/// The shortlist is ordered exactly as without them; then the first candidate
/// whose slot has room wins (see [`crate::slot_saturation`]). `None` is the
/// unchanged selection.
pub fn select_model_route_with_slots(
    input: SelectModelRouteInput<'_>,
    config: &RoutingConfig,
    slots: Option<&ConcurrencySlots>,
) -> Result<SelectedModelRoute, NoRouteError> {
    select_model_route_with_operator_group(input, config, slots, &[])
}

/// Select one route with global and consumer exclusions resolved separately.
/// A negation in the consumer's list cannot cancel a global exclusion.
pub fn select_model_route_with_operator_group(
    input: SelectModelRouteInput<'_>,
    config: &RoutingConfig,
    slots: Option<&ConcurrencySlots>,
    operator_group: &[String],
) -> Result<SelectedModelRoute, NoRouteError> {
    select_model_route_with_availability(input, config, slots, operator_group, &Default::default())
}

/// Select with per-route availability refusals while preserving the ordinary
/// exclusion, capability, scoring and quota gates. The refusal map follows
/// [`admit_routes_with_availability`]'s exact-key and detail contract.
pub fn select_model_route_with_availability(
    input: SelectModelRouteInput<'_>,
    config: &RoutingConfig,
    slots: Option<&ConcurrencySlots>,
    operator_group: &[String],
    availability_rejections: &crate::AvailabilityRejections,
) -> Result<SelectedModelRoute, NoRouteError> {
    select_model_route_with_profiles(
        input,
        config,
        slots,
        operator_group,
        availability_rejections,
        &RouteTaskProfiles::new(),
    )
}

/// Select using task profiles already resolved for the request's workload and iq
/// bucket. An empty map is cold start. A partial map also falls back selection-wide
/// so task prices are never compared with legacy per-message or output-only prices.
/// The caller obtains these profiles from its refresh snapshot, not from the store
/// on the select path.
pub fn select_model_route_with_profiles(
    input: SelectModelRouteInput<'_>,
    config: &RoutingConfig,
    slots: Option<&ConcurrencySlots>,
    operator_group: &[String],
    availability_rejections: &crate::AvailabilityRejections,
    profiles: &RouteTaskProfiles,
) -> Result<SelectedModelRoute, NoRouteError> {
    evaluate_model_route_with_profiles(
        input,
        config,
        slots,
        operator_group,
        availability_rejections,
        profiles,
        None,
    )
}

/// Run selection with optional diagnostic evidence, without changing the winner or its score.
pub fn evaluate_model_route_with_profiles(
    input: SelectModelRouteInput<'_>,
    config: &RoutingConfig,
    slots: Option<&ConcurrencySlots>,
    operator_group: &[String],
    availability_rejections: &crate::AvailabilityRejections,
    profiles: &RouteTaskProfiles,
    evaluation: Option<&mut RouteEvaluation>,
) -> Result<SelectedModelRoute, NoRouteError> {
    evaluate_model_route_with_concurrency(
        input,
        config,
        slots,
        operator_group,
        availability_rejections,
        profiles,
        evaluation,
        None,
        false,
    )
}

/// Ledger exclusions run after quality admission and before caller slot hints.
pub fn evaluate_model_route_with_concurrency(
    input: SelectModelRouteInput<'_>,
    config: &RoutingConfig,
    slots: Option<&ConcurrencySlots>,
    operator_group: &[String],
    availability_rejections: &crate::AvailabilityRejections,
    profiles: &RouteTaskProfiles,
    evaluation: Option<&mut RouteEvaluation>,
    concurrency: Option<&crate::concurrency_availability::ConcurrencyAvailability>,
    allow_unscored_decisions: bool,
) -> Result<SelectedModelRoute, NoRouteError> {
    let PricedAdmission {
        admissible,
        mut rejected,
        scored,
        use_basket,
        pricing_fallback,
        best_effort,
        cleared_count,
        quality_scale,
        ..
    } = admit_and_price_shortlist(
        &input,
        config,
        operator_group,
        availability_rejections,
        profiles,
        evaluation,
        allow_unscored_decisions,
    )?;

    let candidates: Vec<RankCandidate<'_>> = scored
        .iter()
        .map(|s| {
            let a = &admissible[s.idx];
            RankCandidate {
                route: &a.route,
                objective: &s.objective,
                cost_with_term: s.objective.selection_cost,
                overqualified: s.objective.overqualification > 0.0,
                adequacy: a.adequacy.adequacy,
                raw_adequacy: a.adequacy.raw_adequacy,
                quota_abundance: a.runtime.quota_abundance,
                uncached: route_is_uncached(&input, &a.route),
                metered_cost: normalized_metered_cost(&a.route.fact),
            }
        })
        .collect();
    let Ranking {
        order: chosen,
        guarded,
    } = rank_shortlist(&candidates, best_effort, usize::MAX, |_| true);
    let guard_note = guarded.map(|(with_term, without_term)| {
        let with_winner = &candidates[with_term];
        let without_winner = &candidates[without_term];
        format!(
            "overqualification guard: kept {} (adequacy {:.2}); the term would have picked {}, which fits the demand less well (adequacy {:.2})",
            without_winner.route.id().legacy_route_key(),
            without_winner.adequacy,
            with_winner.route.id().legacy_route_key(),
            with_winner.adequacy,
        )
    });
    drop(candidates);
    let mut taken: Vec<Option<Scored>> = scored.into_iter().map(Some).collect();
    let mut scored: Vec<Scored> = chosen
        .into_iter()
        .map(|position| taken[position].take().expect("each position is used once"))
        .collect();

    let plans_busy = plans_busy(
        config,
        best_effort,
        scored.iter().map(|s| {
            let capacity = admissible[s.idx].route.id().capacity();
            (
                s.objective.subscription_covered,
                concurrency.is_some_and(|c| c.is_full(capacity))
                    || slots.is_some_and(|slots| slots.saturated(capacity).is_some()),
            )
        }),
    );
    if let Some(concurrency) = concurrency {
        let full = |s: &Scored| concurrency.is_full(admissible[s.idx].route.id().capacity());
        let removed: Vec<_> = scored
            .iter()
            .filter(|s| full(s))
            .map(|s| admissible[s.idx].route.id().clone())
            .collect();
        let mut refusal = concurrency.refusal(&removed);
        scored.retain(|s| !full(s));
        if scored.is_empty() {
            refusal.candidates =
                candidate_quality_scores(&input.facts, &admitted_keys(&admissible));
            refusal.requirements = Some(input.requirements);
            refusal.quality_scale = quality_scale;
            refusal.plans_busy = plans_busy;
            rejected.extend(refusal.rejected);
            refusal.rejected = rejected;
            return Err(refusal);
        }
        rejected.extend(refusal.rejected);
    }

    // Saturation only chooses among the ordered shortlist, so it can pass over a
    // full route but never admit one the quality gate left out.
    let (winner_position, slot_saturation) = slots.map_or((0, None), |slots| {
        pick_unsaturated(
            scored.iter().map(|s| admissible[s.idx].route.id()),
            Some(slots),
        )
    });
    let winner = &scored[winner_position];
    let winner_admissible = &admissible[winner.idx];
    let fact = &winner_admissible.route.fact;
    let mut explanation: Vec<String> = Vec::new();
    explanation.push(format!(
        "route {} for agent {}",
        winner_admissible.route.id().legacy_route_key(),
        input.target_agent
    ));
    explanation.extend(winner_admissible.adequacy.explanation.iter().cloned());
    explanation.push(format!(
        "{}: adequacy {:.2}, selection cost {:.2}",
        if cleared_count > 0 {
            "clears bar"
        } else {
            "best-effort (none cleared)"
        },
        winner_admissible.adequacy.adequacy,
        winner.objective.selection_cost,
    ));
    explanation.extend(winner.objective_notes.iter().cloned());
    for candidate in &scored {
        if let Some(pricing) = &candidate.objective.task_pricing {
            let level = pricing
                .profile
                .as_ref()
                .map(|profile| format!("{:?}", profile.level))
                .unwrap_or_else(|| "cold_start".to_string());
            let tasks = pricing
                .profile
                .as_ref()
                .map_or(0, |profile| profile.task_count);
            explanation.push(format!(
                "route {}: task pricing (level={level}, tasks={tasks}): {}",
                admissible[candidate.idx].route.id().legacy_route_key(),
                pricing.explanation_json(),
            ));
        }
        if candidate.idx != winner.idx && candidate.objective.price_unknown {
            let route_key = &admissible[candidate.idx].route.id().legacy_route_key();
            explanation.push(format!(
                "route {route_key}: price_unknown (ranked after known prices)"
            ));
        }
    }
    // The unit the whole shortlist was priced in, and why when it is not the
    // basket: per-route lines above say how each route was priced, this one
    // says which comparison they were all part of.
    explanation.push(match &pricing_fallback {
        None if use_basket => "pricing: task profiles for the whole shortlist".to_string(),
        Some(reason) => format!("pricing: output-only for the whole shortlist ({reason})"),
        None => "pricing: output-only for the whole shortlist".to_string(),
    });
    explanation.extend(guard_note);
    explanation.extend(
        rejected
            .iter()
            .filter(|route| route.reason == "backoff_active")
            .map(|route| {
                format!(
                    "route {} rejected: backoff_active{}",
                    route.route_id.legacy_route_key(),
                    route
                        .detail
                        .as_deref()
                        .map(|detail| format!(" ({detail})"))
                        .unwrap_or_default()
                )
            }),
    );
    let passed_over: Vec<_> = rejected
        .iter()
        .filter(|route| route.reason == REASON_AFTER_PLANS)
        .map(|route| route.route_id.legacy_route_key())
        .collect();
    if !passed_over.is_empty() {
        explanation.push(format!(
            "pay-per-use routes not compared, because a plan covers this job (paid_keys: after_plans): {}",
            passed_over.join(", ")
        ));
    }
    if let Some(saturation) = &slot_saturation {
        explanation.extend(saturation.explanation_lines());
        rejected.extend(saturation.skipped.iter().map(|skipped| RejectedRoute {
            route_id: skipped.route_id.clone(),
            reason: REASON_PROVIDER_SATURATED.to_string(),
            detail: Some(skipped.slot.describe()),
            credential_ids: Vec::new(),
        }));
    }

    Ok(SelectedModelRoute {
        model: selected_model(fact),
        route_id: winner_admissible.route.id().clone(),
        score: SelectedRouteScore {
            candidates: candidate_quality_scores(&input.facts, &admitted_keys(&admissible)),
            adequacy: winner_admissible.adequacy.adequacy,
            raw_adequacy: winner_admissible.adequacy.raw_adequacy,
            selection_cost: winner.objective.selection_cost,
            metrics: winner_admissible.adequacy.metrics.clone(),
            objective: winner.objective.clone(),
            also_adequate: scored
                .iter()
                .filter(|candidate| candidate.idx != winner.idx)
                .map(|candidate| &admissible[candidate.idx])
                .filter(|candidate| candidate.adequacy.clears_adequacy_floor())
                .take(4)
                .map(|candidate| {
                    let fact = &candidate.route.fact;
                    let variant = fact
                        .prompt_defaults
                        .as_ref()
                        .and_then(|defaults| defaults.variant.as_deref())
                        .or(fact.variant.as_deref())
                        .filter(|variant| !variant.is_empty());
                    crate::RouteId::with_capacity(*fact.route_id().capacity(), variant).legacy_pin()
                })
                .collect(),
            pricing_mode: if use_basket {
                PricingMode::Basket
            } else {
                PricingMode::OutputOnly
            },
            pricing_fallback: pricing_fallback.clone(),
            quality_scale,
        },
        prompt_params: prompt_params(fact),
        rejected,
        explanation,
        priced_with_basket: use_basket,
        slot_saturation,
        below_floor: (best_effort && winner_admissible.adequacy.adequacy < ADEQUACY_FLOOR)
            .then_some(BelowFloorWarning {
                adequacy: winner_admissible.adequacy.adequacy,
                floor: ADEQUACY_FLOOR,
            }),
        plans_busy,
    })
}

pub(crate) fn selected_model(fact: &ModelFact) -> SelectedModel {
    SelectedModel {
        provider_id: fact.provider_id.clone(),
        model_id: fact.model_id.clone(),
        variant: fact.variant.clone(),
    }
}

pub(crate) fn prompt_params(fact: &ModelFact) -> PromptParams {
    let defaults = fact.prompt_defaults.as_ref();
    PromptParams {
        provider_id: fact.provider_id.clone(),
        model_id: fact.model_id.clone(),
        variant: defaults
            .and_then(|d| d.variant.clone())
            .or_else(|| fact.variant.clone()),
        temperature: defaults.and_then(|d| d.temperature),
        reasoning_effort: defaults
            .and_then(|d| d.reasoning_effort)
            .map(|e| e.as_str().to_string()),
    }
}

/// Whether settings or the request itself left the route out. Such a block
/// stays until somebody changes it.
fn excluded_on_purpose(reason: &str) -> bool {
    matches!(
        reason,
        REASON_EXCLUDED_BY_OPERATOR | "excluded" | REASON_AFTER_PLANS
    )
}

fn append_below_bar_blockers(
    message: &mut String,
    rejected: &[RejectedRoute],
    adequate_blockers: &BTreeMap<crate::RouteId, Option<f64>>,
) {
    let mut adequate = Vec::new();
    let mut other_counts = HashMap::new();
    for route in rejected {
        if adequate_blockers.contains_key(&route.route_id) {
            adequate.push(route);
        } else {
            *other_counts.entry(route.reason.as_str()).or_insert(0) += 1;
        }
    }
    if !adequate.is_empty() {
        // The same order as `NoRouteError::blocking_causes`.
        adequate.sort_by_key(|route| excluded_on_purpose(&route.reason));
        let labels: Vec<_> = adequate.into_iter().map(adequate_blocker_label).collect();
        message.push_str(" Adequate routes blocked: ");
        message.push_str(&labels.join("; "));
        message.push('.');
    }
    let mut counts: Vec<_> = other_counts.into_iter().collect();
    counts.sort_unstable_by_key(|&(reason, count)| (std::cmp::Reverse(count), reason));
    message.push_str(" Other unavailable routes: ");
    if counts.is_empty() {
        message.push_str("none");
    } else {
        let labels: Vec<_> = counts
            .into_iter()
            .map(|(reason, count)| format!("{count} {reason}"))
            .collect();
        message.push_str(&labels.join(", "));
    }
    message.push('.');
}

fn adequate_blocker_label(route: &RejectedRoute) -> String {
    let label = format!("{}: {}", route.route_id.legacy_route_key(), route.reason);
    let Some(detail) = &route.detail else {
        return label;
    };
    if route.reason != "subscription_reserve" {
        return format!("{label} ({detail})");
    }
    match reserve_detail(route) {
        Some(detail) => format!("{label} ({})", detail.rule),
        None => label,
    }
}

/// The part of `SubscriptionPool::reserve_diagnostic` that messages use.
#[derive(serde::Deserialize)]
struct ReserveDetail {
    rule: String,
    quota: Option<String>,
}

fn reserve_detail(route: &RejectedRoute) -> Option<ReserveDetail> {
    let detail = (route.reason == "subscription_reserve").then_some(route.detail.as_deref()?)?;
    serde_json::from_str(detail).ok()
}

/// Whether a plan is held back because none of its accounts has a usable
/// reading, and not because too little quota is left.
fn plan_is_unread(route: &RejectedRoute) -> bool {
    reserve_detail(route).is_some_and(|detail| detail.quota.as_deref() == Some("unknown"))
}

fn adequate_blockers(
    input: &SelectModelRouteInput<'_>,
    config: &RoutingConfig,
    quality_scale: QualityScale,
    rejected: &[RejectedRoute],
    allow_unscored_decisions: bool,
) -> BTreeMap<crate::RouteId, Option<f64>> {
    let reasons: HashMap<_, _> = rejected
        .iter()
        .map(|route| (route.route_id.as_view(), route.reason.as_str()))
        .collect();
    input
        .facts
        .iter()
        .filter_map(|fact| {
            let route = fact.route_id();
            let reason = reasons.get(&route)?;
            if fact.decommissioned
                || fact.is_deprecated_upstream()
                || unscored_requires_placement(fact, allow_unscored_decisions)
                || capability_rejection_reason(fact, input.required_capabilities).is_some()
                || !score_adequacy(fact, &input.requirements, quality_scale, config)
                    .clears_adequacy_floor()
            {
                return None;
            }
            let reset = matches!(
                *reason,
                "quota_exhausted" | "cooldown_active" | "backoff_active"
            )
            .then(|| {
                input
                    .runtime_snapshot
                    .as_ref()
                    .and_then(|snapshot| route_wall_until(snapshot, route))
            })
            .flatten();
            Some((route.to_owned_id(), reset))
        })
        .collect()
}

/// Diagnose retry timing without changing admission, rejection evidence or picks.
/// Account resets must come only from accounts permitted to serve this request,
/// including its subscription-versus-metered policy. They lift account availability,
/// never structural or operator fences.
pub fn earliest_admissible_recovery(
    input: &SelectModelRouteInput<'_>,
    config: &RoutingConfig,
    operator_group: &[String],
    availability_rejections: &crate::AvailabilityRejections,
    account_resets: &HashMap<crate::RouteId, f64>,
    allow_unscored_decisions: bool,
) -> (Option<f64>, Option<crate::RouteId>) {
    recovery_candidates(
        input,
        config,
        operator_group,
        availability_rejections,
        account_resets,
        allow_unscored_decisions,
    )
    .map_or((None, None), |candidates| {
        match candidates.earliest(|fact, quality_scale| {
            score_adequacy(fact, &input.requirements, quality_scale, config).clears_adequacy_floor()
        }) {
            Some((reset, route)) => (Some(reset), Some(route)),
            None => (None, None),
        }
    })
}

/// Routes that would be admitted once their timed walls end, before any quality
/// demand is applied.
pub struct RecoveryCandidates {
    pub(crate) routes: Vec<(f64, ModelRoute)>,
    pub(crate) quality_scale: QualityScale,
}

impl RecoveryCandidates {
    pub(crate) fn earliest(
        &self,
        clears: impl Fn(&ModelFact, QualityScale) -> bool,
    ) -> Option<(f64, crate::RouteId)> {
        self.routes
            .iter()
            .filter(|(_, route)| clears(&route.fact, self.quality_scale))
            .min_by(|a, b| {
                a.0.total_cmp(&b.0).then_with(|| {
                    crate::model_identity::compare_legacy_route_keys(a.1.id(), b.1.id())
                })
            })
            .map(|(reset, route)| (*reset, route.id().clone()))
    }
}

pub fn recovery_candidates(
    input: &SelectModelRouteInput<'_>,
    config: &RoutingConfig,
    operator_group: &[String],
    availability_rejections: &crate::AvailabilityRejections,
    account_resets: &HashMap<crate::RouteId, f64>,
    allow_unscored_decisions: bool,
) -> Option<RecoveryCandidates> {
    let snapshot = input.runtime_snapshot.as_ref()?;
    let mut recovered = snapshot.clone();
    let lift_timed_walls = |state: &mut RouteRuntimeState| {
        state.cooldown_until = None;
        state.quota_exhausted_until = None;
        state.provider_reset_until = None;
        state.failure_backoff_until = None;
    };
    for state in recovered.by_capacity.values_mut() {
        lift_timed_walls(state);
    }
    for row in recovered.unresolved_routes.values_mut() {
        // A typed route does not own the independent exact-spelling wall.
        lift_timed_walls(&mut row.state);
    }
    let mut deadlines = HashMap::new();
    for fact in &input.facts {
        let route = fact.route_id();
        let account_reset = (!account_resets.is_empty())
            .then(|| {
                account_resets
                    .get(&route as &dyn crate::model_identity::RouteLookup)
                    .copied()
                    .filter(|reset| reset.is_finite() && *reset > snapshot.now)
            })
            .flatten();
        let wall = route_wall_until(snapshot, route);
        if let Some(reset) = latest_deadline(wall, account_reset) {
            deadlines.insert(route, reset);
        }
        if let Some(state) = recovered.route_state_mut(route) {
            lift_timed_walls(state);
        }
        if account_reset.is_some() {
            for state in recovered
                .route_and_capacity_states_mut(route)
                .into_iter()
                .flatten()
            {
                if state
                    .credential_refusal
                    .as_ref()
                    .is_some_and(|mark| mark.reason == "no_eligible_account")
                {
                    state.credential_refusal = None;
                }
                // The dated account recovery also releases the quota reserve that
                // excluded those accounts; no unrelated reserve is relaxed.
                state.subscription_pool = None;
            }
        }
    }
    let admission = admit_without_demand(
        &input.facts,
        Some(&recovered),
        ExclusionPolicy {
            operator: &input.operator_exclude_keys,
            computed_operator: &input.computed_operator_exclusions,
            caller: &input.exclude_route_keys,
        },
        operator_group,
        input.required_capabilities,
        &input.available_models,
        config,
        availability_rejections,
        allow_unscored_decisions,
    );
    let routes = admission
        .admitted
        .into_iter()
        .filter(|(route, runtime)| {
            !subscription_route_covered(route, input.is_subscription_route.as_deref())
                || subscription_budget_available(runtime, input.target_is_head)
        })
        .filter(|(route, _)| paid_rejection(route, input, config).is_none())
        .filter_map(|(route, _)| {
            let reset = *deadlines.get(&route.id().as_view())?;
            Some((reset, route))
        })
        .collect();
    Some(RecoveryCandidates {
        routes,
        quality_scale: admission.quality_scale,
    })
}

pub(crate) fn classify_empty_admission(rejected: &[RejectedRoute]) -> RouteFailureReason {
    let reasons: HashSet<&str> = rejected.iter().map(|r| r.reason.as_str()).collect();
    // Prioritize the most RECOVERABLE/actionable signal, even when reasons are
    // mixed. A quota/cooldown-blocked route passed the capability gates, so its
    // presence means a capable route merely needs to reset. This must win over
    // "not_available" peers.
    if reasons.contains("quota_exhausted")
        || reasons.contains("cooldown_active")
        || reasons.contains("backoff_active")
    {
        return RouteFailureReason::QuotaOrCooldownExhausted;
    }
    if reasons.contains("missing_vision") {
        return RouteFailureReason::MissingRequiredCapability;
    }
    if reasons.contains("context_too_small") {
        return RouteFailureReason::ContextTooSmall;
    }
    RouteFailureReason::NoAvailableModel
}

/// Whether the caller prefers prompt caching and this route's provider has none.
pub(crate) fn route_is_uncached(input: &SelectModelRouteInput<'_>, route: &ModelRoute) -> bool {
    input.prefer_prompt_cache
        && input
            .providers_without_prompt_cache
            .contains(&route.fact.provider_id)
}

/// One priced route of a shortlist, as the final ordering reads it.
pub(crate) struct RankCandidate<'r> {
    pub route: &'r ModelRoute,
    pub objective: &'r ObjectiveBreakdown,
    /// The selection cost including the over-qualification term.
    pub cost_with_term: f64,
    pub overqualified: bool,
    pub adequacy: f64,
    pub raw_adequacy: f64,
    pub quota_abundance: Option<f64>,
    pub uncached: bool,
    pub metered_cost: f64,
}

pub(crate) struct Ranking {
    /// Positions in the shortlist, best first.
    pub order: Vec<usize>,
    /// The winner the over-qualification term asked for and the term-free winner
    /// that was kept, when the fit guard overruled the term.
    pub guarded: Option<(usize, usize)>,
}

/// Deterministic ordering. COST-PRIMARY lexicographic among adequate models.
/// Every key is a property of one route, computed once here, so the order is
/// total by construction (see `route_order_keys` for why that matters).
///
/// `order` holds the best `limit` of the positions that `keep` accepts. Routes
/// it refuses still take part in the fit guard, as in a complete ordering.
pub(crate) fn rank_shortlist(
    candidates: &[RankCandidate<'_>],
    best_effort: bool,
    limit: usize,
    keep: impl Fn(usize) -> bool,
) -> Ranking {
    // `with_term` prices each route with its over-qualification term; without
    // it, the order is the one the term-free router produced (cost + quota).
    let keys = |with_term: bool| {
        let facts: Vec<RouteOrderFacts<'_>> = candidates
            .iter()
            .map(|c| RouteOrderFacts {
                route_id: c.route.id().as_view(),
                subscription_covered: c.objective.subscription_covered,
                quota_priced: c.objective.subscription_pricing.is_some(),
                profile_priced: c
                    .objective
                    .task_pricing
                    .as_ref()
                    .is_some_and(|p| p.profile.is_some()),
                price_unknown: c.objective.price_unknown,
                selection_cost: if with_term {
                    c.cost_with_term
                } else {
                    c.objective.cost + c.objective.quota
                },
                uncached: c.uncached,
                adequacy: c.adequacy,
                raw_adequacy: c.raw_adequacy,
                quota_abundance: c.quota_abundance,
                speed_score: c.objective.speed_score,
                metered_cost: c.metered_cost,
            })
            .collect();
        route_order_keys(&facts)
    };
    let compare = |keys: &[RouteOrderKey<'_>], a: usize, b: usize| {
        compare_route_order_keys_with(&keys[a], &keys[b], best_effort, || {
            if best_effort || keys[a].cost_key != 0.0 {
                return std::cmp::Ordering::Equal;
            }
            let free_key = |index: usize| {
                candidates[index]
                    .objective
                    .subscription_pricing
                    .as_ref()?
                    .free_reset_key()
            };
            FreeResetKey::compare(free_key(a), free_key(b))
        })
    };
    let first = |keys: &[RouteOrderKey<'_>]| {
        (0..keys.len())
            .min_by(|&a, &b| compare(keys, a, b))
            .expect("a shortlist holds at least one route")
    };
    let mut chosen = keys(true);
    let mut guarded = None;
    // Fit guard. Cost is compared before adequacy, so once the term pushes a
    // route out of the effectively-free bucket a cheaper route that only just
    // clears the adequacy floor beats one that fits exactly. A job then moved
    // from a model with full fit to a cheaper one that is weaker on one of its
    // two demands (iq and eq). The term may move a decision only to a route
    // that fits at least as well as the term-free winner; otherwise the
    // term-free winner stands.
    let with_winner = first(&chosen);
    // No candidate fits better than the best fit, so then the guard can't act.
    let could_fit_better = candidates
        .iter()
        .any(|c| candidates[with_winner].adequacy < c.adequacy);
    if could_fit_better && candidates.iter().any(|c| c.overqualified) {
        let without_term = keys(false);
        let without_winner = first(&without_term);
        if with_winner != without_winner
            && candidates[with_winner].adequacy < candidates[without_winner].adequacy
        {
            guarded = Some((with_winner, without_winner));
            chosen = without_term;
        }
    }
    let mut order: Vec<usize> = (0..candidates.len()).filter(|&at| keep(at)).collect();
    if limit < order.len() {
        // A preview reads only the first few routes, so it does not pay for
        // sorting the rest.
        order.select_nth_unstable_by(limit, |&a, &b| compare(&chosen, a, b));
        order.truncate(limit);
    }
    order.sort_by(|&a, &b| compare(&chosen, a, b));
    Ranking { order, guarded }
}

/// What the route ordering needs to know about one priced, admissible route.
#[derive(Debug, Clone)]
pub(crate) struct RouteOrderFacts<'r> {
    pub price_unknown: bool,
    pub route_id: crate::RouteId<&'r str>,
    pub subscription_covered: bool,
    pub quota_priced: bool,
    pub profile_priced: bool,
    pub selection_cost: f64,
    /// True only when the caller prefers prompt caching and this route's
    /// provider does not cache prompts.
    pub uncached: bool,
    pub adequacy: f64,
    pub raw_adequacy: f64,
    pub quota_abundance: Option<f64>,
    pub speed_score: f64,
    pub metered_cost: f64,
}

/// Sort keys for one route. Every field is a property of that route alone, so
/// comparing keys lexicographically is a total order.
#[derive(Debug, Clone)]
pub(crate) struct RouteOrderKey<'r> {
    pub price_unknown: bool,
    pub route_id: crate::RouteId<&'r str>,
    pub uncached: bool,
    /// The cost this route is compared on: 0 inside the effectively-free
    /// bucket; above it, the pool's cost for a subscription-covered route
    /// and the route's own selection cost otherwise.
    pub cost_key: f64,
    /// Whether adequacy and abundance decide among routes of equal
    /// `cost_key`: true inside the effectively-free bucket and for a member of
    /// a subscription pool with at least two routes. A route outside both
    /// orders on speed at equal cost, as metered routes always have.
    pub in_bucket: bool,
    pub adequacy: f64,
    pub raw_adequacy: f64,
    pub abundance_quantum: i64,
    pub speed_score: f64,
    pub metered_cost: f64,
}

/// Compute a stable sort key for each candidate before comparing routes.
///
/// Quota-priced routes keep their own economic cost because different token
/// baskets consume different amounts of the same subscription pool. Legacy
/// cold-start snapshots without account economics retain a free bucket and price each
/// provider's covered routes at that provider's cheapest covered cost. Quality
/// then decides within a shared pool or free bucket.
///
/// Pool membership and cost keys must be properties of individual routes, not
/// pairwise exceptions: otherwise three routes can form inconsistent rankings
/// and violate the ordering contract required by Rust's sort.
pub(crate) fn route_order_keys<'r>(routes: &[RouteOrderFacts<'r>]) -> Vec<RouteOrderKey<'r>> {
    // Per provider: the cheapest covered route's cost and how many covered
    // routes share the pool.
    let mut pools: HashMap<&str, (f64, usize)> = HashMap::new();
    for route in routes.iter().filter(|r| {
        r.subscription_covered && !r.quota_priced && !r.profile_priced && !r.price_unknown
    }) {
        pools
            .entry(route.route_id.capacity().provider())
            .and_modify(|(min, members)| {
                *min = min.min(route.selection_cost);
                *members += 1;
            })
            .or_insert((route.selection_cost, 1));
    }
    routes
        .iter()
        .map(|route| {
            let (pool_cost, shared_pool) = if route.subscription_covered
                && !route.quota_priced
                && !route.profile_priced
                && !route.price_unknown
            {
                let (min, members) = pools[route.route_id.capacity().provider()];
                (min, members >= 2)
            } else {
                (route.selection_cost, false)
            };
            let free = !route.quota_priced
                && !route.profile_priced
                && pool_cost <= EFFECTIVELY_FREE_SELECTION_COST;
            // An absent or non-finite abundance sample is neutral rather than
            // favourable or fatal; quantizing keeps tiny float noise from
            // outranking the speed tie-break.
            let abundance = route
                .quota_abundance
                .filter(|value| value.is_finite())
                .unwrap_or(1.0);
            RouteOrderKey {
                price_unknown: route.price_unknown,
                route_id: route.route_id,
                uncached: route.uncached,
                // Prices in one fixed 10% band share a cost key, letting quality
                // break the tie. Fixed bands keep rankings consistent across
                // three or more routes, unlike pairwise tolerance exceptions.
                cost_key: if route.quota_priced && pool_cost > 0.0 {
                    1.1_f64.powf((pool_cost.ln() / 1.1_f64.ln()).round())
                } else if free {
                    0.0
                } else {
                    pool_cost
                },
                in_bucket: route.quota_priced || free || shared_pool,
                adequacy: route.adequacy,
                raw_adequacy: route.raw_adequacy,
                abundance_quantum: (abundance * 1000.0).round() as i64,
                speed_score: route.speed_score,
                metered_cost: route.metered_cost,
            }
        })
        .collect()
}

/// Lexicographic comparison of two routes' sort keys; the first sorts first.
#[cfg(test)]
pub(crate) fn compare_route_order_keys(
    a: &RouteOrderKey<'_>,
    b: &RouteOrderKey<'_>,
    best_effort: bool,
) -> std::cmp::Ordering {
    compare_route_order_keys_with(a, b, best_effort, || std::cmp::Ordering::Equal)
}

fn compare_route_order_keys_with(
    a: &RouteOrderKey<'_>,
    b: &RouteOrderKey<'_>,
    best_effort: bool,
    compare_free_reset: impl FnOnce() -> std::cmp::Ordering,
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    // Adequacy and abundance only decide for bucket routes; every route
    // outside the bucket carries the same neutral value, so speed decides.
    let bucket_adequacy = |k: &RouteOrderKey<'_>| if k.in_bucket { k.adequacy } else { 0.0 };
    let bucket_abundance = |k: &RouteOrderKey<'_>| {
        if k.in_bucket {
            k.abundance_quantum
        } else {
            0
        }
    };
    // 1. (best-effort only) most-capable first.
    let best_effort_first = if best_effort {
        total_f64(b.adequacy, a.adequacy)
    } else {
        Ordering::Equal
    };
    best_effort_first
        // Unknown prices cannot borrow a cheap pool cost or win a clamped tie.
        .then(a.price_unknown.cmp(&b.price_unknown))
        // 2. Prompt-cache preference partitions otherwise eligible candidates.
        // It never lets a cache-capable route bypass the normal adequacy gate.
        .then(a.uncached.cmp(&b.uncached))
        // 3. Lowest cost, with the free bucket and each subscription pool
        // collapsed to one cost (see `route_order_keys`).
        .then(total_f64(a.cost_key, b.cost_key))
        .then_with(compare_free_reset)
        // At one cost above the free threshold, pool members sort before
        // routes outside any pool. Equal costs there are exact float ties,
        // rare in practice; the partition only keeps the order total.
        .then(b.in_bucket.cmp(&a.in_bucket))
        // 4. (bucket) highest adequacy first: the saturating blend, not raw,
        // so the DEMAND still shapes the pick. At iq 95 sol (1.00) outranks
        // luna (0.96) and edges terra (0.999); at iq 30 all three saturate to
        // 1.00 and speed decides, keeping cheap-band work on the fast small
        // model instead of promoting everything to the flagship.
        .then(total_f64(bucket_adequacy(b), bucket_adequacy(a)))
        // 5. (bucket) spend headroom that expires sooner first.
        .then(bucket_abundance(b).cmp(&bucket_abundance(a)))
        // 6. Fastest among equal cost.
        .then(total_f64(b.speed_score, a.speed_score))
        // 7. Cheaper-if-metered proxy, then capability, then routeKey.
        .then(total_f64(a.metered_cost, b.metered_cost))
        .then(total_f64(b.adequacy, a.adequacy))
        .then(total_f64(b.raw_adequacy, a.raw_adequacy))
        .then_with(|| crate::model_identity::compare_legacy_route_keys(&a.route_id, &b.route_id))
}

/// Ascending total order on f64 for sort keys. `-0.0` and `0.0` compare equal
/// as they do under `partial_cmp`; NaN ranks above every number instead of
/// comparing equal to everything, which would break transitivity.
fn total_f64(a: f64, b: f64) -> std::cmp::Ordering {
    let canon = |x: f64| if x.is_nan() { f64::NAN } else { x + 0.0 };
    canon(a).total_cmp(&canon(b))
}

/// Format a number like JS `${n}`: whole numbers without a decimal point.
fn fmt_num(n: f64) -> String {
    if n.fract() == 0.0 && n.is_finite() {
        format!("{}", n as i64)
    } else {
        format!("{}", n)
    }
}

#[cfg(test)]
mod task_profile_pricing_tests {
    use super::*;
    use crate::task_profile::{ClosedTask, ProfileLevel, TaskProfileIndex};

    fn model(provider: &str, id: &str) -> ModelFact {
        serde_json::from_value(serde_json::json!({
            "providerID": provider, "modelID": id, "family": "test",
            "scores": { "elo": 1800.0, "eq": 1800.0, "speed": 50.0 },
            "confidence": "curated", "costPerMTokOut": 1.0,
            "inputRate": 1.0, "cacheReadRate": 1.0, "cacheWriteRate": 1.0,
            "reasoningRate": 1.0
        }))
        .unwrap()
    }

    fn profile(tokens: f64) -> TaskProfile {
        TaskProfile {
            tokens: TokenVector {
                output_excluding_reasoning: tokens,
                ..Default::default()
            },
            level: ProfileLevel::OwnCell,
            task_count: 20,
            own_task_count: 20,
            own_weight: 1.0,
            keeps_tokenizer: true,
        }
    }

    fn profiles(facts: &[ModelFact], profiles: Vec<TaskProfile>) -> RouteTaskProfiles {
        facts
            .iter()
            .zip(profiles)
            .map(|(fact, profile)| (fact.route_id().to_owned_id(), profile))
            .collect()
    }

    fn input(facts: Vec<ModelFact>, subscription: bool) -> SelectModelRouteInput<'static> {
        SelectModelRouteInput {
            target_agent: "mason".into(),
            target_is_head: false,
            requirements: ModelRequirements { iq: 75.0, eq: 20.0 },
            available_models: facts.iter().map(ModelFact::route_id).collect(),
            facts,
            runtime_snapshot: None,
            exclude_route_keys: Vec::new(),
            computed_operator_exclusions: Vec::new(),
            operator_exclude_keys: Vec::new(),
            required_capabilities: None,
            is_subscription_route: Some(Box::new(move |_| subscription)),
            min_best_effort_adequacy: None,
            prefer_prompt_cache: false,
            providers_without_prompt_cache: HashSet::new(),
            providers_without_cache_write_reports: HashSet::new(),
        }
    }

    fn select(
        input: SelectModelRouteInput<'_>,
        profiles: &RouteTaskProfiles,
    ) -> SelectedModelRoute {
        select_model_route_with_profiles(
            input,
            &crate::routing_config::ROUTING_CONFIG_WITHOUT_OVERQUALIFICATION,
            None,
            &[],
            &Default::default(),
            profiles,
        )
        .unwrap()
    }

    fn close(actual: f64, expected: f64) {
        assert!((actual - expected).abs() < 1e-10, "{actual} != {expected}");
    }

    #[test]
    fn sonnet_three_times_opus_tokens_has_three_times_the_list_cost() {
        let facts = vec![model("claude", "opus"), model("claude", "sonnet")];
        let tasks: Vec<_> = facts
            .iter()
            .enumerate()
            .flat_map(|(i, model)| {
                (0..20).map(move |_| ClosedTask {
                    workload: "mason",
                    model,
                    iq_bucket: 7,
                    tokens: TokenVector {
                        fresh_input: 1000.0 * (1 + i * 2) as f64,
                        cached_read: 2000.0 * (1 + i * 2) as f64,
                        cache_write: 3000.0 * (1 + i * 2) as f64,
                        output_excluding_reasoning: 4000.0 * (1 + i * 2) as f64,
                        reasoning: 5000.0 * (1 + i * 2) as f64,
                    },
                })
            })
            .collect();
        let resolved = facts
            .iter()
            .map(|fact| {
                TaskProfileIndex::new(&tasks)
                    .compute_profile(fact, "mason", 7)
                    .unwrap()
            })
            .collect();
        let profiles = profiles(&facts, resolved);
        let priced = price_selection_shortlist_with_profiles(
            input(facts, false),
            &crate::routing_config::ROUTING_CONFIG_WITHOUT_OVERQUALIFICATION,
            &profiles,
        )
        .unwrap();
        assert!(priced.use_basket);
        let opus = priced
            .routes
            .iter()
            .find(|r| r.route_key.contains("opus"))
            .unwrap()
            .task_pricing
            .as_ref()
            .unwrap();
        let sonnet = priced
            .routes
            .iter()
            .find(|r| r.route_key.contains("sonnet"))
            .unwrap()
            .task_pricing
            .as_ref()
            .unwrap();
        close(opus.list_cost_usd.unwrap(), 0.015);
        close(sonnet.list_cost_usd.unwrap(), 0.045);
        close(
            sonnet.list_cost_usd.unwrap() / opus.list_cost_usd.unwrap(),
            3.0,
        );
        assert_eq!(
            sonnet.profile.as_ref().unwrap().level,
            ProfileLevel::OwnCell
        );
    }

    #[test]
    fn cold_start_diagnostic_keeps_actual_dollars_above_the_reference() {
        let mut route = model("metered", "premium");
        route.cost_per_m_tok_out = Some(60.0);
        let selected = select(input(vec![route], false), &HashMap::new());
        let pricing = selected.score.objective.task_pricing.unwrap();
        assert_eq!(pricing.price_unit, "million output tokens");
        assert_eq!(pricing.list_cost_usd, Some(60.0));
        assert_eq!(pricing.final_cost_usd, Some(60.0));
    }

    #[test]
    fn cold_start_cost_ranks_metered_rates_above_the_reference() {
        let mut a = model("metered", "thirty");
        a.cost_per_m_tok_out = Some(30.0);
        let mut b = model("metered", "ninety");
        b.cost_per_m_tok_out = Some(90.0);
        b.scores.speed = 1000.0;
        let selected = select(input(vec![a, b], false), &HashMap::new());
        assert_eq!(selected.route_id.legacy_route_key(), "metered/thirty");
    }

    #[test]
    fn no_pool_subscription_routes_rank_on_their_own_profile_costs() {
        let mut cheap = model("codex", "sol");
        cheap.subscription_multiplier = Some(18.7);
        let mut expensive = model("codex", "luna");
        expensive.subscription_multiplier = Some(18.7);
        expensive.scores.speed = 1000.0;
        let facts = vec![expensive, cheap];
        let profiles = profiles(&facts, vec![profile(3000.0), profile(1000.0)]);
        let selected = select(input(facts, true), &profiles);
        assert_eq!(selected.model.model_id, "sol");
        let pricing = selected.score.objective.task_pricing.as_ref().unwrap();
        close(pricing.list_cost_usd.unwrap(), 0.001);
        close(pricing.value_multiplier, 18.7);
        close(pricing.pressure, 1.0);
        close(pricing.final_cost_usd.unwrap(), 0.001 / 18.7);
        assert!(selected.score.objective.subscription_pricing.is_some());
    }

    #[test]
    fn muse_sol_decision_explains_both_profiles_and_full_economics() {
        let mut muse = model("meta", "muse-spark-1.3-contributor");
        muse.subscription_multiplier = Some(6.0);
        let mut sol = model("codex", "sol");
        sol.subscription_multiplier = Some(18.7);
        let facts = vec![muse, sol];
        let mut muse_profile = profile(63000.0);
        muse_profile.level = ProfileLevel::FleetBucket;
        muse_profile.keeps_tokenizer = false;
        muse_profile.own_task_count = 0;
        muse_profile.own_weight = 0.0;
        muse_profile.tokens.cache_write = 1000000.0;
        let profiles = profiles(&facts, vec![muse_profile, profile(840000.0)]);
        let mut request = input(facts, true);
        request
            .providers_without_cache_write_reports
            .insert(request.facts[0].provider_id.clone());
        let selected = select(request, &profiles);
        let records: Vec<serde_json::Value> = selected
            .explanation
            .iter()
            .filter_map(|line| {
                line.split_once("): ")
                    .filter(|_| line.contains(": task pricing ("))
                    .map(|(_, json)| serde_json::from_str(json).unwrap())
            })
            .collect();
        assert_eq!(records.len(), 2);
        let muse = records
            .iter()
            .find(|r| r["valueMultiplier"] == 6.0)
            .unwrap();
        let sol = records
            .iter()
            .find(|r| r["valueMultiplier"] == 18.7)
            .unwrap();
        assert_eq!(muse["profile"]["level"], "fleet_bucket");
        assert_eq!(muse["profile"]["taskCount"], 20);
        assert_eq!(muse["profile"]["keepsTokenizer"], false);
        assert_eq!(muse["tokens"]["outputExcludingReasoning"], 63000.0);
        assert_eq!(
            muse["omittedDimensions"],
            serde_json::json!(["cache_write"])
        );
        for (record, list, multiplier) in [(muse, 0.063, 6.0), (sol, 0.84, 18.7)] {
            close(record["listCostUsd"].as_f64().unwrap(), list);
            assert_eq!(record["valueSource"], "operator override");
            close(record["pressure"].as_f64().unwrap(), 1.0);
            close(record["finalCostUsd"].as_f64().unwrap(), list / multiplier);
            close(
                record["normalizedCost"].as_f64().unwrap(),
                list / multiplier / crate::routing_config::BASKET_REFERENCE_COST_PER_MESSAGE,
            );
        }
        assert_eq!(sol["profile"]["level"], "own_cell");
        assert_eq!(sol["tokens"]["outputExcludingReasoning"], 840000.0);
    }

    #[test]
    fn profile_metered_cost_ignores_subsidy_and_legacy_quota_surcharge() {
        let mut fact = model("api", "sol");
        fact.subscription_multiplier = Some(100.0);
        let route = fact_to_route(&fact);
        let runtime = RouteRuntimeState {
            quota_pressure: Some(0.8),
            ..Default::default()
        };
        let (objective, _) = compute_objective(
            &route,
            &runtime,
            false,
            CostBasis::TaskProfile {
                profile: &profile(1000000.0),
                omit_cache_write: false,
            },
            false,
            true,
        );
        let pricing = objective.task_pricing.unwrap();
        close(pricing.list_cost_usd.unwrap(), 1.0);
        close(pricing.final_cost_usd.unwrap(), 1.0);
        close(pricing.value_multiplier, 1.0);
        close(
            objective.cost,
            1.0 / crate::routing_config::BASKET_REFERENCE_COST_PER_MESSAGE,
        );
        close(objective.quota, 0.0);
        close(objective.selection_cost, objective.cost);
    }

    #[test]
    fn profile_prices_fallback_rates_but_not_unknown_positive_dimensions() {
        let mut fact = model("api", "sol");
        fact.reasoning_rate = None;
        fact.cache_write_rate = None;
        fact.input_rate = Some(2.0);
        let mut profile = profile(1000.0);
        profile.tokens.reasoning = 2000.0;
        profile.tokens.cache_write = 3000.0;
        let (list, omitted, unpriced) = profile_list_price(&fact, profile.tokens, false);
        close(list.unwrap(), 0.009);
        assert!(omitted.is_empty() && unpriced.is_empty());
        fact.cache_read_rate = None;
        profile.tokens.cached_read = 4000.0;
        let (list, _, unpriced) = profile_list_price(&fact, profile.tokens, false);
        assert!(list.is_none());
        assert_eq!(unpriced, vec!["cached_read"]);
    }

    #[test]
    fn incomplete_profile_snapshot_keeps_the_whole_select_in_cold_start() {
        let facts = vec![model("api", "sol"), model("api", "spark")];
        let profiles = profiles(&facts[..1], vec![profile(1000000.0)]);
        let selected = select(input(facts, false), &profiles);
        assert!(!selected.priced_with_basket);
        assert!(selected
            .score
            .objective
            .task_pricing
            .as_ref()
            .unwrap()
            .profile
            .is_none());
        assert_eq!(
            selected
                .explanation
                .iter()
                .filter(|line| line.contains("level=cold_start, tasks=0"))
                .count(),
            2
        );
    }

    #[test]
    fn profile_uses_pool_measurement_and_pressure_for_workers_and_heads() {
        use crate::subscription::{
            MeasuredValue, PlanMeasurements, QuotaAccount, SubscriptionPlan, SubscriptionPool,
        };
        let mut fact = model("codex", "sol");
        fact.subscription_multiplier = Some(2.0);
        let route = fact_to_route(&fact);
        let runtime = RouteRuntimeState {
            quota_pressure: Some(0.9),
            subscription_pool: Some(std::sync::Arc::new(SubscriptionPool {
                provider: "codex".into(),
                now_ms: 1000,
                plans: vec![SubscriptionPlan {
                    tier: Some("pro".into()),
                    plan: Some("openai/pro_200".into()),
                    measured: Some(PlanMeasurements::from_latest(MeasuredValue {
                        multiplier: 18.7,
                        interval_end_ms: 999,
                        row_date: "fresh".into(),
                    })),
                    fee_usd: 200.0,
                    accounts: vec![QuotaAccount {
                        weekly_used: 50.0,
                        weekly_remaining_fraction: 0.5,
                        hours_to_reset: 84.0,
                        short_walled: false,
                        short_windows: Vec::new(),
                        banked_resets: 0,
                        banked_expires_at_ms: None,
                        banked_credit_expiries_ms: Vec::new(),
                        banked_kind_expiries_ms: Vec::new(),
                        scoped_windows: Vec::new(),
                        prepaid_credits: false,
                    }],
                }],
                ..Default::default()
            })),
            ..Default::default()
        };
        for head in [false, true] {
            let (objective, _) = compute_objective(
                &route,
                &runtime,
                true,
                CostBasis::TaskProfile {
                    profile: &profile(840000.0),
                    omit_cache_write: false,
                },
                head,
                true,
            );
            let pricing = objective.task_pricing.as_ref().unwrap();
            close(pricing.list_cost_usd.unwrap(), 0.84);
            close(pricing.value_multiplier, 18.7);
            assert_eq!(pricing.value_source, "astrocyte fresh");
            close(pricing.pressure, 2.0);
            close(pricing.final_cost_usd.unwrap(), 0.84 / 18.7 * 2.0);
            close(objective.quota, 0.0);
        }
    }

    #[test]
    fn task_profiles_price_tasks_and_thin_fleets_stay_cold() {
        let facts = vec![model("api", "sol")];
        let profiles = profiles(&facts, vec![profile(1000.0)]);
        let selected = select(input(facts.clone(), false), &profiles);
        close(
            selected
                .score
                .objective
                .task_pricing
                .unwrap()
                .list_cost_usd
                .unwrap(),
            0.001,
        );
        let tasks: Vec<_> = (0..19)
            .map(|_| ClosedTask {
                workload: "mason",
                model: &facts[0],
                iq_bucket: 7,
                tokens: TokenVector {
                    output_excluding_reasoning: 1000.0,
                    ..Default::default()
                },
            })
            .collect();
        assert!(TaskProfileIndex::new(&tasks)
            .compute_profile(&facts[0], "mason", 7)
            .is_none());
        let selected = select(input(facts, false), &RouteTaskProfiles::new());
        let pricing = selected.score.objective.task_pricing.unwrap();
        assert!(pricing.profile.is_none());
        // Without a profile only the output rate of the model is compared.
        assert_eq!(pricing.price_unit, "million output tokens");
        close(pricing.list_cost_usd.unwrap(), 1.0);
        assert!(!selected.priced_with_basket);
    }

    #[test]
    fn profile_ordering_has_neither_legacy_pool_minimum_nor_free_bucket() {
        let routes: Vec<_> = [("expensive", 0.002, 1.0), ("cheap", 0.001, 0.99)]
            .into_iter()
            .map(|(model, selection_cost, adequacy)| RouteOrderFacts {
                price_unknown: false,
                route_id: crate::RouteId::from_parts("plan", model, None),
                subscription_covered: true,
                quota_priced: false,
                profile_priced: true,
                selection_cost,
                uncached: false,
                adequacy,
                raw_adequacy: adequacy,
                quota_abundance: None,
                speed_score: 1.0,
                metered_cost: 1.0,
            })
            .collect();
        let keys = route_order_keys(&routes);
        close(keys[0].cost_key, 0.002);
        close(keys[1].cost_key, 0.001);
        assert!(!keys[0].in_bucket && !keys[1].in_bucket);
        assert!(compare_route_order_keys(&keys[1], &keys[0], false).is_lt());
    }

    #[test]
    fn cache_write_omission_is_driven_by_the_reporting_set() {
        for unreported in [false, true] {
            let fact = model("provider", "model");
            let mut profile = profile(0.0);
            profile.tokens = TokenVector {
                cache_write: 1000000.0,
                fresh_input: 1000.0,
                ..Default::default()
            };
            let profiles = profiles(std::slice::from_ref(&fact), vec![profile]);
            let mut request = input(vec![fact], false);
            if unreported {
                request
                    .providers_without_cache_write_reports
                    .insert("provider".into());
            }
            let selected = select(request, &profiles);
            let pricing = selected.score.objective.task_pricing.unwrap();
            close(
                pricing.list_cost_usd.unwrap(),
                if unreported { 0.001 } else { 1.001 },
            );
            assert_eq!(
                pricing.omitted_dimensions,
                if unreported {
                    vec!["cache_write"]
                } else {
                    vec![]
                }
            );
            assert!(pricing.unpriced_dimensions.is_empty());
        }
    }
}

#[cfg(test)]
mod abundance_tests {
    use super::*;
    use crate::model_facts::{Confidence, ModelScores};

    fn fact(provider: &str, model: &str, speed: f64) -> ModelFact {
        fact_with_cost_and_elo(provider, model, speed, Some(0.0), 1_800.0)
    }

    fn fact_with_cost_and_elo(
        provider: &str,
        model: &str,
        speed: f64,
        cost_per_m_tok_out: Option<f64>,
        elo: f64,
    ) -> ModelFact {
        ModelFact {
            billing_plane: None,
            auth_methods: None,
            login_methods_documented: false,
            input_rate: None,
            cache_read_rate: None,
            cache_write_rate: None,
            reasoning_rate: None,
            speed_is_fleet_median: false,
            decommissioned: false,
            provider_id: provider.into(),
            model_id: model.into(),
            variant: None,
            family: None,
            scores: ModelScores {
                elo,
                eq: 1_800.0,
                speed,
            },
            context_window: None,
            max_output_tokens: None,
            cost_tier: None,
            cost_per_m_tok_out,
            supports_vision: None,
            supports_tool_use: None,
            prompt_defaults: None,
            confidence: Confidence::Curated,
            notes: None,
            speed_multiplier: None,
            subscription_multiplier: None,
            score_provenance: ScoreProvenance::Curated,
            eq_source: None,
            upstream_status: None,
            model_type: None,
            model_kind: None,
            mode_of: None,
            named_only: false,
        }
    }

    #[derive(Default)]
    struct SelectOptions<'a> {
        requirements: Option<ModelRequirements>,
        exclude_route_keys: Vec<RequestEntry>,
        is_subscription_route: Option<Box<dyn Fn(&ModelRoute) -> bool + 'a>>,
        prefer_prompt_cache: bool,
        providers_without_prompt_cache: HashSet<String>,
    }

    fn select_with(
        facts: Vec<ModelFact>,
        states: &[(&str, Option<f64>, Option<&str>)],
        options: SelectOptions<'_>,
    ) -> SelectedModelRoute {
        let available_models = facts.iter().map(ModelFact::route_id).collect();
        let by_capacity = states
            .iter()
            .map(|(capacity, abundance, window)| {
                (
                    crate::CapacityId::from_legacy_key(capacity)
                        .unwrap()
                        .to_owned_id(),
                    RouteRuntimeState {
                        quota_abundance: *abundance,
                        quota_abundance_window: window.map(|value| value.to_string()),
                        ..Default::default()
                    },
                )
            })
            .collect();
        // Every fixture route sits at the frontier and the default demand is
        // iq 20, so the over-qualification term would be equal for all of
        // them; it is switched off so the bucket ordering under test is reached.
        select_model_route_with_availability(
            SelectModelRouteInput {
                target_agent: "mason".into(),
                target_is_head: false,
                requirements: options
                    .requirements
                    .unwrap_or(ModelRequirements { iq: 20.0, eq: 20.0 }),
                available_models,
                facts,
                runtime_snapshot: Some(ModelRouteStateSnapshot {
                    now: 1_000.0,
                    by_route: HashMap::new(),
                    by_capacity,
                    ..Default::default()
                }),
                exclude_route_keys: options.exclude_route_keys,
                computed_operator_exclusions: Vec::new(),
                operator_exclude_keys: Vec::new(),

                required_capabilities: None,
                is_subscription_route: options.is_subscription_route,
                min_best_effort_adequacy: None,
                prefer_prompt_cache: options.prefer_prompt_cache,
                providers_without_prompt_cache: options.providers_without_prompt_cache,
                providers_without_cache_write_reports: HashSet::new(),
            },
            &crate::routing_config::ROUTING_CONFIG_WITHOUT_OVERQUALIFICATION,
            None,
            &[],
            &Default::default(),
        )
        .expect("fixture has an admissible route")
    }

    fn select(
        facts: Vec<ModelFact>,
        states: &[(&str, Option<f64>, Option<&str>)],
    ) -> SelectedModelRoute {
        select_with(facts, states, SelectOptions::default())
    }

    #[test]
    fn objective_without_abundance_is_byte_identical_to_the_previous_shape() {
        let objective = ObjectiveBreakdown {
            price_unknown: false,
            subscription_pricing: None,
            cost: 0.25,
            quota: 0.125,
            speed_score: 0.75,
            selection_cost: 0.375,
            overqualification: 0.0,
            subscription_covered: false,
            quota_abundance: None,
            quota_abundance_window: None,
            task_pricing: None,
        };

        assert_eq!(
            serde_json::to_string(&objective).expect("serialize objective"),
            r#"{"cost":0.25,"quota":0.125,"speedScore":0.75,"selectionCost":0.375}"#
        );
    }

    #[test]
    fn decision_record_carries_abundance_value_and_window_identity() {
        let decision = select(
            vec![fact("openai", "gpt", 50.0)],
            &[("openai/gpt", Some(4.0), Some("codexbar:codex:primary"))],
        );
        let objective = &decision.score.objective;
        assert_eq!(objective.quota_abundance, Some(4.0));
        assert_eq!(
            objective.quota_abundance_window.as_deref(),
            Some("codexbar:codex:primary")
        );
        let json = serde_json::to_value(&decision).expect("serialize decision");
        assert_eq!(json["score"]["objective"]["quotaAbundance"], 4.0);
        assert_eq!(
            json["score"]["objective"]["quotaAbundanceWindow"],
            "codexbar:codex:primary"
        );
        assert!(decision
            .explanation
            .iter()
            .any(|line| line == "quota abundance 4.0000 (window codexbar:codex:primary)"));
    }

    #[test]
    fn abundances_with_descending_speeds_sort_identically_under_every_permutation_with_no_panic_or_cycle(
    ) {
        let r1 = fact("p", "r1", 150.0);
        let r2 = fact("p", "r2", 100.0);
        let r3 = fact("p", "r3", 50.0);

        let states = [
            ("p/r1", Some(1.0000), Some("w1")),
            ("p/r2", Some(1.0020), Some("w2")),
            ("p/r3", Some(1.0040), Some("w3")),
        ];

        let permutations = [
            vec![r1.clone(), r2.clone(), r3.clone()],
            vec![r1.clone(), r3.clone(), r2.clone()],
            vec![r2.clone(), r1.clone(), r3.clone()],
            vec![r2.clone(), r3.clone(), r1.clone()],
            vec![r3.clone(), r1.clone(), r2.clone()],
            vec![r3.clone(), r2.clone(), r1],
        ];

        for perm in permutations {
            let first = select(perm.clone(), &states);
            assert_eq!(first.route_id.legacy_route_key(), "p/r3");

            let second = select_with(
                perm.clone(),
                &states,
                SelectOptions {
                    exclude_route_keys: vec!["p/r3".into()],
                    ..Default::default()
                },
            );
            assert_eq!(second.route_id.legacy_route_key(), "p/r2");

            let third = select_with(
                perm,
                &states,
                SelectOptions {
                    exclude_route_keys: vec!["p/r3".into(), "p/r2".into()],
                    ..Default::default()
                },
            );
            assert_eq!(third.route_id.legacy_route_key(), "p/r1");
        }
    }

    #[test]
    fn abundance_fall_through_to_speed_tie_break() {
        // 1.0000 and 1.0004 round to the same integer quantum (1000) and fall through to speed.
        let decision = select(
            vec![
                fact("scarce", "fast", 100.0),
                fact("abundant", "slow", 10.0),
            ],
            &[
                ("scarce/fast", Some(1.0000), Some("w1")),
                ("abundant/slow", Some(1.0004), Some("w2")),
            ],
        );
        assert_eq!(
            decision.route_id.legacy_route_key(),
            "scarce/fast",
            "equal abundance within quantum must fall through to the speed tie-break"
        );
    }

    #[test]
    fn two_routes_with_unequal_blended_adequacy_order_by_adequacy_regardless_of_abundance() {
        let higher_adequacy = fact_with_cost_and_elo("p", "adequate", 10.0, Some(0.0), 2_000.0);
        let lower_adequacy =
            fact_with_cost_and_elo("p", "less_adequate", 100.0, Some(0.0), 1_800.0);

        let decision = select_with(
            vec![higher_adequacy, lower_adequacy],
            &[
                ("p/adequate", Some(1.0000), Some("w1")),
                ("p/less_adequate", Some(4.0000), Some("w2")),
            ],
            SelectOptions {
                requirements: Some(ModelRequirements { iq: 100.0, eq: 0.0 }),
                ..Default::default()
            },
        );
        assert_eq!(
            decision.route_id.legacy_route_key(),
            "p/adequate",
            "unequal blended adequacy must order by adequacy regardless of abundance"
        );
    }

    #[test]
    fn mixed_pair_on_opposite_sides_of_effectively_free_orders_by_cost_and_never_reaches_abundance()
    {
        let free_route = fact_with_cost_and_elo("p", "free_scarce", 10.0, Some(0.0), 1_800.0);
        let costly_route =
            fact_with_cost_and_elo("p", "costly_abundant", 100.0, Some(3.0), 1_800.0);

        let decision = select(
            vec![free_route, costly_route],
            &[
                ("p/free_scarce", Some(0.5000), Some("w-free")),
                ("p/costly_abundant", Some(4.0000), Some("w-costly")),
            ],
        );
        assert_eq!(
            decision.route_id.legacy_route_key(), "p/free_scarce",
            "routes on opposite sides of effectively-free must order by cost and never reach abundance"
        );
    }

    #[test]
    fn non_free_routes_with_identical_clamped_cost_order_by_speed_and_ignore_abundance() {
        let fast_route = fact_with_cost_and_elo("p", "fast", 100.0, Some(100.0), 1_800.0);
        let slow_route = fact_with_cost_and_elo("p", "slow", 10.0, Some(100.0), 1_800.0);

        let decision = select(
            vec![fast_route, slow_route],
            &[
                ("p/fast", Some(1.0000), Some("w-fast")),
                ("p/slow", Some(2.0000), Some("w-slow")),
            ],
        );
        assert_eq!(
            decision.route_id.legacy_route_key(), "p/fast",
            "non-free routes must order by speed tie-break and ignore abundance; removing a_free && b_free guard reddens this"
        );
    }

    #[test]
    fn abundant_metered_route_outranks_scarce_subscription_route_in_free_bucket() {
        let metered_route = fact_with_cost_and_elo("metered", "model", 10.0, Some(0.0), 1_800.0);
        let sub_route = fact_with_cost_and_elo("sub", "model", 100.0, None, 1_800.0);

        let decision = select_with(
            vec![metered_route, sub_route],
            &[
                ("metered/model", Some(4.0000), Some("metered-window")),
                ("sub/model", Some(1.0000), Some("sub-window")),
            ],
            SelectOptions {
                is_subscription_route: Some(Box::new(|r: &ModelRoute| r.fact.provider_id == "sub")),
                ..Default::default()
            },
        );
        assert_eq!(
            decision.route_id.legacy_route_key(), "metered/model",
            "abundant metered route must outrank scarce subscription route in free bucket; restricting step to subscription routes reddens this"
        );
    }

    #[test]
    fn route_with_no_usable_window_scores_neutral_abundance() {
        let abundant_over_neutral = select(
            vec![
                fact("abundant", "slow", 10.0),
                fact("neutral", "fast", 100.0),
            ],
            &[("abundant/slow", Some(1.0020), Some("w1"))],
        );
        assert_eq!(
            abundant_over_neutral.route_id.legacy_route_key(),
            "abundant/slow",
            "route with at least one quantum more abundance must be preferred over neutral"
        );

        let neutral_over_scarce = select(
            vec![fact("neutral", "slow", 10.0), fact("scarce", "fast", 100.0)],
            &[("scarce/fast", Some(0.9980), Some("w2"))],
        );
        assert_eq!(
            neutral_over_scarce.route_id.legacy_route_key(),
            "neutral/slow",
            "neutral route must never be demoted below a route at least one quantum scarcer"
        );

        let all_neutral = select(vec![fact("p", "fast", 100.0), fact("p", "slow", 10.0)], &[]);
        assert_eq!(
            all_neutral.route_id.legacy_route_key(),
            "p/fast",
            "bucket where every route is neutral orders by speed tie-break"
        );
    }

    #[test]
    fn prefer_prompt_cache_partition_survives_and_shows_separate_explanation_lines() {
        let cached = fact("cached_provider", "model", 50.0);
        let uncached = fact("uncached_provider", "model", 100.0);

        let decision = select_with(
            vec![cached, uncached],
            &[
                ("cached_provider/model", Some(1.0000), Some("cache-window")),
                (
                    "uncached_provider/model",
                    Some(4.0000),
                    Some("uncached-window"),
                ),
            ],
            SelectOptions {
                prefer_prompt_cache: true,
                providers_without_prompt_cache: HashSet::from(["uncached_provider".into()]),
                ..Default::default()
            },
        );

        assert_eq!(
            decision.route_id.legacy_route_key(), "cached_provider/model",
            "prompt-cache preference must partition out uncached provider even if uncached has higher abundance"
        );
        assert_eq!(
            decision.score.objective.selection_cost,
            decision.score.objective.cost + decision.score.objective.quota
        );
        assert_eq!(decision.score.objective.selection_cost, 0.0);

        assert!(
            decision
                .explanation
                .iter()
                .any(|line| line == "quota abundance 1.0000 (window cache-window)"),
            "explanation must contain abundance line: {:?}",
            decision.explanation
        );
        assert!(
            decision
                .explanation
                .iter()
                .any(|line| line.contains("(tiebreak)")),
            "explanation must contain speed line: {:?}",
            decision.explanation
        );
    }
}

#[cfg(test)]
mod route_order_tests {
    use super::*;

    fn route<'r>(
        provider_id: &'r str,
        model_id: &'r str,
        subscription_covered: bool,
        selection_cost: f64,
        adequacy: f64,
    ) -> RouteOrderFacts<'r> {
        RouteOrderFacts {
            price_unknown: false,
            quota_priced: false,
            profile_priced: false,
            route_id: crate::RouteId::from_parts(provider_id, model_id, None),
            subscription_covered,
            selection_cost,
            uncached: false,
            adequacy,
            raw_adequacy: adequacy,
            quota_abundance: None,
            speed_score: 0.5,
            metered_cost: selection_cost,
        }
    }

    fn sorted_keys(routes: &[RouteOrderFacts<'_>], best_effort: bool) -> Vec<String> {
        let mut keys = route_order_keys(routes);
        keys.sort_by(|a, b| compare_route_order_keys(a, b, best_effort));
        keys.into_iter()
            .map(|k| k.route_id.legacy_route_key())
            .collect()
    }

    // A and B are subscription routes on one provider; C is metered elsewhere.
    // Compared pairwise the old rule made A < B (same pool, so adequacy
    // decides), B < C (not a pool pair and neither free, so cost decides) and
    // C < A (cost again): a cycle, which Rust's sort may answer with a panic.
    // With per-route keys A and B both carry their pool's cheapest cost, 0.10,
    // and C carries its own 0.20. All three sit above the 0.05 free threshold,
    // so the cost keys are A=0.10, B=0.10, C=0.20: the pool sorts before C,
    // and inside the pool A's higher adequacy puts it first. Order: A, B, C,
    // whatever order the routes arrive in.
    #[test]
    fn same_pool_cycle_sorts_to_one_order() {
        let a = route("plan", "a", true, 0.40, 1.00);
        let b = route("plan", "b", true, 0.10, 0.90);
        let c = route("metered", "c", false, 0.20, 0.95);
        let arrivals = [
            vec![a.clone(), b.clone(), c.clone()],
            vec![a.clone(), c.clone(), b.clone()],
            vec![b.clone(), a.clone(), c.clone()],
            vec![b.clone(), c.clone(), a.clone()],
            vec![c.clone(), a.clone(), b.clone()],
            vec![c.clone(), b.clone(), a.clone()],
        ];
        for routes in arrivals {
            assert_eq!(
                sorted_keys(&routes, false),
                vec!["plan/a", "plan/b", "metered/c"]
            );
        }
    }

    // Same pool: the pool's cheapest route sets the cost every member is
    // compared on, so the cheaper sibling's price pulls the dearer, stronger
    // route ahead of a metered route that is cheaper than the dearer route
    // alone. Pricing each covered route at its own cost puts the metered route
    // first; this pins the pool minimum.
    #[test]
    fn pool_members_carry_the_pool_minimum_cost() {
        let routes = vec![
            route("plan", "strong", true, 0.40, 1.00),
            route("plan", "cheap", true, 0.10, 0.90),
            route("metered", "mid", false, 0.20, 1.00),
        ];
        assert_eq!(sorted_keys(&routes, false)[0], "plan/strong");
    }

    /// xorshift64: a tiny deterministic generator so failures replay exactly.
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
        /// One of a few coarse values, so ties (the interesting case) are common.
        fn pick(&mut self, values: &[f64]) -> f64 {
            values[self.below(values.len() as u64) as usize]
        }
    }

    // Generated route sets over a few providers with random costs, adequacies
    // and subscription flags: sorting never panics, and the sorted order is
    // consistent under a pairwise check (no later route compares strictly
    // before an earlier one, and the comparison is antisymmetric).
    #[test]
    fn generated_route_sets_sort_to_a_pairwise_consistent_order() {
        let providers = ["p0", "p1", "p2"];
        let costs = [0.0, 0.03, 0.05, 0.06, 0.10, 0.20, 0.40, 1.0];
        let adequacies = [0.80, 0.90, 0.95, 1.00];
        let abundances = [None, Some(0.2), Some(0.9), Some(f64::NAN)];
        let names: Vec<String> = (0..40).map(|i| format!("r{i}")).collect();
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        for trial in 0..2_000 {
            let len = 2 + rng.below(if trial % 10 == 0 { 38 } else { 6 }) as usize;
            let best_effort = rng.below(4) == 0;
            let routes: Vec<RouteOrderFacts<'_>> = (0..len)
                .map(|i| {
                    let mut r = route(
                        providers[rng.below(3) as usize],
                        &names[i],
                        rng.below(2) == 0,
                        rng.pick(&costs),
                        rng.pick(&adequacies),
                    );
                    r.uncached = rng.below(5) == 0;
                    r.quota_abundance = abundances[rng.below(4) as usize];
                    r.speed_score = rng.pick(&[0.3, 0.5, 0.8]);
                    r
                })
                .collect();
            let mut keys = route_order_keys(&routes);
            keys.sort_by(|a, b| compare_route_order_keys(a, b, best_effort));
            for i in 0..keys.len() {
                for j in (i + 1)..keys.len() {
                    let forward = compare_route_order_keys(&keys[i], &keys[j], best_effort);
                    let backward = compare_route_order_keys(&keys[j], &keys[i], best_effort);
                    assert_ne!(
                        forward,
                        std::cmp::Ordering::Greater,
                        "trial {trial}: {} sorted before {} but compares after it",
                        keys[i].route_id.legacy_route_key(),
                        keys[j].route_id.legacy_route_key()
                    );
                    assert_eq!(
                        forward,
                        backward.reverse(),
                        "trial {trial}: not antisymmetric"
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod availability_credential_tests {
    use super::*;

    #[test]
    fn unavailable_routes_preserve_credential_refusal_without_hiding_other_unavailability() {
        let facts = ["accountless", "unavailable"]
            .into_iter()
            .map(|model| {
                serde_json::from_value(serde_json::json!({
                    "providerID":"vendor", "modelID":model, "confidence":"curated",
                    "scores":{"elo":1800.0,"eq":1900.0,"speed":100.0}
                }))
                .unwrap()
            })
            .collect();
        let result = select_model_route(SelectModelRouteInput {
            target_agent: "fixture-consumer".into(),
            target_is_head: false,
            requirements: ModelRequirements { iq: 20.0, eq: 20.0 },
            available_models: Default::default(),
            facts,
            runtime_snapshot: Some(ModelRouteStateSnapshot {
                now: 1_000.0,
                by_route: HashMap::new(),
                by_capacity: HashMap::from([(
                    crate::CapacityId::from_parts("vendor".to_owned(), "accountless".to_owned()),
                    RouteRuntimeState {
                        credential_refusal: Some(CredentialRefusalMark {
                            reason: "no_eligible_account".into(),
                            credential_ids: vec!["credential-a".into()],
                        }),
                        ..Default::default()
                    },
                )]),
                ..Default::default()
            }),
            exclude_route_keys: Vec::new(),
            computed_operator_exclusions: Vec::new(),
            operator_exclude_keys: Vec::new(),
            required_capabilities: None,
            is_subscription_route: None,
            min_best_effort_adequacy: None,
            prefer_prompt_cache: false,
            providers_without_prompt_cache: HashSet::new(),
            providers_without_cache_write_reports: HashSet::new(),
        })
        .unwrap_err();
        let accountless = result
            .rejected
            .iter()
            .find(|route| route.route_id.legacy_route_key() == "vendor/accountless")
            .unwrap();
        assert_eq!(accountless.reason, "no_eligible_account");
        assert_eq!(accountless.credential_ids, ["credential-a"]);
        let unavailable = result
            .rejected
            .iter()
            .find(|route| route.route_id.legacy_route_key() == "vendor/unavailable")
            .unwrap();
        assert_eq!(unavailable.reason, "not_available");
        assert!(unavailable.credential_ids.is_empty());
    }
}

#[cfg(test)]
#[path = "paid_after_plans_tests.rs"]
mod paid_after_plans_tests;
