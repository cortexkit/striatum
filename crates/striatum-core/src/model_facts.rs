//! Model routing: core domain types.
//!
//! Ported from the Alfonso TS plugin (`src/features/model-routing/model-facts.ts`).
//!
//! Capability facts use open-ended ABSOLUTE scores, never normalized to the 0..100 demand scale.
//! Caller requirements are 0..100 task-demand weights. The router converts
//! absolute facts into per-task fit against the request's routable Elo frontier.
//!
//! Scales:
//!   - `elo`  : open model-capability Elo scale (unbounded above).
//!   - `eq`   : curated interpersonal/prose/judgment Elo-like score.
//!   - `speed`: output tokens per second, from recent usage where measured,
//!     otherwise a stored placement or the fleet median when available.
//!
//! Elo placements are curated facts; routing never derives them from live min/max values.
//!
//! Numeric fields the TS source typed as `number` are kept as `f64` here to
//! preserve exact arithmetic parity with the port source (a faithful-first port;
//! idiomatic narrowing to integer types can come once parity is proven).

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Suffix used for provider models that are priority-tier siblings of a base model.
pub const FAST_SUFFIX: &str = "-fast";

/// The operator's per-route pricing and quota-reserve settings, as one value.
///
/// A selection builds this once from the routing configuration it holds and
/// passes it to every reader, so all candidates are priced and reserved against
/// the same settings even if the configuration is reloaded while the selection
/// runs. Keep it a value that callers pass, never a process-wide copy: a shared
/// copy that a reload replaces could price some of one selection's routes on
/// the old settings and the rest on the new ones.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RoutePricing {
    /// Speed multipliers keyed by full route key ("provider/model[/variant]").
    pub speed_multipliers: HashMap<String, f64>,
    /// Subscription value multipliers, keyed only by bare provider ("openai").
    /// Quota value belongs to the provider's accounts, not to an individual model;
    /// full route keys are ignored even if a later configuration overlay adds one. A
    /// multiplier divides the route's list price to yield its effective
    /// (subscription-adjusted) price: 1.0 means "no subsidy known", larger values
    /// make the route proportionally cheaper than list.
    pub subscription_multipliers: HashMap<String, f64>,
    /// Percentage of each provider's subscription quota kept free, keyed by
    /// provider. A provider with no entry keeps nothing free.
    pub keep_free_percent: HashMap<String, f64>,
    /// Providers whose saved resets always count as full windows in the price,
    /// because a person uses them by hand and said so in the settings.
    pub banked_resets_capacity: std::collections::HashSet<String>,
}

impl RoutePricing {
    /// Apply the settings-dependent part of the observed speed and price overlay.
    pub fn overlay_multipliers(&self, fact: &mut ModelFact) {
        let route =
            crate::make_route_key(&fact.provider_id, &fact.model_id, fact.variant.as_deref());
        if let Some(multiplier) = self.speed_multiplier(&route) {
            fact.scores.speed *= multiplier;
            fact.speed_multiplier = Some(multiplier);
        }
        // The objective prices a subscription at list divided by its subsidy.
        if let Some(multiplier) = self.subscription_multiplier(&route) {
            fact.subscription_multiplier = Some(multiplier);
        }
    }

    pub fn speed_multiplier(&self, route_key: &str) -> Option<f64> {
        self.speed_multipliers.get(route_key).copied()
    }

    pub fn subscription_multiplier(&self, route_key: &str) -> Option<f64> {
        let provider = route_key
            .split_once('/')
            .map_or(route_key, |(provider, _)| provider);
        self.subscription_multipliers.get(provider).copied()
    }

    pub fn keep_free_percent(&self, provider: &str) -> f64 {
        self.keep_free_percent.get(provider).copied().unwrap_or(0.0)
    }
}

#[derive(Debug, Copy, PartialEq, Default, Serialize, Deserialize)]
#[cfg_attr(not(feature = "test-support"), derive(Clone))]
pub struct ModelScores {
    pub elo: f64,
    pub eq: f64,
    pub speed: f64,
}

/// Every clone of a fact clones its scores, so this counts cloned facts, whoever
/// clones them. One count for the whole process, because a request handler runs
/// on another thread than the test that sends the request.
#[cfg(feature = "test-support")]
static FACTS_CLONED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[cfg(feature = "test-support")]
#[allow(clippy::non_canonical_clone_impl)]
impl Clone for ModelScores {
    fn clone(&self) -> Self {
        FACTS_CLONED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        *self
    }
}

/// How many facts were cloned since the last call.
#[cfg(feature = "test-support")]
pub fn take_facts_cloned() -> u64 {
    FACTS_CLONED.swap(0, std::sync::atomic::Ordering::Relaxed)
}

impl ModelScores {
    pub fn get(&self, metric: ModelMetric) -> f64 {
        match metric {
            ModelMetric::Elo => self.elo,
            ModelMetric::Eq => self.eq,
            ModelMetric::Speed => self.speed,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ModelRequirements {
    /// 0..100 task demand.
    pub iq: f64,
    /// 0..100 task demand.
    pub eq: f64,
    // NOTE: no `speed` demand: routing is cost-primary; speed is an always-on
    // tie-break among equal-cost adequate models, not a caller-supplied demand.
}

impl ModelRequirements {
    /// Demand for a metric. Speed has no demand axis (cost-primary), so it reads 0.
    pub fn get(&self, metric: ModelMetric) -> f64 {
        match metric {
            ModelMetric::Elo => self.iq,
            ModelMetric::Eq => self.eq,
            ModelMetric::Speed => 0.0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ModelMetric {
    Elo,
    Eq,
    Speed,
}

impl ModelMetric {
    pub fn as_str(&self) -> &'static str {
        match self {
            ModelMetric::Elo => "elo",
            ModelMetric::Eq => "eq",
            ModelMetric::Speed => "speed",
        }
    }
}

pub const MODEL_METRICS: [ModelMetric; 3] = [ModelMetric::Elo, ModelMetric::Eq, ModelMetric::Speed];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReasoningEffort {
    Low,
    Medium,
    High,
    Xhigh,
    Max,
}

impl ReasoningEffort {
    pub fn as_str(&self) -> &'static str {
        match self {
            ReasoningEffort::Low => "low",
            ReasoningEffort::Medium => "medium",
            ReasoningEffort::High => "high",
            ReasoningEffort::Xhigh => "xhigh",
            ReasoningEffort::Max => "max",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelPromptDefaults {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<ReasoningEffort>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Confidence {
    Curated,
    Unknown,
}

/// Closed score provenance on a catalog row.
///
/// `curated` is a migration or operator seed (`source='seed'` in the store).
/// `override` comes from the settings. `unscored` is a model known to
/// the catalog with no score yet and is not eligible for automatic selection.
/// `operator_grade` and `elo_override` are read-time overlays from Fusiform and
/// live configuration, respectively; they never replace stored curated scores.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScoreProvenance {
    #[default]
    Curated,
    Override,
    OperatorGrade,
    EloOverride,
    Unscored,
}

impl ScoreProvenance {
    pub fn as_str(&self) -> &'static str {
        match self {
            ScoreProvenance::Curated => "curated",
            ScoreProvenance::Override => "override",
            ScoreProvenance::OperatorGrade => "operator_grade",
            ScoreProvenance::EloOverride => "override",
            ScoreProvenance::Unscored => "unscored",
        }
    }

    pub fn is_curated(&self) -> bool {
        matches!(self, ScoreProvenance::Curated)
    }
}

/// Closed lineage vocabulary shared by routing, persona templates, and room seats.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GrandFamily {
    Claude,
    Gpt,
    Gemini,
    Grok,
    Qwen,
    Kimi,
    Glm,
    Deepseek,
    Minimax,
    Mistral,
    Llama,
    Other,
}

impl GrandFamily {
    pub const ALL: [Self; 12] = [
        Self::Claude,
        Self::Gpt,
        Self::Gemini,
        Self::Grok,
        Self::Qwen,
        Self::Kimi,
        Self::Glm,
        Self::Deepseek,
        Self::Minimax,
        Self::Mistral,
        Self::Llama,
        Self::Other,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Gpt => "gpt",
            Self::Gemini => "gemini",
            Self::Grok => "grok",
            Self::Qwen => "qwen",
            Self::Kimi => "kimi",
            Self::Glm => "glm",
            Self::Deepseek => "deepseek",
            Self::Minimax => "minimax",
            Self::Mistral => "mistral",
            Self::Llama => "llama",
            Self::Other => "other",
        }
    }

    pub fn from_wire(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|family| family.as_str() == value)
    }
}

/// Historical store spellings accepted only by the versioned normalization migration.
pub const GRAND_FAMILY_NORMALIZATIONS: [(&str, GrandFamily); 5] = [
    ("anthropic", GrandFamily::Claude),
    ("openai", GrandFamily::Gpt),
    ("openai-gpt", GrandFamily::Gpt),
    ("google-gemini", GrandFamily::Gemini),
    ("xai-grok", GrandFamily::Grok),
];

pub fn normalize_grand_family_id(value: &str) -> Option<GrandFamily> {
    GrandFamily::from_wire(value).or_else(|| {
        GRAND_FAMILY_NORMALIZATIONS
            .into_iter()
            .find_map(|(historical, family)| (historical == value).then_some(family))
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum FamilySource {
    Override,
    Rule,
    Curated,
    #[default]
    Absent,
}

impl FamilySource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Override => "override",
            Self::Rule => "rule",
            Self::Curated => "curated",
            Self::Absent => "absent",
        }
    }

    pub fn from_wire(value: &str) -> Option<Self> {
        match value {
            "override" => Some(Self::Override),
            "rule" => Some(Self::Rule),
            "curated" => Some(Self::Curated),
            "absent" => Some(Self::Absent),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SpeedTwinMode {
    Fast,
    Ultrafast,
    Priority,
    Flex,
    Spot,
}

impl SpeedTwinMode {
    pub fn parse(mode: &str) -> Option<Self> {
        match mode {
            "fast" => Some(Self::Fast),
            "ultrafast" => Some(Self::Ultrafast),
            "priority" => Some(Self::Priority),
            "flex" => Some(Self::Flex),
            "spot" => Some(Self::Spot),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fast => "fast",
            Self::Ultrafast => "ultrafast",
            Self::Priority => "priority",
            Self::Flex => "flex",
            Self::Spot => "spot",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpeedTwin {
    pub mode: SpeedTwinMode,
    pub model_id: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelFact {
    /// Read-time credential billing view; never written over the shared catalog.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub billing_plane: Option<crate::billing::BillingPlane>,
    #[serde(rename = "providerID")]
    pub provider_id: String,
    #[serde(rename = "modelID")]
    pub model_id: String,
    /// Fusiform's allowed login methods. An empty list permits no credential.
    /// Curated rows restrict only themselves. Documented `login_methods` rows
    /// also limit their provider's sign-ins to models carrying that disclosure.
    /// Vault credential metadata must still map the credential
    /// to this catalog provider through `provider_ids` or an unambiguous `serves`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_methods: Option<Vec<String>>,
    /// Whether `auth_methods` came from Fusiform's documented `login_methods`
    /// coverage, rather than a curated row's local credential restriction.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub login_methods_documented: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    /// Fusiform's `model.lineage`, verbatim; absence belongs to `other`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub family: Option<String>,
    pub scores: ModelScores,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<f64>,
    /// Registry completion/output ceiling. `None` leaves send budgets uncapped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u64>,
    /// Coarse 0..6 bucket (display/back-compat); prefer `cost_per_m_tok_out`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_tier: Option<f64>,
    /// Continuous output $/Mtok: the cost objective input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_per_m_tok_out: Option<f64>,
    /// Catalog-served input $/Mtok. Absence is distinct from an explicit zero.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_rate: Option<f64>,
    /// Catalog-served cached-read $/Mtok. Absence is distinct from an explicit zero.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read_rate: Option<f64>,
    /// Catalog-served cache-write $/Mtok. Absence is distinct from an explicit zero.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_rate: Option<f64>,
    /// Optional catalog-served reasoning $/Mtok.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_rate: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_vision: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_tool_use: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_defaults: Option<ModelPromptDefaults>,
    pub confidence: Confidence,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notes: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub speed_multiplier: Option<f64>,
    /// True when `scores.speed` is the fleet median standing in for a route that has
    /// no observation of its own, so a reader of a decision can tell a measured speed
    /// from a placeholder. Never persisted: it is applied at read time beside the
    /// observed-speed overlay and must not survive into a stored fact, or the
    /// placeholder would look like a measurement on the next read.
    #[serde(skip)]
    pub speed_is_fleet_median: bool,
    /// Current operator withdrawal, overlaid from the catalog rather than
    /// persisted in a model row so a later poll can restore the route.
    #[serde(skip)]
    pub decommissioned: bool,
    /// Subscription subsidy multiplier applied at read time (see
    /// [`RoutePricing::subscription_multiplier`]). Divides `cost_per_m_tok_out` to yield the
    /// effective price. `None` (or a non-positive/non-finite value) means "no
    /// subsidy known" and behaves as 1.0; it is never persisted, only overlaid.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscription_multiplier: Option<f64>,
    /// Closed score provenance. Legacy rows and serde-defaulted facts are curated.
    #[serde(default, skip_serializing_if = "ScoreProvenance::is_curated")]
    pub score_provenance: ScoreProvenance,
    /// Read-time EQ provenance: a Fusiform operator grade or a settings override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eq_source: Option<String>,
    /// Fusiform's `model.status` for this route, as models.dev publishes it
    /// (`deprecated`, `beta`, `alpha`), or `None` when no status is stated.
    /// models.dev marks a model OpenCode has withdrawn as `deprecated` rather
    /// than deleting it, so a deprecated route is no longer served upstream.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_status: Option<String>,
    /// Fusiform's `model.type`; absent values retain legacy chat eligibility.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_type: Option<String>,
    /// Fusiform's `model.kind`, reserved for specialist consumers such as classifiers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_kind: Option<String>,
    /// Fusiform's `model.mode_of`: this row names a tier of a same-provider model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode_of: Option<SpeedTwin>,
    /// Whether the catalog marks this model (`model.variant_of`) as an
    /// interruptible or regional variant. A run on it can stop mid-reply or be
    /// processed in another region, so routing uses it only when it is named.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub named_only: bool,
}

/// Catalog kinds served by the `classifier/v1` role.
pub const CLASSIFIER_SERVING_KINDS: &[&str] = &["decision", "classifier"];

/// Reject non-chat engines even when they have chat wire metadata.
/// A classifier can also use its serving kinds when the catalog declares them
/// as `model.type`; specialist `model.kind` rows remain unavailable to chat.
pub fn llm_classification_rejection(fact: &ModelFact, classifier: bool) -> Option<String> {
    if let Some(model_type) = fact.model_type.as_deref().filter(|value| {
        *value != "chat" && !(classifier && CLASSIFIER_SERVING_KINDS.contains(value))
    }) {
        return Some(format!("not_chat_model:{model_type}"));
    }
    if !classifier {
        if let Some(kind) = &fact.model_kind {
            return Some(format!("not_chat_kind:{kind}"));
        }
    }
    None
}

/// The `model.status` value that withdraws a route from routing.
pub const UPSTREAM_STATUS_DEPRECATED: &str = "deprecated";

/// The `model.status` value of a model whose maker has published its price but
/// not opened its API. A plan can already serve it and be valued by that price.
pub const UPSTREAM_STATUS_ANNOUNCED: &str = "announced";

#[derive(Debug, Clone, PartialEq)]
pub struct ModelRoute {
    pub provider_id: String,
    pub model_id: String,
    pub variant: Option<String>,
    /// Exact route identity: `provider/model[/variant]`.
    pub route_key: String,
    /// Shared capacity identity: usually `provider/model`.
    pub capacity_key: String,
    pub fact: ModelFact,
}

/// Return whether a wire value belongs to the closed grand-family vocabulary.
pub fn is_valid_grand_family_id(id: &str) -> bool {
    GrandFamily::from_wire(id).is_some()
}

impl ModelFact {
    /// Whether the upstream catalog marks this route `deprecated`: the provider
    /// no longer serves it, so routing must not offer it. `beta` and `alpha`
    /// are ordinary routable statuses.
    pub fn is_deprecated_upstream(&self) -> bool {
        self.upstream_status.as_deref() == Some(UPSTREAM_STATUS_DEPRECATED)
    }

    /// Fusiform's lineage is used verbatim; an absent lineage belongs to `other`.
    pub fn grand_family_id(&self) -> Option<&str> {
        Some(self.family.as_deref().unwrap_or("other"))
    }

    /// True when the rate source [`ModelFact::basket_rate`] reads states BOTH
    /// the input and the output rate as exactly zero: the route is free. That
    /// source is the billing plane when one is attached, otherwise the fact's
    /// own catalog columns. Fusiform publishes OpenCode's free models this way
    /// (`stated_zero` input and output) and serves no cache-write or reasoning
    /// rate for them.
    pub fn states_free_rates(&self) -> bool {
        match &self.billing_plane {
            Some(plane) => {
                plane.rate("rate.input") == Some(0.0) && plane.rate("rate.output") == Some(0.0)
            }
            None => self.input_rate == Some(0.0) && self.cost_per_m_tok_out == Some(0.0),
        }
    }

    /// True when the same rate source states an input or output price above zero.
    pub fn states_a_price(&self) -> bool {
        let (input, output) = match &self.billing_plane {
            Some(plane) => (plane.rate("rate.input"), plane.rate("rate.output")),
            None => (self.input_rate, self.cost_per_m_tok_out),
        };
        [input, output].into_iter().flatten().any(|rate| rate > 0.0)
    }

    /// The catalog rate ($/Mtok) for one basket dimension. Reasoning tokens fall
    /// back to the output rate, and cache-write tokens to the input rate, when no
    /// separate rate is stated.
    ///
    /// An absent cache-read or reasoning rate is not a free rate, with one
    /// exception: on a route whose input and output are both stated as zero
    /// ([`ModelFact::states_free_rates`]), those dimensions price at zero. A
    /// cached or reasoning token cannot cost more than the free input or output
    /// token it stands in for, so leaving it unknown would only rank a free route
    /// behind priced ones. A rate the plane explicitly marks unpriced stays
    /// unknown even then; only a missing one is filled.
    pub fn basket_rate(&self, dimension: BasketDimension) -> Option<f64> {
        let fills_with_zero = matches!(
            dimension,
            BasketDimension::Reasoning | BasketDimension::CachedRead | BasketDimension::CacheWrite
        );
        if let Some(plane) = &self.billing_plane {
            // Reasoning is part of output unless the plane explicitly states
            // otherwise. An explicit unpriced reasoning rule must not borrow
            // an output price, unlike an absent separate reasoning rate.
            if dimension == BasketDimension::Reasoning
                && !plane.rates.contains_key("rate.reasoning")
            {
                return plane.rate("rate.output");
            }
            if dimension == BasketDimension::CacheWrite
                && !plane.rates.contains_key(dimension.fact_key())
            {
                return plane.rate(BasketDimension::FreshInput.fact_key());
            }
            if fills_with_zero
                && !plane.rates.contains_key(dimension.fact_key())
                && self.states_free_rates()
            {
                return Some(0.0);
            }
            return plane.rate(dimension.fact_key());
        }
        let rate = match dimension {
            BasketDimension::FreshInput => self.input_rate,
            BasketDimension::OutputExcludingReasoning => self.cost_per_m_tok_out,
            BasketDimension::Reasoning => self.reasoning_rate.or(self.cost_per_m_tok_out),
            BasketDimension::CachedRead => self.cache_read_rate,
            BasketDimension::CacheWrite => self.cache_write_rate.or(self.input_rate),
        };
        if rate.is_none() && fills_with_zero && self.states_free_rates() {
            return Some(0.0);
        }
        rate
    }
}

/// One token dimension of a basket price.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BasketDimension {
    FreshInput,
    OutputExcludingReasoning,
    Reasoning,
    CachedRead,
    CacheWrite,
}

impl BasketDimension {
    pub const ALL: [BasketDimension; 5] = [
        BasketDimension::FreshInput,
        BasketDimension::OutputExcludingReasoning,
        BasketDimension::Reasoning,
        BasketDimension::CachedRead,
        BasketDimension::CacheWrite,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            BasketDimension::FreshInput => "fresh_input",
            BasketDimension::OutputExcludingReasoning => "output",
            BasketDimension::Reasoning => "reasoning",
            BasketDimension::CachedRead => "cached_read",
            BasketDimension::CacheWrite => "cache_write",
        }
    }

    /// The rate field a reader would look for when this dimension is unpriced.
    pub fn fact_key(self) -> &'static str {
        match self {
            Self::FreshInput => "rate.input",
            Self::OutputExcludingReasoning => "rate.output",
            Self::Reasoning => "rate.reasoning",
            Self::CachedRead => "rate.cache_read",
            Self::CacheWrite => "rate.cache_write",
        }
    }
}

/// Derive the canonical provider key from a routing key.
///
/// Routing keys have the grammar `provider/model[/variant]`. Provider-wide
/// state deliberately uses only the first component, so this helper is the
/// single parser used by recording, persistence, route insertion, diagnostics,
/// and tests. The returned key is trimmed but otherwise preserves the provider
/// vocabulary used by the catalog.
pub fn derive_provider_key(key: &str) -> Option<&str> {
    let provider = key.trim().split('/').next()?.trim();
    (!provider.is_empty()).then_some(provider)
}

/// Exact route identity. Variants are distinct routes.
pub fn make_route_key(provider_id: &str, model_id: &str, variant: Option<&str>) -> String {
    match variant {
        Some(variant) => [provider_id, model_id, variant].join("/"),
        None => make_capacity_key(provider_id, model_id),
    }
}

/// Shared provider/model capacity identity. Variants collapse to one capacity.
pub fn make_capacity_key(provider_id: &str, model_id: &str) -> String {
    [provider_id, model_id].join("/")
}

/// The two keys of a [`ModelRoute`], for callers that need nothing else of it.
/// [`fact_to_route`] also copies the whole fact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteKeys {
    pub route_key: String,
    pub capacity_key: String,
}

pub fn fact_route_keys(fact: &ModelFact) -> RouteKeys {
    RouteKeys {
        route_key: fact_route_key(fact),
        capacity_key: make_capacity_key(&fact.provider_id, &fact.model_id),
    }
}

pub fn fact_route_key(fact: &ModelFact) -> String {
    make_route_key(&fact.provider_id, &fact.model_id, fact.variant.as_deref())
}

#[cfg(test)]
thread_local! {
    pub(crate) static FACT_TO_ROUTE_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub fn fact_to_route(fact: &ModelFact) -> ModelRoute {
    #[cfg(test)]
    FACT_TO_ROUTE_CALLS.with(|count| count.set(count.get() + 1));
    ModelRoute {
        provider_id: fact.provider_id.clone(),
        model_id: fact.model_id.clone(),
        variant: fact.variant.clone(),
        route_key: make_route_key(&fact.provider_id, &fact.model_id, fact.variant.as_deref()),
        capacity_key: make_capacity_key(&fact.provider_id, &fact.model_id),
        fact: fact.clone(),
    }
}

#[cfg(test)]
mod pricing_tests {
    use super::*;

    #[test]
    fn subscription_multiplier_uses_only_the_provider_key() {
        let pricing = RoutePricing {
            subscription_multipliers: HashMap::from([
                ("openai".into(), 18.7),
                ("openai/gpt-6.1-sol".into(), 2.0),
                ("openai/gpt-6-astra/high".into(), 3.0),
                ("meta/muse-spark-1.3-contributor".into(), 6.0),
            ]),
            ..RoutePricing::default()
        };
        assert_eq!(pricing.subscription_multiplier("openai"), Some(18.7));
        assert_eq!(
            pricing.subscription_multiplier("openai/gpt-6.1-sol"),
            Some(18.7)
        );
        assert_eq!(
            pricing.subscription_multiplier("openai/gpt-6-astra/high"),
            Some(18.7)
        );
        assert_eq!(
            pricing.subscription_multiplier("meta/muse-spark-1.3-contributor"),
            None
        );
    }
}

#[cfg(test)]
mod grand_family_tests {
    use super::*;

    #[test]
    fn grand_family_vocabulary_accepts_only_closed_wire_ids() {
        for id in [
            "claude", "gpt", "gemini", "grok", "qwen", "kimi", "glm", "deepseek", "minimax",
            "mistral", "llama", "other",
        ] {
            assert!(is_valid_grand_family_id(id), "{id} should be canonical");
        }
        for id in ["", "GPT", "openai-gpt", "anthropic", "xai-grok", "a/b"] {
            assert!(!is_valid_grand_family_id(id), "{id} should be rejected");
        }
    }

    /// The names contradict the families on purpose: nothing may read a family
    /// from a name.
    #[test]
    fn a_grand_family_is_data_and_never_inferred_from_a_name() {
        let family = |model: &str, family: Option<&str>| {
            let fact = ModelFact {
                model_id: model.into(),
                family: family.map(str::to_owned),
                ..crate::model_facts_seed::model_facts_seed()[0].clone()
            };
            fact.grand_family_id().map(str::to_owned)
        };
        assert_eq!(family("gpt-9", None).as_deref(), Some("other"));
        assert_eq!(
            family("gpt-clone", Some("deepseek")).as_deref(),
            Some("deepseek")
        );
        // A family that the catalog states is never silently changed or dropped.
        assert_eq!(
            family("m1", Some("Not Canonical")).as_deref(),
            Some("Not Canonical")
        );
    }

    #[test]
    fn seed_family_vocabulary_is_canonical() {
        for fact in crate::model_facts_seed::model_facts_seed() {
            if let Some(family) = &fact.family {
                assert!(
                    is_valid_grand_family_id(family),
                    "seed family `{family}` for {}/{} is not canonical",
                    fact.provider_id,
                    fact.model_id
                );
            }
        }
    }
}
