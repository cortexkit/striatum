//! until this consumer is live, a model swap in opencode.jsonc silently strips phone attachments for that session until someone upserts a model_facts row (script/upsert-model-fact.ts); the next occurrence is NOT a phone bug.
//!
//! Fusiform supplies existence, rates, limits, capabilities, and operator-graded
//! Elo/EQ. Routing policy and stored placements remain operator-owned. The fact merge boundary is fenced by
//! [`FusiformFactUpdate`], which cannot represent scores, variants, exclusions,
//! speed multipliers, prompt defaults, aliases, or lifecycle dates.
//!
//! | field group | default authority | operator override |
//! | --- | --- | --- |
//! | vision, tool use, context/output limits, rates/output tier | Fusiform | an explicit override of that same field wins |
//! | published reasoning efforts (`capability.reasoning_options`) | Fusiform | none; an explicit pin must name one of them |
//! | Elo, EQ | operator | live Elo overrides win, then Fusiform operator grades, then stored placements |
//! | speed, variants, exclusions, multipliers, prompt defaults | operator | always retained; Fusiform cannot represent them |
//!
//! Wire decoding is isolated here and pinned to the producer-real fixture copied
//! from `fusiform/crates/fusiform-module/fixtures/served-payloads.json` at Fusiform
//! commit `9591c73`; no other module should depend on these private wire structs.
//! `catalog-paged.json` pins the paged request and response from the same producer
//! fixture at Fusiform `245826d`.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fmt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use striatum_core::time_windows::{active_multiplier, decode_time_windows, TimeWindowSchedule};
use striatum_core::{make_capacity_key, BillingPlane, BillingRate, RouteStateStore as _};
use striatum_store::{FusiformCatalogCursor, FusiformFactUpdate, SqliteRouteStateStore};

use crate::shared::Shared;

#[cfg(test)]
pub(crate) mod allocation_tests;
#[cfg(test)]
pub(crate) mod combined_mode_band_tests;
mod consumer;
pub(crate) mod credit_billing;
mod decode;
#[cfg(test)]
mod document_budget_tests;
pub(crate) mod efforts;
#[cfg(test)]
pub(crate) mod fireworks_service_levels_tests;
#[cfg(all(test, feature = "heap-measure"))]
mod holder_heap_tests;
#[cfg(test)]
pub(crate) mod media_batch2_tests;
mod media_grades;
#[cfg(test)]
pub(crate) mod media_wave_tests;
#[cfg(test)]
mod persistent_reasoning_tests;
mod plan_concurrency;
mod rate_map;
mod rates;
mod refresh;
pub(crate) mod retirements;
mod speed_twins;
#[cfg(test)]
#[path = "fusiform_catalog/catalog_tests.rs"]
mod tests;
#[cfg(test)]
mod time_windows_tests;
mod variant_marks;

#[cfg(test)]
use consumer::decode_catalog_status;
pub(crate) use consumer::read_status_trust;
pub use consumer::FusiformCatalogConsumer;
use consumer::{CatalogStatusReply, CatalogWire};
#[cfg(test)]
pub(crate) use media_grades::{count_calls, inherit_calls};
pub(crate) use plan_concurrency::PlanConcurrencyCatalog;
use rates::{
    cost_tier, decoded_rate, entry_rates, model_rates, AudioInputPrice, CatalogRate, MediaRates,
    ModelRates, TokenRateLists,
};
pub(crate) use rates::{MediaRate, RateQuantityKind};
pub(crate) use refresh::ImportCoverage;

pub const RETRY_INTERVAL: Duration = Duration::from_secs(3);

#[cfg(test)]
pub(crate) const CONTEXT_OVERRIDE_GOLDEN: &[u8] =
    include_bytes!("../fixtures/served-payloads-6f4418dc.json");

#[derive(Debug)]
pub enum FusiformCatalogError {
    Message(String),
    Json(serde_json::Error),
    Refused { code: String, message: String },
}

impl fmt::Display for FusiformCatalogError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Message(message) => formatter.write_str(message),
            Self::Json(error) => write!(formatter, "{error}"),
            Self::Refused { code, message } => write!(formatter, "{code}: {message}"),
        }
    }
}

impl std::error::Error for FusiformCatalogError {}

/// Model Catalog's refusal code while its catalog is withdrawn.
const WITHDRAWN: &str = fusiform_protocol::CODE_CATALOG_WITHDRAWN;

impl FusiformCatalogError {
    fn is_withdrawn(&self) -> bool {
        matches!(self, Self::Refused { code, .. } if code == WITHDRAWN)
    }
}

fn withdrawn() -> FusiformCatalogError {
    FusiformCatalogError::Refused {
        code: WITHDRAWN.into(),
        message: "Model Catalog's catalog is withdrawn".into(),
    }
}

/// Check once more, just before publishing, that data read under `id` still
/// belongs to the current catalog.
fn confirm(
    trust: &crate::catalog_trust::CatalogTrust,
    id: Option<&str>,
) -> Result<(), FusiformCatalogError> {
    use fusiform_protocol::CatalogUse;
    match trust.confirm(id) {
        CatalogUse::Current => Ok(()),
        CatalogUse::Refresh => Err(error("the catalog's trust changed while it was being read")),
        CatalogUse::Withdrawn => Err(withdrawn()),
    }
}

/// Take a status reply's trust record, and stop the cycle if the catalog may
/// not be read.
async fn check_status_trust(
    credentials: Option<&crate::broca_credentials::SharedBrocaCredentials>,
    status: &CatalogStatusReply,
) -> Result<(), FusiformCatalogError> {
    let Some(credentials) = credentials else {
        return Ok(());
    };
    let trust = Arc::clone(
        &credentials
            .lock()
            .map_err(|_| error("credential cache poisoned"))?
            .catalog_trust,
    );
    let record = status.trust.clone();
    let still_withdrawn = trust
        .blocking(move |trust| {
            trust.note_status(record);
            trust.still_withdrawn()
        })
        .await;
    if crate::catalog_trust::status_withdrawn(status.trust.as_ref()) || still_withdrawn {
        return Err(withdrawn());
    }
    Ok(())
}

fn mixed_trust() -> FusiformCatalogError {
    error("Fusiform replies of one refresh belong to different catalogs")
}

fn error(message: impl Into<String>) -> FusiformCatalogError {
    FusiformCatalogError::Message(message.into())
}

#[cfg(test)]
#[derive(Debug, Clone, Deserialize)]
struct CatalogGetReply {
    catalog_version: i64,
    /// Kept undecoded here: each entry is decoded on its own in
    /// `decode_catalog_get`, so one unreadable entry cannot reject the others.
    models: BTreeMap<String, Value>,
    resolved_at_ms: i64,
    #[serde(default)]
    curated: Vec<CatalogCuratedModel>,
    #[serde(default)]
    login_methods: Vec<CatalogCuratedModel>,
    #[serde(default)]
    quality_scores: Option<QualityScores>,
    #[serde(default)]
    time_windows: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
struct QualityScores {
    graded_by: String,
    graded_at_ms: i64,
}

/// Keep disclosures with their model pages until the entire read is assembled.
/// Only then can decoding and catalog application publish a coherent snapshot.
#[cfg(test)]
#[derive(Debug, Deserialize, Serialize)]
struct CatalogPage {
    source: String,
    catalog_version: i64,
    resolved_at_ms: i64,
    models: BTreeMap<String, Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    withheld: Vec<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    uncertain: Vec<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    curated: Vec<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    login_methods: Vec<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    aliased: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    quality_scores: Option<QualityScores>,
}

#[cfg(test)]
impl CatalogPage {
    fn append(&mut self, mut page: Self) -> Result<(), FusiformCatalogError> {
        if self.source != page.source
            || self.catalog_version != page.catalog_version
            || self.resolved_at_ms != page.resolved_at_ms
            || matches!((&self.quality_scores, &page.quality_scores),
                (Some(first), Some(next)) if first.graded_by != next.graded_by)
        {
            return Err(error("Fusiform catalog page identity changed during read"));
        }
        if page.models.keys().any(|key| self.models.contains_key(key)) {
            return Err(error("Fusiform catalog pages repeated a model"));
        }
        match (&mut self.quality_scores, page.quality_scores.take()) {
            (Some(first), Some(next)) => {
                first.graded_at_ms = first.graded_at_ms.max(next.graded_at_ms);
            }
            (scores @ None, Some(next)) => *scores = Some(next),
            _ => {}
        }
        self.models.append(&mut page.models);
        self.withheld.append(&mut page.withheld);
        self.uncertain.append(&mut page.uncertain);
        self.curated.append(&mut page.curated);
        self.login_methods.append(&mut page.login_methods);
        self.aliased.append(&mut page.aliased);
        self.next_page_token = page.next_page_token;
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize)]
struct CatalogCuratedModel {
    model: String,
    auth_methods: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct CatalogModelFacts {
    #[serde(rename = "existence")]
    existence: String,
    #[serde(rename = "capability.attachment")]
    attachment: Option<bool>,
    #[serde(rename = "capability.input_modalities")]
    input_modalities: Option<Vec<String>>,
    #[serde(rename = "capability.tool_call")]
    tool_call: Option<bool>,
    #[serde(rename = "limit.context")]
    context: Option<u64>,
    #[serde(rename = "limit.output")]
    output: Option<u64>,
    #[serde(rename = "rate.input")]
    input_rate: Option<CatalogRate>,
    #[serde(rename = "rate.cache_read")]
    cache_read_rate: Option<CatalogRate>,
    #[serde(rename = "rate.cache_write")]
    cache_write_rate: Option<CatalogRate>,
    #[serde(rename = "rate.output")]
    output_rate: Option<CatalogRate>,
    #[serde(rename = "rate.reasoning")]
    reasoning_rate: Option<CatalogRate>,
    /// Outer `None`: the key was not served. Inner `None`: served as `null`.
    #[serde(
        rename = "capability.reasoning_options",
        default,
        deserialize_with = "served_value"
    )]
    reasoning_options: Option<Option<Vec<Value>>>,
    /// models.dev's `canonical_model_id`, passed through by Fusiform: routes
    /// with the same value serve the same weights. `null` and an unserved key
    /// both mean the upstream states no identity.
    #[serde(rename = "model.canonical_id", default)]
    canonical_id: Option<String>,
    /// models.dev's model status (`deprecated`, `beta`, `alpha`), passed
    /// through by Fusiform. `null` and an unserved key both mean no status.
    #[serde(rename = "model.status", default)]
    status: Option<String>,
    #[serde(rename = "model.lineage", default)]
    lineage: Option<String>,
    #[serde(rename = "model.type", default)]
    model_type: Option<String>,
    #[serde(rename = "model.kind", default)]
    model_kind: Option<String>,
}

fn served_value<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

/// The effort values Broca will admit for a model: the `values` of every
/// `{"type": "effort"}` reasoning option, in first-seen order. Toggle and
/// token-budget options carry no named variant. `None` when the catalog did
/// not serve `capability.reasoning_options` at all.
fn published_efforts(options: &Option<Option<Vec<Value>>>) -> Option<Vec<String>> {
    let options = options.as_ref()?;
    let mut efforts: Vec<String> = Vec::new();
    for option in options.iter().flatten() {
        if option.get("type").and_then(Value::as_str) != Some("effort") {
            continue;
        }
        for value in option
            .get("values")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            if !efforts.iter().any(|known| known == value) {
                efforts.push(value.to_string());
            }
        }
    }
    Some(efforts)
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CatalogSnapshot {
    cursor: FusiformCatalogCursor,
    facts: Vec<FusiformFactUpdate>,
    model_index: HashMap<String, usize>,
    rates: Shared<BTreeMap<String, Arc<ModelRates>>>,
    pub(crate) wire_apis: Shared<BTreeMap<String, String>>,
    /// Rows serving an endpoint in `wire.api`, distinct from `wire_apis`' wire families.
    pub(crate) wire_api_models: Shared<BTreeSet<String>>,
    pub(crate) model_kinds: BTreeMap<String, String>,
    input_modalities: BTreeMap<String, Arc<Vec<String>>>,
    /// Only rows that price or measure input audio.
    audio_input_prices: BTreeMap<String, AudioInputPrice>,
    /// Only rows with a grade.
    media_grades: BTreeMap<String, MediaGrade>,
    local_grades: media_grades::LocalGrades,
    media_rates: BTreeMap<String, Arc<MediaRates>>,
    media_choice_facts: BTreeMap<String, Arc<MediaChoiceFacts>>,
    media_output_facts: BTreeMap<String, MediaOutputFacts>,
    /// Display names, for screens that list models.
    names: BTreeMap<String, String>,
    quality_scores: Option<QualityScores>,
    grades: BTreeMap<String, striatum_store::OperatorQuality>,
    decommissioned: BTreeMap<String, String>,
    /// `(provider_id, model_id)` of entries served under a well-formed
    /// `provider/model` key whose facts could not be decoded. Applying the
    /// snapshot leaves their stored rows and cached base rates as they were:
    /// an entry this consumer cannot read is not evidence the model is gone.
    retained: BTreeSet<(String, String)>,
    /// Every time-of-day price schedule the whole-catalog read served.
    time_windows: Vec<TimeWindowSchedule>,
}

impl CatalogSnapshot {
    pub(crate) fn marks_deprecated(&self, provider: &str, model: &str) -> bool {
        self.facts.iter().any(|fact| {
            fact.provider_id == provider
                && fact.model_id == model
                && fact.upstream_status.as_deref()
                    == Some(striatum_core::model_facts::UPSTREAM_STATUS_DEPRECATED)
        })
    }
}

/// Choices publish catalog values even when the selector does not read them.
#[derive(Debug, PartialEq)]
pub(crate) struct MediaChoiceFacts {
    pub(crate) name: Option<String>,
    pub(crate) prices: JsonObject,
    pub(crate) facts: JsonObject,
}

/// A JSON object kept as its text. A media row's prices are small nested
/// objects, and as trees the few thousand rows took tens of megabytes; the only
/// reader copies them into its reply. The text reads back to the same tree:
/// keys are sorted either way and numbers round-trip exactly.
#[derive(Debug)]
pub(crate) struct JsonObject(Box<serde_json::value::RawValue>);

impl JsonObject {
    pub(crate) fn new(object: &serde_json::Map<String, Value>) -> Self {
        Self(serde_json::value::to_raw_value(object).expect("a JSON object always has a text"))
    }
}

impl PartialEq for JsonObject {
    fn eq(&self, other: &Self) -> bool {
        self.0.get() == other.0.get()
    }
}

impl Serialize for JsonObject {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

fn model_name(entry: &Value) -> Option<String> {
    let name = entry.get("model.name").and_then(Value::as_str)?;
    (!name.trim().is_empty()).then(|| name.to_owned())
}

impl MediaChoiceFacts {
    fn decode(entry: &Value, kind: Option<&str>) -> Option<Arc<Self>> {
        if !matches!(
            kind,
            Some("image" | "video" | "speech" | "transcription" | "music")
        ) {
            return None;
        }
        let mut prices = serde_json::Map::new();
        let mut facts = serde_json::Map::new();
        for (key, value) in entry.as_object().into_iter().flatten() {
            if key.starts_with("rate.") {
                prices.insert(key.clone(), value.clone());
            } else if key.starts_with("limit.") || key.starts_with("capability.") {
                facts.insert(key.clone(), value.clone());
            }
        }
        Some(Arc::new(Self {
            name: entry
                .get("model.name")
                .and_then(Value::as_str)
                .map(str::to_owned),
            prices: JsonObject::new(&prices),
            facts: JsonObject::new(&facts),
        }))
    }
}

/// Video output limits are independent of an engine's input-duration limit.
/// Keep missing or malformed fields unknown rather than inventing support.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct MediaOutputFacts {
    pub max_output_duration_ms: Option<u64>,
    pub aspect_ratios: Option<Vec<String>>,
    pub audio: Option<bool>,
}

impl MediaOutputFacts {
    fn decode(route: &str, entry: &Value) -> Option<Self> {
        let is_video = match entry.get("model.type").and_then(Value::as_str) {
            Some("video") => true,
            Some("image") => false,
            _ => return None,
        };
        fn field<T: serde::de::DeserializeOwned>(
            route: &str,
            entry: &Value,
            key: &str,
        ) -> Option<T> {
            let value = entry.get(key)?;
            match serde_json::from_value(value.clone()) {
                Ok(value) => Some(value),
                Err(_) => {
                    // Catalog refreshes can repeat the same malformed field.
                    // Name each route and field once, not on every selection.
                    static REPORTED: std::sync::OnceLock<Mutex<BTreeSet<String>>> =
                        std::sync::OnceLock::new();
                    if let Ok(mut reported) = REPORTED.get_or_init(Default::default).lock() {
                        if reported.insert(format!("{route}:{key}")) {
                            eprintln!("[striatum] warning: media catalog {route} has invalid {key}; the fact remains unknown");
                        }
                    }
                    None
                }
            }
        }
        Some(Self {
            max_output_duration_ms: if is_video {
                field(route, entry, "limit.output_duration_ms")
            } else {
                None
            },
            aspect_ratios: field(route, entry, "capability.aspect_ratios"),
            audio: if is_video {
                field(route, entry, "capability.output_audio")
            } else {
                None
            },
        })
    }
}

impl CatalogSnapshot {
    pub(crate) fn media_choice_facts(&self, route: &str) -> Option<&MediaChoiceFacts> {
        self.media_choice_facts.get(route).map(Arc::as_ref)
    }

    /// The display name of a `provider/model`, when the catalog states one.
    pub(crate) fn model_name(&self, route: &str) -> Option<&str> {
        self.names.get(route).map(String::as_str)
    }

    pub(crate) fn speed_twin_ids(&self) -> impl Iterator<Item = (&str, &str)> {
        self.facts
            .iter()
            .filter(|fact| fact.mode_of.is_some())
            .map(|fact| (fact.provider_id.as_str(), fact.model_id.as_str()))
    }

    /// Models the catalog marks as interruptible or regional variants.
    pub(crate) fn named_only_ids(&self) -> impl Iterator<Item = (&str, &str)> {
        self.facts
            .iter()
            .filter(|fact| fact.named_only)
            .map(|fact| (fact.provider_id.as_str(), fact.model_id.as_str()))
    }

    pub(crate) fn media_output_facts(&self, route: &str) -> Option<&MediaOutputFacts> {
        self.media_output_facts.get(route)
    }

    pub(crate) fn input_modalities(&self, route: &str) -> Option<&[String]> {
        self.input_modalities
            .get(route)
            .map(|modalities| modalities.as_slice())
    }

    /// A row can carry independent grades for several media tasks.
    pub(crate) fn media_grade(&self, kind: &str, route: &str) -> Option<f64> {
        self.media_grades
            .get(route)?
            .get(if kind == "search" {
                "search"
            } else {
                media_grades::grade_kind(kind)?
            })
            .copied()
    }

    /// Keys retain the catalog's `rate.` prefix so no rate can disappear when
    /// deciding whether every incurred charge can be measured.
    #[allow(
        dead_code,
        reason = "Media facts must not alter legacy engine selection."
    )]
    pub(crate) fn media_rates(&self, route: &str) -> Option<&BTreeMap<String, MediaRate>> {
        self.media_rates.get(route).map(Arc::as_ref)
    }

    pub(crate) fn is_decommissioned(&self, route: &str) -> bool {
        self.decommissioned.contains_key(route)
    }
    pub(crate) fn engine_cost(
        &self,
        request: &cortexkit_role_routing::select_engine::SelectEngineRequest,
        provider: &str,
        model: &str,
    ) -> Option<f64> {
        use cortexkit_role_routing::select_engine::Kind;
        if !matches!(request.kind, Kind::Transcribe | Kind::StreamTranscribe) {
            return None;
        }
        let seconds = request.requirements.duration_ms? as f64 / 1000.0;
        let price = self
            .audio_input_prices
            .get(&make_capacity_key(provider, model))?;
        // Transcript length belongs to the speech, not the model. Output-token
        // prices therefore do not enter the transcription ranking estimate.
        let cost = if let Some((amount, per)) = price.per_second {
            amount * seconds / per as f64
        } else {
            seconds * price.tokens_per_second? * price.per_million_tokens? / 1_000_000.0
        };
        cost.is_finite().then_some(cost)
    }
    pub(crate) fn input_price(&self, model: &str) -> Option<f64> {
        self.model(model).and_then(|fact| fact.input_rate)
    }

    /// The Standard input price stated for a request with this many input tokens:
    /// many models cost more above a prompt size. The price in an answer can be
    /// higher, because it also depends on the service level and on the login.
    pub(crate) fn input_price_at(&self, model: &str, input_tokens: u64) -> Option<f64> {
        let (provider, _) = model.split_once('/')?;
        let stated = BillingPlane {
            provider_id: provider.into(),
            auth_method: "any".into(),
            kind: "catalog".into(),
            selection_reason: "input price check".into(),
            rates: self.stated_rates(model),
        };
        striatum_core::price_rates::plane_rate(&stated, "rate.input", None, input_tokens as f64)
    }

    /// The rates stated for a model, whichever login serves it.
    pub(crate) fn stated_rates(&self, model: &str) -> BTreeMap<String, BillingRate> {
        self.rates
            .get(model)
            .map(|rates| rates.rates.to_map())
            .unwrap_or_default()
    }

    pub(crate) fn model(&self, model: &str) -> Option<&FusiformFactUpdate> {
        #[cfg(test)]
        allocation_tests::MODEL_LOOKUP_PROBES.with(|count| count.set(count.get() + 1));
        self.model_index.get(model).map(|&index| &self.facts[index])
    }

    pub(crate) fn version(&self) -> i64 {
        self.cursor.catalog_version
    }

    pub(crate) fn trust_id(&self) -> Option<&str> {
        self.cursor.trust_id.as_deref()
    }

    #[cfg(test)]
    pub(crate) fn with_trust_id(mut self, id: Option<&str>) -> Self {
        self.cursor.trust_id = id.map(str::to_owned);
        self
    }

    /// Keep the provider index tied to the version of the catalog that supplied it.
    pub(crate) fn provider_index(&self) -> (i64, BTreeSet<String>) {
        let providers = self
            .facts
            .iter()
            .map(|row| row.provider_id.clone())
            .chain(self.retained.iter().map(|(provider, _)| provider.clone()))
            .collect();
        (self.cursor.catalog_version, providers)
    }

    /// The decoded rows and cursor, for tests outside this module that apply a
    /// snapshot to a store directly.
    #[cfg(test)]
    pub(crate) fn parts(&self) -> (&[FusiformFactUpdate], FusiformCatalogCursor) {
        (&self.facts, self.cursor.clone())
    }
}

type MediaGrade = BTreeMap<String, f64>;

#[derive(Debug, Clone, PartialEq, Deserialize)]
struct PlaneDescriptor {
    provider_id: String,
    auth_method: String,
    kind: String,
    source_ref: Option<String>,
    review_by_ms: Option<i64>,
}

impl PlaneDescriptor {
    fn is_subscription(&self) -> bool {
        self.kind == "quota_proxy"
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
struct BillingRule {
    model: String,
    fact_key: String,
    state: String,
    as_class: Option<String>,
    source_ref: String,
    established_by: String,
    established_at_ms: i64,
    review_by_ms: i64,
}

#[derive(Debug, Clone, PartialEq)]
struct PlanePage {
    plane: PlaneDescriptor,
    trust_id: Option<String>,
    rates: Shared<BTreeMap<String, Arc<ModelRates>>>,
    token_limits: BTreeMap<String, PlaneTokenLimits>,
    wire_apis: BTreeMap<String, String>,
    wire_api_models: BTreeSet<String>,
    billing_rules: Vec<BillingRule>,
    time_windows: Vec<TimeWindowSchedule>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PlaneTokenLimits {
    pub context: Option<u64>,
    pub output: Option<u64>,
}

#[derive(Debug, Clone, PartialEq)]
enum PlaneReply {
    Served(PlanePage),
    Refused { code: String, message: String },
}

fn wire_families(models: &Value) -> BTreeMap<String, String> {
    models
        .as_object()
        .into_iter()
        .flatten()
        .filter_map(|(model, entry)| {
            Some((
                model.clone(),
                entry.get("wire.family")?.as_str()?.to_owned(),
            ))
        })
        .collect()
}

fn row_serves_wire_api(entry: &Value) -> bool {
    entry.get("wire.api").is_some_and(|fact| {
        fact.get("value")
            .unwrap_or(fact)
            .as_str()
            .is_some_and(|endpoint| !endpoint.trim().is_empty())
    })
}

/// The rules behind a page's rates. A rule that can't be read is left out and
/// logged once: the rate it explains is stated in the model's own row, and
/// refusing the page would end the whole catalog refresh.
fn decode_billing_rules(rules: Option<&Value>) -> Vec<BillingRule> {
    let Some(rules) = rules else {
        return Vec::new();
    };
    let Some(rules) = rules.as_array() else {
        rates::report_once("[striatum] fusiform served billing_rules that aren't a list".into());
        return Vec::new();
    };
    rules
        .iter()
        .filter_map(|rule| {
            BillingRule::deserialize(rule)
                .map_err(|reason| {
                    let model = rule["model"].as_str().unwrap_or("an unnamed model");
                    rates::report_once(format!(
                        "[striatum] fusiform served an unreadable billing rule for {model} \
                         ({reason}); the rule is ignored"
                    ));
                })
                .ok()
        })
        .collect()
}

fn decode_plane_get(bytes: &[u8]) -> Result<PlaneReply, FusiformCatalogError> {
    let value = unwrap_tool_result(bytes)?;
    let refusal = value.get("error").unwrap_or(&value);
    if let Some(code) = refusal.get("code").and_then(Value::as_str) {
        return Ok(PlaneReply::Refused {
            code: code.to_string(),
            message: refusal
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
        });
    }
    let models = &value["models"];
    Ok(PlaneReply::Served(PlanePage {
        plane: serde_json::from_value(value["plane"].clone())
            .map_err(FusiformCatalogError::Json)?,
        trust_id: crate::catalog_trust::reply_id(&value).map(str::to_owned),
        rates: model_rates(models)?,
        // The row already contains the resolved fact; fact_overrides only
        // explains where that value came from.
        token_limits: models
            .as_object()
            .into_iter()
            .flatten()
            .map(|(model, row)| {
                (
                    model.clone(),
                    PlaneTokenLimits {
                        context: row["limit.context"].as_u64(),
                        output: row["limit.output"].as_u64(),
                    },
                )
            })
            .collect(),
        wire_apis: wire_families(models),
        wire_api_models: models
            .as_object()
            .into_iter()
            .flatten()
            .filter(|(_, entry)| row_serves_wire_api(entry))
            .map(|(model, _)| model.clone())
            .collect(),
        billing_rules: decode_billing_rules(value.get("billing_rules")),
        time_windows: decode_time_windows(value.get("time_windows")),
    }))
}

/// The plane catalog's base rates once `snapshot` is applied: the snapshot's
/// own rates, plus the previous rates of every entry it could not read, so an
/// unreadable entry keeps its prices instead of losing them.
fn base_rates_after(
    prior: Shared<BTreeMap<String, Arc<ModelRates>>>,
    snapshot: &CatalogSnapshot,
) -> Shared<BTreeMap<String, Arc<ModelRates>>> {
    let mut base = snapshot.rates.clone();
    for (provider_id, model_id) in &snapshot.retained {
        let served_key = make_capacity_key(provider_id, model_id);
        if let Some(rates) = prior.get(&served_key) {
            base.insert(served_key, Arc::clone(rates));
        }
    }
    base
}

/// Schedules grouped by the provider each one names.
fn schedules_by_provider(
    schedules: &[TimeWindowSchedule],
) -> BTreeMap<String, Arc<Vec<TimeWindowSchedule>>> {
    let mut grouped: BTreeMap<String, Vec<TimeWindowSchedule>> = BTreeMap::new();
    for schedule in schedules {
        grouped
            .entry(schedule.provider.clone())
            .or_default()
            .push(schedule.clone());
    }
    grouped
        .into_iter()
        .map(|(provider, schedules)| (provider, Arc::new(schedules)))
        .collect()
}

/// The time-of-day price schedules that may cover one catalog route, with the
/// catalog provider and model they are evaluated for. An aliased provider's
/// route carries its target provider here, because the schedules are served
/// under the provider whose rates it borrows.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct RouteTimeWindows {
    provider: String,
    model: String,
    schedules: Arc<Vec<TimeWindowSchedule>>,
}

impl RouteTimeWindows {
    /// The multiplier on the route's base rates at `at_ms`; `None` when no
    /// schedule is active then and the base rates apply unchanged.
    pub(crate) fn multiplier_at(&self, at_ms: i64) -> Option<f64> {
        active_multiplier(self.schedules.iter(), &self.provider, &self.model, at_ms)
    }

    /// Only windows that actually price this route contribute to its choice.
    /// Equal multipliers may overlap; their names form an order-independent set.
    pub(crate) fn effective_windows_at(&self, at_ms: i64) -> (Option<f64>, BTreeSet<&str>) {
        let multiplier = self.multiplier_at(at_ms);
        let windows = self
            .schedules
            .iter()
            .filter_map(|schedule| {
                (schedule.covers(&self.provider, &self.model)
                    && schedule.is_active_at(at_ms)
                    && schedule
                        .multiplier
                        .value()
                        .is_some_and(|value| Some(value) == multiplier))
                .then_some(schedule.window.as_str())
            })
            .collect();
        (multiplier, windows)
    }

    /// The earliest instant at which a covering schedule could change the
    /// quote. A cheaper overlapping window can cause a conservative recheck.
    pub(crate) fn next_boundary(&self, at_ms: i64) -> Option<i64> {
        use striatum_core::time_windows::utc_weekday_and_minute;
        const DAY: i64 = 86_400_000;
        const MINUTE: i64 = 60_000;
        let day_start = at_ms - at_ms.rem_euclid(DAY);
        let mut next = None;
        let mut consider = |boundary: i64| {
            if boundary > at_ms && next.is_none_or(|next| boundary < next) {
                next = Some(boundary);
            }
        };
        for schedule in self.schedules.iter().filter(|schedule| {
            schedule.timezone == "UTC"
                && schedule.multiplier.value().is_some()
                && schedule.covers(&self.provider, &self.model)
                && schedule.until_ms.is_none_or(|until| at_ms < until)
        }) {
            if schedule.established_at_ms > at_ms {
                consider(schedule.established_at_ms);
                continue;
            }
            if let Some(until) = schedule.until_ms {
                consider(until);
            }
            for exception in &schedule.exceptions {
                consider(exception.from_ms);
                consider(exception.until_ms);
            }
            for day in 0..=7 {
                let start = day_start.saturating_add(day * DAY);
                let (weekday, _) = utc_weekday_and_minute(start);
                for span in schedule
                    .spans
                    .iter()
                    .filter(|span| span.weekdays.contains(&weekday))
                {
                    for minute in [span.start_minute, span.end_minute] {
                        consider(start.saturating_add(i64::from(minute) * MINUTE));
                    }
                }
            }
        }
        next
    }
}

/// Published atomically by the catalog poller, read without I/O by selection.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct PlaneCatalog {
    version: Option<i64>,
    trust_id: Option<String>,
    base: Shared<BTreeMap<String, Arc<ModelRates>>>,
    pages: Shared<BTreeMap<(String, String), PlaneReply>>,
    retry_at: BTreeMap<(String, String), tokio::time::Instant>,
    /// Time-of-day price schedules by the provider they name. A whole-catalog
    /// read replaces the map; a billing-plane read replaces only its own
    /// provider's entry, so refreshing one plane never drops another
    /// provider's schedules.
    time_windows: BTreeMap<String, Arc<Vec<TimeWindowSchedule>>>,
}

impl PlaneCatalog {
    /// Replace every provider's schedules with those of a whole-catalog read.
    fn replace_time_windows(&mut self, snapshot: &CatalogSnapshot) {
        self.time_windows = schedules_by_provider(&snapshot.time_windows);
    }

    /// Replace `provider`'s schedules with those its billing-plane page served.
    /// `quota_proxy` planes omit time-band prices and must not clear the
    /// schedules carried by the provider's whole-catalog or metered plane.
    /// A metered page speaks only for its own provider; an empty answer clears it.
    fn replace_provider_time_windows(&mut self, provider: &str, page: &PlanePage) {
        if page.plane.kind == "quota_proxy" {
            return;
        }
        match schedules_by_provider(&page.time_windows).remove(provider) {
            Some(schedules) => {
                self.time_windows.insert(provider.to_owned(), schedules);
            }
            None => {
                self.time_windows.remove(provider);
            }
        }
    }

    /// The schedules that may cover `catalog_key` (`provider/model`, already
    /// resolved to the catalog provider for an aliased route).
    pub(crate) fn time_windows_for(&self, catalog_key: &str) -> RouteTimeWindows {
        let (provider, model) = catalog_key.split_once('/').unwrap_or((catalog_key, ""));
        RouteTimeWindows {
            provider: provider.to_owned(),
            model: model.to_owned(),
            schedules: self.time_windows.get(provider).cloned().unwrap_or_default(),
        }
    }

    pub(crate) fn token_limits(
        &self,
        plane: &(String, String),
        model: &str,
    ) -> Option<PlaneTokenLimits> {
        match self.pages.get(plane)? {
            PlaneReply::Served(page) => page.token_limits.get(model).copied(),
            PlaneReply::Refused { .. } => None,
        }
    }

    pub(crate) fn offers_tier(&self, model: &str, auth_method: Option<&str>, tier: &str) -> bool {
        !self.mode_rates(model, auth_method, tier).is_empty()
    }

    /// A served plane is authoritative for a tier when its model row carries
    /// any rate for that mode, even an unpriced one, just as for wire facts.
    /// Pages that strip mode rates fall back to the ordinary catalog. Never
    /// fill a partially quoted mode with dimensions from a different source.
    pub(crate) fn mode_rates(
        &self,
        model: &str,
        auth_method: Option<&str>,
        tier: &str,
    ) -> BTreeMap<String, BillingRate> {
        let mode = format!(".mode.{tier}");
        let served = model.split_once('/').and_then(|(provider, _)| {
            match self.pages.get(&(provider.into(), auth_method?.into())) {
                Some(PlaneReply::Served(page)) => page.rates.get(model),
                _ => None,
            }
        });
        served
            .filter(|rates| {
                rates
                    .rates
                    .keys()
                    .any(|key| rate_map::without_mode(key, &mode).is_some())
            })
            .or_else(|| self.base.get(model))
            .map(|rates| {
                rates
                    .rates
                    .iter()
                    .filter_map(|(key, rate)| {
                        rate_map::without_mode(key, &mode)
                            .map(|(base, lifetime)| (format!("{base}{lifetime}"), rate.clone()))
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Selection quotes and spending checks must use the same source for
    /// every dimension of the chosen level, including aliases and lifetimes.
    pub(crate) fn attach_mode_rates(&self, plane: &mut BillingPlane, model: &str, tier: &str) {
        let rates = self.mode_rates(model, Some(&plane.auth_method), tier);
        let mode = format!(".mode.{tier}");
        plane
            .rates
            .retain(|key, _| rate_map::without_mode(key, &mode).is_none());
        for (key, rate) in &rates {
            let mut rate = rate.clone();
            if let BillingRate::BilledAs { key } = &mut rate {
                if rates.contains_key(key) {
                    *key = rate_map::with_mode(key, &mode);
                }
            }
            plane.rates.insert(rate_map::with_mode(key, &mode), rate);
        }
    }

    /// A served plane is authoritative, including when it has no wire fact.
    /// Only routes without a served plane may use the ordinary catalog value.
    pub(crate) fn wire_api(&self, model: &str, auth_method: &str) -> Option<Option<&str>> {
        let provider = model.split_once('/')?.0;
        match self.pages.get(&(provider.into(), auth_method.into())) {
            Some(PlaneReply::Served(page)) => Some(page.wire_apis.get(model).map(String::as_str)),
            _ => None,
        }
    }

    /// A served plane's endpoint facts override the ordinary catalog, even when absent.
    #[cfg(test)]
    pub(crate) fn row_serves_wire_api(&self, model: &str, auth_method: &str) -> Option<bool> {
        let provider = model.split_once('/')?.0;
        match self.pages.get(&(provider.into(), auth_method.into())) {
            Some(PlaneReply::Served(page)) => Some(page.wire_api_models.contains(model)),
            _ => None,
        }
    }

    pub(crate) fn is_subscription_plane(&self, provider: &str, auth_method: &str) -> bool {
        matches!(
            self.pages.get(&(provider.into(), auth_method.into())),
            Some(PlaneReply::Served(page)) if page.plane.is_subscription()
        )
    }

    pub(crate) fn subscription_plan_providers(&self) -> BTreeSet<String> {
        self.pages
            .values()
            .filter_map(|reply| match reply {
                PlaneReply::Served(page) if page.plane.is_subscription() => {
                    Some(page.plane.provider_id.clone())
                }
                _ => None,
            })
            .collect()
    }

    pub(crate) fn trust_id(&self) -> Option<&str> {
        self.trust_id.as_deref()
    }

    #[cfg(test)]
    pub(crate) fn with_trust_id(mut self, id: Option<&str>) -> Self {
        self.trust_id = id.map(str::to_owned);
        self
    }

    pub(crate) fn is_loaded(&self) -> bool {
        self.version.is_some()
    }

    #[cfg(test)]
    pub(crate) fn with_test_catalog(mut self, bytes: &[u8]) -> Self {
        let snapshot = decode_catalog_get(bytes).unwrap();
        self.base = snapshot.rates.clone();
        self.replace_time_windows(&snapshot);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_wire_apis(mut self, wire_apis: &BTreeMap<String, String>) -> Self {
        for reply in self.pages.values_mut() {
            if let PlaneReply::Served(page) = reply {
                page.wire_apis = wire_apis.clone();
            }
        }
        self
    }

    #[cfg(test)]
    pub(crate) fn with_wire_api_models(mut self, models: &BTreeSet<String>) -> Self {
        for reply in self.pages.values_mut() {
            if let PlaneReply::Served(page) = reply {
                page.wire_api_models = models.clone();
            }
        }
        self
    }

    #[cfg(test)]
    pub(crate) fn with_test_plane(mut self, bytes: &[u8]) -> Self {
        let PlaneReply::Served(page) = decode_plane_get(bytes).unwrap() else {
            panic!("expected a served billing plane");
        };
        self.replace_provider_time_windows(&page.plane.provider_id.clone(), &page);
        self.pages.insert(
            (
                page.plane.provider_id.clone(),
                page.plane.auth_method.clone(),
            ),
            PlaneReply::Served(page),
        );
        self
    }

    #[cfg(test)]
    pub(crate) fn with_test_refusal(mut self, provider: &str, method: &str, bytes: &[u8]) -> Self {
        let reply = decode_plane_get(bytes).unwrap();
        assert!(matches!(reply, PlaneReply::Refused { .. }));
        self.pages.insert((provider.into(), method.into()), reply);
        self
    }

    #[cfg(test)]
    pub(crate) fn ordinary_test_catalog(facts: &[striatum_core::ModelFact]) -> Self {
        let mut catalog = Self {
            version: Some(0),
            ..Self::default()
        };
        for fact in facts {
            if let Some(plane) = &fact.billing_plane {
                catalog.pages.insert(
                    (fact.provider_id.clone(), plane.auth_method.clone()),
                    PlaneReply::Served(PlanePage {
                        plane: PlaneDescriptor {
                            provider_id: plane.provider_id.clone(),
                            auth_method: plane.auth_method.clone(),
                            kind: plane.kind.clone(),
                            source_ref: None,
                            review_by_ms: None,
                        },
                        trust_id: None,
                        rates: BTreeMap::from([(
                            format!("{}/{}", fact.provider_id, fact.model_id),
                            Arc::new(ModelRates {
                                rates: plane.rates.clone().into_iter().collect(),
                                inherited: BTreeSet::new(),
                            }),
                        )])
                        .into(),
                        billing_rules: vec![],
                        time_windows: vec![],
                        token_limits: BTreeMap::new(),
                        wire_apis: BTreeMap::new(),
                        wire_api_models: BTreeSet::new(),
                    }),
                );
                continue;
            }
            catalog.base.insert(
                format!("{}/{}", fact.provider_id, fact.model_id),
                Arc::new(ModelRates {
                    rates: striatum_core::BasketDimension::ALL
                        .into_iter()
                        .filter_map(|dimension| {
                            fact.basket_rate(dimension).map(|rate| {
                                (dimension.fact_key().into(), BillingRate::Priced { rate })
                            })
                        })
                        .collect(),
                    inherited: BTreeSet::new(),
                }),
            );
            catalog.pages.insert(
                (fact.provider_id.clone(), "apikey".into()),
                PlaneReply::Refused {
                    code: "no_coverage".into(),
                    message: "test catalog".into(),
                },
            );
        }
        catalog
    }

    /// The billing plane for one route served by one credential method.
    ///
    /// `multiplier_configured` says the operator configured a
    /// `subscription_multipliers` entry covering this route (see
    /// [`crate::broca_credentials::BrocaCredentials::price_facts`]). A plan whose
    /// rates Fusiform does not serve (a missing or refused subscription plane)
    /// then bills at the catalog's base list rates, which the pricing
    /// path divides by that multiplier. Without such an entry, only rates with
    /// catalog inheritance are used; unmarked rates stay [`BillingRate::Unpriced`].
    /// A missing plane uses these same inherited or operator-subsidized list rates.
    pub(crate) fn for_route(
        &self,
        model: &str,
        method: &crate::broca_credentials::ServingMethod,
        multiplier_configured: bool,
    ) -> BillingPlane {
        let provider = model
            .split_once('/')
            .map_or(model, |(provider, _)| provider);
        let auth_method = method.auth_method.as_deref().unwrap_or("ambiguous");
        let subscription_method = method
            .auth_method
            .as_deref()
            .is_some_and(|method| !striatum_core::billing::is_api_metered_auth_method(method));
        let mut plane = BillingPlane {
            provider_id: provider.into(),
            auth_method: auth_method.into(),
            kind: "unpriced".into(),
            selection_reason: method.reason.clone(),
            rates: BTreeMap::new(),
        };
        let fallback = match self.pages.get(&(provider.into(), auth_method.into())) {
            Some(PlaneReply::Served(page)) => {
                plane.kind = page.plane.kind.clone();
                plane.rates = page
                    .rates
                    .get(model)
                    .map(|rates| rates.rates.to_map())
                    .unwrap_or_default();
                false
            }
            Some(PlaneReply::Refused { code, .. }) => {
                plane.kind = if code == "no_coverage" {
                    "no_coverage fallback".into()
                } else {
                    format!("refused: {code}")
                };
                code == "no_coverage" || subscription_method
            }
            None => {
                if subscription_method {
                    plane.kind = "missing plane fallback".into();
                }
                subscription_method
            }
        };
        if fallback {
            if let Some(base) = self.base.get(model) {
                plane.rates = base
                    .rates
                    .iter()
                    .map(|(key, rate)| {
                        let stated = auth_method == "apikey"
                            || base.inherited.contains(key)
                            || multiplier_configured;
                        (
                            key.to_owned(),
                            if stated {
                                rate.clone()
                            } else {
                                BillingRate::Unpriced
                            },
                        )
                    })
                    .collect();
                if auth_method == "apikey" && !plane.rates.contains_key("rate.reasoning") {
                    plane.rates.insert(
                        "rate.reasoning".into(),
                        BillingRate::BilledAs {
                            key: "rate.output".into(),
                        },
                    );
                }
            }
        }
        plane
    }
}

/// The tool surface wraps every reply as `{"result": <payload>}` while the producer
/// fixture pins the bare payload; accept both so the fixture pin and the live wire
/// decode through one path.
fn unwrap_tool_result(bytes: &[u8]) -> Result<Value, FusiformCatalogError> {
    decode::tool_reply(bytes)
}

#[cfg(test)]
pub(crate) fn decode_catalog_get(
    bytes: impl AsRef<[u8]>,
) -> Result<Arc<CatalogSnapshot>, FusiformCatalogError> {
    let page = decode::CatalogPage::read(bytes.as_ref(), false)?;
    drop(bytes);
    Ok(page.finish())
}

#[cfg(test)]
fn decode_catalog_get_legacy(bytes: &[u8]) -> Result<CatalogSnapshot, FusiformCatalogError> {
    let value = unwrap_tool_result(bytes)?;
    let reply: CatalogGetReply =
        serde_json::from_value(value).map_err(FusiformCatalogError::Json)?;
    let mut auth_methods = BTreeMap::new();
    let documented: BTreeSet<_> = reply
        .login_methods
        .iter()
        .map(|row| row.model.clone())
        .collect();
    for row in reply.curated.into_iter().chain(reply.login_methods) {
        let mut methods = row.auth_methods;
        methods.sort();
        methods.dedup();
        if auth_methods.insert(row.model.clone(), methods).is_some() {
            return Err(error(format!(
                "duplicate Fusiform auth-method model: {}",
                row.model
            )));
        }
    }
    let mut facts = Vec::with_capacity(reply.models.len());
    let mut rates = BTreeMap::new();
    let mut retained = BTreeSet::new();
    let mut wire_apis = BTreeMap::new();
    let mut wire_api_models = BTreeSet::new();
    let mut model_kinds = BTreeMap::new();
    let mut input_modalities = BTreeMap::new();
    let mut audio_input_prices = BTreeMap::new();
    let mut media_grades = BTreeMap::new();
    let mut media_rates = BTreeMap::new();
    let mut media_choice_facts = BTreeMap::new();
    let mut media_output_facts = BTreeMap::new();
    let mut names = BTreeMap::new();
    let mut grades = BTreeMap::new();
    let mut decommissioned = BTreeMap::new();
    // (served key, reason) for every entry left out of this snapshot.
    let mut unreadable: Vec<(String, String)> = Vec::new();
    for (served_key, entry) in reply.models {
        // The operator's withdrawal is independent of whether this model has
        // been graded. The canonical model ID makes the withdrawal apply to
        // reseller routes for the same model too.
        if entry.get("quality.decommissioned").and_then(Value::as_bool) == Some(true) {
            let model = entry
                .get("model.canonical_id")
                .and_then(Value::as_str)
                .filter(|id| !id.trim().is_empty())
                .unwrap_or(&served_key);
            decommissioned.insert(served_key.clone(), model.to_owned());
        }
        if reply
            .quality_scores
            .as_ref()
            .is_some_and(|scores| media_grades::is_person_grade_source(&scores.graded_by))
        {
            let media_grade = media_grades::catalog_row(&entry);
            if !media_grade.is_empty() {
                media_grades.insert(served_key.clone(), media_grade);
            }
            if let (Some(elo), Some(eq)) = (
                entry.get("quality.elo").and_then(Value::as_f64),
                entry.get("quality.eq").and_then(Value::as_f64),
            ) {
                let model = entry
                    .get("model.canonical_id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.trim().is_empty())
                    .unwrap_or(&served_key)
                    .to_owned();
                grades.insert(
                    served_key.clone(),
                    striatum_store::OperatorQuality { model, elo, eq },
                );
            }
        }
        let entry_auth_methods = auth_methods.remove(&served_key);
        // A key that does not split into provider/model names no stored row,
        // so skipping it leaves nothing behind to protect.
        let Some((provider_id, model_id)) = served_key
            .split_once('/')
            .filter(|(provider, model)| !provider.is_empty() && !model.is_empty())
        else {
            unreadable.push((served_key, "key is not provider/model".to_string()));
            continue;
        };
        match decode_model_entry(
            &served_key,
            provider_id,
            model_id,
            &entry,
            entry_auth_methods,
        ) {
            Ok(DecodedModelEntry {
                mut fact,
                rates: model_rates,
                input_modalities: modalities,
            }) => {
                fact.login_methods_documented = documented.contains(&served_key);
                if let Some(modalities) = modalities {
                    input_modalities.insert(served_key.clone(), Arc::new(modalities));
                }
                if let Some(name) = model_name(&entry) {
                    names.insert(served_key.clone(), name);
                }
                if let Some(output) = MediaOutputFacts::decode(&served_key, &entry) {
                    media_output_facts.insert(served_key.clone(), output);
                }
                if let Some(fields) = MediaChoiceFacts::decode(&entry, fact.model_type.as_deref()) {
                    media_choice_facts.insert(served_key.clone(), fields);
                }
                media_rates.insert(
                    served_key.clone(),
                    Arc::new(
                        entry
                            .as_object()
                            .into_iter()
                            .flatten()
                            .filter(|(key, _)| key.starts_with("rate."))
                            .map(|(key, value)| {
                                (key.clone(), MediaRate::decode(&served_key, key, value))
                            })
                            .collect::<MediaRates>(),
                    ),
                );
                let audio = AudioInputPrice::decode(&served_key, &entry);
                if audio != AudioInputPrice::default() {
                    audio_input_prices.insert(served_key.clone(), audio);
                }
                if let Some(kind) = entry.get("model.kind").and_then(Value::as_str) {
                    model_kinds.insert(served_key.clone(), kind.to_owned());
                }
                facts.push(fact);
                if row_serves_wire_api(&entry) {
                    wire_api_models.insert(served_key.clone());
                }
                if let Some(api) = entry.get("wire.family").and_then(Value::as_str) {
                    wire_apis.insert(served_key.clone(), api.to_owned());
                }
                rates.insert(served_key, Arc::new(model_rates));
            }
            Err(reason) => {
                retained.insert((provider_id.to_string(), model_id.to_string()));
                unreadable.push((served_key, reason));
            }
        }
    }
    report_unreadable_entries_once(reply.catalog_version, &unreadable);
    speed_twins::validate_bases(&mut facts);
    let time_windows = decode_time_windows(reply.time_windows.as_ref());
    Ok(CatalogSnapshot {
        time_windows,
        cursor: FusiformCatalogCursor {
            catalog_version: reply.catalog_version,
            resolved_at_ms: reply.resolved_at_ms,
            trust_id: None,
        },
        model_index: facts
            .iter()
            .enumerate()
            .map(|(index, fact)| (format!("{}/{}", fact.provider_id, fact.model_id), index))
            .collect(),
        facts,
        rates: rates.into(),
        retained,
        wire_apis: wire_apis.into(),
        wire_api_models: wire_api_models.into(),
        model_kinds,
        input_modalities,
        audio_input_prices,
        media_grades,
        local_grades: Default::default(),
        media_rates,
        media_choice_facts,
        media_output_facts,
        names,
        quality_scores: reply.quality_scores,
        grades,
        decommissioned,
    })
}

#[derive(Debug)]
struct DecodedModelEntry {
    fact: FusiformFactUpdate,
    rates: ModelRates,
    input_modalities: Option<Vec<String>>,
}

/// Decode one served model entry into its stored fact row and in-memory facts.
/// Any error is local to this entry; the caller keeps decoding the others.
fn decode_model_entry(
    served_key: &str,
    provider_id: &str,
    model_id: &str,
    entry: &Value,
    auth_methods: Option<Vec<String>>,
) -> Result<DecodedModelEntry, String> {
    let model = CatalogModelFacts::deserialize(entry).map_err(|reason| reason.to_string())?;
    let present = match model.existence.as_str() {
        "present" => true,
        "absent" => false,
        other => return Err(format!("unknown existence value {other:?}")),
    };
    // Nobody can call an announced model yet, so routing treats its row like an
    // absent one: no pick, no pin, no list. Its rates are still decoded below.
    let present = present
        && model.status.as_deref() != Some(striatum_core::model_facts::UPSTREAM_STATUS_ANNOUNCED);
    let model_rates = entry_rates(served_key, entry)?;
    let supports_vision = model
        .input_modalities
        .as_ref()
        .map(|modalities| modalities.iter().any(|value| value == "image"))
        .or(model.attachment);
    let cost_per_mtok_out = decoded_rate(served_key, "rate.output", model.output_rate.as_ref());
    let input_rate = decoded_rate(served_key, "rate.input", model.input_rate.as_ref());
    let cache_read_rate = decoded_rate(
        served_key,
        "rate.cache_read",
        model.cache_read_rate.as_ref(),
    );
    let cache_write_rate = decoded_rate(
        served_key,
        "rate.cache_write",
        model.cache_write_rate.as_ref(),
    );
    let reasoning_rate = decoded_rate(served_key, "rate.reasoning", model.reasoning_rate.as_ref());
    let reasoning_efforts = published_efforts(&model.reasoning_options);
    let catalog_efforts = efforts::decode(
        served_key,
        entry,
        reasoning_efforts
            .clone()
            .filter(|_| matches!(model.reasoning_options, Some(Some(_)))),
    );
    let fact = FusiformFactUpdate {
        provider_id: provider_id.to_string(),
        model_id: model_id.to_string(),
        auth_methods,
        login_methods_documented: false,
        present,
        context_window: model.context.map(|value| value as f64),
        max_output_tokens: model.output,
        cost_tier: cost_tier(cost_per_mtok_out),
        cost_per_mtok_out,
        input_rate,
        cache_read_rate,
        cache_write_rate,
        reasoning_rate,
        supports_vision,
        supports_tool_use: model.tool_call,
        reasoning_efforts,
        catalog_efforts,
        // A blank id names no model; keep it out so it cannot group
        // unrelated routes together.
        canonical_id: model
            .canonical_id
            .filter(|canonical_id| !canonical_id.trim().is_empty()),
        upstream_status: model.status.filter(|status| !status.trim().is_empty()),
        lineage: model.lineage,
        model_type: model.model_type,
        model_kind: model.model_kind,
        mode_of: speed_twins::decode(provider_id, model_id, entry),
        named_only: variant_marks::decode(provider_id, model_id, entry),
    };
    Ok(DecodedModelEntry {
        fact,
        rates: model_rates,
        input_modalities: model.input_modalities,
    })
}

/// Log unreadable catalog entries once per catalog version. The same version
/// can be decoded again after a wake or by an on-demand upsert, so a line per
/// decode would repeat without news; a new version is worth one line even if
/// the list is unchanged.
fn report_unreadable_entries_once(catalog_version: i64, unreadable: &[(String, String)]) {
    static LAST_REPORTED_VERSION: Mutex<Option<i64>> = Mutex::new(None);
    report_skipped_once(
        &LAST_REPORTED_VERSION,
        catalog_version,
        "unreadable entries, their stored routes left unchanged",
        unreadable,
    );
}

/// The same for the rows that a catalog lists beside its models.
fn report_left_out_rows_once(catalog_version: i64, left_out: &[(String, String)]) {
    static LAST_REPORTED_VERSION: Mutex<Option<i64>> = Mutex::new(None);
    report_skipped_once(
        &LAST_REPORTED_VERSION,
        catalog_version,
        "unusable rows beside the models",
        left_out,
    );
}

fn report_skipped_once(
    last_reported_version: &Mutex<Option<i64>>,
    catalog_version: i64,
    what: &str,
    skipped: &[(String, String)],
) {
    const NAMED: usize = 3;
    if skipped.is_empty() {
        return;
    }
    let Ok(mut last) = last_reported_version.lock() else {
        return;
    };
    if *last == Some(catalog_version) {
        return;
    }
    *last = Some(catalog_version);
    let named = skipped
        .iter()
        .take(NAMED)
        .map(|(key, reason)| format!("{key} ({reason})"))
        .collect::<Vec<_>>()
        .join(", ");
    let more = if skipped.len() > NAMED { ", ..." } else { "" };
    eprintln!(
        "[striatum] fusiform catalog version {catalog_version}: skipped {} {what}: {named}{more}",
        skipped.len()
    );
}

#[derive(Debug, Clone)]
pub struct CatalogReachHealth {
    poll_ms: u64,
    last_reached_at_ms: Option<u64>,
    last_error: Option<String>,
    unserved_routes: Vec<String>,
    reported_unserved_routes: BTreeSet<String>,
}

impl CatalogReachHealth {
    pub fn new(poll_ms: u64) -> Self {
        Self {
            poll_ms,
            last_reached_at_ms: None,
            last_error: None,
            unserved_routes: Vec::new(),
            reported_unserved_routes: BTreeSet::new(),
        }
    }

    pub fn set_poll_ms(&mut self, poll_ms: u64) {
        self.poll_ms = poll_ms;
    }

    fn note_reached(&mut self, now_ms: u64) {
        self.last_reached_at_ms = Some(now_ms);
        self.last_error = None;
    }

    fn note_error(&mut self, reason: impl ToString) {
        self.last_error = Some(reason.to_string());
    }

    fn note_unserved_routes(&mut self, routes: Vec<String>) -> Vec<String> {
        self.unserved_routes = routes;
        let mut newly_reported = Vec::new();
        for route in &self.unserved_routes {
            if self.reported_unserved_routes.insert(route.clone()) {
                newly_reported.push(route.clone());
            }
        }
        newly_reported
    }

    pub fn snapshot(&self, now_ms: u64) -> Value {
        let stale_after_ms = self.poll_ms.saturating_mul(2);
        match self.last_reached_at_ms {
            None => json!({
                "reach": "never-reached",
                "lastError": self.last_error,
                "unservedRoutes": self.unserved_routes,
            }),
            Some(reached_at_ms) => {
                let age_ms = now_ms.saturating_sub(reached_at_ms);
                let reach = if age_ms > stale_after_ms {
                    format!("stale({age_ms}ms)")
                } else {
                    "reached".to_string()
                };
                json!({
                    "reach": reach,
                    "ageMs": age_ms,
                    "lastReachedAtMs": reached_at_ms,
                    "lastError": self.last_error,
                    "unservedRoutes": self.unserved_routes,
                })
            }
        }
    }
}

pub type SharedCatalogHealth = Arc<Mutex<CatalogReachHealth>>;

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CycleOutcome {
    get_calls: usize,
}

/// Apply one fetched catalog snapshot.
pub(crate) fn apply_catalog_snapshot(
    store: &SqliteRouteStateStore,
    snapshot: &Arc<CatalogSnapshot>,
    config_path: Option<&Path>,
    credentials: Option<&crate::broca_credentials::SharedBrocaCredentials>,
    context: &str,
) -> Result<Option<Arc<striatum_store::CatalogFactsSnapshot>>, FusiformCatalogError> {
    apply_mapped_catalog(store, snapshot, credentials, None)
        .map_err(|reason| error(format!("apply {context}: {reason}")))?;
    striatum_store::job_timing::rows(snapshot.facts.len() as u64);
    let catalog = if let Some(path) = config_path {
        let shadowed = crate::config_overrides::live_config(path).shadowed_operator_grades(
            &store
                .operator_quality()
                .map_err(|reason| error(format!("read operator quality: {reason}")))?,
            snapshot
                .facts
                .iter()
                .filter(|fact| fact.present)
                .map(|fact| (fact.provider_id.as_str(), fact.model_id.as_str())),
        );
        if !shadowed.is_empty() {
            eprintln!(
                "[striatum] these models entries set elo or eq over the grade Fusiform serves, and the settings win: {shadowed:?}"
            );
        }
        refresh_catalog_diagnostics(store, path, snapshot.cursor.catalog_version, credentials)?
    } else {
        None
    };
    Ok(catalog)
}

fn refresh_catalog_diagnostics(
    store: &SqliteRouteStateStore,
    path: &Path,
    version: i64,
    credentials: Option<&crate::broca_credentials::SharedBrocaCredentials>,
) -> Result<Option<Arc<striatum_store::CatalogFactsSnapshot>>, FusiformCatalogError> {
    let config = crate::config_overrides::live_config(path);
    let presence = config
        .model_config_presence(store, credentials)
        .map_err(|reason| {
            error(format!(
                "read the catalog to check models entries: {reason}"
            ))
        })?;
    config.report_dormant_models(path, version, presence);
    if let Some(credentials) = credentials {
        match crate::unscored_reachable::refresh(
            store,
            &config,
            credentials,
            crate::now_ms() as i64,
        ) {
            Ok(catalog) => return Ok(Some(catalog)),
            Err(reason) => {
                tracing::warn!(%reason, "could not refresh unscored reachability sightings")
            }
        };
    }
    Ok(None)
}

pub(crate) fn report_unserved_routes(
    store: &SqliteRouteStateStore,
    health: &SharedCatalogHealth,
) -> Result<(), FusiformCatalogError> {
    let routes = striatum_store::job_timing::sync("catalog_prune", || {
        crate::account_writer::prune_unserved_unpicked_facts(store)
    })
    .map_err(|reason| error(format!("list and prune absent routes: {reason}")))?;
    if let Ok(mut health) = health.lock() {
        let newly_reported = health.note_unserved_routes(routes);
        if !newly_reported.is_empty() {
            eprintln!(
                "[striatum] Fusiform does not serve these routes: {}",
                newly_reported.join(", ")
            );
        }
    }
    Ok(())
}

pub(crate) fn apply_mapped_catalog(
    store: &SqliteRouteStateStore,
    snapshot: &Arc<CatalogSnapshot>,
    credentials: Option<&crate::broca_credentials::SharedBrocaCredentials>,
    explicit_provider: Option<&str>,
) -> Result<(), FusiformCatalogError> {
    let (_, catalog_providers) = snapshot.provider_index();
    let mut providers = credentials
        .and_then(|cache| {
            let guard = cache.lock().ok()?;
            Some(refresh::providers_to_import(&guard, &catalog_providers))
        })
        .unwrap_or_default();
    if let Some(provider) = explicit_provider {
        providers.insert(provider.to_string());
    }
    let mut retained: HashSet<(String, String)> = snapshot.retained.iter().cloned().collect();
    if let Some(credentials) = credentials {
        let (trust, loaded) = {
            let guard = credentials
                .lock()
                .map_err(|_| error("credential cache poisoned"))?;
            (
                Arc::clone(&guard.catalog_trust),
                guard.loaded_catalog_trust(),
            )
        };
        // The read can have taken long enough for trust to change under it.
        confirm(&trust, snapshot.trust_id())?;
        if loaded.is_some_and(|loaded| trust.changed(loaded.as_deref(), snapshot.trust_id())) {
            // An unreadable entry normally keeps its stored row. That row is
            // from another catalog here, so it is marked absent instead.
            retained.clear();
        }
    }
    crate::account_writer::apply_fusiform_catalog_snapshot_for_providers(
        store,
        &snapshot.facts,
        snapshot.cursor.clone(),
        &providers,
        &retained,
    )
    .map_err(|reason| error(format!("apply mapped catalog: {reason}")))?;
    let mut grades = snapshot.grades.clone();
    let mut decommissioned = snapshot.decommissioned.clone();
    // Cache grades for provider aliases resolved from credential metadata,
    // using the same catalog targets as pricing for coverage and shadow notices.
    if let Some(credentials) = credentials {
        let mut facts = store
            .get_facts()
            .map_err(|reason| error(format!("read catalog targets: {reason}")))?;
        let targets = credentials
            .lock()
            .map_err(|_| error("credential cache poisoned"))?
            .catalog_targets(&facts);
        striatum_core::score_alias::append_alias_rows(&mut facts, &targets);
        for fact in facts {
            let route = make_capacity_key(&fact.provider_id, &fact.model_id);
            let catalog_key = striatum_core::score_alias::catalog_key(&targets, &route);
            if let Some(grade) = snapshot.grades.get(&catalog_key) {
                grades.entry(route).or_insert_with(|| grade.clone());
            }
            if let Some(model) = snapshot.decommissioned.get(&catalog_key) {
                decommissioned
                    .entry(make_capacity_key(&fact.provider_id, &fact.model_id))
                    .or_insert_with(|| model.clone());
            }
        }
    }
    store
        .replace_operator_quality_snapshot(
            snapshot
                .quality_scores
                .as_ref()
                .is_some_and(|scores| media_grades::is_person_grade_source(&scores.graded_by)),
            &grades,
            &decommissioned,
        )
        .map_err(|reason| error(format!("apply operator quality: {reason}")))?;
    if let Some(credentials) = credentials {
        let mut credentials = credentials
            .lock()
            .map_err(|_| error("credential cache poisoned"))?;
        credentials.wire_apis = snapshot.wire_apis.clone();
        credentials.wire_api_models = snapshot.wire_api_models.clone();
        Arc::make_mut(&mut credentials.catalog_retirements).apply(snapshot);
        let changed = credentials
            .catalog_snapshot
            .as_ref()
            .is_none_or(|previous| previous.cursor != snapshot.cursor);
        credentials.catalog_snapshot = Some(Arc::clone(snapshot));
        credentials.catalog_import_coverage = Arc::new(ImportCoverage {
            catalog_providers,
            applied_providers: providers,
        });
        if changed {
            credentials.runner_catalog_wake.notify_one();
        }
    }
    Ok(())
}

/// Run one cycle's store work (catalog apply, family rules, pruning) on the
/// thread for heavy jobs, so the SQLite writes never hold an async worker.
async fn on_blocking_thread<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, FusiformCatalogError> + Send + 'static,
) -> Result<T, FusiformCatalogError> {
    finished(crate::stage_timing::spawn_heavy_job(work).await)
}

/// A panic is resumed on the caller, as if the work ran on its own task.
fn finished<T>(
    outcome: Result<Result<T, FusiformCatalogError>, tokio::task::JoinError>,
) -> Result<T, FusiformCatalogError> {
    match outcome {
        Ok(result) => result,
        Err(failure) if failure.is_panic() => std::panic::resume_unwind(failure.into_panic()),
        // The blocking pool cancels only while the runtime shuts down.
        Err(failure) => Err(error(format!(
            "catalog store work did not finish: {failure}"
        ))),
    }
}

/// Apply a snapshot, then prune and report the routes Fusiform no longer serves.
async fn apply_and_report(
    store: &Arc<SqliteRouteStateStore>,
    health: &SharedCatalogHealth,
    snapshot: Arc<CatalogSnapshot>,
    config_path: Option<&Path>,
    credentials: Option<crate::broca_credentials::SharedBrocaCredentials>,
    context: &'static str,
) -> Result<(), FusiformCatalogError> {
    let (store, health) = (Arc::clone(store), Arc::clone(health));
    let config_path = config_path.map(Path::to_path_buf);
    striatum_store::job_timing::run(
        "catalog_apply",
        on_blocking_thread(move || {
            let catalog = apply_catalog_snapshot(
                &store,
                &snapshot,
                config_path.as_deref(),
                credentials.as_ref(),
                context,
            )?;
            report_unserved_routes(&store, &health)?;
            // Only this background publication tells waiting callers about new
            // models (`preferences_changed`). A settings change tells them on its
            // own, and other writes to the store aren't observed here.
            if let (Some(catalog), Some(credentials)) = (catalog, credentials) {
                if let Ok(guard) = credentials.lock() {
                    if guard
                        .catalog_snapshot
                        .as_ref()
                        .is_some_and(|active| Arc::ptr_eq(active, &snapshot))
                    {
                        guard.catalog_trust.publish_supply(&catalog, &guard);
                    }
                }
            }
            Ok(())
        }),
    )
    .await?;
    // This frees the reply, its decoded pages and the replaced catalog. A cycle
    // that reads the prices of every login method again does so just before this
    // apply, so one trim here covers both.
    crate::memory_trim::schedule();
    Ok(())
}

async fn bootstrap_cycle<C: CatalogWire>(
    client: &mut C,
    store: &Arc<SqliteRouteStateStore>,
    health: &SharedCatalogHealth,
    config_path: Option<&Path>,
) -> Result<CycleOutcome, FusiformCatalogError> {
    let snapshot = media_grades::refresh_snapshot(client).await?;
    striatum_store::job_timing::run(
        "billing_plane_refresh",
        client.refresh_planes(Some(&snapshot)),
    )
    .await?;
    apply_and_report(
        store,
        health,
        snapshot,
        config_path,
        client.credentials(),
        "catalog.get",
    )
    .await?;
    if let Ok(mut health) = health.lock() {
        health.note_reached(now_ms());
    }
    client.close().await?;
    Ok(CycleOutcome { get_calls: 1 })
}

async fn poll_cycle<C: CatalogWire>(
    client: &mut C,
    store: &Arc<SqliteRouteStateStore>,
    health: &SharedCatalogHealth,
    config_path: Option<&Path>,
) -> Result<CycleOutcome, FusiformCatalogError> {
    let status = client.catalog_status().await?;
    if let Ok(mut health) = health.lock() {
        health.note_reached(now_ms());
    }
    check_status_trust(client.credentials().as_ref(), &status).await?;
    let cursor_store = Arc::clone(store);
    let cursor = on_blocking_thread(move || {
        cursor_store
            .fusiform_catalog_cursor()
            .map_err(|reason| error(format!("read Fusiform cursor: {reason}")))
    })
    .await?;
    let credentials = client.credentials();
    let should_get = refresh::needs_catalog_get(
        credentials.as_ref(),
        cursor.clone(),
        status.catalog_version,
        status.trust.as_ref(),
    )?;
    let get_calls = if should_get {
        let snapshot = media_grades::refresh_snapshot(client).await?;
        striatum_store::job_timing::run(
            "billing_plane_refresh",
            client.refresh_planes(Some(&snapshot)),
        )
        .await?;
        apply_and_report(
            store,
            health,
            snapshot,
            config_path,
            client.credentials(),
            "catalog replay",
        )
        .await?;
        1
    } else {
        media_grades::retry_if_due(client, credentials.as_ref()).await?;
        striatum_store::job_timing::run("billing_plane_refresh", client.refresh_planes(None))
            .await?;
        if let Some(snapshot) =
            refresh::snapshot_with_new_providers(credentials.as_ref(), status.catalog_version)?
        {
            apply_and_report(
                store,
                health,
                snapshot,
                config_path,
                credentials,
                "provider discovery",
            )
            .await?;
        } else if let (Some(path), Some(cursor)) = (config_path, cursor) {
            let path = path.to_path_buf();
            let store = Arc::clone(store);
            let credentials = client.credentials();
            on_blocking_thread(move || {
                refresh_catalog_diagnostics(
                    &store,
                    &path,
                    cursor.catalog_version,
                    credentials.as_ref(),
                )
            })
            .await?;
        }
        0
    };
    client.close().await?;
    Ok(CycleOutcome { get_calls })
}

pub async fn catalog_refresh_loop(
    connection_file_path: PathBuf,
    store: Arc<SqliteRouteStateStore>,
    health: SharedCatalogHealth,
    config_path: PathBuf,
    credentials: crate::broca_credentials::SharedBrocaCredentials,
    supply_wake: crate::preferences_changed::Wake,
) {
    let mut bootstrapped = false;
    let mut last_logged_error: Option<String> = None;
    let (wake, rebind_wake, trust) = {
        let mut guard = credentials.lock().unwrap();
        guard.connection_file_path = Some(connection_file_path.clone());
        (
            Arc::clone(&guard.catalog_wake),
            Arc::clone(&guard.catalog_rebind_wake),
            Arc::clone(&guard.catalog_trust),
        )
    };
    trust.track_supply(supply_wake);
    let save_trust = || async {
        let store = Arc::clone(&store);
        trust.blocking(move |trust| trust.save(&store)).await;
    };
    loop {
        // Store a withdrawal even when Model Catalog can't be reached.
        save_trust().await;
        let result = striatum_store::job_timing::run("catalog_poll", async {
            match FusiformCatalogConsumer::connect(&connection_file_path).await {
                Ok(mut consumer) if bootstrapped => {
                    consumer.credentials = Some(Arc::clone(&credentials));
                    consumer.background = true;
                    poll_cycle(&mut consumer, &store, &health, Some(&config_path)).await
                }
                Ok(mut consumer) => {
                    consumer.credentials = Some(Arc::clone(&credentials));
                    consumer.background = true;
                    if trust.blocking(|trust| trust.still_withdrawn()).await {
                        // Without a file, only a status can end a withdrawal.
                        let status = consumer.catalog_status().await?;
                        check_status_trust(Some(&credentials), &status).await?;
                    }
                    bootstrap_cycle(&mut consumer, &store, &health, Some(&config_path)).await
                }
                Err(reason) => Err(reason),
            }
        })
        .await;
        // The replies read in this cycle can have changed the state.
        if trust.unsaved() {
            save_trust().await;
        }
        match result {
            Ok(_) => {
                bootstrapped = true;
                let cadence = crate::config_overrides::live_config(&config_path).catalog_poll_ms();
                if let Ok(mut health) = health.lock() {
                    health.set_poll_ms(cadence);
                }
                let delay = refresh::poll_delay(&credentials, Duration::from_millis(cadence));
                if wait_for_catalog_cycle(&wake, &rebind_wake, delay).await {
                    bootstrapped = false;
                }
            }
            // Model Catalog is up and says its catalog may not be used. That is
            // no outage: keep the stored copy and the normal cadence. Requests
            // are refused meanwhile, and wake this loop once trust returns.
            Err(reason) if reason.is_withdrawn() => {
                trust.withdraw_supply();
                let cadence = crate::config_overrides::live_config(&config_path).catalog_poll_ms();
                if let Ok(mut health) = health.lock() {
                    health.set_poll_ms(cadence);
                    health.note_reached(now_ms());
                }
                let delay = Duration::from_millis(cadence);
                if wait_for_catalog_cycle(&wake, &rebind_wake, delay).await {
                    bootstrapped = false;
                }
            }
            Err(reason) => {
                // One line per DISTINCT reason: a repeating failure is visible in the
                // health snapshot's lastError, a changing one is worth a log line.
                let rendered = reason.to_string();
                if last_logged_error.as_deref() != Some(rendered.as_str()) {
                    eprintln!("[striatum] fusiform catalog cycle failed: {rendered}");
                    last_logged_error = Some(rendered);
                }
                if let Ok(mut health) = health.lock() {
                    health.note_error(reason);
                }
                if wait_for_catalog_cycle(&wake, &rebind_wake, RETRY_INTERVAL).await {
                    bootstrapped = false;
                }
            }
        }
    }
}

async fn wait_for_catalog_cycle(
    wake: &tokio::sync::Notify,
    rebind_wake: &tokio::sync::Notify,
    delay: Duration,
) -> bool {
    let forced = tokio::select! {
        biased;
        _ = wake.notified() => true,
        _ = rebind_wake.notified() => false,
        _ = tokio::time::sleep(delay) => return false,
    };
    // A short fixed window collapses a publication burst without postponing
    // refresh indefinitely under a continuous stream of catalog changes.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let also_forced = tokio::time::timeout(Duration::ZERO, wake.notified())
        .await
        .is_ok();
    let _ = tokio::time::timeout(Duration::ZERO, rebind_wake.notified()).await;
    // A reader rebind only checks the version; an event or config change still
    // forces a snapshot, including when both kinds of wake arrive together.
    forced || also_forced
}

#[cfg(test)]
mod multiplier_fallback_tests {
    //! An oauth route Fusiform does not cover prices at the catalog's list rates
    //! when the operator configured a subscription multiplier for its provider,
    //! and stays unknown otherwise. Giraffe-, not xai-specific: any plan whose
    //! rates the catalog does not serve behaves the same way.

    use crate::broca_credentials::ServingMethod;
    use serde_json::json;
    use striatum_core::billing::BillingRate;
    use striatum_core::{selection_cost, RoutePricing};

    use super::{model_rates, BillingPlane, ModelRates, PlaneCatalog, PlaneReply};

    fn oauth_serving() -> ServingMethod {
        ServingMethod {
            auth_method: Some("oauth".into()),
            reason: "single listed method".into(),
        }
    }

    fn apikey_serving() -> ServingMethod {
        ServingMethod {
            auth_method: Some("apikey".into()),
            reason: "single listed method".into(),
        }
    }

    fn rates(provider: &str, model: &str) -> std::sync::Arc<ModelRates> {
        let served = json!({
            "rate.input": {"state": "priced", "currency": "USD", "units": 2_000_000_000_i64, "exponent": 9},
            "rate.output": {"state": "priced", "currency": "USD", "units": 6_000_000_000_i64, "exponent": 9},
            "rate.cache_read": {"state": "priced", "currency": "USD", "units": 500_000_000_i64, "exponent": 9},
        });
        let mut keyed: serde_json::Map<String, serde_json::Value> = serde_json::Map::new();
        keyed.insert(format!("{provider}/{model}"), served);
        model_rates(&serde_json::Value::Object(keyed))
            .expect("served base rates")
            .remove(&format!("{provider}/{model}"))
            .expect("the model's rates")
    }

    fn unserviceable_catalog(provider: &str, model: &str) -> PlaneCatalog {
        PlaneCatalog {
            version: Some(0),
            base: std::collections::BTreeMap::from([(
                format!("{provider}/{model}"),
                rates(provider, model),
            )])
            .into(),
            pages: ["oauth", "apikey"]
                .into_iter()
                .map(|method| {
                    (
                        (provider.to_string(), method.to_string()),
                        PlaneReply::Refused {
                            code: "no_coverage".into(),
                            message: "no plan rates served".into(),
                        },
                    )
                })
                .collect(),
            ..Default::default()
        }
    }

    /// The decision path's inputs: list rates from the catalog base and the
    /// plane's coverage verdict.
    fn fact(
        provider: &str,
        model: &str,
        elo: f64,
        multiplier: Option<f64>,
    ) -> striatum_core::ModelFact {
        let mut fact = crate::tests::fact(provider, model);
        fact.scores.elo = elo;
        fact.scores.eq = 1_500.0;
        fact.cost_per_m_tok_out = Some(6.0);
        fact.input_rate = Some(2.0);
        fact.cache_read_rate = Some(0.5);
        fact.subscription_multiplier = multiplier;
        fact
    }

    fn sign_in(credentials: &mut crate::broca_credentials::BrocaCredentials) {
        use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
        let listing = ScopedCredentialListing {
            view: "oauth-only".into(),
            credentials: vec![ListedCredential {
                id: "plan-login".into(),
                categories: vec!["llm-provider".into()],
                provider_ids: vec!["giraffe".into()],
                refresh_adapter: Some("giraffe".into()),
                credential_type: "oauth".into(),
                auth_method: Some("oauth".into()),
                state: "active".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        credentials.apply_listing(&listing, 1);
        credentials.billing_catalog = unserviceable_catalog("giraffe", "stripes-1");
    }

    fn priced_by_oauth_route(pricing: &RoutePricing) -> striatum_core::ModelFact {
        let mut credentials = crate::broca_credentials::BrocaCredentials::default();
        sign_in(&mut credentials);
        let mut facts = vec![fact("giraffe", "stripes-1", 1_700.0, None)];
        credentials.price_facts(&mut facts, pricing);
        // A live selection reads the multiplier onto the fact in the store's
        // overlay (get_facts_with_observed_speed); this sets it the same way.
        facts[0].subscription_multiplier = pricing.subscription_multiplier("giraffe/stripes-1");
        facts.remove(0)
    }

    fn priced_credentials(pricing: &RoutePricing) -> Vec<striatum_core::ModelFact> {
        let mut credentials = crate::broca_credentials::BrocaCredentials::default();
        sign_in(&mut credentials);
        let mut facts = vec![fact("giraffe", "stripes-1", 1_700.0, None)];
        credentials.price_facts(&mut facts, pricing);
        facts
    }

    #[test]
    fn oauth_route_with_a_configured_multiplier_keeps_list_rates_divided_by_it() {
        let multiplier = 15.0;
        let pricing = RoutePricing {
            subscription_multipliers: std::collections::HashMap::from([(
                "giraffe".to_string(),
                multiplier,
            )]),
            ..Default::default()
        };
        let priced = priced_by_oauth_route(&pricing);
        let plane = priced.billing_plane.as_ref().expect("plane attached");
        assert_eq!(plane.auth_method, "oauth");
        assert_eq!(plane.kind, "no_coverage fallback");
        assert_eq!(plane.rate("rate.input"), Some(2.0));
        assert_eq!(plane.rate("rate.output"), Some(6.0));
        assert_eq!(plane.rate("rate.cache_read"), Some(0.5));
        // The undisclosed rate is neither inherited nor configured here, so no
        // one states it.
        assert_eq!(plane.rates.get("rate.cache_write"), None);

        // The fact's multiplier is what divides the list price.
        let priced = priced_by_oauth_route(&pricing);
        assert_eq!(priced.subscription_multiplier, Some(multiplier));
        let list_dollars = (10_000.0 * 2.0 + 2_000.0 * 6.0 + 5_000.0 * 0.5) / 1_000_000.0;
        let tokens = striatum_core::task_profile::TokenVector {
            fresh_input: 10_000.0,
            output_excluding_reasoning: 2_000.0,
            cached_read: 5_000.0,
            ..Default::default()
        };
        assert!((tokens.list_cost(&priced).unwrap() - list_dollars).abs() < 1e-12);
        // The output-based selection cost divides by the plan's multiplier.
        assert_eq!(
            selection_cost(&priced),
            (6.0 / multiplier) / striatum_core::routing_config::COST_REFERENCE_PER_MTOK
        );
    }

    #[test]
    fn the_priced_oauth_route_beats_a_pricier_metered_route() {
        let pricing = RoutePricing {
            subscription_multipliers: std::collections::HashMap::from([(
                "giraffe".to_string(),
                15.0,
            )]),
            ..Default::default()
        };
        let plan = priced_by_oauth_route(&pricing);
        assert_eq!(plan.subscription_multiplier, Some(15.0));
        // gpt-style API route at $15/Mtok output, $4/Mtok input, $1/Mtok cache read.
        let mut api = fact("interchange", "thoroughfare-1", 1_700.0, None);
        api.cost_per_m_tok_out = Some(15.0);
        api.input_rate = Some(4.0);
        api.cache_read_rate = Some(1.0);
        api.billing_plane = Some(BillingPlane {
            provider_id: "interchange".into(),
            auth_method: "apikey".into(),
            kind: "upstream".into(),
            selection_reason: "single listed method".into(),
            rates: std::collections::BTreeMap::from([
                ("rate.input".into(), BillingRate::Priced { rate: 4.0 }),
                ("rate.output".into(), BillingRate::Priced { rate: 15.0 }),
                ("rate.cache_read".into(), BillingRate::Priced { rate: 1.0 }),
            ]),
        });

        let selection = striatum_core::model_router::select_model_route(
            striatum_core::model_router::SelectModelRouteInput {
                target_agent: "mason".into(),
                target_is_head: false,
                requirements: striatum_core::ModelRequirements { iq: 20.0, eq: 0.0 },
                available_models: striatum_core::RouteSet::from_capacities([
                    striatum_core::CapacityId::from_parts("giraffe", "stripes-1").to_owned_id(),
                    striatum_core::CapacityId::from_parts("interchange", "thoroughfare-1")
                        .to_owned_id(),
                ]),
                facts: vec![plan.clone(), api.clone()],
                runtime_snapshot: None,
                exclude_route_keys: Vec::new(),
                computed_operator_exclusions: Vec::new(),
                operator_exclude_keys: Vec::new(),
                required_capabilities: None,
                is_subscription_route: None,
                min_best_effort_adequacy: None,
                prefer_prompt_cache: false,
                providers_without_prompt_cache: Default::default(),
                providers_without_cache_write_reports: Default::default(),
            },
        )
        .expect("a route is selected");
        let explanation = selection.explanation.join("\n");
        assert_eq!(
            selection.route_id.legacy_route_key(),
            "giraffe/stripes-1",
            "{explanation}"
        );
        assert!(!explanation.contains("price_unknown"), "{explanation}");
        assert!(
            !selection.score.objective.price_unknown,
            "a configured multiplier makes the uncovered plan priceable"
        );
    }

    #[test]
    fn oauth_route_without_a_multiplier_stays_unknown_and_says_why() {
        let priced = priced_by_oauth_route(&RoutePricing::default());
        let plane = priced.billing_plane.as_ref().expect("plane attached");
        assert_eq!(plane.rate("rate.input"), None);
        assert_eq!(plane.rate("rate.output"), None);
        assert_eq!(plane.rate("rate.cache_read"), None);
        assert_eq!(plane.rates.get("rate.input"), Some(&BillingRate::Unpriced));
        assert_eq!(selection_cost(&priced), 1.0);

        let selection = striatum_core::model_router::select_model_route(
            striatum_core::model_router::SelectModelRouteInput {
                target_agent: "mason".into(),
                target_is_head: false,
                requirements: striatum_core::ModelRequirements { iq: 20.0, eq: 0.0 },
                available_models: striatum_core::RouteSet::from_capacities([
                    striatum_core::CapacityId::from_parts("giraffe", "stripes-1").to_owned_id(),
                ]),
                facts: vec![priced],
                runtime_snapshot: None,
                exclude_route_keys: Vec::new(),
                computed_operator_exclusions: Vec::new(),
                operator_exclude_keys: Vec::new(),
                required_capabilities: None,
                is_subscription_route: None,
                min_best_effort_adequacy: None,
                prefer_prompt_cache: false,
                providers_without_prompt_cache: Default::default(),
                providers_without_cache_write_reports: Default::default(),
            },
        )
        .expect("the sole adequate route stays selectable");
        assert!(selection.score.objective.price_unknown);
        let explanation = selection.explanation.join("\n");
        assert!(
            explanation.contains(
                "price_unknown: giraffe has no plan pricing and no subscription multiplier"
            ),
            "{explanation}"
        );
    }

    #[test]
    fn a_rate_the_served_plane_states_overrides_the_configured_fallback() {
        let served: serde_json::Value =
            serde_json::from_str(include_str!("../fixtures/served-payloads.json"))
                .expect("served payload fixture");
        let page = super::decode_plane_get(
            &serde_json::to_vec(&served["oauth anthropic — quota weights"]["response"])
                .expect("payload bytes"),
        )
        .expect("served oauth page");
        let super::PlaneReply::Served(page) = page else {
            panic!("fixture is a served plane");
        };
        let served_output = page.rates["anthropic/claude-sonnet-4-5"].rates["rate.output"].clone();
        let priced_catalog = PlaneCatalog {
            version: Some(0),
            base: std::collections::BTreeMap::from([(
                "anthropic/claude-sonnet-4-5".to_string(),
                rates("anthropic", "claude-sonnet-4-5"),
            )])
            .into(),
            pages: std::collections::BTreeMap::from([(
                ("anthropic".to_string(), "oauth".to_string()),
                super::PlaneReply::Served(page),
            )])
            .into(),
            ..Default::default()
        };
        let plane = priced_catalog.for_route("anthropic/claude-sonnet-4-5", &oauth_serving(), true);
        assert_eq!(plane.kind, "quota_proxy");
        assert_eq!(plane.rates["rate.output"], served_output);
        assert_ne!(
            plane.rate("rate.output"),
            Some(6.0),
            "the catalog base rate must not win over a served page rate"
        );
    }

    #[test]
    fn a_provider_without_a_configured_multiplier_keeps_todays_unknown_rates() {
        // Control for the multiplier gate: the same uncovered oauth route, and
        // an apikey route beside it, on a provider the configuration does not
        // name.
        let plan = unserviceable_catalog("giraffe", "stripes-1").for_route(
            "giraffe/stripes-1",
            &oauth_serving(),
            false,
        );
        assert_eq!(plan.kind, "no_coverage fallback");
        assert_eq!(plan.rate("rate.input"), None);
        let api = unserviceable_catalog("giraffe", "stripes-1").for_route(
            "giraffe/stripes-1",
            &apikey_serving(),
            false,
        );
        assert_eq!(api.rate("rate.input"), Some(2.0));
    }

    #[test]
    fn price_facts_reads_the_selections_multipliers_for_both_panel_and_select_paths() {
        // The multiplier comes from the configuration the selection was built
        // with, not from a process-wide map.
        let with = RoutePricing {
            subscription_multipliers: std::collections::HashMap::from([(
                "giraffe".to_string(),
                15.0,
            )]),
            ..Default::default()
        };
        assert_eq!(
            priced_credentials(&with)[0]
                .billing_plane
                .as_ref()
                .unwrap()
                .rate("rate.output"),
            Some(6.0)
        );
        assert_eq!(
            priced_credentials(&RoutePricing::default())[0]
                .billing_plane
                .as_ref()
                .unwrap()
                .rate("rate.output"),
            None
        );
    }
}
