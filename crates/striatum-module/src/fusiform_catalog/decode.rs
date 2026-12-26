//! Decode each model independently, releasing its JSON tree before reading the
//! next model. Only the finished, immutable catalog crosses publication boundaries.

use super::*;
use serde::de::{IgnoredAny, SeqAccess, Visitor};
use std::collections::btree_map::Entry;

// RawValue borrows the payload from the wire buffer; it never copies the body or
// constructs a JSON tree just to remove the tool response's {"result": ...} envelope.
type Fields<'a> = BTreeMap<String, &'a serde_json::value::RawValue>;

fn payload(bytes: &[u8]) -> Result<(&[u8], Fields<'_>), FusiformCatalogError> {
    let fields: Fields<'_> = serde_json::from_slice(bytes).map_err(FusiformCatalogError::Json)?;
    if fields.len() == 1 {
        if let Some(result) = fields.get("result") {
            let bytes = result.get().as_bytes();
            let fields = serde_json::from_slice(bytes).map_err(FusiformCatalogError::Json)?;
            return Ok((bytes, fields));
        }
    }
    Ok((bytes, fields))
}

pub(super) fn tool_reply<T: serde::de::DeserializeOwned>(
    bytes: &[u8],
) -> Result<T, FusiformCatalogError> {
    let (bytes, _) = payload(bytes)?;
    serde_json::from_slice(bytes).map_err(FusiformCatalogError::Json)
}

fn field<T: serde::de::DeserializeOwned>(
    fields: &Fields<'_>,
    name: &str,
) -> Result<T, FusiformCatalogError> {
    let raw = fields
        .get(name)
        .ok_or_else(|| error(format!("missing field `{name}`")))?;
    serde_json::from_str(raw.get()).map_err(FusiformCatalogError::Json)
}

fn optional<T: serde::de::DeserializeOwned + Default>(
    fields: &Fields<'_>,
    name: &str,
) -> Result<T, FusiformCatalogError> {
    if fields.contains_key(name) {
        field(fields, name)
    } else {
        Ok(T::default())
    }
}

/// One list beside the models. A row that can't be read is left out and named
/// in `bad`, because one row must not cost the whole catalog.
fn rows<T: serde::de::DeserializeOwned>(
    fields: &Fields<'_>,
    list: &'static str,
    model_member: &str,
    bad: &mut Vec<BadRow>,
) -> Result<Vec<T>, FusiformCatalogError> {
    let Some(raw) = fields.get(list) else {
        return Ok(Vec::new());
    };
    let entries: Vec<&serde_json::value::RawValue> =
        serde_json::from_str(raw.get()).map_err(FusiformCatalogError::Json)?;
    let mut rows = Vec::with_capacity(entries.len());
    for entry in entries {
        match serde_json::from_str(entry.get()) {
            Ok(row) => rows.push(row),
            Err(error) => bad.push(BadRow {
                list,
                model: serde_json::from_str::<Value>(entry.get())
                    .ok()
                    .and_then(|row| Some(row.get(model_member)?.as_str()?.to_owned())),
                reason: error.to_string(),
            }),
        }
    }
    Ok(rows)
}

pub(super) fn refusal(bytes: &[u8], error_frame: bool) -> Option<(String, String)> {
    let (_, fields) = payload(bytes).ok()?;
    let nested;
    let refusal = if let Some(error) = fields.get("error") {
        nested = serde_json::from_str::<Fields<'_>>(error.get()).ok()?;
        &nested
    } else if error_frame {
        &fields
    } else {
        return None;
    };
    Some((
        field(refusal, "code").ok()?,
        field(refusal, "message").unwrap_or_default(),
    ))
}

pub(super) fn status(bytes: &[u8]) -> Result<CatalogStatusReply, FusiformCatalogError> {
    let (_, fields) = payload(bytes)?;
    Ok(CatalogStatusReply {
        catalog_version: field(&fields, "catalog_version")?,
        trust: fields
            .get("trust")
            .map(|raw| crate::catalog_trust::Trust::decode(raw.get())),
    })
}

#[derive(Debug)]
pub(super) struct CatalogPage {
    source: Option<String>,
    catalog_version: i64,
    resolved_at_ms: i64,
    pub(super) trust_id: Option<String>,
    models: ModelRows,
    pub(super) next_page_token: Option<String>,
    curated: Vec<CatalogCuratedModel>,
    login_methods: Vec<CatalogCuratedModel>,
    quality_scores: Option<QualityScores>,
    overrides: Vec<LocalOverride>,
    bad_rows: Vec<BadRow>,
    /// Time-of-day price schedules served beside the models, decoded per page.
    time_windows: Vec<striatum_core::time_windows::TimeWindowSchedule>,
}

/// A row of `curated`, `login_methods` or `overrides` that can't be read, with
/// the model it names, if it names one.
#[derive(Debug)]
struct BadRow {
    list: &'static str,
    model: Option<String>,
    reason: String,
}

/// A judgment set on this computer in place of the published one. Model Catalog
/// lists it once under the model's canonical id.
#[derive(Debug, Deserialize)]
struct LocalOverride {
    key: String,
    fact: String,
    #[serde(default)]
    local: Option<Value>,
}

/// Tell the exclusions a person set on this computer from the published ones.
fn note_user_exclusions(facts: &mut [FusiformFactUpdate], overrides: &[LocalOverride]) {
    for (mark, workload) in overrides.iter().filter_map(|mark| {
        let workload = mark
            .fact
            .strip_prefix("workload.")?
            .strip_suffix(".excluded")?;
        (mark.local == Some(Value::Bool(true))).then_some((mark, workload))
    }) {
        for fact in facts.iter_mut() {
            let model = fact
                .canonical_id
                .as_deref()
                .filter(|id| !id.trim().is_empty())
                .map_or_else(
                    || format!("{}/{}", fact.provider_id, fact.model_id).into(),
                    std::borrow::Cow::Borrowed,
                );
            if model != mark.key {
                continue;
            }
            if let Some(rules) = fact
                .catalog_efforts
                .as_mut()
                .and_then(|efforts| efforts.workloads.get_mut(workload))
            {
                rules.excluded_by_user = rules.excluded;
            }
        }
    }
}

// These disclosures are validated on every page, but routing does not use them.
// Do not keep their bodies around while the following pages are fetched.
#[derive(Debug, Default)]
struct Disclosures;

impl<'de> Deserialize<'de> for Disclosures {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ArrayVisitor;
        impl<'de> Visitor<'de> for ArrayVisitor {
            type Value = Disclosures;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an array of catalog disclosures")
            }
            fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<Self::Value, S::Error> {
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(Disclosures)
            }
        }
        deserializer.deserialize_seq(ArrayVisitor)
    }
}

#[derive(Debug, Default)]
struct ModelRows(BTreeMap<String, Box<ModelRow>>);

impl<'de> Deserialize<'de> for ModelRows {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Borrowing the row bodies keeps last-wins duplicate keys and the same
        // sorted diagnostic order as the former Value map. Only one row's JSON
        // tree is materialized, then released, while the typed rows accumulate.
        let raw = Fields::deserialize(deserializer)?;
        let mut rows = BTreeMap::new();
        let mut token_rates = TokenRateLists::default();
        for (key, value) in raw {
            let entry = serde_json::from_str(value.get()).map_err(serde::de::Error::custom)?;
            let mut row = Box::new(ModelRow::decode(&key, &entry));
            token_rates.share(&mut row.media_rates);
            rows.insert(key, row);
        }
        Ok(ModelRows(rows))
    }
}

#[derive(Debug)]
struct ModelRow {
    decoded: Result<DecodedModelEntry, String>,
    decommissioned: Option<String>,
    grade: Option<striatum_store::OperatorQuality>,
    media_grade: MediaGrade,
    video: Option<VideoFacts>,
    media_rates: Arc<MediaRates>,
    media_choice_facts: Option<Arc<MediaChoiceFacts>>,
    audio: Option<AudioInputPrice>,
    kind: Option<String>,
    wire_api: bool,
    wire_family: Option<String>,
    name: Option<String>,
}

impl ModelRow {
    fn decode(key: &str, entry: &Value) -> Self {
        let canonical = || {
            entry
                .get("model.canonical_id")
                .and_then(Value::as_str)
                .filter(|id| !id.trim().is_empty())
                .unwrap_or(key)
                .to_owned()
        };
        let decoded = match key
            .split_once('/')
            .filter(|(provider, model)| !provider.is_empty() && !model.is_empty())
        {
            Some((provider, model)) => decode_model_entry(key, provider, model, entry, None),
            None => Err("key is not provider/model".to_string()),
        };
        let readable = decoded.is_ok();
        let media_choice_facts = decoded
            .as_ref()
            .ok()
            .and_then(|row| MediaChoiceFacts::decode(entry, row.fact.model_type.as_deref()));
        Self {
            decoded,
            decommissioned: (entry.get("quality.decommissioned").and_then(Value::as_bool)
                == Some(true))
            .then(canonical),
            grade: entry
                .get("quality.elo")
                .and_then(Value::as_f64)
                .zip(entry.get("quality.eq").and_then(Value::as_f64))
                .map(|(elo, eq)| striatum_store::OperatorQuality {
                    model: canonical(),
                    elo,
                    eq,
                }),
            media_grade: media_grades::catalog_row(entry),
            video: (readable && entry.get("model.type").and_then(Value::as_str) == Some("video"))
                .then(|| VideoFacts::decode(key, entry)),
            media_rates: if readable {
                Arc::new(
                    entry
                        .as_object()
                        .into_iter()
                        .flatten()
                        .filter(|(key, _)| key.starts_with("rate."))
                        .map(|(rate, value)| (rate.clone(), MediaRate::decode(key, rate, value)))
                        .collect(),
                )
            } else {
                Default::default()
            },
            audio: readable.then(|| AudioInputPrice::decode(key, entry)),
            media_choice_facts,
            kind: readable
                .then(|| {
                    entry
                        .get("model.kind")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
                .flatten(),
            name: readable.then(|| model_name(entry)).flatten(),
            wire_api: readable && row_serves_wire_api(entry),
            wire_family: readable
                .then(|| {
                    entry
                        .get("wire.family")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
                .flatten(),
        }
    }
}

/// A map filled in key order splits its nodes and leaves them about half empty.
/// Collecting it again fills every node.
fn pack<M: Default + IntoIterator + FromIterator<M::Item>>(map: &mut M) {
    *map = std::mem::take(map).into_iter().collect();
}

impl CatalogSnapshot {
    /// The snapshot is kept until the next catalog version and has a map entry
    /// for each of thousands of models, so it gives back its spare room.
    fn pack(&mut self) {
        self.facts.shrink_to_fit();
        pack(&mut *self.rates);
        pack(&mut *self.wire_apis);
        pack(&mut *self.wire_api_models);
        pack(&mut self.media_rates);
        pack(&mut self.input_modalities);
        pack(&mut self.names);
        pack(&mut self.model_kinds);
        pack(&mut self.media_choice_facts);
    }
}

impl CatalogPage {
    pub(super) fn read(bytes: &[u8], paged: bool) -> Result<Self, FusiformCatalogError> {
        // The old Value map accepted repeated top-level keys with last-wins
        // semantics. Borrowing raw fields preserves that without a document tree.
        let (_, fields) = payload(bytes)?;
        let source = if paged {
            Some(field(&fields, "source")?)
        } else {
            None
        };
        let next_page_token = if paged {
            for name in ["withheld", "uncertain", "aliased"] {
                let _: Disclosures = optional(&fields, name)?;
            }
            optional(&fields, "next_page_token")?
        } else {
            None
        };
        let catalog_version = field(&fields, "catalog_version")?;
        let resolved_at_ms = field(&fields, "resolved_at_ms")?;
        let trust_id = optional(&fields, "trust_id")?;
        let mut bad_rows = Vec::new();
        let curated = rows(&fields, "curated", "model", &mut bad_rows)?;
        let login_methods = rows(&fields, "login_methods", "model", &mut bad_rows)?;
        let quality_scores = optional(&fields, "quality_scores")?;
        let overrides = rows(&fields, "overrides", "key", &mut bad_rows)?;
        // A malformed schedule is dropped on its own; it never fails the read.
        let time_windows = striatum_core::time_windows::decode_time_windows(
            fields
                .get("time_windows")
                .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok())
                .as_ref(),
        );
        let models = field(&fields, "models")?;
        Ok(Self {
            source,
            catalog_version,
            resolved_at_ms,
            trust_id,
            models,
            next_page_token,
            curated,
            login_methods,
            quality_scores,
            overrides,
            bad_rows,
            time_windows,
        })
    }

    pub(super) fn append(&mut self, mut page: Self) -> Result<(), FusiformCatalogError> {
        if self.source != page.source
            || self.catalog_version != page.catalog_version
            || self.resolved_at_ms != page.resolved_at_ms
            || matches!((&self.quality_scores, &page.quality_scores),
                (Some(first), Some(next)) if first.graded_by != next.graded_by)
        {
            return Err(error("Fusiform catalog page identity changed during read"));
        }
        if page
            .models
            .0
            .keys()
            .any(|key| self.models.0.contains_key(key))
        {
            return Err(error("Fusiform catalog pages repeated a model"));
        }
        match (&mut self.quality_scores, page.quality_scores.take()) {
            (Some(first), Some(next)) => {
                first.graded_at_ms = first.graded_at_ms.max(next.graded_at_ms)
            }
            (scores @ None, Some(next)) => *scores = Some(next),
            _ => {}
        }
        self.models.0.append(&mut page.models.0);
        self.curated.append(&mut page.curated);
        self.login_methods.append(&mut page.login_methods);
        self.overrides.append(&mut page.overrides);
        self.bad_rows.append(&mut page.bad_rows);
        // Pages may repeat the same schedules; keep one copy of each.
        for schedule in page.time_windows {
            if !self.time_windows.contains(&schedule) {
                self.time_windows.push(schedule);
            }
        }
        self.next_page_token = page.next_page_token;
        Ok(())
    }

    pub(super) fn finish(self) -> Result<Arc<CatalogSnapshot>, FusiformCatalogError> {
        // A model without a list of login methods is open to every kind of login,
        // also to a key that is paid per use. A model whose list can't be read is
        // therefore treated like an unreadable model, which keeps its stored row.
        let mut unread_methods = BTreeMap::new();
        let mut left_out = Vec::new();
        for BadRow {
            list,
            model,
            reason,
        } in self.bad_rows
        {
            match model {
                Some(model) if list != "overrides" => {
                    unread_methods.insert(model, format!("its row in {list}: {reason}"));
                }
                Some(model) => left_out.push((format!("{model} in {list}"), reason)),
                None => left_out.push((format!("a row in {list}"), reason)),
            }
        }
        let mut documented = BTreeSet::new();
        let mut auth_methods = BTreeMap::new();
        for (list, rows) in [
            ("curated", self.curated),
            ("login_methods", self.login_methods),
        ] {
            for row in rows {
                let mut methods = row.auth_methods;
                methods.sort();
                methods.dedup();
                match auth_methods.entry(row.model) {
                    Entry::Vacant(entry) => {
                        if list == "login_methods" {
                            documented.insert(entry.key().clone());
                        }
                        entry.insert(methods);
                    }
                    Entry::Occupied(entry) => left_out.push((
                        format!("{} in {list}", entry.key()),
                        "the model is listed twice".to_owned(),
                    )),
                }
            }
        }
        let mut snapshot = CatalogSnapshot {
            cursor: FusiformCatalogCursor {
                catalog_version: self.catalog_version,
                resolved_at_ms: self.resolved_at_ms,
                trust_id: self.trust_id,
            },
            facts: Vec::with_capacity(self.models.0.len()),
            model_index: std::collections::HashMap::with_capacity(self.models.0.len()),
            rates: Default::default(),
            wire_apis: Default::default(),
            wire_api_models: Default::default(),
            model_kinds: BTreeMap::new(),
            input_modalities: BTreeMap::new(),
            audio_input_prices: BTreeMap::new(),
            media_grades: BTreeMap::new(),
            local_grades: Default::default(),
            media_rates: BTreeMap::new(),
            media_choice_facts: BTreeMap::new(),
            video_facts: BTreeMap::new(),
            names: BTreeMap::new(),
            quality_scores: self.quality_scores,
            grades: BTreeMap::new(),
            decommissioned: BTreeMap::new(),
            retained: BTreeSet::new(),
            time_windows: self.time_windows,
        };
        let has_person_grades = snapshot
            .quality_scores
            .as_ref()
            .is_some_and(|scores| media_grades::is_person_grade_source(&scores.graded_by));
        let mut unreadable = Vec::new();
        let mut token_rates = TokenRateLists::default();
        let mut modality_lists: BTreeSet<Arc<Vec<String>>> = BTreeSet::new();
        for (key, row) in self.models.0 {
            let mut row = *row;
            // Each page shared its own lists; share them across pages too.
            token_rates.share(&mut row.media_rates);
            if let Some(reason) = unread_methods.remove(&key) {
                row.decoded = row.decoded.and(Err(reason));
            }
            if let Some(model) = row.decommissioned {
                snapshot.decommissioned.insert(key.clone(), model);
            }
            if has_person_grades {
                if let Some(grade) = row.grade {
                    snapshot.grades.insert(key.clone(), grade);
                }
                if !row.media_grade.is_empty() {
                    snapshot.media_grades.insert(key.clone(), row.media_grade);
                }
            }
            match row.decoded {
                Ok(DecodedModelEntry {
                    mut fact,
                    rates,
                    input_modalities,
                }) => {
                    fact.auth_methods = auth_methods.remove(&key);
                    fact.login_methods_documented = documented.contains(&key);
                    snapshot
                        .model_index
                        .insert(key.clone(), snapshot.facts.len());
                    snapshot.facts.push(fact);
                    snapshot.rates.insert(key.clone(), Arc::new(rates));
                    if let Some(modalities) = input_modalities {
                        // The whole catalog has a handful of distinct lists.
                        let shared = match modality_lists.get(&modalities) {
                            Some(shared) => Arc::clone(shared),
                            None => {
                                let shared = Arc::new(modalities);
                                modality_lists.insert(Arc::clone(&shared));
                                shared
                            }
                        };
                        snapshot.input_modalities.insert(key.clone(), shared);
                    }
                    snapshot.media_rates.insert(key.clone(), row.media_rates);
                    if let Some(fields) = row.media_choice_facts {
                        snapshot.media_choice_facts.insert(key.clone(), fields);
                    }
                    if let Some(audio) = row
                        .audio
                        .filter(|audio| *audio != AudioInputPrice::default())
                    {
                        snapshot.audio_input_prices.insert(key.clone(), audio);
                    }
                    if let Some(video) = row.video {
                        snapshot.video_facts.insert(key.clone(), video);
                    }
                    if let Some(kind) = row.kind {
                        snapshot.model_kinds.insert(key.clone(), kind);
                    }
                    if let Some(name) = row.name {
                        snapshot.names.insert(key.clone(), name);
                    }
                    if row.wire_api {
                        snapshot.wire_api_models.insert(key.clone());
                    }
                    if let Some(family) = row.wire_family {
                        snapshot.wire_apis.insert(key, family);
                    }
                }
                Err(reason) => {
                    if let Some((provider, model)) = key
                        .split_once('/')
                        .filter(|(p, m)| !p.is_empty() && !m.is_empty())
                    {
                        snapshot
                            .retained
                            .insert((provider.to_owned(), model.to_owned()));
                    }
                    unreadable.push((key, reason));
                }
            }
        }
        report_unreadable_entries_once(self.catalog_version, &unreadable);
        // These name no model of this catalog.
        left_out.extend(unread_methods);
        report_left_out_rows_once(self.catalog_version, &left_out);
        super::speed_twins::validate_bases(&mut snapshot.facts);
        note_user_exclusions(&mut snapshot.facts, &self.overrides);
        snapshot.pack();
        Ok(Arc::new(snapshot))
    }
}
