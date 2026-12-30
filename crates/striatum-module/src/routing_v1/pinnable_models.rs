//! Read-only search over the exact pins a consumer can use now.

use std::cmp::Ordering;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use cortexkit_role_routing::errors::Refusal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use striatum_core::{CapacityId, RouteId};

use super::{
    provider_refusal,
    row_details::{self, Row},
    select::pin_trials::{admit_consumer, BlockedPin, UsablePin},
    source_inventory::{stamped_settings, Candidate, SourceInventory},
    Caller, Deps,
};

#[cfg(test)]
#[path = "pinnable_models_cost_tests.rs"]
mod cost_tests;
#[cfg(test)]
#[path = "pinnable_models_effects_tests.rs"]
mod effects_tests;
#[cfg(test)]
#[path = "pinnable_models_equivalence_tests.rs"]
mod equivalence_tests;
#[cfg(test)]
#[path = "pinnable_models_tests.rs"]
mod tests;

pub(super) struct Request<'a> {
    pub consumer: &'a str,
    pub query: &'a str,
    pub limit: Option<usize>,
    pub cursor: Option<&'a str>,
}

#[derive(Debug)]
pub(super) struct Page {
    pub catalog_version: String,
    pub rows: Vec<Row>,
    pub next_cursor: Option<String>,
}

pub(super) async fn search(
    request: Request<'_>,
    caller: &Caller,
    deps: &Deps<'_>,
) -> Result<Page, Refusal> {
    let query = Query::new(request.query)?;
    let limit = page_limit(request.limit)?;
    // Neither a caller who cannot select for the consumer nor a malformed
    // request should cause a project settings lookup.
    let config = super::operator_config(deps);
    admit_consumer(
        &super::consumers::effective(&config),
        request.consumer,
        caller,
    )?;
    let cursor = request.cursor.map(Cursor::decode).transpose()?;
    let (layers, project) = stamped_settings(request.consumer, caller, deps, &config).await?;
    let mut source =
        SourceInventory::prepare_project(request.consumer, caller, deps, &layers, project.as_ref())
            .await?;
    let binding = Binding::new(
        source.catalog_version(),
        request.consumer,
        caller.stamped_project(),
        &query,
    )
    .with_restriction(super::select::project::policies(project.as_ref()));
    let window = page_window(
        source.take_candidates(),
        &query,
        limit,
        binding,
        cursor,
        |pin| source.trial(pin, None),
    )?;
    window.project(|candidate, base| row_details::project(&mut source, candidate, base))
}

#[derive(Debug)]
struct Query(Vec<String>);

impl Query {
    fn new(raw: &str) -> Result<Self, Refusal> {
        if raw.len() > 256 {
            return Err(Refusal::invalid_request(
                "query",
                "Query exceeds 256 UTF-8 bytes.",
            ));
        }
        let words: Vec<_> = words(raw).collect();
        if words.is_empty() && !raw.trim().is_empty() {
            return Err(Refusal::invalid_request(
                "query",
                "Query contains only separators.",
            ));
        }
        Ok(Self(words))
    }

    fn matches(&self, candidate: &Candidate) -> bool {
        if self.0.is_empty() {
            return true;
        }
        // The slash is a separator, so a word can span both identity parts.
        let identity: String = words(candidate.id.provider())
            .chain(words(candidate.id.model()))
            .collect();
        let display: String = candidate
            .display_name
            .as_deref()
            .into_iter()
            .flat_map(words)
            .collect();
        self.0
            .iter()
            .all(|word| identity.contains(word) || display.contains(word))
    }

    fn includes_blocked(&self) -> bool {
        !self.0.is_empty()
    }
}

fn words(text: &str) -> impl Iterator<Item = String> + '_ {
    text.split(|c: char| c.is_whitespace() || matches!(c, '-' | '_' | '.' | '/' | ':'))
        .filter(|part| !part.is_empty())
        .map(str::to_lowercase)
}

fn page_limit(limit: Option<usize>) -> Result<usize, Refusal> {
    let limit = limit.unwrap_or(25);
    if !(1..=100).contains(&limit) {
        return Err(Refusal::invalid_request(
            "limit",
            "Limit must be between 1 and 100.",
        ));
    }
    Ok(limit)
}

type BasePin = Result<UsablePin, BlockedPin>;

#[derive(Debug)]
struct Ranked {
    candidate: Candidate,
    base: BasePin,
}

impl Ranked {
    fn compare(&self, other: &Self) -> Ordering {
        other
            .base
            .is_ok()
            .cmp(&self.base.is_ok())
            // Inventory has already discarded non-finite scores. Using numeric
            // comparison makes +0 and -0 tie like any other equal scores.
            .then_with(|| {
                other
                    .candidate
                    .quality
                    .partial_cmp(&self.candidate.quality)
                    .unwrap_or(Ordering::Equal)
            })
            .then_with(|| self.candidate.id.cmp(&other.candidate.id))
    }
}

#[derive(Debug)]
struct Window {
    catalog_version: String,
    entries: Vec<Ranked>,
    next_cursor: Option<String>,
}

impl Window {
    fn project(
        self,
        mut project: impl FnMut(&Candidate, BasePin) -> Result<Row, Refusal>,
    ) -> Result<Page, Refusal> {
        let rows = self
            .entries
            .into_iter()
            .map(|entry| project(&entry.candidate, entry.base))
            .collect::<Result<_, _>>()?;
        Ok(Page {
            catalog_version: self.catalog_version,
            rows,
            next_cursor: self.next_cursor,
        })
    }
}

fn page_window(
    candidates: Vec<Candidate>,
    query: &Query,
    limit: usize,
    binding: Binding,
    cursor: Option<Cursor>,
    mut base_trial: impl FnMut(RouteId<&str>) -> Result<BasePin, Refusal>,
) -> Result<Window, Refusal> {
    if let Some(cursor) = &cursor {
        cursor.check_binding(&binding)?;
    }
    let mut ranked = Vec::new();
    for candidate in candidates
        .into_iter()
        .filter(|candidate| query.matches(candidate))
    {
        let base = base_trial(RouteId::with_capacity(candidate.id.as_view(), None))?;
        ranked.push(Ranked { candidate, base });
    }
    #[cfg(test)]
    super::pin_search_trace::count(super::pin_search_trace::Event::Sort);
    ranked.sort_unstable_by(Ranked::compare);

    let eligibility = eligibility(&ranked);
    if !query.includes_blocked() {
        ranked.truncate(ranked.partition_point(|entry| entry.base.is_ok()));
    }
    let start = match cursor {
        Some(cursor) => cursor.resume_after(&ranked, eligibility)?,
        None => 0,
    };
    let end = (start + limit).min(ranked.len());
    let next_cursor = if end < ranked.len() {
        Some(Cursor::encode(
            &binding,
            eligibility,
            ranked[end - 1].candidate.id.as_view(),
        )?)
    } else {
        None
    };
    let entries = ranked.into_iter().skip(start).take(end - start).collect();
    Ok(Window {
        catalog_version: binding.catalog_version,
        entries,
        next_cursor,
    })
}

type Fingerprint = [u8; 32];

struct Binding {
    catalog_version: String,
    request: Fingerprint,
}

impl Binding {
    fn new(catalog_version: &str, consumer: &str, project: Option<&str>, query: &Query) -> Self {
        let mut hash = Sha256::new();
        frame(&mut hash, consumer);
        hash.update([u8::from(project.is_some())]);
        if let Some(project) = project {
            frame(&mut hash, project);
        }
        for word in &query.0 {
            frame(&mut hash, word);
        }
        Self {
            catalog_version: catalog_version.to_owned(),
            request: hash.finalize().into(),
        }
    }

    fn with_restriction(mut self, providers: super::select::project::Providers<'_>) -> Self {
        use crate::project_settings::DelegatedProviders;
        if providers.unrestricted() {
            return self;
        }
        let mut hash = Sha256::new();
        hash.update(self.request);
        for rule in providers.rules() {
            match rule {
                None => hash.update([0]),
                Some(DelegatedProviders::Omitted) => hash.update([1]),
                Some(DelegatedProviders::Unusable) => hash.update([2]),
                Some(DelegatedProviders::Allow(ids)) => {
                    hash.update([3]);
                    hash.update((ids.len() as u64).to_le_bytes());
                    for id in ids {
                        frame(&mut hash, id);
                    }
                }
            }
        }
        self.request = hash.finalize().into();
        self
    }
}

fn eligibility(ranked: &[Ranked]) -> Fingerprint {
    let mut hash = Sha256::new();
    for entry in ranked {
        frame(&mut hash, entry.candidate.id.provider());
        frame(&mut hash, entry.candidate.id.model());
        hash.update([u8::from(entry.base.is_ok())]);
    }
    hash.finalize().into()
}

// Lengths preserve word and identity boundaries even when the names contain
// characters that look like delimiters.
fn frame(hash: &mut Sha256, text: &str) {
    hash.update((text.len() as u64).to_le_bytes());
    hash.update(text.as_bytes());
}

const CURSOR_FORMAT: &str = "p1.";

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    catalog_version: String,
    request: Fingerprint,
    eligibility: Fingerprint,
    provider: String,
    model: String,
}

impl Cursor {
    fn encode(
        binding: &Binding,
        eligibility: Fingerprint,
        last: CapacityId<&str>,
    ) -> Result<String, Refusal> {
        let data = Self {
            catalog_version: binding.catalog_version.clone(),
            request: binding.request,
            eligibility,
            provider: last.provider().to_owned(),
            model: last.model().to_owned(),
        };
        let bytes = serde_json::to_vec(&data).map_err(|_| {
            provider_refusal(
                "internal_error",
                "The model search cursor could not be encoded.",
            )
        })?;
        Ok(format!("{CURSOR_FORMAT}{}", URL_SAFE_NO_PAD.encode(bytes)))
    }

    fn decode(token: &str) -> Result<Self, Refusal> {
        token
            .strip_prefix(CURSOR_FORMAT)
            .and_then(|encoded| URL_SAFE_NO_PAD.decode(encoded).ok())
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .ok_or_else(malformed_cursor)
    }

    fn check_binding(&self, binding: &Binding) -> Result<(), Refusal> {
        if self.catalog_version != binding.catalog_version {
            return Err(Refusal::invalid_request(
                "cursor",
                "Cursor is from another catalog version.",
            ));
        }
        if self.request != binding.request {
            return Err(Refusal::invalid_request(
                "cursor",
                "Cursor is from another request.",
            ));
        }
        Ok(())
    }

    fn resume_after(&self, ranked: &[Ranked], eligibility: Fingerprint) -> Result<usize, Refusal> {
        if self.eligibility != eligibility {
            return Err(Refusal::invalid_request(
                "cursor",
                "Cursor is outdated by changed eligibility.",
            ));
        }
        let last = CapacityId::from_parts(self.provider.as_str(), self.model.as_str());
        ranked
            .iter()
            .position(|entry| entry.candidate.id.as_view() == last)
            .map(|index| index + 1)
            .ok_or_else(malformed_cursor)
    }
}

fn malformed_cursor() -> Refusal {
    Refusal::invalid_request("cursor", "Cursor is malformed.")
}
