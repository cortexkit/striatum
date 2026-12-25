//! Look up a catalog fact by provider and model without scanning the catalog.
//!
//! Account admission and retry diagnostics look up the route's fact many times
//! per request, once per catalog route on a refusal. A linear scan over a
//! catalog of hundreds of facts made each lookup cost as much as the work it
//! served, so the context indexes its facts once, on first use.

use super::*;

/// Fact positions by provider, then model. Only the first fact for a
/// provider and model is kept, matching the scan this index replaces.
pub(super) type FactIndex =
    std::collections::HashMap<String, std::collections::HashMap<String, usize>>;

/// The catalog's spelling of each model, by provider and by the model's name in
/// small letters. `None` marks models that differ only in case, so that a name
/// spelled like none of them stands for no model.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct SpellingIndex(
    std::collections::HashMap<String, std::collections::HashMap<String, Option<String>>>,
);

impl SpellingIndex {
    pub(crate) fn of<'a>(facts: impl IntoIterator<Item = &'a striatum_core::ModelFact>) -> Self {
        let mut index = Self::default();
        for fact in facts {
            index
                .0
                .entry(fact.provider_id.clone())
                .or_default()
                .entry(fact.model_id.to_ascii_lowercase())
                .and_modify(|known| {
                    // A model has one fact for each of its variants.
                    if known.as_ref() != Some(&fact.model_id) {
                        *known = None;
                    }
                })
                .or_insert_with(|| Some(fact.model_id.clone()));
        }
        index
    }

    /// How the catalog spells the model that a caller or a setting names.
    /// Model names are compared exactly everywhere, but people and callers may
    /// write one with other capitals. An exact match wins, then the only model
    /// that differs in case alone. Any other name stays as it was written.
    pub(crate) fn spelled<'a>(&'a self, provider: &str, name: &'a str) -> &'a str {
        let name = name.trim();
        self.0
            .get(provider)
            .and_then(|models| models.get(&name.to_ascii_lowercase())?.as_deref())
            .unwrap_or(name)
    }
}

/// [`SpellingIndex::spelled`] for the few callers that look up one name and
/// have no context.
pub(crate) fn catalog_spelling(
    facts: &[striatum_core::ModelFact],
    provider: &str,
    model: &str,
) -> String {
    SpellingIndex::of(facts.iter().filter(|fact| fact.provider_id == provider))
        .spelled(provider, model)
        .to_owned()
}

impl ClassContext {
    /// The first fact for this provider and model, as
    /// `facts.iter().find(..)` would return it.
    pub(super) fn fact_for(
        &self,
        provider: &str,
        model: &str,
    ) -> Option<&striatum_core::ModelFact> {
        let index = self.indexes.facts.get_or_init(|| {
            let mut index = FactIndex::default();
            for (position, fact) in self.facts.iter().enumerate() {
                index
                    .entry(fact.provider_id.clone())
                    .or_default()
                    .entry(fact.model_id.clone())
                    .or_insert(position);
            }
            index.into()
        });
        let position = *index.get(provider)?.get(model)?;
        self.facts.get(position)
    }

    /// [`SpellingIndex::spelled`] for this context's catalog. Its index is built
    /// only for a name that the catalog doesn't hold as it was sent.
    pub(crate) fn catalog_spelling<'a>(&'a self, provider: &str, model: &'a str) -> &'a str {
        let model = model.trim();
        if self.fact_for(provider, model).is_some() {
            return model;
        }
        self.indexes
            .spellings
            .get_or_init(|| SpellingIndex::of(self.facts.iter()).into())
            .spelled(provider, model)
    }

    /// Whether two names stand for different models of the catalog. Names that
    /// it doesn't know can't be told apart, so they aren't taken as different.
    pub(crate) fn are_distinct_models(&self, provider: &str, left: &str, right: &str) -> bool {
        let (left, right) = (
            self.catalog_spelling(provider, left),
            self.catalog_spelling(provider, right),
        );
        left != right
            && [left, right]
                .into_iter()
                .any(|model| self.fact_for(provider, model).is_some())
    }
}
