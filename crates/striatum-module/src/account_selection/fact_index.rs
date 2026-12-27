//! Look up a catalog fact by provider and model without scanning the catalog.
//!
//! Account admission and retry diagnostics look up the route's fact many times
//! per request, once per catalog route on a refusal. A linear scan over a
//! catalog of hundreds of facts made each lookup cost as much as the work it
//! served, so each prepared catalog has an index of its facts.

use super::*;

/// Fact positions by provider, then model. Only the first fact for a
/// provider and model is kept, matching the scan this index replaces.
#[derive(Clone, Debug)]
pub(super) struct FactPosition {
    pub(super) first: usize,
    pub(super) only_base: bool,
}

pub(super) type FactIndex =
    std::collections::HashMap<String, std::collections::HashMap<String, FactPosition>>;

pub(super) fn index(facts: &[striatum_core::ModelFact]) -> FactIndex {
    let mut index = FactIndex::default();
    for (position, fact) in facts.iter().enumerate() {
        index
            .entry(fact.provider_id.clone())
            .or_default()
            .entry(fact.model_id.clone())
            .and_modify(|entry| entry.only_base = false)
            .or_insert(FactPosition {
                first: position,
                only_base: fact.route_id().variant().is_none(),
            });
    }
    index
}

/// The catalog's spelling of each model, by provider and by the model's name in
/// small letters. `None` marks models that differ only in case, so that a name
/// spelled like none of them stands for no model.
#[derive(Debug, Default, PartialEq, Eq)]
#[cfg_attr(test, derive(Clone))]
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
        self.known(provider, name)
            .and_then(|known| known.as_deref())
            .unwrap_or(name)
    }

    /// The models of `provider` that are spelled like `name` but for capitals:
    /// the only one, or `None` inside when there are several.
    fn known(&self, provider: &str, name: &str) -> Option<&Option<String>> {
        self.0.get(provider)?.get(&name.to_ascii_lowercase())
    }

    /// Whether a model of `provider` is spelled like `model` but for its
    /// capitals.
    fn has_twin(&self, provider: &str, model: &str) -> bool {
        self.known(provider, model)
            .is_some_and(|known| known.as_deref() != Some(model))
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
    /// The catalog rows as this request sees them. An engine's neutral row
    /// stands for the catalog's own rows of that model.
    pub(crate) fn facts(&self) -> impl Iterator<Item = &striatum_core::ModelFact> {
        let engine = self.engine_fact.as_deref();
        self.catalog
            .facts
            .iter()
            .filter(move |fact| engine.is_none_or(|engine| !same_model(engine, fact)))
            .chain(engine)
    }

    /// The first of [`Self::facts`] for this provider and model.
    pub(super) fn fact_for(
        &self,
        provider: &str,
        model: &str,
    ) -> Option<&striatum_core::ModelFact> {
        self.engine_fact
            .as_deref()
            .filter(|engine| engine.provider_id == provider && engine.model_id == model)
            .or_else(|| self.catalog.fact(provider, model))
    }

    /// The runners' reach over the rows that this request sees.
    pub(super) fn runner_registry(&self) -> crate::routing_v1::runners::Registry {
        let facts = match &self.engine_fact {
            None => std::borrow::Cow::Borrowed(self.catalog.facts.as_slice()),
            Some(_) => self.facts().cloned().collect(),
        };
        crate::routing_v1::runners::Registry::build(
            self.config.as_ref(),
            &self.credentials,
            &facts,
            self.now_ms.max(0) as u64,
        )
    }

    /// [`SpellingIndex::spelled`] for the rows that this request sees.
    pub(crate) fn catalog_spelling<'a>(&'a self, provider: &str, model: &'a str) -> &'a str {
        let model = model.trim();
        if self.fact_for(provider, model).is_some() {
            return model;
        }
        let spellings = &self.catalog.spellings;
        match self.engine_fact.as_deref().filter(|engine| {
            engine.provider_id == provider && engine.model_id.eq_ignore_ascii_case(model)
        }) {
            // The engine's row is one more model that the name could stand for.
            Some(engine) if spellings.has_twin(provider, &engine.model_id) => model,
            Some(engine) => &engine.model_id,
            None => spellings.spelled(provider, model),
        }
    }

    /// Whether two names stand for different models of the catalog. Names that
    /// it doesn't know can't be told apart, so they aren't taken as different.
    pub(crate) fn are_distinct_models(&self, provider: &str, left: &str, right: &str) -> bool {
        let spelled = |model| {
            striatum_core::CapacityId::from_parts(provider, self.catalog_spelling(provider, model))
        };
        let (left, right) = (spelled(left), spelled(right));
        left != right
            && [left, right].into_iter().any(|capacity| {
                self.fact_for(capacity.provider(), capacity.model())
                    .is_some()
            })
    }
}

fn same_model(left: &striatum_core::ModelFact, right: &striatum_core::ModelFact) -> bool {
    left.provider_id == right.provider_id && left.model_id == right.model_id
}
