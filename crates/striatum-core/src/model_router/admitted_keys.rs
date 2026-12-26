//! Which routes of the catalog a selection admitted.

use std::collections::HashSet;
use std::hash::{Hash, Hasher};

/// The route keys of the admitted routes. A set, because a broad selection looks
/// up hundreds of routes among as many admitted ones.
#[derive(Default)]
pub(super) struct AdmittedKeys<'a>(HashSet<Key<'a>>);

/// A type of its own, so that a test can count how often two keys are compared.
#[derive(Eq)]
struct Key<'a>(&'a str);

impl PartialEq for Key<'_> {
    fn eq(&self, other: &Self) -> bool {
        #[cfg(test)]
        tests::KEYS_COMPARED.with(|keys| keys.set(keys.get() + 1));
        self.0 == other.0
    }
}

impl Hash for Key<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.hash(state);
    }
}

impl<'a> FromIterator<&'a str> for AdmittedKeys<'a> {
    fn from_iter<I: IntoIterator<Item = &'a str>>(keys: I) -> Self {
        Self(keys.into_iter().map(Key).collect())
    }
}

impl AdmittedKeys<'_> {
    pub(super) fn contains(&self, route_key: &str) -> bool {
        self.0.contains(&Key(route_key))
    }
}

#[cfg(test)]
mod tests {
    use super::super::candidate_quality_scores;
    use super::*;
    use crate::model_facts::fact_route_key;
    use crate::model_facts_seed::model_facts_seed;

    thread_local! {
        /// How often two route keys were compared.
        pub(super) static KEYS_COMPARED: std::cell::Cell<usize> =
            const { std::cell::Cell::new(0) };
    }

    #[test]
    fn each_candidate_is_compared_with_its_own_key_and_not_with_a_list() {
        let facts: Vec<_> = (0..400)
            .map(|index| {
                let mut fact = model_facts_seed()[0].clone();
                fact.model_id = format!("model-{index}");
                fact
            })
            .collect();
        let keys: Vec<_> = facts.iter().map(fact_route_key).collect();
        let admitted: AdmittedKeys = keys.iter().map(String::as_str).collect();
        KEYS_COMPARED.with(|keys| keys.set(0));
        let candidates = candidate_quality_scores(&facts, &admitted);
        assert!(candidates.iter().all(|candidate| candidate.eligible));
        // A set compares a key with its equal and now and then with one of a
        // similar hash. A list would take 200 comparisons for each candidate.
        let compared = KEYS_COMPARED.with(|keys| keys.get());
        assert!(
            (facts.len()..4 * facts.len()).contains(&compared),
            "{compared} comparisons for {} candidates",
            facts.len()
        );
    }
}
