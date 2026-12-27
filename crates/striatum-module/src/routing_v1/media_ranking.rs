//! Media grades are comparable only within a kind; demand is linear on that scale.

use std::{
    cmp::Ordering,
    collections::{HashMap, HashSet},
};

use striatum_core::{model_identity::CapacityLookup, CapacityId};

use super::{
    engine_capacity, wire, EngineCandidate, EvalScore, FactNumber, NoRouteReason, Refusal,
};
use crate::config_policy::{BelowBarPolicy, ConsumerPolicy};

type Candidate = EngineCandidate<EvalScore, FactNumber>;

/// What decides before grades, level and price.
pub(super) struct Wishes<'a> {
    /// The engines that their module wants used first, best first, as module and
    /// route.
    pub preferred: &'a [(String, CapacityId)],
    /// Whether the request brings words that the engine should know.
    pub words: bool,
}

pub(super) struct Ranked<'a> {
    pub top: Option<f64>,
    pub bar: Option<f64>,
    pub adequate: Vec<&'a Candidate>,
    /// The best engine that its module wants used first.
    pub first: Option<&'a Candidate>,
    /// Engines passed over because another one takes the request's words.
    pub without_words: Vec<&'a Candidate>,
    fallback: Vec<&'a Candidate>,
}

impl<'a> Ranked<'a> {
    pub fn pick(&self, policy: &ConsumerPolicy) -> Result<&'a Candidate, Refusal> {
        self.adequate
            .first()
            .copied()
            .or_else(|| {
                (policy.below_bar != Some(BelowBarPolicy::Refuse))
                    .then(|| self.fallback.first().copied())
                    .flatten()
            })
            .ok_or_else(|| Refusal::no_route(NoRouteReason::NoAvailableModel, None))
    }
}

pub(super) fn rank<'a>(
    request: &wire::SelectEngineRequest,
    candidates: &'a [Candidate],
    grades: &HashMap<CapacityId, f64>,
    top_routes: &HashSet<CapacityId>,
    minimums: &HashMap<CapacityId, f64>,
    policy: &ConsumerPolicy,
    wishes: &Wishes<'_>,
) -> Ranked<'a> {
    let grade = |candidate: &Candidate| {
        grades
            .get(&engine_capacity(candidate) as &dyn CapacityLookup)
            .copied()
            .map(FactNumber)
    };
    let fits = |candidate: &Candidate| {
        wire::select_engine(request, std::slice::from_ref(candidate)).is_ok()
    };
    // The shared matching ignores the fence of a local engine. One that keeps
    // failing must not come first, or every job would wait for its next failure.
    let first: Vec<_> = wishes
        .preferred
        .iter()
        .filter_map(|(module, route)| {
            candidates.iter().find(|candidate| {
                candidate.selected.module.as_ref() == Some(module)
                    && engine_capacity(candidate) == route.as_view()
                    && !candidate.fenced
                    && fits(candidate)
            })
        })
        .collect();
    let comes_first =
        |candidate: &Candidate| first.iter().any(|other| std::ptr::eq(*other, candidate));
    // A local engine that can't take the request's words stands in only when no
    // engine is left that can. It costs nothing and would win by price.
    let takes_words = |candidate: &Candidate| candidate.engine.bias_limit.is_some();
    let words = wishes.words
        && candidates
            .iter()
            .any(|candidate| takes_words(candidate) && fits(candidate));
    let usable = |candidate: &Candidate| (!words || takes_words(candidate)) && fits(candidate);
    let without_words = candidates
        .iter()
        .filter(|candidate| words && !takes_words(candidate) && !comes_first(candidate))
        .filter(|candidate| fits(candidate))
        .collect();
    // Policy, privacy and requirements bound the quality scale. Temporary route
    // and credential fences and account backoff must not lower demand in an outage.
    let top = candidates
        .iter()
        .filter(|candidate| top_routes.contains(&engine_capacity(candidate) as &dyn CapacityLookup))
        .filter(|candidate| {
            let mut static_candidate = (*candidate).clone();
            static_candidate.fenced = false;
            usable(&static_candidate)
        })
        .filter_map(grade)
        .max();
    let bar = policy
        .iq
        .zip(top)
        .map(|(level, top)| FactNumber(super::grade_bar(top.0, level)));
    let identity = |a: &Candidate, b: &Candidate| {
        engine_capacity(a)
            .cmp(&engine_capacity(b))
            .then_with(|| a.selected.module.cmp(&b.selected.module))
            .then_with(|| a.selected.index.cmp(&b.selected.index))
    };
    let minimum = |candidate: &Candidate| {
        minimums
            .get(&engine_capacity(candidate) as &dyn CapacityLookup)
            .copied()
    };
    let unknown_minimum_costs: Vec<_> = candidates
        .iter()
        .filter(|candidate| usable(candidate) && minimum(candidate).is_none())
        .filter_map(|candidate| candidate.cost)
        .collect();
    let cost_order = |a: &Candidate, b: &Candidate| {
        cost_with_minimum(
            a.cost,
            b.cost,
            minimum(a),
            minimum(b),
            &unknown_minimum_costs,
        )
    };
    let all_ungraded = !candidates
        .iter()
        .filter(|candidate| usable(candidate))
        .any(|candidate| grade(candidate).is_some());
    let no_level = |a: &&Candidate, b: &&Candidate| {
        let (a_grade, b_grade) = (grade(a), grade(b));
        b_grade
            .cmp(&a_grade)
            .then_with(|| {
                if all_ungraded {
                    // The published contract gives an entirely ungraded population the
                    // compatibility order: cost before measurement.
                    cost_order(a, b).then_with(|| b.accuracy.cmp(&a.accuracy))
                } else {
                    b.accuracy.cmp(&a.accuracy).then_with(|| cost_order(a, b))
                }
            })
            .then_with(|| identity(a, b))
    };
    let mut fallback: Vec<_> = candidates
        .iter()
        .filter(|candidate| usable(candidate))
        .collect();
    fallback.sort_by(no_level);
    let mut adequate = fallback.clone();
    if let Some(bar) = bar {
        adequate.retain(|candidate| grade(candidate).is_some_and(|grade| grade >= bar));
        adequate.sort_by(|a, b| {
            cost_order(a, b)
                .then_with(|| grade(b).cmp(&grade(a)))
                .then_with(|| b.accuracy.cmp(&a.accuracy))
                .then_with(|| identity(a, b))
        });
    }
    #[cfg(test)]
    super::grade_observer::record(
        policy.iq,
        top.map(|n| n.0),
        bar.map(|n| n.0),
        adequate.len(),
    );
    adequate.retain(|candidate| !comes_first(candidate));
    adequate.splice(0..0, first.iter().copied());
    Ranked {
        top: top.map(|n| n.0),
        bar: bar.map(|n| n.0),
        adequate,
        first: first.first().copied(),
        without_words,
        fallback,
    }
}

fn cost(a: Option<FactNumber>, b: Option<FactNumber>) -> Ordering {
    match (a, b) {
        (Some(a), Some(b)) => a.cmp(&b),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
}

fn cost_with_minimum(
    a_cost: Option<FactNumber>,
    b_cost: Option<FactNumber>,
    a_minimum: Option<f64>,
    b_minimum: Option<f64>,
    unknown_minimum_costs: &[FactNumber],
) -> Ordering {
    cost(a_cost, b_cost).then_with(|| {
        // A mixed known/unknown group must use one tie order throughout.
        // Pairwise minimum comparisons can otherwise form an ordering cycle.
        if a_cost.is_some_and(|cost| unknown_minimum_costs.contains(&cost)) {
            return Ordering::Equal;
        }
        a_minimum
            .zip(b_minimum)
            .map_or(Ordering::Equal, |(a, b)| a.total_cmp(&b))
    })
}

#[cfg(test)]
mod minimum_tests {
    use super::*;

    #[test]
    fn minimum_comparison_is_transitive_for_every_permutation() {
        let rates = [Some(FactNumber(2.0)); 3];
        let minimums = [Some(60.0), None, Some(20.0)];
        let accuracy = [0.9_f64, 0.8, 0.7];
        let unknowns: Vec<_> = rates
            .iter()
            .zip(minimums)
            .filter(|(_, minimum)| minimum.is_none())
            .filter_map(|(cost, _)| *cost)
            .collect();
        let compare = |a: usize, b: usize| {
            cost_with_minimum(rates[a], rates[b], minimums[a], minimums[b], &unknowns)
                .then_with(|| accuracy[b].total_cmp(&accuracy[a]))
        };
        for permutation in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let [a, b, c] = permutation;
            let (ab, bc, ac) = (compare(a, b), compare(b, c), compare(a, c));
            if ab.is_le() && bc.is_le() {
                assert!(ac.is_le(), "non-transitive {permutation:?}");
            }
            if ab.is_ge() && bc.is_ge() {
                assert!(ac.is_ge(), "non-transitive {permutation:?}");
            }
            let mut ordered = permutation;
            ordered.sort_by(|a, b| compare(*a, *b));
            assert_eq!(ordered, [0, 1, 2]);
        }
    }
}
