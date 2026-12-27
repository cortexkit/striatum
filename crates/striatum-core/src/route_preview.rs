//! One task's selection, prepared once and then asked about many demands.
//!
//! Which routes are admitted, what each costs and who has quota do not depend on
//! how difficult the work is. [`RoutePreview`] works those out once, with the
//! functions a live selection uses, and each [`RoutePreview::pick`] then applies
//! only the quality bar, the over-qualification term and the ordering, again
//! through the live functions. A pick must never differ from the one
//! [`crate::model_router::evaluate_model_route_with_concurrency`] makes for the
//! same input.

use std::cell::{OnceCell, RefCell};
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use crate::concurrency_availability::ConcurrencyAvailability;
use crate::model_facts::{
    fact_to_route, ModelFact, ModelRequirements, ModelRoute, ScoreProvenance,
};
use crate::model_router::{
    admit_without_demand, after_plans, all_zero, classify_empty_admission, cost_basis,
    hold_back_paid, merged_runtime_state, normalized_metered_cost, overqualification,
    paid_rejection, plans_busy, price_route, prompt_params, quality_gate, rank_shortlist,
    requirements_are_valid, reserve_rejection, route_is_paid, route_is_uncached, selected_model,
    shortlist_has_task_profiles, subscription_route_covered, surplus_term, wall_rejection,
    HardAdmission, NoRouteError, ObjectiveBreakdown, PricingMode, QualityGate, RankCandidate,
    RecoveryCandidates, RejectedRoute, RouteFailureReason, RouteRuntimeState, RouteTaskProfiles,
    SelectModelRouteInput, SelectedModelRoute, SelectedRouteScore,
};
use crate::provider_model_spec::ExclusionPolicy;
use crate::route_scoring::{DemandBars, Fit};
use crate::routing_config::{
    QualityScale, QualityScaleRecord, RoutingConfig, TopRoutableScores, MIN_BEST_EFFORT_ADEQUACY,
};
use crate::task_profile::TaskProfile;
use crate::RouteId;

/// How many routes after the pick a preview names.
const FOLLOWING: usize = 4;

struct PreviewRoute {
    route: ModelRoute,
    runtime: RouteRuntimeState,
    covered: bool,
    paid: bool,
    uncached: bool,
    metered_cost: f64,
    /// Every account that could serve the route is at its concurrency cap.
    full: bool,
    /// Index into the preview's distinct grades.
    grade: usize,
}

/// Task profiles for one iq, in the order of the preview's routes.
#[derive(PartialEq)]
struct Profiles {
    routes: Vec<Option<TaskProfile>>,
    providers_without_cache_write_reports: HashSet<String>,
}

/// A set of task profiles held by the preview that returned it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ProfileSet(usize);

/// The basis part of a price: the profile set, or which cold-start unit.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum PriceBasis {
    Profile(ProfileSet),
    OutputOnly,
}

/// One price for each admitted route, filled in as demands shortlist them.
type RoutePrices = Vec<OnceCell<ObjectiveBreakdown>>;

/// A candidate that would be alone in its selection.
#[derive(PartialEq)]
struct Alone {
    quality_scale: QualityScale,
    /// Grade and concurrency of the routes its key admits.
    routes: Vec<(usize, bool)>,
}

pub struct RoutePreview<'a> {
    input: SelectModelRouteInput<'a>,
    config: RoutingConfig,
    operator_group: Vec<String>,
    availability_rejections: crate::AvailabilityRejections,
    allow_unscored_decisions: bool,
    admitted: Vec<PreviewRoute>,
    rejected: Vec<RejectedRoute>,
    top_routable: TopRoutableScores,
    quality_scale: QualityScale,
    /// One fact for each distinct grade: routes with equal scores fit every
    /// demand equally, and catalogs repeat a model under many providers.
    grades: Vec<ModelFact>,
    profiles: RefCell<Vec<Rc<Profiles>>>,
    prices: RefCell<HashMap<(PriceBasis, bool), Rc<RoutePrices>>>,
    surcharges: RefCell<HashMap<(u64, PriceBasis, bool), Rc<Vec<OnceCell<f64>>>>>,
}

/// The route picked for one demand.
pub struct PreviewPick {
    pub selected: SelectedModelRoute,
    /// Keys of the routes that follow it, best first.
    pub following: Vec<RouteId>,
    /// No route clears the quality bar, so the closest one was picked.
    pub below_bar: bool,
}

/// A runnable grade at one fixed EQ. Only the IQ scale can change when a
/// settings-page suggestion lowers the bar.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct FixedEqReach {
    pub iq: Option<u8>,
    elo: f64,
    strongest_elo: f64,
    exponent: f64,
    eq: f64,
    eq_fit: f64,
    penalty: f64,
    fixed_iq: Option<f64>,
}

impl FixedEqReach {
    pub fn with_top_score(self, score: f64) -> Option<u8> {
        use crate::routing_config::{demand_bar, fit_ratio, ADEQUACY_FLOOR};
        let score = score.min(self.strongest_elo);
        highest_clearing(|iq| {
            let iq = self.fixed_iq.unwrap_or(iq);
            if iq == 0.0 && self.eq == 0.0 {
                return true;
            }
            let fit = fit_ratio(self.elo, demand_bar(score, iq, self.exponent));
            (iq == 0.0 || fit >= ADEQUACY_FLOOR)
                && (self.eq == 0.0 || self.eq_fit >= ADEQUACY_FLOOR)
                && (fit * iq + self.eq_fit * self.eq) / (iq + self.eq) - self.penalty
                    >= ADEQUACY_FLOOR
        })
    }
}

fn highest_clearing(clears: impl Fn(f64) -> bool) -> Option<u8> {
    if clears(100.0) {
        return Some(100);
    }
    if !clears(0.0) {
        return None;
    }
    let (mut low, mut high) = (0, 100);
    while high - low > 1 {
        let middle = low + (high - low) / 2;
        if clears(f64::from(middle)) {
            low = middle;
        } else {
            high = middle;
        }
    }
    Some(low)
}

/// What a route costs in the unit one selection compares its candidates in.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PreviewCost {
    /// Comparable between the candidates of one demand only.
    pub normalized: f64,
    /// The whole task's price, when the selection prices by task profiles.
    pub task_usd: Option<f64>,
}

fn grade_index(grades: &mut Vec<ModelFact>, fact: &ModelFact) -> usize {
    grades
        .iter()
        .position(|known| {
            known.scores.elo.to_bits() == fact.scores.elo.to_bits()
                && known.scores.eq.to_bits() == fact.scores.eq.to_bits()
                && known.confidence == fact.confidence
        })
        .unwrap_or_else(|| {
            grades.push(fact.clone());
            grades.len() - 1
        })
}

impl<'a> RoutePreview<'a> {
    /// `input.requirements` is ignored: every pick names its own.
    pub fn new(
        input: SelectModelRouteInput<'a>,
        config: RoutingConfig,
        operator_group: &[String],
        availability_rejections: &crate::AvailabilityRejections,
        allow_unscored_decisions: bool,
        concurrency: &ConcurrencyAvailability,
    ) -> Self {
        let HardAdmission {
            admitted,
            rejected,
            top_routable,
            quality_scale,
        } = admit_without_demand(
            &input.facts,
            input.runtime_snapshot.as_ref(),
            ExclusionPolicy {
                operator: &input.operator_exclude_keys,
                computed_operator: &input.computed_operator_exclusions,
                caller: &input.exclude_route_keys,
            },
            operator_group,
            input.required_capabilities,
            &input.available_models,
            &config,
            availability_rejections,
            allow_unscored_decisions,
        );
        let mut rejected = rejected;
        let mut grades = Vec::new();
        let mut kept = Vec::new();
        for (route, runtime) in admitted {
            let held_back = reserve_rejection(&route, &runtime, &input)
                .or_else(|| paid_rejection(&route, &input, &config));
            if let Some(held_back) = held_back {
                rejected.push(held_back);
                continue;
            }
            let covered =
                subscription_route_covered(&route, input.is_subscription_route.as_deref());
            kept.push(PreviewRoute {
                covered,
                paid: route_is_paid(&route, covered, input.runtime_snapshot.as_ref()),
                uncached: route_is_uncached(&input, &route),
                metered_cost: normalized_metered_cost(&route.fact),
                full: concurrency.is_full(route.id().capacity()),
                grade: grade_index(&mut grades, &route.fact),
                route,
                runtime,
            });
        }
        Self {
            input,
            config,
            operator_group: operator_group.to_vec(),
            availability_rejections: availability_rejections.clone(),
            allow_unscored_decisions,
            admitted: kept,
            rejected,
            top_routable,
            quality_scale,
            grades,
            profiles: Default::default(),
            prices: Default::default(),
            surcharges: Default::default(),
        }
    }

    /// Why routes were refused before any demand was applied. A failed pick
    /// leaves this list out of its error, because it is the same for every one.
    pub fn rejected(&self) -> &[RejectedRoute] {
        &self.rejected
    }

    /// Hold the profiles a lookup returned for one iq. Lookups that return the
    /// same profiles, as within one iq bucket, share a set and its prices.
    pub fn hold_profiles(
        &self,
        profiles: &RouteTaskProfiles,
        providers_without_cache_write_reports: HashSet<String>,
    ) -> ProfileSet {
        let set = Profiles {
            routes: self
                .admitted
                .iter()
                .map(|route| profiles.get(route.route.id()).cloned())
                .collect(),
            providers_without_cache_write_reports,
        };
        let mut held = self.profiles.borrow_mut();
        let index = held
            .iter()
            .position(|known| **known == set)
            .unwrap_or_else(|| {
                held.push(Rc::new(set));
                held.len() - 1
            });
        ProfileSet(index)
    }

    fn bars(&self, requirements: &ModelRequirements) -> DemandBars {
        DemandBars::new(requirements, self.quality_scale, &self.config)
    }

    fn gate(&self, fits: &[Fit], grades: impl Iterator<Item = usize> + Clone) -> QualityGate {
        quality_gate(
            grades.map(|grade| (fits[grade].adequacy, fits[grade].clears)),
            self.config.allow_best_effort,
            self.input
                .min_best_effort_adequacy
                .unwrap_or(MIN_BEST_EFFORT_ADEQUACY),
        )
    }

    fn demand_is_valid(&self, requirements: &ModelRequirements) -> bool {
        requirements_are_valid(requirements)
            && self.config.demand_exponent.is_finite()
            && self.config.demand_exponent > 0.0
            && (!all_zero(requirements)
                || self
                    .input
                    .required_capabilities
                    .is_some_and(|c| c.vision == Some(true) || c.min_context.is_some()))
    }

    fn use_task_profiles(&self, shortlist: &[usize], profiles: &Profiles) -> bool {
        shortlist_has_task_profiles(shortlist, |idx| profiles.routes[idx].is_some())
    }

    fn empty<T>(&self) -> Rc<Vec<OnceCell<T>>> {
        Rc::new(self.admitted.iter().map(|_| OnceCell::new()).collect())
    }

    fn price(
        &self,
        idx: usize,
        basis: PriceBasis,
        profiles: &Profiles,
        best_effort: bool,
    ) -> ObjectiveBreakdown {
        let route = &self.admitted[idx];
        price_route(
            &route.route,
            &route.runtime,
            route.covered,
            cost_basis(
                &route.route,
                matches!(basis, PriceBasis::Profile(_)).then(|| {
                    profiles.routes[idx]
                        .as_ref()
                        .expect("profile pricing requires one for every shortlisted route")
                }),
                &profiles.providers_without_cache_write_reports,
            ),
            self.input.target_is_head,
            best_effort,
        )
        .0
    }

    /// Pick for one demand. `enforce_concurrency` passes over routes whose
    /// accounts are all at their cap.
    ///
    /// The answer doesn't explain the choice or list the other candidates,
    /// and an error carries only the rejections this demand caused.
    pub fn pick(
        &self,
        requirements: ModelRequirements,
        set: ProfileSet,
        enforce_concurrency: Option<&ConcurrencyAvailability>,
    ) -> Result<PreviewPick, NoRouteError> {
        if !self.demand_is_valid(&requirements) {
            return Err(refused(
                RouteFailureReason::InvalidRequirements,
                requirements,
            ));
        }
        if self.admitted.is_empty() {
            return Err(refused(
                classify_empty_admission(&self.rejected),
                requirements,
            ));
        }
        let bars = self.bars(&requirements);
        let fits: Vec<Fit> = self.grades.iter().map(|grade| bars.fit(grade)).collect();
        let mut gate = self.gate(&fits, self.admitted.iter().map(|route| route.grade));
        if let Some(reason) = gate.refusal {
            return Err(refused(reason, requirements));
        }
        let held = hold_back_paid(&mut gate, &self.config, |idx| {
            let route = &self.admitted[idx];
            (route.covered, route.paid)
        });
        let profiles = self.profiles.borrow()[set.0].clone();
        let use_profiles = self.use_task_profiles(&gate.shortlist, &profiles);
        let basis = price_basis(use_profiles, set);
        let prices = self
            .prices
            .borrow_mut()
            .entry((basis, gate.best_effort))
            .or_insert_with(|| self.empty())
            .clone();
        // The surcharge depends on the iq but not on the eq.
        let surcharges = self
            .surcharges
            .borrow_mut()
            .entry((requirements.iq.to_bits(), basis, gate.best_effort))
            .or_insert_with(|| self.empty())
            .clone();
        let candidates: Vec<_> = gate
            .shortlist
            .iter()
            .map(|&idx| {
                let route = &self.admitted[idx];
                let objective =
                    prices[idx].get_or_init(|| self.price(idx, basis, &profiles, gate.best_effort));
                let surcharge = *surcharges[idx].get_or_init(|| {
                    overqualification(
                        objective,
                        &route.route.fact,
                        &requirements,
                        self.quality_scale,
                        &self.config,
                    )
                    .map_or(0.0, |term| term.surcharge)
                });
                RankCandidate {
                    route: &route.route,
                    objective,
                    cost_with_term: objective.selection_cost + surcharge,
                    overqualified: surcharge > 0.0,
                    adequacy: fits[route.grade].adequacy,
                    raw_adequacy: fits[route.grade].raw_adequacy,
                    quota_abundance: route.runtime.quota_abundance,
                    uncached: route.uncached,
                    metered_cost: route.metered_cost,
                }
            })
            .collect();
        let ranking = rank_shortlist(&candidates, gate.best_effort, 1 + FOLLOWING, |position| {
            enforce_concurrency.is_none() || !self.admitted[gate.shortlist[position]].full
        });
        let plans_busy = plans_busy(
            &self.config,
            gate.best_effort,
            gate.shortlist.iter().map(|&idx| {
                let route = &self.admitted[idx];
                (route.covered, enforce_concurrency.is_some() && route.full)
            }),
        );
        let Some(&winner) = ranking.order.first() else {
            let full: Vec<_> = candidates
                .iter()
                .map(|candidate| candidate.route.id().clone())
                .collect();
            let mut error = enforce_concurrency
                .expect("only a concurrency cap empties a ranked shortlist")
                .refusal(&full);
            error.rejected.extend(
                held.into_iter()
                    .map(|idx| after_plans(self.admitted[idx].route.id().clone())),
            );
            error.requirements = Some(requirements);
            error.plans_busy = plans_busy;
            return Err(error);
        };
        let chosen = &candidates[winner];
        let mut objective = chosen.objective.clone();
        objective.overqualification = chosen.cost_with_term - objective.selection_cost;
        objective.selection_cost = chosen.cost_with_term;
        Ok(PreviewPick {
            selected: SelectedModelRoute {
                model: selected_model(&chosen.route.fact),
                route_id: chosen.route.id().clone(),
                score: SelectedRouteScore {
                    candidates: Vec::new(),
                    adequacy: chosen.adequacy,
                    raw_adequacy: chosen.raw_adequacy,
                    selection_cost: chosen.cost_with_term,
                    metrics: Default::default(),
                    objective,
                    also_adequate: Vec::new(),
                    pricing_mode: if use_profiles {
                        PricingMode::Basket
                    } else {
                        PricingMode::OutputOnly
                    },
                    pricing_fallback: None,
                    quality_scale: QualityScaleRecord::for_config(self.quality_scale, &self.config),
                },
                prompt_params: prompt_params(&chosen.route.fact),
                rejected: Vec::new(),
                explanation: Vec::new(),
                below_floor: None,
                priced_with_basket: use_profiles,
                slot_saturation: None,
                plans_busy,
            },
            following: ranking.order[1..]
                .iter()
                .map(|&position| candidates[position].route.id().clone())
                .collect(),
            below_bar: gate.best_effort,
        })
    }

    /// The candidates among `keys` that a selection offered only that key would
    /// admit. Keys that no demand can tell apart are held once.
    pub fn alone<'k>(
        &self,
        keys: impl Iterator<Item = RouteId<&'k str>>,
        concurrency: &ConcurrencyAvailability,
    ) -> AloneCandidates {
        let admit = |facts: &[ModelFact], available: &crate::RouteSet| {
            admit_without_demand(
                facts,
                self.input.runtime_snapshot.as_ref(),
                ExclusionPolicy {
                    operator: &self.input.operator_exclude_keys,
                    computed_operator: &self.input.computed_operator_exclusions,
                    caller: &self.input.exclude_route_keys,
                },
                &self.operator_group,
                self.input.required_capabilities,
                available,
                &self.config,
                &self.availability_rejections,
                self.allow_unscored_decisions,
            )
        };
        // Routes known to be reachable raise the bar even when they cannot be
        // offered, so they count for every candidate.
        let reachable = admit(&self.input.facts, &crate::RouteSet::default()).top_routable;
        let mut by_key: HashMap<RouteId<&str>, Vec<usize>> = HashMap::new();
        for (idx, fact) in self.input.facts.iter().enumerate() {
            let route = fact.route_id();
            if route.variant().is_some() {
                by_key
                    .entry(RouteId::with_capacity(*route.capacity(), None))
                    .or_default()
                    .push(idx);
            }
            by_key.entry(route).or_default().push(idx);
        }
        let mut grades = Vec::new();
        let mut found: Vec<Alone> = Vec::new();
        for key in keys {
            let facts: Vec<ModelFact> = by_key
                .get(&key)
                .into_iter()
                .flatten()
                .map(|&idx| self.input.facts[idx].clone())
                .collect();
            let available = facts.iter().map(ModelFact::route_id).collect();
            let admission = admit(&facts, &available);
            let mut top_routable = admission.top_routable;
            top_routable.elo = top_routable.elo.max(reachable.elo);
            top_routable.eq = top_routable.eq.max(reachable.eq);
            let routes: Vec<_> = admission
                .admitted
                .into_iter()
                .filter(|(route, runtime)| {
                    reserve_rejection(route, runtime, &self.input).is_none()
                        && paid_rejection(route, &self.input, &self.config).is_none()
                })
                .map(|(route, _)| {
                    (
                        grade_index(&mut grades, &route.fact),
                        concurrency.is_full(route.id().capacity()),
                    )
                })
                .collect();
            let candidate = Alone {
                quality_scale: QualityScale::for_request(top_routable, &self.config),
                routes,
            };
            if !candidate.routes.is_empty() && !found.contains(&candidate) {
                found.push(candidate);
            }
        }
        AloneCandidates { grades, found }
    }

    /// Whether any of them would be picked for this demand.
    pub fn any_alone_serves(
        &self,
        candidates: &AloneCandidates,
        requirements: &ModelRequirements,
        enforce_concurrency: bool,
    ) -> bool {
        self.demand_is_valid(requirements)
            && candidates.found.iter().any(|candidate| {
                let bars = DemandBars::new(requirements, candidate.quality_scale, &self.config);
                let fits: Vec<Fit> = candidate
                    .routes
                    .iter()
                    .map(|(grade, _)| bars.fit(&candidates.grades[*grade]))
                    .collect();
                self.gate(&fits, 0..fits.len())
                    .shortlist
                    .iter()
                    .any(|&at| !(enforce_concurrency && candidate.routes[at].1))
            })
    }

    /// The strongest scores among the routes the request could receive, and the
    /// scale its bars are drawn on.
    pub fn scale(&self) -> (TopRoutableScores, QualityScale) {
        (self.top_routable, self.quality_scale)
    }

    /// The facts the candidates are judged by, with the scores of the effort
    /// each would run at.
    pub fn facts(&self) -> &[ModelFact] {
        &self.input.facts
    }

    /// Whether this grade clears the bar of a demand on the scale in force.
    pub fn clears(&self, fact: &ModelFact, requirements: &ModelRequirements) -> bool {
        self.bars(requirements).fit(fact).clears
    }

    /// Whether a route would be good enough for this demand, if nothing held it
    /// back.
    pub fn could_serve(&self, route: RouteId<&str>, requirements: &ModelRequirements) -> bool {
        self.demand_is_valid(requirements)
            && self
                .input
                .facts
                .iter()
                .filter(|fact| fact.route_id() == route)
                .any(|fact| {
                    let fits = [self.bars(requirements).fit(fact)];
                    !self.gate(&fits, 0..1).shortlist.is_empty()
                })
    }

    /// Highest clearing IQ for each grade selection can actually run, without
    /// building another scorer or pricing any of the routes again.
    pub fn fixed_eq_reaches<'s>(
        &'s self,
        eq: f64,
        fixed_iq: Option<f64>,
        includes: impl Fn(&RouteId) -> bool + 's,
    ) -> impl Iterator<Item = (&'s RouteId, FixedEqReach)> + 's {
        use crate::routing_config::{demand_bar, fit_ratio, UNKNOWN_FACT_CONFIDENCE_PENALTY};
        self.admitted.iter().filter_map(move |route| {
            let fact = &route.route.fact;
            if fact.score_provenance == ScoreProvenance::Unscored || route.full {
                return None;
            }
            let id = route.route.id();
            if !includes(id) {
                return None;
            }
            let iq = highest_clearing(|iq| {
                self.clears(
                    fact,
                    &ModelRequirements {
                        iq: fixed_iq.unwrap_or(iq),
                        eq,
                    },
                )
            });
            Some((
                id,
                FixedEqReach {
                    iq,
                    elo: fact.scores.elo,
                    strongest_elo: self.top_routable.elo,
                    exponent: self.config.demand_exponent,
                    eq,
                    eq_fit: if eq == 0.0 {
                        1.0
                    } else {
                        fit_ratio(
                            fact.scores.eq,
                            demand_bar(self.quality_scale.eq, eq, self.config.demand_exponent),
                        )
                    },
                    penalty: if fact.confidence == crate::model_facts::Confidence::Unknown {
                        UNKNOWN_FACT_CONFIDENCE_PENALTY
                    } else {
                        0.0
                    },
                    fixed_iq,
                },
            ))
        })
    }

    /// Whether this grade is so far above the demand that selection prefers a
    /// weaker model at a similar price.
    pub fn overqualified(&self, fact: &ModelFact, requirements: &ModelRequirements) -> bool {
        surplus_term(fact, requirements, self.quality_scale, &self.config).is_some()
    }

    /// The highest whole demand on each axis, 0 to 100, whose bar this grade
    /// clears on the quality scale in force. `None` without a score.
    pub fn reach(&self, fact: &ModelFact) -> Option<(u8, u8)> {
        if fact.score_provenance == ScoreProvenance::Unscored {
            return None;
        }
        let highest = |demand: fn(f64) -> ModelRequirements| {
            // A harder demand never makes a route fit better.
            let (mut clears, mut misses) = (0_u8, 101_u8);
            while misses - clears > 1 {
                let middle = clears + (misses - clears) / 2;
                if self.clears(fact, &demand(f64::from(middle))) {
                    clears = middle;
                } else {
                    misses = middle;
                }
            }
            clears
        };
        Some((
            highest(|iq| ModelRequirements { iq, eq: 0.0 }),
            highest(|eq| ModelRequirements { iq: 0.0, eq }),
        ))
    }

    /// Price every fact of the preview, usable or not, in the unit the
    /// selection for this demand compares its candidates in.
    pub fn costs(
        &self,
        requirements: &ModelRequirements,
        set: ProfileSet,
        others: &RouteTaskProfiles,
    ) -> HashMap<RouteId, PreviewCost> {
        let profiles = self.profiles.borrow()[set.0].clone();
        let bars = self.bars(requirements);
        let fits: Vec<Fit> = self.grades.iter().map(|grade| bars.fit(grade)).collect();
        let gate = self.gate(&fits, self.admitted.iter().map(|route| route.grade));
        let shortlist = if gate.shortlist.is_empty() {
            (0..self.admitted.len()).collect()
        } else {
            gate.shortlist
        };
        let use_profiles = self.use_task_profiles(&shortlist, &profiles);
        let usable: HashMap<_, usize> = self
            .admitted
            .iter()
            .enumerate()
            .map(|(idx, route)| (route.route.id(), idx))
            .collect();
        self.input
            .facts
            .iter()
            .filter_map(|fact| {
                let route = fact_to_route(fact);
                let profile = usable
                    .get(route.id())
                    .and_then(|&idx| profiles.routes[idx].as_ref())
                    .or_else(|| others.get(route.id()));
                if use_profiles && profile.is_none() {
                    return None;
                }
                let runtime = merged_runtime_state(
                    route.id().as_view(),
                    self.input.runtime_snapshot.as_ref(),
                );
                let covered =
                    subscription_route_covered(&route, self.input.is_subscription_route.as_deref());
                let (objective, _) = price_route(
                    &route,
                    &runtime,
                    covered,
                    cost_basis(
                        &route,
                        profile.filter(|_| use_profiles),
                        &profiles.providers_without_cache_write_reports,
                    ),
                    self.input.target_is_head,
                    gate.best_effort,
                );
                (!objective.price_unknown).then(|| {
                    let task_usd = objective
                        .task_pricing
                        .as_ref()
                        .filter(|price| price.price_unit == "task")
                        .and_then(|price| price.final_cost_usd);
                    (
                        route.id().clone(),
                        PreviewCost {
                            normalized: objective.cost + objective.quota,
                            task_usd,
                        },
                    )
                })
            })
            .collect()
    }

    /// Whether plan quota pays for a route.
    pub fn covered(&self, fact: &ModelFact) -> bool {
        subscription_route_covered(
            &fact_to_route(fact),
            self.input.is_subscription_route.as_deref(),
        )
    }

    /// The timed wall, refused credential or keep-free margin that holds back a
    /// route, whether or not the settings allow it.
    pub fn runtime_block(&self, fact: &ModelFact) -> Option<RejectedRoute> {
        let snapshot = self.input.runtime_snapshot.as_ref()?;
        let route = fact_to_route(fact);
        let runtime = merged_runtime_state(route.id().as_view(), Some(snapshot));
        wall_rejection(&route, &runtime, snapshot.now)
            .or_else(|| reserve_rejection(&route, &runtime, &self.input))
    }

    /// The earliest of these recoveries that this demand could use.
    pub fn earliest_recovery(
        &self,
        recoveries: &EarliestRecoveries,
        requirements: &ModelRequirements,
    ) -> Option<(f64, crate::RouteId)> {
        recoveries.0.earliest(|fact, scale| {
            DemandBars::new(requirements, scale, &self.config)
                .fit(fact)
                .clears
        })
    }
}

/// Candidates that would each be alone in their selection.
pub struct AloneCandidates {
    grades: Vec<ModelFact>,
    found: Vec<Alone>,
}

/// Timed recoveries reduced to the earliest of each grade.
pub struct EarliestRecoveries(RecoveryCandidates);

impl EarliestRecoveries {
    pub fn new(mut candidates: RecoveryCandidates) -> Self {
        candidates.routes.sort_by(|a, b| {
            a.0.total_cmp(&b.0)
                .then_with(|| crate::model_identity::compare_legacy_route_keys(a.1.id(), b.1.id()))
        });
        let mut grades = Vec::new();
        candidates.routes.retain(|(_, route)| {
            let known = grades.len();
            grade_index(&mut grades, &route.fact) == known
        });
        Self(candidates)
    }
}

fn price_basis(use_profiles: bool, set: ProfileSet) -> PriceBasis {
    if use_profiles {
        PriceBasis::Profile(set)
    } else {
        PriceBasis::OutputOnly
    }
}

fn refused(reason: RouteFailureReason, requirements: ModelRequirements) -> NoRouteError {
    NoRouteError {
        candidates: Vec::new(),
        reason,
        message: String::new(),
        rejected: Vec::new(),
        requirements: Some(requirements),
        best_rejected: None,
        earliest_reset: None,
        earliest_reset_route: None,
        adequate_blockers: Default::default(),
        quality_scale: None,
        plans_busy: false,
    }
}
