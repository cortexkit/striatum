//! Answers one task's selection for many demands from one prepared state.
//!
//! [`super::select_at_tier_attempt`] prepares facts, prices and accounts as for
//! any preview, then hands its [`Selection`] here. Each demand goes through
//! [`Selection::decide`] like a live request. The only difference is that the
//! scorer reads [`Prepared`], which keeps what does not depend on the demand,
//! and leaves out the explanation of each choice.

use std::cell::{Cell, OnceCell, RefCell};
use std::rc::Rc;

use striatum_core::billing::RouteBilling;
use striatum_core::route_preview::{
    AloneCandidates, EarliestRecoveries, FixedEqReach, PreviewCost, ProfileSet, RoutePreview,
};

use super::choose::{refusal_code_and_reason, Undecided};
use super::*;
use crate::account_selection::class_context::LoginConditions;
use crate::routing_v1::task_preview::{
    Candidate, DemandPoint, Fit, LadderEntry, PickedRoute, PointOutcome, PreviewRefusal, Quality,
    Reach, Readiness, RefusedBy, RouteChoice, TaskPreview, Why,
};

/// How many routes after the pick an answer names.
const FOLLOWING: usize = 4;

pub(in crate::routing_v1) async fn evaluate(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    view: &Evaluation<'_>,
    profile_lookup: &ProfileLookup,
) -> Result<Value, Refusal> {
    let shared = RequestInputs::read(deps, Some(view))?;
    let (layers, _) = crate::routing_v1::scoped_settings(
        None,
        caller,
        deps,
        &shared.operator_config,
        Some(&shared.project_views),
    )
    .await?;
    let mut inputs = prepare_selection(
        params,
        caller,
        deps,
        &shared,
        &layers,
        Some(view),
        None,
        None,
        false,
    )
    .await?;
    let mut preview_layers = crate::tier_settings::Layers::default();
    preview_layers.model_limits = layers.model_limits;
    select_at_tier(
        params,
        caller,
        deps,
        profile_lookup,
        None,
        OwnLogin::None,
        &mut TierTrace::default(),
        &preview_layers,
        false,
        Run::preview(view),
        &shared,
        &mut inputs,
    )
    .await
    .map(Answer::wire)
}

/// The demands one evaluation answers, and where it leaves the answer.
pub(in crate::routing_v1) struct TaskQuery<'a> {
    points: &'a [DemandPoint],
    cost_at: Option<DemandPoint>,
    typical_eq: Option<u8>,
    answer: std::sync::Mutex<Option<TaskPreview>>,
}

/// One candidate set scored for any demand.
pub(super) struct Scoring {
    pub(super) routes: RoutePreview<'static>,
    shortlist: ProfileShortlist,
    keep_free_exempt: bool,
    /// Rejections that decide a refusal's code. The others only explain it.
    login_rows: Vec<RejectedRoute>,
    profiles: RefCell<HashMap<u64, ProfileSet>>,
    recoveries: OnceCell<Option<EarliestRecoveries>>,
}

/// What identifies a scoring besides the demand.
#[derive(PartialEq)]
struct ScoringKey {
    pinned: bool,
    explicit_variant: Option<String>,
    recovery_key: Option<select_policy::RouteTarget>,
    /// `None` for the selection's own usable routes, which stay the same set
    /// for every demand and are too many to compare each time.
    available: Option<RouteSet>,
}

/// State the demands of one task query share. It must not outlive a change to
/// anything in the [`Selection`] but its demand.
#[derive(Default)]
pub(super) struct Prepared {
    scorings: RefCell<Vec<(ScoringKey, Rc<Scoring>)>>,
    /// Routes that followed the last successful automatic pick.
    following: RefCell<Vec<RouteId>>,
    /// Whether that pick was the closest one below the quality bar.
    below_bar: Cell<bool>,
    harness_emptied: OnceCell<bool>,
    login_conditions: OnceCell<Option<LoginConditions>>,
    blocked: OnceCell<AloneCandidates>,
    /// The routes an automatic pick may use whose accounts are out of quota,
    /// with the scores they would run at.
    out_of_quota: OnceCell<Vec<ModelFact>>,
    /// The models without a workload mark whose logins are only paused.
    paused: OnceCell<AloneCandidates>,
    has_marked_model: OnceCell<bool>,
    has_plan_route: OnceCell<bool>,
    /// The same state with the catalog's own workload marks lifted, for every
    /// model and for those of plans.
    lifted: OnceCell<Box<Prepared>>,
    lifted_of_plans: OnceCell<Box<Prepared>>,
    /// The same state without the pay-per-use routes.
    without_paid: OnceCell<Box<Prepared>>,
}

impl Prepared {
    pub(super) fn harness_emptied(&self, find: impl FnOnce() -> bool) -> bool {
        *self.harness_emptied.get_or_init(find)
    }

    pub(super) fn login_conditions(
        &self,
        find: impl FnOnce() -> Option<LoginConditions>,
    ) -> Option<LoginConditions> {
        self.login_conditions.get_or_init(find).clone()
    }

    /// The counterpart of a full scoring pass in
    /// [`Selection::score_candidates_evaluated`].
    pub(super) fn score(
        &self,
        selection: &Selection<'_>,
        available: &RouteSet,
        pinned: bool,
        explicit_variant: Option<&str>,
        recovery_key: Option<&select_policy::RouteTarget>,
    ) -> Result<SelectedModelRoute, NoRouteError> {
        let scoring = self.scoring(selection, available, pinned, explicit_variant, recovery_key);
        let enforced = selection
            .use_concurrency
            .get()
            .then(|| selection.capacity_for(pinned));
        match scoring
            .routes
            .pick(selection.demand, scoring.profiles(selection), enforced)
        {
            Ok(pick) => {
                *self.following.borrow_mut() = pick.following;
                self.below_bar.set(pick.below_bar);
                let mut selected = pick.selected;
                if scoring.keep_free_exempt {
                    selected
                        .explanation
                        .push(PINNED_KEEP_FREE_EXPLANATION.into());
                }
                Ok(selected)
            }
            Err(mut error) if error.reason == RouteFailureReason::InvalidRequirements => {
                error.rejected.clear();
                Err(error)
            }
            Err(mut error) => {
                error.rejected.extend(scoring.login_rows.iter().cloned());
                if error.reason != RouteFailureReason::ConcurrencyFull {
                    if let Some(recoveries) =
                        scoring.recoveries(selection, pinned, explicit_variant, recovery_key)
                    {
                        (error.earliest_reset, error.earliest_reset_route) = scoring
                            .routes
                            .earliest_recovery(recoveries, &selection.demand)
                            .unzip();
                        selection.name_stored_route(&mut error, explicit_variant);
                    }
                }
                Err(error)
            }
        }
    }

    fn scoring(
        &self,
        selection: &Selection<'_>,
        available: &RouteSet,
        pinned: bool,
        explicit_variant: Option<&str>,
        recovery_key: Option<&select_policy::RouteTarget>,
    ) -> Rc<Scoring> {
        let usable = std::ptr::eq(available, selection.usable);
        if let Some((_, scoring)) = self.scorings.borrow().iter().find(|(key, _)| {
            key.pinned == pinned
                && key.explicit_variant.as_deref() == explicit_variant
                && key.recovery_key.as_ref() == recovery_key
                && match &key.available {
                    Some(known) => !usable && known == available,
                    None => usable,
                }
        }) {
            return scoring.clone();
        }
        let scoring = Rc::new(Scoring::new(
            selection,
            available,
            pinned,
            explicit_variant,
            recovery_key,
        ));
        self.scorings.borrow_mut().push((
            ScoringKey {
                pinned,
                explicit_variant: explicit_variant.map(str::to_owned),
                recovery_key: recovery_key.cloned(),
                available: (!usable).then(|| available.clone()),
            },
            scoring.clone(),
        ));
        scoring
    }

    /// The scoring behind every automatic pick.
    fn automatic(&self, selection: &Selection<'_>) -> Rc<Scoring> {
        self.scoring(selection, selection.usable, false, None, None)
    }

    /// Whether an automatic selection would have picked some route if account
    /// blocks had not removed it. Most blocked routes differ only in name, so
    /// one route stands for all that would be scored the same.
    pub(super) fn any_blocked_serves(&self, selection: &Selection<'_>) -> bool {
        let scoring = self.automatic(selection);
        let blocked = self.blocked.get_or_init(|| {
            scoring.routes.alone(
                selection
                    .account_blocks
                    .keys()
                    .filter(|key| {
                        selection.available.contains_exact(key.as_view())
                            && selection.sources.operator_config.route_allowed(
                                selection.consumer,
                                &key.legacy_route_key(),
                                false,
                            )
                    })
                    .map(RouteId::as_view),
                selection.capacity_for(false),
            )
        });
        scoring
            .routes
            .any_alone_serves(blocked, &selection.demand, selection.use_concurrency.get())
    }
}

impl Scoring {
    fn new(
        selection: &Selection<'_>,
        available: &RouteSet,
        pinned: bool,
        explicit_variant: Option<&str>,
        recovery_key: Option<&select_policy::RouteTarget>,
    ) -> Self {
        let (input, keep_free_exempt) =
            selection.scoring_input(available, pinned, explicit_variant, recovery_key);
        Self {
            keep_free_exempt,
            ..Self::of_input(selection, input, pinned, explicit_variant, recovery_key)
        }
    }

    pub(super) fn of_input(
        selection: &Selection<'_>,
        mut input: striatum_core::SelectModelRouteInput<'static>,
        pinned: bool,
        explicit_variant: Option<&str>,
        recovery_key: Option<&select_policy::RouteTarget>,
    ) -> Self {
        let variants =
            selection.catalog_scoring(&mut input, pinned, recovery_key, explicit_variant, false);
        let rejections = selection
            .eligible_rejections(&input.facts, &variants)
            .into_owned();
        let shortlist = ProfileShortlist::new(&input, &variants);
        let routes = RoutePreview::new(
            input,
            selection.attempt_config(pinned, recovery_key),
            selection.consumer_exclude,
            &rejections,
            selection.classifier_order.is_some(),
            selection.capacity_for(pinned),
        );
        Self {
            login_rows: routes
                .rejected()
                .iter()
                .filter(|row| row.reason == "login_condition")
                .cloned()
                .collect(),
            routes,
            shortlist,
            keep_free_exempt: false,
            profiles: Default::default(),
            recoveries: Default::default(),
        }
    }

    /// The profiles for the selection's current iq.
    pub(super) fn profiles(&self, selection: &Selection<'_>) -> ProfileSet {
        *self
            .profiles
            .borrow_mut()
            .entry(selection.demand.iq.to_bits())
            .or_insert_with(|| {
                let (profiles, silent_providers) = selection.profiles(&self.shortlist, true);
                self.routes.hold_profiles(&profiles, silent_providers)
            })
    }

    fn recoveries(
        &self,
        selection: &Selection<'_>,
        pinned: bool,
        explicit_variant: Option<&str>,
        recovery_key: Option<&select_policy::RouteTarget>,
    ) -> Option<&EarliestRecoveries> {
        self.recoveries
            .get_or_init(|| {
                let recoveries = selection.account_recoveries(pinned, recovery_key);
                let (input, rejections, resets) =
                    selection.recovery_input(pinned, explicit_variant, recovery_key, &recoveries);
                striatum_core::model_router::recovery_candidates(
                    &input,
                    &selection.attempt_config(pinned, recovery_key),
                    selection.consumer_exclude,
                    &rejections,
                    &resets,
                    selection.classifier_order.is_some(),
                )
                .map(EarliestRecoveries::new)
            })
            .as_ref()
    }
}

/// The models of a task that is answered by decision models.
pub(super) struct DecisionModels<'a> {
    pub routes: &'a crate::routing_v1::classifier::OrderableRoutes,
    /// The routes whose recovery a refusal under this order may name.
    pub recoverable: &'a dyn Fn(&crate::routing_v1::classifier::RankedRoutes) -> RouteSet,
    /// Whether the settings and the catalog let the task use a model.
    pub usable: &'a dyn Fn(&ModelFact) -> bool,
    /// What stops a model, whatever the difficulty.
    pub prepared: Prepared,
}

/// Which demands share an answer.
#[derive(PartialEq, Eq, Hash)]
enum DemandKey {
    /// A pin is admitted without comparing it to the demand.
    Pinned,
    /// Classifiers read only the request's whole iq.
    Classifier(u8),
    Scored(u64, u64),
}

impl<'a> TaskQuery<'a> {
    pub(in crate::routing_v1) fn new(
        points: &'a [DemandPoint],
        cost_at: Option<DemandPoint>,
        typical_eq: Option<u8>,
    ) -> Self {
        Self {
            points,
            cost_at,
            typical_eq,
            answer: Default::default(),
        }
    }

    pub(in crate::routing_v1) fn into_answer(self) -> Option<TaskPreview> {
        self.answer.into_inner().unwrap()
    }

    /// Decide every point with `selection`, whose demand this sets.
    /// `demand_for` resolves the settings and defaults that override a point's
    /// iq and eq. `decisions` is present for a task of decision models.
    pub(super) fn answer(
        &self,
        selection: Selection<'_>,
        demand_for: impl Fn(f64, Option<f64>) -> ModelRequirements,
        decisions: Option<DecisionModels<'_>>,
    ) {
        let prepared = Prepared::default();
        // Shortens the selection's borrows to the prepared state's life.
        let mut selection = selection;
        if decisions.is_none() {
            selection.preview = Some(&prepared);
        }
        let pinned = selection.request.pin.is_some() || selection.project_pin.is_some();
        let mut answer = TaskPreview::default();
        let mut decided: HashMap<DemandKey, usize> = HashMap::new();
        // A decision model's pick depends on the difficulty only through the
        // order the models are tried in, and there are few different orders.
        let mut orders: Vec<(crate::routing_v1::classifier::RankedRoutes, usize)> = Vec::new();
        // The simulation names the models that follow at its own demand. Finding
        // them for every point of its map would be most of the work.
        let followed = decisions
            .as_ref()
            .zip(self.cost_at)
            .map(|(decisions, asked)| decisions.routes.at(asked.iq.round()));
        let mut routes = RouteChoices::default();
        let mut marks_lifted = MarksLifted::None;
        for point in self.points {
            let demand = demand_for(point.iq, point.eq);
            let key = if pinned {
                DemandKey::Pinned
            } else if decisions.is_some() {
                DemandKey::Classifier(point.iq.round() as u8)
            } else {
                DemandKey::Scored(demand.iq.to_bits(), demand.eq.to_bits())
            };
            let outcome = *decided.entry(key).or_insert_with(|| {
                let order = decisions
                    .as_ref()
                    .map(|decisions| decisions.routes.at(point.iq.round()));
                if let Some((_, known)) = orders
                    .iter()
                    .find(|(known, _)| order.as_ref() == Some(known))
                {
                    return *known;
                }
                selection.demand = demand;
                if let Some((decisions, order)) = decisions.as_ref().zip(order.as_ref()) {
                    selection.recovery_available = (decisions.recoverable)(order);
                    selection.classifier_order = Some(order.clone());
                }
                let follow = followed.is_some() && order == followed;
                let outcome = selection.outcome(&mut routes, decisions.as_ref(), follow);
                marks_lifted = marks_lifted.max(selection.marks_lifted.get());
                let known = answer.outcomes.iter().position(|known| *known == outcome);
                let at = known.unwrap_or_else(|| {
                    answer.outcomes.push(outcome);
                    answer.outcomes.len() - 1
                });
                orders.extend(order.map(|order| (order, at)));
                at
            });
            answer.points.push(outcome);
        }
        // Describe the candidates as the answers saw them: once a mark is lifted
        // for one demand, it no longer keeps the model from the task.
        selection.marks_lifted.set(marks_lifted);
        selection.without_paid.set(false);
        if let Some(decisions) = &decisions {
            // Only the simulation shows them. The page compares models by their
            // chat scores, and a grade for decisions is on another scale.
            if let Some(point) = self.cost_at {
                answer.candidates = selection.decision_candidates(decisions, point.iq.round());
            }
        } else {
            let prepared = selection.prepared().expect("only classifiers have none");
            let fixed_eq = self.typical_eq.filter(|_| !pinned).map(|eq| {
                let at_zero = demand_for(0.0, Some(f64::from(eq)));
                let at_top = demand_for(100.0, Some(f64::from(eq)));
                (at_zero.eq, (at_zero.iq == at_top.iq).then_some(at_zero.iq))
            });
            if selection.laddered() && !pinned {
                selection.demand = ModelRequirements { iq: 0.0, eq: 0.0 };
                let scoring = prepared.automatic(&selection);
                let judged_at = self.cost_at.map(|point| demand_for(point.iq, point.eq));
                answer.ladder = Some(
                    selection
                        .consumer_policy
                        .ladder
                        .iter()
                        .flatten()
                        .zip(selection.ladder)
                        .map(|(entry, target)| {
                            let state =
                                selection.ladder_entry_state(target.as_ref(), &scoring.routes);
                            let (model, quality, fixed_eq) = selection.ladder_entry_quality(
                                target.as_ref(),
                                prepared,
                                judged_at,
                                fixed_eq,
                            );
                            LadderEntry {
                                value: entry.clone(),
                                state,
                                model,
                                reach: quality.map(|(reach, _)| reach),
                                fit: quality.and_then(|(_, fit)| fit),
                                fixed_eq,
                            }
                        })
                        .collect(),
                );
            }
            if let Some(point) = self.cost_at {
                selection.demand = demand_for(point.iq, point.eq);
            }
            let (strongest, scale) = prepared.automatic(&selection).routes.scale();
            answer.quality = Some(Quality { strongest, scale });
            answer.candidates = selection.candidates(
                prepared,
                self.cost_at.is_some(),
                fixed_eq.filter(|_| answer.ladder.is_none()),
            );
        }
        #[cfg(test)]
        {
            answer.scorings = match &decisions {
                Some(_) => orders.len(),
                None => prepared.scorings.borrow().len(),
            };
        }
        *self.answer.lock().unwrap() = Some(answer);
    }
}

/// Compare a grade with a demand, one axis at a time as [`RoutePreview::reach`]
/// does.
fn fit(
    routes: &RoutePreview<'_>,
    fact: &ModelFact,
    demand: Option<ModelRequirements>,
) -> Option<Fit> {
    let demand =
        demand.filter(|_| fact.score_provenance != striatum_core::ScoreProvenance::Unscored)?;
    let alone = |iq, eq| routes.clears(fact, &ModelRequirements { iq, eq });
    Some(Fit {
        iq: alone(demand.iq, 0.0),
        eq: alone(0.0, demand.eq),
        stronger_than_needed: routes.overqualified(fact, &demand),
    })
}

/// Resolved routes by key and named effort, so a route that wins hundreds of
/// demands is looked up once.
#[derive(Default)]
struct RouteChoices(HashMap<(RouteId, Option<String>), Option<RouteChoice>>);

impl<'a> Selection<'a> {
    /// What a preview prepared for the marks in force, with or without the
    /// pay-per-use routes.
    pub(super) fn prepared(&self) -> Option<&'a Prepared> {
        self.preview.map(|mut prepared| {
            if self.without_paid.get() {
                prepared = prepared.without_paid.get_or_init(Default::default);
            }
            match self.marks_lifted.get() {
                MarksLifted::None => prepared,
                MarksLifted::OfPlans => prepared.lifted_of_plans.get_or_init(Default::default),
                MarksLifted::All => prepared.lifted.get_or_init(Default::default),
            }
        })
    }

    /// Whether a plan pays for this model, whether or not its accounts can
    /// serve it now.
    pub(super) fn plan_covers(&self, fact: &ModelFact) -> bool {
        let route = fact_route_keys(fact);
        striatum_core::billing::plan_pays(
            fact.billing_plane.as_ref(),
            select_policy::subscription_covered(
                self.priced_per_token,
                self.subscription_keys,
                route.id,
            ),
        )
    }

    /// Whether any plan has a model that this request could use, now or later.
    /// Without one there is no point in asking the plans alone.
    pub(super) fn has_plan_route(&self) -> bool {
        let find = || {
            self.facts.iter().any(|fact| {
                self.plan_covers(fact) && self.available.contains_exact(fact.route_id())
            })
        };
        match self.prepared() {
            Some(prepared) => *prepared.has_plan_route.get_or_init(find),
            None => find(),
        }
    }

    /// Whether the marks of the catalog's publisher keep back a model that this
    /// request may use otherwise. Without the pay-per-use routes, only the
    /// models of plans count.
    pub(super) fn has_marked_model(&self) -> bool {
        let find = || {
            self.facts.iter().any(|fact| {
                let key = fact_route_key(fact);
                self.effort(fact, false, None)
                    .is_err_and(|reason| reason.can_be_lifted())
                    && self.available.contains_exact(fact.route_id())
                    && self.ladder_names(fact.route_id())
                    && self.refused_by(fact, &key).is_none()
                    && (!self.without_paid.get() || self.plan_covers(fact))
            })
        };
        match self.prepared() {
            Some(prepared) => *prepared.has_marked_model.get_or_init(find),
            None => find(),
        }
    }

    /// Whether the marks that the catalog's publisher set are lifted for this
    /// demand: no model without one could do the job, and none of those is about
    /// to return.
    pub(super) fn lifts_marks(&self, no_route: &NoRouteError) -> bool {
        !matches!(
            no_route.reason,
            RouteFailureReason::ConcurrencyFull | RouteFailureReason::InvalidRequirements
        ) && !self.efforts.marks_lifted
            && self.has_marked_model()
            && !self.requested_harness_emptied_routes()
            && !self.model_returns_soon()
    }

    /// Whether a model that could do the job is only paused after a rate limit
    /// or a failure, or being tested. One that is out of quota can be gone for
    /// days, so it isn't waited for. Models that a mark in force keeps back
    /// don't count, and without the pay-per-use routes only those of plans do.
    pub(super) fn model_returns_soon(&self) -> bool {
        let local;
        let prepared = match self.prepared() {
            Some(prepared) => prepared,
            None => {
                local = Prepared::default();
                &local
            }
        };
        let routes = &prepared.automatic(self).routes;
        routes.rejected().iter().any(|row| {
            matches!(row.reason.as_str(), "cooldown_active" | "backoff_active")
                && self.ladder_names(row.route_id.as_view())
                && (!self.without_paid.get()
                    || self.facts.iter().any(|fact| {
                        fact.route_id() == row.route_id.as_view() && self.plan_covers(fact)
                    }))
                && routes.could_serve(row.route_id.as_view(), &self.demand)
        }) || {
            let paused = prepared.paused.get_or_init(|| {
                let paused: Vec<_> = self
                    .facts
                    .iter()
                    .filter_map(|fact| {
                        let route = fact.route_id();
                        let block = self.account_blocks.get(&route as &dyn RouteLookup)?;
                        let pauses =
                            self.classes?
                                .pauses_briefly(fact, block, self.priced_per_token);
                        (pauses
                            && self.available.contains_exact(fact.route_id())
                            && self.ladder_names(route)
                            && (!self.without_paid.get() || self.plan_covers(fact)))
                        .then_some(route)
                    })
                    .collect();
                routes.alone(paused.into_iter(), self.capacity_for(false))
            });
            routes.any_alone_serves(paused, &self.demand, false)
        }
    }

    /// `follow` asks for the decision models after the picked one. Unlike those
    /// of a chat task, each takes a scoring pass of its own.
    fn outcome(
        &self,
        routes: &mut RouteChoices,
        decisions: Option<&DecisionModels<'_>>,
        follow: bool,
    ) -> PointOutcome {
        if let Some(preview) = self.prepared() {
            preview.following.borrow_mut().clear();
        }
        let decided = self.decide(None, false).map_err(|failure: Undecided| {
            let mut refusal = PreviewRefusal::from(failure.code_and_reason());
            if let Undecided::Score(_, error) = &failure {
                refusal.temporary = error.reason == RouteFailureReason::NoAvailableModel
                    && (error.earliest_reset.is_some()
                        || match decisions {
                            Some(decisions) => self.decision_model_out_of_quota(decisions),
                            None => self.allowed_route_out_of_quota(),
                        });
            }
            refusal
        })?;
        let mut resolve = |selected: &SelectedModelRoute, basis, explicit: Option<&str>| {
            routes
                .0
                .entry((selected.route_id.clone(), explicit.map(str::to_owned)))
                .or_insert_with(|| self.route_choice(selected, basis, explicit))
                .clone()
        };
        let explicit = decided.explicit_variant.as_deref();
        if self.consumer_policy.operator_ladder() {
            self.check_ladder_variant(&decided.selected, explicit)
                .map_err(|refusal| PreviewRefusal::from(refusal_code_and_reason(&refusal)))?;
        }
        let route = resolve(&decided.selected, decided.basis, explicit).ok_or_else(|| {
            PreviewRefusal::from(refusal_code_and_reason(&Refusal::no_route(
                NoRouteReason::NoAvailableModel,
                None,
            )))
        })?;
        let following = if decided.basis != Basis::Automatic {
            Vec::new()
        } else if let Some(order) = &self.classifier_order {
            follow
                .then(|| self.later_decision_picks(order, &decided.selected))
                .into_iter()
                .flatten()
                .filter_map(|selected| resolve(&selected, Basis::Automatic, None))
                .take(FOLLOWING)
                .collect()
        } else if self.laddered() {
            self.later_ladder_picks(&decided.selected, explicit)
                .into_iter()
                .filter_map(|(selected, variant)| {
                    resolve(&selected, Basis::Automatic, variant.as_deref())
                })
                .take(FOLLOWING)
                .collect()
        } else {
            let keys = self
                .prepared()
                .map(|preview| preview.following.borrow().clone())
                .unwrap_or_default();
            keys.into_iter()
                .filter_map(|key| {
                    routes
                        .0
                        .entry((key, None))
                        .or_insert_with_key(|(key, _)| self.automatic_choice(key))
                        .clone()
                })
                .collect()
        };
        // Decision models that the task's order doesn't name follow by price.
        let ordered = match &self.classifier_order {
            Some(order) => order.named(decided.selected.route_id.as_view()),
            None => self.laddered(),
        };
        let why = if decided.basis != Basis::Automatic || ordered {
            Why::FirstInOrder
        } else if self
            .prepared()
            .is_some_and(|preview| preview.below_bar.get())
        {
            Why::ClosestBelowBar
        } else {
            Why::CheapestGoodEnough
        };
        Ok(PickedRoute {
            route,
            why,
            following,
        })
    }

    /// Whether the task could use a route whose accounts are only out of quota,
    /// also when nobody knows until when. A route's own quota reading can wall
    /// it off as well as its accounts, and then the refusal names neither: such
    /// a route is just not available.
    fn allowed_route_out_of_quota(&self) -> bool {
        let Some(preview) = self.prepared() else {
            return false;
        };
        let scoring = preview.automatic(self);
        let below_bar = self.attempt_config(false, None).allow_best_effort;
        if self.laddered() {
            return self.ladder.iter().flatten().any(|entry| {
                matches!(
                    self.ladder_entry_state(Some(entry), &scoring.routes),
                    Readiness::OutOfQuota { .. }
                ) && (below_bar
                    || self
                        .ladder_entry_quality(Some(entry), preview, Some(self.demand), None)
                        .1
                        .and_then(|(_, fit)| fit)
                        .is_some_and(|fit| fit.iq && fit.eq))
            });
        }
        preview
            .out_of_quota
            .get_or_init(|| {
                self.facts
                    .iter()
                    .filter(|fact| fact.mode_of.is_none())
                    .filter_map(|fact| {
                        let mut graded = fact.clone();
                        self.effort(fact, false, None)
                            .ok()?
                            .apply_scores(&mut graded);
                        let waits = matches!(
                            self.readiness(fact, &scoring.routes),
                            Readiness::OutOfQuota { .. }
                        );
                        (waits && self.refused_by(fact, &fact_route_key(fact)).is_none())
                            .then_some(graded)
                    })
                    .collect()
            })
            .iter()
            .any(|fact| below_bar || scoring.routes.clears(fact, &self.demand))
    }

    fn route_choice(
        &self,
        selected: &SelectedModelRoute,
        basis: Basis,
        explicit: Option<&str>,
    ) -> Option<RouteChoice> {
        let (choice, fact) = self.catalog_choice(selected, basis, explicit);
        let (_, keyless) = self.runner(selected.route_id.as_view())?;
        Some(RouteChoice {
            route_key: selected.route_id.legacy_route_key(),
            provider: selected.model.provider_id.clone(),
            model: selected.model.model_id.clone(),
            variant: choice.variant,
            billing: if keyless {
                RouteBilling::Free
            } else {
                RouteBilling::from_priced_fact(fact, selected.score.objective.subscription_covered)
            },
        })
    }

    fn automatic_choice(&self, id: &RouteId) -> Option<RouteChoice> {
        let scoring = self.prepared()?.automatic(self);
        let fact = self
            .facts
            .iter()
            .find(|fact| fact.route_id() == id.as_view())?;
        let route = fact_route_keys(fact);
        let legacy_route = route.id.legacy_route_key();
        let choice = self.effort(fact, false, None).ok()?;
        self.runner(route.id)?;
        Some(RouteChoice {
            billing: self.billing(fact, &scoring.routes),
            route_key: legacy_route,

            provider: fact.provider_id.clone(),
            model: fact.model_id.clone(),
            variant: choice.variant,
        })
    }

    fn billing(&self, fact: &ModelFact, routes: &RoutePreview<'_>) -> RouteBilling {
        if self
            .keyless_routes
            .contains(&fact.route_id() as &dyn RouteLookup)
        {
            return RouteBilling::Free;
        }
        RouteBilling::from_priced_fact(fact, routes.covered(fact))
    }

    /// The ladder entries after the picked one that could be picked in its
    /// place, in the ladder's order.
    fn later_ladder_picks(
        &self,
        selected: &SelectedModelRoute,
        explicit: Option<&str>,
    ) -> Vec<(SelectedModelRoute, Option<String>)> {
        let policy = self.consumer_policy;
        self.ladder
            .iter()
            .flatten()
            .filter_map(|entry| self.ladder_step(entry))
            .skip_while(|step| {
                !(step.routes.contains_exact(selected.route_id.as_view())
                    && step.entry.variant() == explicit)
            })
            .skip(1)
            .filter_map(|step| {
                let variant = step.entry.variant();
                let next = self
                    .score_ladder(&step.routes, policy, variant, Some(step.target))
                    .ok()?;
                self.check_ladder_variant(&next, variant).ok()?;
                self.account_check(&next).ok()?;
                Some((next, variant.map(str::to_owned)))
            })
            .collect()
    }

    /// The decision models after the picked one that could be picked in its
    /// place, in their order.
    fn later_decision_picks<'s>(
        &'s self,
        order: &'s crate::routing_v1::classifier::RankedRoutes,
        selected: &'s SelectedModelRoute,
    ) -> impl Iterator<Item = SelectedModelRoute> + 's {
        order
            .entries()
            .skip_while(|target| !target.names_route(selected.route_id.as_view()))
            .skip(1)
            .filter_map(|target| self.score_decision_models(self.usable, target).ok())
            .filter(|next| self.account_check(next).is_ok())
    }

    /// Whether the task could use this decision model by itself or by its order.
    fn allows_decision_model(&self, decisions: &DecisionModels<'_>, fact: &ModelFact) -> bool {
        (decisions.usable)(fact)
            && (!fact.named_only || decisions.routes.operator_names_exact(fact.route_id()))
    }

    /// The counterpart of [`Self::allowed_route_out_of_quota`] for the models
    /// that the present difficulty leaves.
    fn decision_model_out_of_quota(&self, decisions: &DecisionModels<'_>) -> bool {
        let Some(order) = &self.classifier_order else {
            return false;
        };
        let scoring = decisions.prepared.automatic(self);
        self.facts.iter().any(|fact| {
            let route = fact_route_keys(fact);
            order.tries(route.id)
                && self.allows_decision_model(decisions, fact)
                && matches!(
                    self.readiness(fact, &scoring.routes),
                    Readiness::OutOfQuota { .. }
                )
        })
    }

    /// The decision models that routing may pick by itself for the task, judged
    /// by what orders them: their grades for decisions and their input prices.
    /// The task never compares their EQ.
    fn decision_candidates(&self, decisions: &DecisionModels<'_>, iq: f64) -> Vec<Candidate> {
        let scoring = decisions.prepared.automatic(self);
        let routes = &scoring.routes;
        let credentials = self.deps.broca_credentials.lock().ok();
        let pin = self
            .request
            .pin
            .as_deref()
            .or(self.project_pin)
            .and_then(|pin| work_model_pin::parse_pin(pin, self.facts));
        self.facts
            .iter()
            .filter(|fact| {
                self.statically_available
                    .contains(&fact.route_id() as &dyn RouteLookup)
            })
            .filter_map(|fact| {
                let route = fact.route_id();
                let route_key = route.legacy_route_key();
                let reach = match &pin {
                    // A grade never keeps the one fixed model from the task.
                    Some(pin) => (pin.provider == fact.provider_id && pin.model == fact.model_id)
                        .then_some(100),
                    None => decisions
                        .routes
                        .reach(route)
                        .filter(|_| self.allows_decision_model(decisions, fact)),
                }?;
                let price = credentials.as_ref().and_then(|credentials| {
                    crate::routing_v1::classifier::input_price(credentials, fact)
                });
                Some(Candidate {
                    provider: fact.provider_id.clone(),
                    model: fact.model_id.clone(),
                    variant: self.effort(fact, false, None).ok()?.variant,
                    refused_by: None,
                    reach: Some(Reach { iq: reach, eq: 100 }),
                    fixed_eq: None,
                    readiness: self.readiness(fact, routes),
                    billing: self.billing(fact, routes),
                    cost: price.map(|price| PreviewCost {
                        normalized: price,
                        task_usd: None,
                    }),
                    fit: Some(Fit {
                        iq: f64::from(reach) >= iq,
                        eq: true,
                        stronger_than_needed: false,
                    }),
                    route_key,
                })
            })
            .collect()
    }

    /// Whether a ladder entry can run at all right now, at any demand. Needs a
    /// selection whose demand is zero.
    fn ladder_entry_state(
        &self,
        entry: Option<&select_policy::LadderEntry>,
        routes: &RoutePreview<'_>,
    ) -> Readiness {
        let policy = self.consumer_policy;
        let Some(step) = entry.and_then(|entry| self.ladder_step(entry)) else {
            return Readiness::Unavailable("unknown_model".into());
        };
        let variant = step.entry.variant();
        if let Ok(selected) = self.score_ladder(&step.routes, policy, variant, Some(step.target)) {
            if self.check_ladder_variant(&selected, variant).is_err() {
                return Readiness::Unavailable("invalid_variant".into());
            }
            return match self.account_check(&selected) {
                Ok(()) => Readiness::Ready,
                Err(refusal) => Readiness::OutOfQuota {
                    until_ms: refusal.wait_until_ms(),
                },
            };
        }
        let mut states = self
            .facts
            .iter()
            .filter(|fact| step.target.names_route(fact.route_id()))
            .map(|fact| {
                let route = fact_route_key(fact);
                // Only a ladder from the settings names its models. One that a
                // module declares can't use a catalog-marked variant.
                let named = policy.operator_ladder();
                if (named || !fact.named_only)
                    && self
                        .sources
                        .operator_config
                        .route_allowed(self.consumer, &route, named)
                {
                    self.readiness(fact, routes)
                } else {
                    Readiness::Unavailable("excluded".into())
                }
            });
        let first = states.next();
        states
            .find(|state| matches!(state, Readiness::OutOfQuota { .. }))
            .or(first)
            .map_or_else(
                || Readiness::Unavailable("unknown_model".into()),
                |state| match state {
                    // Every account is free, yet the scorer still refused it.
                    Readiness::Ready => Readiness::Unavailable("not_available".into()),
                    state => state,
                },
            )
    }

    /// A ladder entry's model and quality, judged with the scoring that decides
    /// whether the entry is good enough.
    fn ladder_entry_quality(
        &self,
        entry: Option<&select_policy::LadderEntry>,
        prepared: &Prepared,
        demand: Option<ModelRequirements>,
        fixed_eq: Option<(f64, Option<f64>)>,
    ) -> (
        Option<String>,
        Option<(Reach, Option<Fit>)>,
        Option<(FixedEqReach, RouteBilling)>,
    ) {
        let Some(step) = entry.and_then(|entry| self.ladder_step(entry)) else {
            return (None, None, None);
        };
        // The same choice as in [`Selection::score_ladder`].
        let scoring = if self.consumer_policy.operator_ladder() {
            prepared.scoring(
                self,
                &step.routes,
                true,
                step.entry.variant(),
                Some(step.target),
            )
        } else {
            prepared.scoring(self, &step.routes, false, None, None)
        };
        let routes = &scoring.routes;
        let named = |fact: &&ModelFact| step.target.names_route(fact.route_id());
        let quality = routes
            .facts()
            .iter()
            .filter(named)
            .filter_map(|fact| Some((routes.reach(fact)?, fit(routes, fact, demand))))
            .max_by_key(|(reach, _)| *reach)
            .map(|((iq, eq), fit)| (Reach { iq, eq }, fit));
        let fact = self.facts.iter().find(named);
        let model = fact.map(|fact| fact.route_id().capacity().legacy_capacity_key());
        let reach = fixed_eq.zip(fact).and_then(|((eq, iq), fact)| {
            routes
                .fixed_eq_reaches(eq, iq, |id| {
                    step.entry.permits_recovery(id.as_view()) || id.as_view() == fact.route_id()
                })
                .map(|(_, reach)| (reach, self.billing(fact, routes)))
                .max_by_key(|(reach, _)| reach.iq)
        });
        (model, quality, reach)
    }

    /// Whether an account can serve a route right now, whatever the settings
    /// say about using it.
    fn readiness(&self, fact: &ModelFact, routes: &RoutePreview<'_>) -> Readiness {
        let route = fact_route_keys(fact);
        if fact.decommissioned {
            return Readiness::Unavailable("decommissioned".into());
        }
        if fact.is_deprecated_upstream() {
            return Readiness::Unavailable(striatum_core::REASON_DEPRECATED_UPSTREAM.into());
        }
        if let Some(reason) = striatum_core::model_facts::llm_classification_rejection(
            fact,
            self.classifier_order.is_some(),
        ) {
            return Readiness::Unavailable(reason);
        }
        if let Some(reason) = self.rejections.exact_reason(route.id) {
            // Payment-class refusals are sentences; every other one is a code.
            return Readiness::Unavailable(if reason.contains(' ') {
                "payment_class".into()
            } else {
                reason.to_owned()
            });
        }
        if let Some(block) = self.account_blocks.get(&route.id as &dyn RouteLookup) {
            return if block.out_of_quota() {
                Readiness::OutOfQuota {
                    until_ms: block.reset_at_ms.and_then(|at| u64::try_from(at).ok()),
                }
            } else {
                Readiness::Unavailable(account_block_pin_reason(block).as_str().to_owned())
            };
        }
        match routes.runtime_block(fact) {
            Some(block)
                if matches!(
                    block.reason.as_str(),
                    "quota_exhausted" | "subscription_reserve"
                ) =>
            {
                Readiness::OutOfQuota {
                    until_ms: striatum_core::model_router::route_wall_until(
                        self.snapshot,
                        route.id,
                    )
                    .map(|until| until as u64),
                }
            }
            Some(block) => Readiness::Unavailable(block.reason),
            None if self.usable.contains_exact(route.id) => {
                if self.use_concurrency_at_start()
                    && self.capacity_for(false).is_full(route.id.capacity())
                {
                    Readiness::Unavailable("concurrency_full".into())
                } else {
                    Readiness::Ready
                }
            }
            None => Readiness::Unavailable("not_available".into()),
        }
    }

    fn use_concurrency_at_start(&self) -> bool {
        self.sources
            .live_config
            .concurrency_caps()
            .enforcement_enabled
            && !crate::select_concurrency::head(self.sources.operator_config, self.consumer)
    }

    pub(super) fn cost(&self, fact: &ModelFact, _route_key: &str) -> RouteCost {
        RouteCost::of(
            fact,
            self.free_routes
                .contains(&fact.route_id() as &dyn RouteLookup),
        )
    }

    /// What keeps a model out of automatic picks.
    fn refused_by(&self, fact: &ModelFact, route_key: &str) -> Option<RefusedBy> {
        let settings = self.sources.operator_config;
        if fact.named_only {
            // Lifting a rule that only asks for a pin would change nothing. A
            // rule that refuses pins as well is the one worth naming.
            return Some(
                settings
                    .route_policy_refusal_with_pin_and_setting(self.consumer, route_key, true)
                    .map_or(RefusedBy::CatalogVariant, |(_, setting)| {
                        RefusedBy::Setting(setting)
                    }),
            );
        }
        settings
            .exclusion_setting(
                self.consumer,
                route_key,
                self.cost(fact, route_key),
                self.key_plan_covered.contains_exact(fact.route_id()),
            )
            .map(RefusedBy::Setting)
    }

    fn candidates(
        &self,
        prepared: &Prepared,
        priced: bool,
        fixed_eq: Option<(f64, Option<f64>)>,
    ) -> Vec<Candidate> {
        let scoring = prepared.automatic(self);
        let fixed: HashMap<_, _> = fixed_eq
            .into_iter()
            .flat_map(|(eq, iq)| scoring.routes.fixed_eq_reaches(eq, iq, |_| true))
            .map(|(id, reach)| (id.as_view(), reach))
            .collect();
        let costs: HashMap<RouteId, PreviewCost> = if priced {
            let unusable = ProfileShortlist {
                identities: self
                    .facts
                    .iter()
                    .filter(|fact| !self.usable.contains_exact(fact.route_id()))
                    .filter_map(|fact| {
                        let route = fact.route_id();
                        let variant = self.effort(fact, false, None).ok()?.variant;
                        let served =
                            RouteId::with_capacity(route.capacity().to_owned_id(), variant);
                        Some((route.to_owned_id(), served))
                    })
                    .collect(),
            };
            let (others, _) = self.profiles(&unusable, true);
            scoring
                .routes
                .costs(&self.demand, scoring.profiles(self), &others)
        } else {
            HashMap::new()
        };
        self.facts
            .iter()
            // A speed mode of another model is reached through that model.
            .filter(|fact| fact.mode_of.is_none())
            .map(|fact| {
                let route = fact_route_keys(fact);
                let legacy_route = route.id.legacy_route_key();
                let mut graded = fact.clone();
                let (variant, readiness) = match self.effort(fact, false, None) {
                    Ok(choice) => {
                        choice.apply_scores(&mut graded);
                        (choice.variant, self.readiness(fact, &scoring.routes))
                    }
                    Err(rejection) => (
                        fact.variant.clone(),
                        Readiness::Unavailable(rejection.code().into()),
                    ),
                };
                Candidate {
                    refused_by: self.refused_by(fact, &legacy_route),
                    reach: scoring
                        .routes
                        .reach(&graded)
                        .map(|(iq, eq)| Reach { iq, eq }),
                    fixed_eq: fixed.get(&route.id).copied(),
                    readiness,
                    billing: self.billing(fact, &scoring.routes),
                    fit: fit(&scoring.routes, &graded, priced.then_some(self.demand)),
                    cost: costs.get(&route.id as &dyn RouteLookup).copied(),
                    variant,
                    provider: fact.provider_id.clone(),
                    model: fact.model_id.clone(),
                    route_key: legacy_route,
                }
            })
            .collect()
    }
}
