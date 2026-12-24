//! Which model routing would pick for one task, for many demands at once.
//!
//! `route.what_if` answers the same question with a full report per demand. The
//! settings page needs only the picks, for hundreds of demands, so this
//! prepares the task once. A pick or refusal here must equal the one
//! `route.what_if` gives for the same settings, accounts and time.
//! If a `caller_runner` placement can't name the caller's runner in a preview,
//! any enabled runner is eligible. A runner filter still narrows that list.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use cortexkit_role_routing::errors::Refusal;
use serde::Serialize;
use serde_json::json;
use striatum_core::billing::RouteBilling;
use striatum_core::route_preview::{FixedEqReach, PreviewCost};
use striatum_core::routing_config::{QualityScale, TopRoutableScores};

use super::{select, store_refusal, Caller, Deps};
use crate::account_selection::Sweep;
use crate::config_overrides::LiveConfig;

/// A demand to answer. Without `eq`, the task's own default applies.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(in crate::routing_v1) struct DemandPoint {
    pub iq: f64,
    pub eq: Option<f64>,
}

pub(in crate::routing_v1) struct TaskRequest<'a> {
    pub consumer: &'a str,
    /// Settings to evaluate under, which may be patched copies.
    pub live: Arc<LiveConfig>,
    pub operator: Arc<LiveConfig>,
    pub accounts: &'a Sweep,
    pub inputs: &'a select::RequestInputs,
    /// Consider only this runner, as `route.what_if`'s `runner` does.
    pub runner: Option<&'a str>,
    pub points: &'a [DemandPoint],
    /// Providers whose accounts are all treated as exhausted.
    pub out_of_quota: &'a BTreeSet<String>,
    /// The demand to price and judge the candidates for.
    pub cost_at: Option<DemandPoint>,
}

#[derive(Clone, Debug, PartialEq)]
pub(in crate::routing_v1) struct RouteChoice {
    pub route_key: String,
    pub provider: String,
    pub model: String,
    /// The effort the route would run at.
    pub variant: Option<String>,
    pub billing: RouteBilling,
}

/// The rule that picked a route.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(in crate::routing_v1) enum Why {
    CheapestGoodEnough,
    /// The settings or the task's module name the models to try, or one fixed
    /// model.
    FirstInOrder,
    /// Nothing is good enough, and the settings allow a weaker model.
    ClosestBelowBar,
}

#[derive(Clone, Debug, PartialEq)]
pub(in crate::routing_v1) struct PickedRoute {
    pub route: RouteChoice,
    pub why: Why,
    /// The next routes in this demand's order, best first, at most four. Empty
    /// for a pinned task, which has no second choice.
    pub following: Vec<RouteChoice>,
}

/// A refusal's code and `detail.reason`, as `route.what_if` reports them. For a
/// storage fault that can pass, the reason is its `detail.cause`: the code alone
/// also means that routing still waits for its first prices.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::routing_v1) struct PreviewRefusal {
    pub code: String,
    pub reason: Option<String>,
    /// The reason names no available model, although the settings allow a route
    /// for the job whose accounts are only in the way for now. `route.select`
    /// explains such a refusal with those accounts before the settings that
    /// leave no other route.
    pub temporary: bool,
}

impl From<(String, Option<String>)> for PreviewRefusal {
    fn from((code, reason): (String, Option<String>)) -> Self {
        Self {
            code,
            reason,
            temporary: false,
        }
    }
}

impl From<&Refusal> for PreviewRefusal {
    fn from(refusal: &Refusal) -> Self {
        Self {
            code: refusal.code.as_str().to_owned(),
            reason: refusal
                .detail
                .get("reason")
                .or_else(|| {
                    refusal
                        .detail
                        .get("cause")
                        .filter(|cause| *cause == crate::storage_answers::CAUSE)
                })
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned),
            temporary: refusal.wait_until_ms().is_some(),
        }
    }
}

pub(in crate::routing_v1) type PointOutcome = Result<PickedRoute, PreviewRefusal>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::routing_v1) struct Reach {
    pub iq: u8,
    pub eq: u8,
}

/// How a model's quality compares with the demand candidates are judged for.
/// Settings can fix a task's iq or eq, and then those count instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::routing_v1) struct Fit {
    pub iq: bool,
    pub eq: bool,
    /// Far enough above the demand that routing prefers a weaker model.
    pub stronger_than_needed: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::routing_v1) enum Readiness {
    Ready,
    OutOfQuota {
        until_ms: Option<u64>,
    },
    /// Can't run, with routing's reason code.
    Unavailable(String),
}

/// Why routing never picks a model by itself for the task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::routing_v1) enum RefusedBy {
    /// The rule in the settings, as a JSON pointer, or `built_in` for the rule
    /// that pay-per-use models run only when named.
    Setting(String),
    /// The catalog marks the model as an interruptible or regional variant. It
    /// runs only when named, and no setting can change that.
    CatalogVariant,
}

/// The scores behind the task's bars.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(in crate::routing_v1) struct Quality {
    /// The strongest scores among the models an automatic pick could use.
    pub strongest: TopRoutableScores,
    /// The scores a demand of 100 stands for. They equal `strongest` unless
    /// `quality_at_100` is set to a lower score.
    pub scale: QualityScale,
}

#[derive(Clone, Debug, PartialEq)]
pub(in crate::routing_v1) struct Candidate {
    pub route_key: String,
    pub provider: String,
    pub model: String,
    pub variant: Option<String>,
    /// `None` when routing may pick it automatically.
    pub refused_by: Option<RefusedBy>,
    /// The highest demand it is good enough for on [`TaskPreview::quality`]'s
    /// scale. `None` without a score.
    pub reach: Option<Reach>,
    pub(crate) fixed_eq: Option<FixedEqReach>,
    pub readiness: Readiness,
    pub billing: RouteBilling,
    /// Its cost for the requested demand. `None` when the price is unknown.
    pub cost: Option<PreviewCost>,
    /// `None` without a score, or when no demand was named to judge by.
    pub fit: Option<Fit>,
}

#[derive(Clone, Debug, PartialEq)]
pub(in crate::routing_v1) struct LadderEntry {
    pub value: String,
    pub state: Readiness,
    /// `provider/model`, or `None` when the catalog doesn't know the entry.
    pub model: Option<String>,
    /// Like [`Candidate::reach`], on the scale the ladder itself is judged by.
    /// Naming a model admits it where an automatic pick would not, so that
    /// scale can differ from the one of the candidates.
    pub reach: Option<Reach>,
    pub fit: Option<Fit>,
    pub(crate) fixed_eq: Option<(FixedEqReach, RouteBilling)>,
}

#[derive(Debug, Default)]
pub(in crate::routing_v1) struct TaskPreview {
    /// The distinct answers.
    pub outcomes: Vec<PointOutcome>,
    /// For each requested point, an index into `outcomes`. Equal answers share
    /// one index.
    pub points: Vec<usize>,
    /// Every model in the catalog, and for a task of decision models those it
    /// may use, when a demand to judge them by was named. Empty when the task is
    /// refused before models are compared, for example because no runner can
    /// start it.
    pub candidates: Vec<Candidate>,
    /// `None` when no candidates are compared by quality: for a task refused
    /// beforehand, and for one that uses decision models.
    pub quality: Option<Quality>,
    /// The entries of a task that follows an ordered list.
    pub ladder: Option<Vec<LadderEntry>>,
    /// How many candidate sets were prepared for scoring.
    #[cfg(test)]
    pub scorings: usize,
}

impl TaskPreview {
    pub(in crate::routing_v1) fn at(&self, point: usize) -> &PointOutcome {
        &self.outcomes[self.points[point]]
    }

    /// Whether two points get the same route, or the same refusal. A demand
    /// axis applies to a task when some points that differ only along it do not.
    pub(in crate::routing_v1) fn same_pick(&self, a: usize, b: usize) -> bool {
        self.points[a] == self.points[b]
            || match (self.at(a), self.at(b)) {
                (Ok(a), Ok(b)) => a.route == b.route,
                (Err(a), Err(b)) => a == b,
                _ => false,
            }
    }
}

/// Answer `request` without writing anything: account repairs and the assumed
/// exhaustion stay in a private copy of the captured accounts.
pub(in crate::routing_v1) async fn preview(
    request: TaskRequest<'_>,
    caller: &Caller,
    deps: &Deps<'_>,
    profile_lookup: &select::ProfileLookup,
) -> Result<TaskPreview, Refusal> {
    preview_with_reach(request, caller, deps, profile_lookup, None).await
}

pub(in crate::routing_v1) async fn preview_with_reach(
    request: TaskRequest<'_>,
    caller: &Caller,
    deps: &Deps<'_>,
    profile_lookup: &select::ProfileLookup,
    typical_eq: Option<u8>,
) -> Result<TaskPreview, Refusal> {
    for point in request.points.iter().chain(&request.cost_at) {
        for (field, value) in [("iq", Some(point.iq)), ("eq", point.eq)] {
            if value.is_some_and(|value| !(0.0..=100.0).contains(&value)) {
                return Err(Refusal::invalid_request(
                    field,
                    format!("{field} must be a finite number in 0..100"),
                ));
            }
        }
    }
    if !request.inputs.consumers().knows(request.consumer) {
        return Err(Refusal::invalid_request(
            "consumer",
            "consumer is not registered",
        ));
    }
    let accounts = without_quota(
        request.accounts,
        request.out_of_quota,
        &request.operator,
        request.inputs,
        deps,
    )?;
    let query = select::preview::TaskQuery::new(request.points, request.cost_at, typical_eq);
    let view = select::Evaluation {
        live_config: request.live.clone(),
        operator_config: request.operator.clone(),
        accounts: &accounts,
        inputs: request.inputs,
        iq: 0.0,
        eq: None,
        evidence: Mutex::new(Default::default()),
        effort_diagnostics: Mutex::new(Default::default()),
        task: Some(&query),
    };
    let mut params = json!({"consumer": request.consumer, "requirements": {"iq": 0}});
    if let Some(runner) = request.runner {
        params["runners"] = json!([runner]);
    }
    let prepared = select::evaluate(&params, caller, deps, &view, profile_lookup).await;
    drop(view);
    if let Some(answer) = query.into_answer() {
        return Ok(answer);
    }
    // The task was refused before any demand was read, so every point is.
    let refusal = prepared.expect_err("an evaluated task query leaves an answer");
    Ok(TaskPreview {
        outcomes: vec![Err(PreviewRefusal::from(&refusal))],
        points: vec![0; request.points.len()],
        ..Default::default()
    })
}

/// A private copy of the captured accounts in which every account of these
/// providers is out of quota.
pub(in crate::routing_v1) fn without_quota(
    accounts: &Sweep,
    providers: &BTreeSet<String>,
    operator: &Arc<LiveConfig>,
    inputs: &select::RequestInputs,
    deps: &Deps<'_>,
) -> Result<Sweep, Refusal> {
    let accounts = accounts.fork();
    if !providers.is_empty() {
        accounts
            .exhaust(
                deps.store,
                deps.broca_credentials,
                operator,
                &inputs.catalog_snapshot,
                providers,
            )
            .map_err(store_refusal)?;
    }
    Ok(accounts)
}
