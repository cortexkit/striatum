//! Which model routing would pick for one task, for many demands at once.
//!
//! `route.what_if` answers the same question with a full report per demand. The
//! settings page needs only the picks, for hundreds of demands, so this
//! prepares the task once. A pick or refusal here must equal the one
//! `route.what_if` gives for the same settings, accounts and time.

// No operation calls this yet: the settings page's operations, which will, don't
// exist in this module.
#![cfg_attr(not(test), allow(dead_code))]

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use cortexkit_role_routing::errors::Refusal;
use serde_json::json;
use striatum_core::billing::RouteBilling;
use striatum_core::route_preview::PreviewCost;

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
    /// The demand to price the candidates for.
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

#[derive(Clone, Debug, PartialEq)]
pub(in crate::routing_v1) struct PickedRoute {
    pub route: RouteChoice,
    /// The next routes in this demand's order, best first, at most four. Empty
    /// for a pinned task, which has no second choice.
    pub following: Vec<RouteChoice>,
}

/// A refusal's code and `detail.reason`, as `route.what_if` reports them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::routing_v1) struct PreviewRefusal {
    pub code: String,
    pub reason: Option<String>,
}

impl From<(String, Option<String>)> for PreviewRefusal {
    fn from((code, reason): (String, Option<String>)) -> Self {
        Self { code, reason }
    }
}

pub(in crate::routing_v1) type PointOutcome = Result<PickedRoute, PreviewRefusal>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::routing_v1) struct Reach {
    pub iq: u8,
    pub eq: u8,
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

#[derive(Clone, Debug, PartialEq)]
pub(in crate::routing_v1) struct Candidate {
    pub route_key: String,
    pub provider: String,
    pub model: String,
    pub variant: Option<String>,
    /// The setting that keeps this route out of automatic picks, as a JSON
    /// pointer or `built_in`. `None` when the settings allow it.
    pub refused_by: Option<String>,
    /// The highest demand it is good enough for. `None` without a score.
    pub reach: Option<Reach>,
    pub readiness: Readiness,
    pub billing: RouteBilling,
    /// Its cost for the requested demand. `None` when the price is unknown.
    pub cost: Option<PreviewCost>,
}

#[derive(Clone, Debug, PartialEq)]
pub(in crate::routing_v1) struct LadderEntry {
    pub value: String,
    pub state: Readiness,
}

#[derive(Debug, Default)]
pub(in crate::routing_v1) struct TaskPreview {
    /// The distinct answers.
    pub outcomes: Vec<PointOutcome>,
    /// For each requested point, an index into `outcomes`. Equal answers share
    /// one index.
    pub points: Vec<usize>,
    /// Every model in the catalog. Empty when the task is refused before models
    /// are compared, for example because no runner can start it.
    pub candidates: Vec<Candidate>,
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
    if !super::consumers::effective(&request.operator).knows(request.consumer) {
        return Err(Refusal::invalid_request(
            "consumer",
            "consumer is not registered",
        ));
    }
    let accounts = request.accounts.fork();
    if !request.out_of_quota.is_empty() {
        accounts
            .exhaust(
                deps.store,
                deps.broca_credentials,
                &request.operator,
                &request.inputs.catalog_snapshot,
                request.out_of_quota,
            )
            .map_err(store_refusal)?;
    }
    let query = select::preview::TaskQuery::new(request.points, request.cost_at);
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
    let reason = refusal
        .detail
        .get("reason")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned);
    Ok(TaskPreview {
        outcomes: vec![Err(PreviewRefusal {
            code: refusal.code.as_str().to_owned(),
            reason,
        })],
        points: vec![0; request.points.len()],
        ..Default::default()
    })
}
