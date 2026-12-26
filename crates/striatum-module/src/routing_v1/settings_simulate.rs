//! `route.settings_simulate`: which model would take one job of a task, under
//! the saved settings or a draft of them, for the settings page's Simulation
//! tab.
//!
//! Every pick, price and rule comes from the task preview, which gives the same
//! answer as `route.what_if`. This module only chooses what to ask and shapes
//! the reply. It works on private copies of the settings and account state, and
//! records, reserves and sends nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use cortexkit_role_routing::errors::Refusal;
use serde::Serialize;
use serde_json::{json, Value};

use super::settings_page::quota_returns_at;
use super::task_preview::{
    preview, without_quota, Candidate, DemandPoint, Fit, PointOutcome, PreviewRefusal, Reach,
    Readiness, RouteChoice, TaskPreview, TaskRequest,
};
use super::{
    on_blocking_thread, provider_refusal, refuse_unknown_members, select, store_refusal, Caller,
    Deps, OwnedDeps, Unanswered,
};
use crate::account_selection::Sweep;
use crate::catalog_trust::{page_catalog, page_finding, Finding, PageState};
use crate::config_overrides::LiveConfig;
use crate::settings_page::{open_draft, panel_classes, Draft, HEAD};

const MEMBERS: &[&str] = &["base", "edits", "task", "iq", "eq", "class", "out_of_quota"];

/// The map's demands on each axis: 0, 5, …, 100.
const STEPS: usize = 21;

fn step(at: usize) -> u8 {
    (at * 5) as u8
}

pub(super) struct Request {
    task: String,
    iq: u8,
    eq: u8,
    class: Option<String>,
    out_of_quota: BTreeSet<String>,
}

impl Request {
    pub(super) fn parse(params: &Value) -> Result<Self, Refusal> {
        refuse_unknown_members(params, MEMBERS)?;
        let task = params["task"]
            .as_str()
            .ok_or_else(|| Refusal::invalid_request("task", "task must be a string"))?;
        // A real request asks in whole numbers, so nothing else can be compared
        // with one.
        let demand = |field: &str| {
            params[field]
                .as_u64()
                .filter(|value| *value <= 100)
                .map(|value| value as u8)
                .ok_or_else(|| {
                    Refusal::invalid_request(
                        field,
                        format!("{field} must be a whole number from 0 to 100"),
                    )
                })
        };
        let class = match params.get("class") {
            None => None,
            Some(Value::String(class)) => Some(class.clone()),
            Some(_) => {
                return Err(Refusal::invalid_request(
                    "class",
                    "class must be a string naming a panel class",
                ))
            }
        };
        let out_of_quota = match params.get("out_of_quota") {
            None => BTreeSet::new(),
            Some(plans) => serde_json::from_value(plans.clone()).map_err(|_| {
                Refusal::invalid_request("out_of_quota", "out_of_quota must be a list of plan ids")
            })?,
        };
        Ok(Self {
            task: task.to_owned(),
            iq: demand("iq")?,
            eq: demand("eq")?,
            class,
            out_of_quota,
        })
    }

    /// Refuse a task the page can't simulate, or a class it has no panel for.
    fn check_task(&self, operator: &LiveConfig) -> Result<(), Refusal> {
        let refuse = |field: &str, message: &str| Err(Refusal::invalid_request(field, message));
        if self.task == HEAD {
            return refuse(
                "task",
                "A person picks the model of a chat, so there is nothing to simulate.",
            );
        }
        let registry = super::consumers::effective(operator);
        if !registry.knows(&self.task) {
            return refuse("task", "task is not registered");
        }
        if registry
            .defaults_for(&self.task)
            .kind
            .is_some_and(|kind| kind.as_str() != "llm")
        {
            return refuse("task", "task doesn't use a language model");
        }
        let classes = panel_classes(&self.task);
        match &self.class {
            None if classes.is_empty() => Ok(()),
            None => refuse("class", "a task that fills panels needs a class"),
            Some(_) if classes.is_empty() => refuse("class", "this task fills no panels"),
            Some(class) if classes.iter().any(|(_, known)| known == class) => Ok(()),
            Some(_) => refuse("class", "this task has no panel of this class"),
        }
    }
}

/// The reply without `base` and `catalog`, which every reply repeats.
#[derive(Default, Serialize)]
pub(super) struct Reply {
    applies: Applies,
    pick: Option<Pick>,
    refused: Option<Refused>,
    next: Vec<Model>,
    if_plan_runs_out: Option<Route>,
    seats: Option<Vec<Seat>>,
    candidates: Vec<Row>,
    map: Option<Map>,
}

#[derive(Default, Serialize)]
struct Applies {
    iq: bool,
    eq: bool,
}

#[derive(Serialize)]
struct Refused {
    code: String,
    /// When the first model that is only out of quota can take the job again.
    #[serde(skip_serializing_if = "Option::is_none")]
    resets_at_ms: Option<u64>,
}

impl From<String> for Refused {
    fn from(code: String) -> Self {
        Self {
            code,
            resets_at_ms: None,
        }
    }
}

#[derive(Serialize)]
struct Model {
    model: String,
}

#[derive(Serialize)]
struct Route {
    model: String,
    variant: Option<String>,
    plan: String,
}

#[derive(Serialize)]
struct Pick {
    #[serde(flatten)]
    route: Route,
    billing: striatum_core::billing::RouteBilling,
    why: super::task_preview::Why,
}

#[derive(Serialize)]
struct Seat {
    model: String,
    variant: Option<String>,
}

#[derive(Serialize)]
struct Axis {
    ok: bool,
    reach: u8,
}

#[derive(Serialize)]
struct Quota {
    ok: bool,
    reason: Option<String>,
}

#[derive(Serialize)]
struct Row {
    model: String,
    iq: Axis,
    eq: Axis,
    quota: Quota,
    cost_share: Option<f64>,
    stronger_than_needed: bool,
}

#[derive(Serialize)]
struct Map {
    iq: Vec<u8>,
    eq: Vec<u8>,
    models: Vec<String>,
    /// By eq, then iq: an index into `models`, or null when nothing qualifies.
    cells: Vec<Vec<Option<usize>>>,
}

fn model(provider: &str, model: &str) -> String {
    format!("{provider}/{model}")
}

impl From<&RouteChoice> for Route {
    fn from(route: &RouteChoice) -> Self {
        Self {
            model: model(&route.provider, &route.model),
            variant: route.variant.clone(),
            plan: route.provider.clone(),
        }
    }
}

pub(super) async fn simulate(
    params: Value,
    caller: Caller,
    deps: OwnedDeps,
) -> Result<Value, Unanswered> {
    if !super::reads::local_settings_client(&caller) {
        return Err(provider_refusal(
            "not_permitted",
            "Only the settings screen on this computer can simulate a job.",
        )
        .into());
    }
    let (request, draft, deps) = on_blocking_thread(move || {
        let request = Request::parse(&params)?;
        let draft = open_draft(&params, &deps.routing_config_path, true)?;
        request.check_task(draft.config())?;
        Ok((request, draft, deps))
    })
    .await?;
    let _turn = super::settings_page::turn().await;
    let finding = page_finding(&deps.broca_credentials).await;
    Ok(crate::run_route_handler_off_async_workers(async move {
        Ok(reply(&request, &draft, &finding, &caller, &deps.borrow()).await)
    })
    .await??)
}

/// Work out the reply on one blocking thread.
async fn reply(
    request: &Request,
    draft: &Draft,
    finding: &Finding,
    caller: &Caller,
    deps: &Deps<'_>,
) -> Result<Value, Refusal> {
    let mut catalog = page_catalog(deps.broca_credentials, finding);
    let answer = if catalog.state == PageState::Ready {
        check_listing(deps)?;
        let mut accounts = Sweep::capture(deps.store).map_err(store_refusal)?;
        // The seats of a panel ask the same about each account. The previews of
        // one job never do, because each assumes other plans to be used up.
        if request.class.is_some() {
            accounts = accounts.sharing_answers();
        }
        // Keep the preview's large future off this thread's stack.
        Box::pin(Simulation::new(request, draft.config(), accounts, caller, deps)?.run()).await?
    } else {
        None
    };
    if answer.is_none() && catalog.state == PageState::Ready {
        // The prices went away after the check above.
        catalog.state = PageState::NotLoaded;
    }
    let answer = answer.unwrap_or_else(|| Reply {
        refused: Some(
            match catalog.state {
                PageState::Withdrawn => "catalog_withdrawn",
                _ => "catalog_not_loaded",
            }
            .to_owned()
            .into(),
        ),
        ..Default::default()
    });
    let mut reply = serde_json::to_value(answer).map_err(store_refusal)?;
    reply["base"] = json!(draft.base());
    reply["catalog"] = json!(catalog);
    Ok(reply)
}

/// Before the vault's first list of sign-ins and the first answers of the
/// runners, routing would answer that nothing can run the job.
fn check_listing(deps: &Deps<'_>) -> Result<(), Refusal> {
    if deps
        .broca_credentials
        .lock()
        .map_err(store_refusal)?
        .listing_version()
        .is_some()
    {
        return select::readiness::not_ready(deps).map_or(Ok(()), Err);
    }
    let mut refusal = provider_refusal(
        "routing_not_ready",
        "Routing is still loading the vault's list of logins, so it can't simulate a job yet. Try again in a second.",
    );
    refusal.detail.insert("retryable".into(), json!(true));
    refusal.detail.insert("retry_after_ms".into(), json!(1000));
    Err(refusal)
}

/// One request against one capture of the catalog and account state.
pub(super) struct Simulation<'a> {
    request: &'a Request,
    config: &'a Arc<LiveConfig>,
    caller: &'a Caller,
    deps: &'a Deps<'a>,
    accounts: Sweep,
    inputs: select::RequestInputs,
}

impl<'a> Simulation<'a> {
    pub(super) fn new(
        request: &'a Request,
        config: &'a Arc<LiveConfig>,
        accounts: Sweep,
        caller: &'a Caller,
        deps: &'a Deps<'a>,
    ) -> Result<Self, Refusal> {
        Ok(Self {
            request,
            config,
            caller,
            deps,
            accounts,
            inputs: select::RequestInputs::read_with_config(
                deps,
                Arc::clone(config),
                Arc::clone(config),
            )?
            .sharing_preparations(),
        })
    }

    /// The answer, or `None` when selection still waits for its first prices.
    pub(super) async fn run(self) -> Result<Option<Reply>, Refusal> {
        match &self.request.class {
            Some(class) => self.panel(class).await,
            None => self.job().await,
        }
    }

    fn asked(&self) -> DemandPoint {
        DemandPoint {
            iq: f64::from(self.request.iq),
            eq: Some(f64::from(self.request.eq)),
        }
    }

    async fn preview(
        &self,
        points: &[DemandPoint],
        out_of_quota: &BTreeSet<String>,
        cost_at: Option<DemandPoint>,
    ) -> Result<TaskPreview, Refusal> {
        preview(
            TaskRequest {
                consumer: &self.request.task,
                live: Arc::clone(self.config),
                operator: Arc::clone(self.config),
                accounts: &self.accounts,
                inputs: &self.inputs,
                runner: None,
                points,
                out_of_quota,
                cost_at,
            },
            self.caller,
            self.deps,
            &select::live_profile_lookup,
        )
        .await
    }

    async fn job(&self) -> Result<Option<Reply>, Refusal> {
        let asked = self.asked();
        let mut points: Vec<DemandPoint> = (0..STEPS)
            .flat_map(|eq| {
                (0..STEPS).map(move |iq| DemandPoint {
                    iq: f64::from(step(iq)),
                    eq: Some(f64::from(step(eq))),
                })
            })
            .collect();
        points.push(asked);
        let answer = self
            .preview(&points, &self.request.out_of_quota, Some(asked))
            .await?;
        let outcome = answer.at(STEPS * STEPS);
        let applies = applies(&answer);
        let mut reply = Reply {
            map: (applies.iq || applies.eq).then(|| map(&answer)),
            candidates: self.candidates(&answer, outcome),
            applies,
            ..Default::default()
        };
        match outcome {
            Ok(picked) => {
                let route = Route::from(&picked.route);
                let mut named = BTreeSet::from([route.model.clone()]);
                // Another effort of the same model isn't another model.
                reply.next = picked
                    .following
                    .iter()
                    .map(|next| model(&next.provider, &next.model))
                    .filter(|model| named.insert(model.clone()))
                    .map(|model| Model { model })
                    .collect();
                reply.if_plan_runs_out = self.without_plan(&route.plan).await?;
                reply.pick = Some(Pick {
                    route,
                    billing: picked.route.billing,
                    why: picked.why,
                });
            }
            Err(refusal) => match refused_code(refusal)? {
                Some(code) => {
                    reply.refused = Some(Refused {
                        resets_at_ms: self.reset(&code, &answer, outcome)?,
                        code,
                    });
                }
                None => return Ok(None),
            },
        }
        Ok(Some(reply))
    }

    /// Who takes the job once `plan` is used up as well.
    async fn without_plan(&self, plan: &str) -> Result<Option<Route>, Refusal> {
        let mut out_of_quota = self.request.out_of_quota.clone();
        out_of_quota.insert(plan.to_owned());
        let answer = self.preview(&[self.asked()], &out_of_quota, None).await?;
        Ok(answer
            .at(0)
            .as_ref()
            .ok()
            .map(|picked| Route::from(&picked.route)))
    }

    async fn panel(&self, class: &str) -> Result<Option<Reply>, Refusal> {
        let accounts = without_quota(
            &self.accounts,
            &self.request.out_of_quota,
            self.config,
            &self.inputs,
            self.deps,
        )?;
        let (request, policy) = super::what_if::panel_request(
            &json!({"class": class, "consumer": self.request.task}),
            self.config,
        )?;
        let evaluated = super::panels::evaluate_panel(
            &request,
            policy,
            self.caller,
            self.deps,
            &super::panels::DryRun {
                live_config: Arc::clone(self.config),
                operator_config: Arc::clone(self.config),
                accounts: &accounts,
                inputs: &self.inputs,
                profile_lookup: &select::live_profile_lookup,
            },
        )
        .await;
        let mut reply = Reply::default();
        match evaluated {
            Ok(panel) => {
                let seats: Vec<Seat> = panel
                    .seats
                    .into_iter()
                    .map(|seat| Seat {
                        model: model(&seat.answer.route.provider, &seat.answer.route.model),
                        variant: seat.answer.route.variant,
                    })
                    .collect();
                if let Some(shortfall) = panel.shortfall.filter(|_| seats.is_empty()) {
                    reply.refused = Some(empty_panel_code(&json!(shortfall))?.into());
                }
                reply.seats = Some(seats);
            }
            Err(refusal) => {
                let Some(code) = refused_code(&PreviewRefusal::from(&refusal))? else {
                    return Ok(None);
                };
                reply.refused = Some(code.into());
                reply.seats = Some(Vec::new());
            }
        }
        Ok(Some(reply))
    }

    /// The models the task could use, each by the route that says most about it.
    /// A task that follows an order uses only the models it names.
    fn judged<'p>(
        &self,
        answer: &'p TaskPreview,
        outcome: &PointOutcome,
    ) -> BTreeMap<String, Judged<'p>> {
        let picked = outcome.as_ref().ok().map(|picked| &picked.route);
        let pinned = self
            .config
            .consumer_policy(&self.request.task, &Default::default(), &Default::default())
            .pin
            .map(|pin| pin.model);
        let mut by_model: BTreeMap<String, Judged> = BTreeMap::new();
        for candidate in &answer.candidates {
            let name = model(&candidate.provider, &candidate.model);
            let listed = match (&pinned, &answer.ladder) {
                (Some(pin), _) => *pin == name,
                (None, Some(ladder)) => ladder
                    .iter()
                    .any(|entry| entry.model.as_ref() == Some(&name)),
                (None, None) => candidate.refused_by.is_none(),
            };
            let Some(judged) = Judged::new(candidate).filter(|_| listed) else {
                continue;
            };
            let is_pick = picked.is_some_and(|pick| pick.route_key == candidate.route_key);
            by_model
                .entry(name)
                .and_modify(|best| {
                    if is_pick || (!best.is_pick && judged.better_than(best)) {
                        *best = Judged { is_pick, ..judged };
                    }
                })
                .or_insert(Judged { is_pick, ..judged });
        }
        // An order judges its own entries: naming a model can change the scale.
        for entry in answer.ladder.iter().flatten().rev() {
            let Some(judged) = entry.model.as_ref().and_then(|name| by_model.get_mut(name)) else {
                continue;
            };
            judged.readiness = &entry.state;
            if let (Some(reach), Some(fit)) = (entry.reach, entry.fit) {
                (judged.reach, judged.fit) = (reach, fit);
            }
        }
        by_model.retain(|_, judged| judged.is_pick || !never_runs(judged.readiness));
        by_model
    }

    /// When the first model that is good enough for the job gets quota again.
    /// Selection's own refusal can only name the next time to check an account,
    /// which comes much earlier.
    fn reset(
        &self,
        code: &str,
        answer: &TaskPreview,
        outcome: &PointOutcome,
    ) -> Result<Option<u64>, Refusal> {
        if code != OUT_OF_QUOTA {
            return Ok(None);
        }
        let models = self.judged(answer, outcome);
        let mut waiting: Vec<_> = models
            .iter()
            .filter(|(_, model)| matches!(model.readiness, Readiness::OutOfQuota { .. }))
            .collect();
        // Without a model that is good enough, the task accepts weaker ones.
        if waiting
            .iter()
            .any(|(_, model)| model.fit.iq && model.fit.eq)
        {
            waiting.retain(|(_, model)| model.fit.iq && model.fit.eq);
        }
        let plans: BTreeSet<&str> = waiting
            .iter()
            .filter_map(|(name, _)| Some(name.split_once('/')?.0))
            .collect();
        if plans.is_empty() {
            return Ok(None);
        }
        let classes = self
            .inputs
            .priced_routes(self.deps, &self.accounts)?
            .classes;
        Ok(plans
            .into_iter()
            .filter_map(|plan| {
                let assumed = self.request.out_of_quota.contains(plan);
                quota_returns_at(plan, assumed, &classes, self.config, self.deps)
            })
            .min()
            .and_then(|reset| u64::try_from(reset).ok()))
    }

    /// One row for each model the task could use, cheapest first.
    fn candidates(&self, answer: &TaskPreview, outcome: &PointOutcome) -> Vec<Row> {
        let by_model = self.judged(answer, outcome);
        let dearest = by_model
            .values()
            .filter_map(|judged| judged.cost)
            .fold(0.0, f64::max);
        let mut rows: Vec<(f64, Row)> = by_model
            .into_iter()
            .map(|(name, judged)| {
                let plan = name.split_once('/').map_or("", |(plan, _)| plan);
                let quota = self.quota(plan, judged.readiness);
                (
                    judged.cost.unwrap_or(f64::INFINITY),
                    Row {
                        iq: Axis {
                            ok: judged.fit.iq,
                            reach: judged.reach.iq,
                        },
                        eq: Axis {
                            ok: judged.fit.eq,
                            reach: judged.reach.eq,
                        },
                        quota,
                        cost_share: judged.cost.map(|cost| {
                            // Every candidate can be free at once.
                            if dearest > 0.0 {
                                cost / dearest
                            } else {
                                0.0
                            }
                        }),
                        stronger_than_needed: judged.fit.stronger_than_needed,
                        model: name,
                    },
                )
            })
            .collect();
        rows.sort_by(|(a, _), (b, _)| a.total_cmp(b));
        rows.into_iter().map(|(_, row)| row).collect()
    }

    fn quota(&self, plan: &str, readiness: &Readiness) -> Quota {
        let reason = match readiness {
            Readiness::Ready => None,
            Readiness::OutOfQuota { .. } if self.request.out_of_quota.contains(plan) => {
                Some("simulated".to_owned())
            }
            Readiness::OutOfQuota { .. } => Some("quota_exhausted".to_owned()),
            Readiness::Unavailable(reason) => Some(reason.clone()),
        };
        Quota {
            ok: reason.is_none(),
            reason,
        }
    }
}

/// What a row shows of one route of a model.
#[derive(Clone, Copy)]
struct Judged<'a> {
    is_pick: bool,
    readiness: &'a Readiness,
    reach: Reach,
    fit: Fit,
    cost: Option<f64>,
}

impl<'a> Judged<'a> {
    /// `None` for a model without a score, which is never compared.
    fn new(candidate: &'a Candidate) -> Option<Self> {
        Some(Self {
            is_pick: false,
            readiness: &candidate.readiness,
            reach: candidate.reach?,
            fit: candidate.fit?,
            cost: candidate.cost.map(|cost| cost.normalized),
        })
    }

    /// Whether this route says more about its model than `other`: one that can
    /// take the job, then the cheaper of those, else the stronger one.
    fn better_than(&self, other: &Self) -> bool {
        let good = |judged: &Self| judged.fit.iq && judged.fit.eq;
        let ready = |judged: &Self| *judged.readiness == Readiness::Ready;
        let key = |judged: &Self| (good(judged), good(judged) && ready(judged));
        if key(self) != key(other) {
            return key(self) > key(other);
        }
        if good(self) {
            let cost = |judged: &Self| judged.cost.unwrap_or(f64::INFINITY);
            return cost(self) < cost(other);
        }
        (self.reach.iq, self.reach.eq) > (other.reach.iq, other.reach.eq)
    }
}

/// Whether a model can't take a job here at any time, as opposed to being out
/// of quota or blocked for now.
fn never_runs(readiness: &Readiness) -> bool {
    let Readiness::Unavailable(reason) = readiness else {
        return false;
    };
    matches!(
        reason.as_str(),
        "decommissioned"
            | striatum_core::REASON_DEPRECATED_UPSTREAM
            | "excluded"
            | "no_eligible_account"
            | "no_runner_account"
            | "not_available"
            | "payment_class"
            | "unknown_model"
            | "workload_excluded"
            | "workload_minimum_unreachable"
    ) || reason.starts_with("not_chat_")
}

/// Whether moving one slider while the other stands still can change the pick.
fn applies(answer: &TaskPreview) -> Applies {
    let differs = |next: usize, starts: &dyn Fn(usize, usize) -> usize| {
        (0..STEPS).any(|line| {
            (1..STEPS).any(|at| {
                let point = starts(line, at);
                !answer.same_pick(point - next, point)
            })
        })
    };
    Applies {
        iq: differs(1, &|eq, iq| eq * STEPS + iq),
        eq: differs(STEPS, &|iq, eq| eq * STEPS + iq),
    }
}

fn map(answer: &TaskPreview) -> Map {
    let mut models: Vec<String> = Vec::new();
    let cells = (0..STEPS)
        .map(|eq| {
            (0..STEPS)
                .map(|iq| {
                    let picked = answer.at(eq * STEPS + iq).as_ref().ok()?;
                    let name = model(&picked.route.provider, &picked.route.model);
                    Some(
                        models
                            .iter()
                            .position(|known| *known == name)
                            .unwrap_or_else(|| {
                                models.push(name);
                                models.len() - 1
                            }),
                    )
                })
                .collect()
        })
        .collect();
    let steps: Vec<u8> = (0..STEPS).map(step).collect();
    Map {
        iq: steps.clone(),
        eq: steps,
        models,
        cells,
    }
}

const NOTHING_GOOD_ENOUGH: &str = "nothing_good_enough";
const OUT_OF_QUOTA: &str = "out_of_quota";
const NO_MODEL_ALLOWED: &str = "no_model_allowed";

/// The page's name for a refusal, or routing's own where the page has none.
/// `None` means selection still waits for its first prices.
pub(super) fn refused_code(refusal: &PreviewRefusal) -> Result<Option<String>, Refusal> {
    Ok(Some(
        match (refusal.code.as_str(), refusal.reason.as_deref()) {
            ("routing_not_ready", Some(crate::storage_answers::CAUSE)) => {
                return Err(store_refusal(crate::storage_answers::UNNAMED))
            }
            ("routing_not_ready", _) => return Ok(None),
            ("store_error", _) => {
                return Err(store_refusal("the simulation could not read its inputs"))
            }
            ("no_route", Some("all_inadequate")) => NOTHING_GOOD_ENOUGH,
            ("no_route", Some("accounts_blocked" | "quota_or_cooldown" | "concurrency_full"))
            | ("account_hold", _)
            | (
                "pin_unavailable",
                Some("quota_exhausted" | "backoff" | "cooldown" | "concurrency_full"),
            ) => OUT_OF_QUOTA,
            // The settings allow a model that is only out of quota or paused, so
            // they are not what the person has to change.
            ("no_route", Some("no_available_model")) if refusal.temporary => OUT_OF_QUOTA,
            ("no_route", Some("no_available_model")) => NO_MODEL_ALLOWED,
            ("no_route", Some(reason)) => reason,
            (code, _) => code,
        }
        .to_owned(),
    ))
}

/// Why a panel seats nobody. Missing quota comes first, because the seats come
/// back with it.
fn empty_panel_code(shortfall: &Value) -> Result<String, Refusal> {
    for cause in shortfall["detail"]["causes"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let reason = cause["reason"].as_str().unwrap_or_default();
        // A member that lost its seat to a refusal carries the refusal.
        let detail = &cause["detail"]["detail"];
        let refusal = PreviewRefusal {
            code: reason.to_owned(),
            reason: detail["reason"].as_str().map(str::to_owned),
            temporary: detail["reset_at_ms"].is_u64(),
        };
        if matches!(
            reason,
            "quota_exhausted" | "cooldown_active" | "backoff_active" | "concurrency_full"
        ) || refused_code(&refusal)?.as_deref() == Some(OUT_OF_QUOTA)
        {
            return Ok(OUT_OF_QUOTA.into());
        }
    }
    Ok(match shortfall["code"].as_str() {
        Some("floor_unmeetable") => NOTHING_GOOD_ENOUGH,
        Some(code) => code,
        None => NO_MODEL_ALLOWED,
    }
    .into())
}
