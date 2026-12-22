//! The tasks on the page: how each chooses its models, and what its recorded
//! requests would get under the settings shown.

use super::jobs::{median_eq, Demand, Jobs};
use super::*;
use crate::config_policy::consumer_matches;
use crate::routing_v1::task_preview::{
    preview, DemandPoint, PointOutcome, Readiness, TaskPreview, TaskRequest,
};
use crate::routing_v1::{classifier, consumers, panels};
use crate::settings_page::{panel_classes, HEAD};

/// The width of one step of `demand`. The last step also holds 100.
const STEP: u8 = 5;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    /// A person picks the model in the chat.
    Chat,
    /// Its models fill panels.
    Panel,
    /// It answers with a decision model. The ledger doesn't keep the difficulty
    /// of these requests, and only their own module can ask for a pick, so the
    /// page shows neither counts nor picks.
    Decision,
    Work,
}

pub(super) struct Task {
    pub id: String,
    pub kind: Kind,
    title: Option<String>,
    description: Option<String>,
    module: Option<String>,
    declared_eq: u8,
    /// The order the task's module declares.
    pub ladder: Option<Vec<String>>,
}

impl Task {
    pub fn is_work(&self) -> bool {
        self.kind == Kind::Work
    }
}

/// The conversations with Fonsos, then every registered task that chooses chat
/// or decision models.
pub(super) fn listed(registry: &consumers::Registry) -> Vec<Task> {
    let mut tasks = vec![Task {
        id: HEAD.into(),
        kind: Kind::Chat,
        title: Some("Fonso chats".into()),
        description: Some("The conversations you have with Fonsos".into()),
        module: Some(crate::DEFAULT_MODULE_ID.into()),
        declared_eq: 0,
        ladder: None,
    }];
    for id in registry.names().into_iter().filter(|id| id != HEAD) {
        let declared = registry.defaults_for(&id);
        let kind = declared.kind.as_ref().map(|kind| kind.as_str());
        if !consumers::kind::resolve(kind, None).is_ok_and(|kind| kind == "llm") {
            continue;
        }
        tasks.push(Task {
            kind: if !panel_classes(&id).is_empty() {
                Kind::Panel
            } else if classifier::matches_consumer(&id) {
                Kind::Decision
            } else {
                Kind::Work
            },
            title: registry.title(&id).map(str::to_owned),
            description: registry.description(&id).map(str::to_owned),
            module: registry.owner(&id).map(str::to_owned),
            declared_eq: declared.eq.unwrap_or(0),
            ladder: declared.ladder,
            id,
        });
    }
    tasks
}

/// The listed task that `name` is, or the closest one above it.
pub(super) fn nearest<'t>(tasks: &'t [Task], name: &str) -> Option<&'t Task> {
    tasks
        .iter()
        .filter(|task| consumer_matches(&task.id, name))
        .max_by_key(|task| task.id.len())
}

/// What routing says about one task.
pub(super) struct Answer {
    typical_eq: u8,
    /// `None` when the counts can't be read, or don't apply to the task.
    demands: Option<Vec<Demand>>,
    days: u32,
    /// `None` while the catalog can't be used, and for tasks without picks. Its
    /// points are the 101 difficulties at `typical_eq`, then `demands`.
    pub preview: Option<TaskPreview>,
    panels: Option<Vec<Panel>>,
}

pub(super) type Answers = BTreeMap<String, Answer>;

const DIFFICULTIES: usize = 101;

pub(super) async fn evaluate(
    shown: &Shown,
    view: &View<'_>,
    jobs: Option<&Jobs>,
    caller: &Caller,
    deps: &Deps<'_>,
) -> Result<Answers, Refusal> {
    let mut answers = Answers::new();
    for task in &shown.tasks {
        let answer = answer(task, shown, view, jobs, caller, deps).await?;
        answers.insert(task.id.clone(), answer);
    }
    Ok(answers)
}

pub(super) async fn answer(
    task: &Task,
    shown: &Shown,
    view: &View<'_>,
    jobs: Option<&Jobs>,
    caller: &Caller,
    deps: &Deps<'_>,
) -> Result<Answer, Refusal> {
    let demands = jobs
        .filter(|_| task.is_work())
        .map(|jobs| jobs.of(task, &shown.tasks));
    let typical_eq = demands
        .as_deref()
        .and_then(median_eq)
        .unwrap_or(task.declared_eq);
    let point = |iq, eq| DemandPoint {
        iq: f64::from(iq),
        eq: Some(f64::from(eq)),
    };
    let points: Vec<DemandPoint> = if task.is_work() {
        (0..DIFFICULTIES as u8)
            .map(|iq| point(iq, typical_eq))
            .chain(demands.iter().flatten().map(|d| point(d.iq, d.eq)))
            .collect()
    } else {
        // A panel's models still have a reach.
        Vec::new()
    };
    let preview = if shown.ready() && matches!(task.kind, Kind::Work | Kind::Panel) {
        let request = TaskRequest {
            consumer: &task.id,
            live: shown.config.clone(),
            operator: shown.config.clone(),
            accounts: &shown.accounts,
            inputs: &shown.inputs,
            runner: None,
            points: &points,
            out_of_quota: &BTreeSet::new(),
            cost_at: None,
        };
        Some(preview(request, caller, deps, &select::live_profile_lookup).await?)
    } else {
        None
    };
    let panels = match task.kind {
        Kind::Panel => Some(panels(&task.id, shown, view, caller, deps).await?),
        _ => None,
    };
    Ok(Answer {
        typical_eq,
        demands,
        days: jobs.map_or(0, |jobs| jobs.days),
        preview,
        panels,
    })
}

#[derive(Serialize)]
struct Panel {
    class: &'static str,
    wanted: Setting<usize>,
    seats: Vec<Seat>,
    /// Why fewer models than wanted get a seat.
    missing: Option<String>,
}

#[derive(Serialize)]
struct Seat {
    model: String,
    variant: Option<String>,
}

/// Every panel class of a task, seated by the dry run of `route.what_if`.
async fn panels(
    task: &str,
    shown: &Shown,
    view: &View<'_>,
    caller: &Caller,
    deps: &Deps<'_>,
) -> Result<Vec<Panel>, Refusal> {
    let mut rows = Vec::new();
    for (_, class) in panel_classes(task) {
        let mut row = Panel {
            class,
            wanted: view
                .panel_seats(class)
                .ok_or_else(|| store_refusal(format!("panel class {class} has no policy")))?,
            seats: Vec::new(),
            missing: shown.unavailable().map(str::to_owned),
        };
        if shown.ready() {
            match seated(task, class, shown, caller, deps).await {
                Ok(evaluated) => {
                    row.missing = evaluated
                        .shortfall
                        .map(|shortfall| shortfall.code.as_str().to_owned());
                    row.seats = evaluated
                        .seats
                        .into_iter()
                        .map(|seat| Seat {
                            model: format!(
                                "{}/{}",
                                seat.answer.route.provider, seat.answer.route.model
                            ),
                            variant: seat.answer.route.variant,
                        })
                        .collect();
                }
                Err(refusal) => {
                    let reason = refusal.detail.get("reason").and_then(Value::as_str);
                    row.missing = Some(reason.unwrap_or(refusal.code.as_str()).to_owned());
                }
            }
        }
        rows.push(row);
    }
    Ok(rows)
}

async fn seated(
    task: &str,
    class: &str,
    shown: &Shown,
    caller: &Caller,
    deps: &Deps<'_>,
) -> Result<panels::PanelEvaluation, Refusal> {
    let request = cortexkit_role_routing::panel::parse_select_panel_request_serving(
        &json!({"class": class, "consumer": task}),
        &super::super::describe::capabilities(),
    )?;
    let policy = panels::request_policy(&request, &shown.config)?;
    let dry = panels::DryRun {
        live_config: shown.config.clone(),
        operator_config: shown.config.clone(),
        accounts: &shown.accounts,
        inputs: &shown.inputs,
        profile_lookup: &select::live_profile_lookup,
    };
    panels::evaluate_panel(&request, policy, caller, deps, &dry).await
}

#[derive(Serialize)]
pub(super) struct Row {
    id: String,
    title: Option<String>,
    description: Option<String>,
    module: Option<String>,
    choice: Setting<Choice>,
    jobs: Option<JobCount>,
    mix: Option<Vec<Share>>,
    refused: Option<Refused>,
    typical_eq: u8,
    ranges: Vec<Range>,
    demand: Option<Vec<Step>>,
    order: Order,
    below_bar: Option<Setting<crate::config_policy::BelowBarPolicy>>,
    speed: Option<Setting<crate::tier_settings::Tier>>,
    panels: Option<Vec<Panel>>,
    children: Vec<Row>,
}

#[derive(Serialize)]
struct JobCount {
    days: u32,
    total: u64,
}

#[derive(Serialize)]
struct Share {
    model: String,
    jobs: u64,
    percent: f64,
}

#[derive(Default, Serialize)]
struct Refused {
    jobs: u64,
    percent: f64,
}

#[derive(Serialize)]
struct Range {
    from_iq: u8,
    to_iq: u8,
    model: Option<String>,
}

#[derive(Serialize)]
struct Step {
    from_iq: u8,
    to_iq: u8,
    jobs: u64,
    model: Option<String>,
}

#[derive(Serialize)]
struct Order {
    source: crate::settings_page::Source,
    locked: Option<Locked>,
    entries: Vec<Entry>,
}

#[derive(Serialize)]
struct Entry {
    value: String,
    model: String,
    variant: Option<String>,
    state: &'static str,
    reason: Option<String>,
}

/// The rows as a tree: a task below another listed one is inside it.
pub(super) fn rows(shown: &Shown, view: &View<'_>, mut answers: Answers) -> Vec<Row> {
    let mut inside: BTreeMap<Option<&str>, Vec<&Task>> = BTreeMap::new();
    for task in &shown.tasks {
        let parent = task
            .id
            .rsplit_once('.')
            .and_then(|(above, _)| nearest(&shown.tasks, above));
        inside
            .entry(parent.map(|parent| parent.id.as_str()))
            .or_default()
            .push(task);
    }
    for tasks in inside.values_mut() {
        tasks.sort_by_key(|task| {
            (
                task.kind != Kind::Chat,
                task.module.is_none(),
                &task.module,
                &task.id,
            )
        });
    }
    branch(None, &inside, shown, view, &mut answers)
}

fn branch(
    parent: Option<&str>,
    inside: &BTreeMap<Option<&str>, Vec<&Task>>,
    shown: &Shown,
    view: &View<'_>,
    answers: &mut Answers,
) -> Vec<Row> {
    let tasks = inside.get(&parent).into_iter().flatten();
    tasks
        .map(|task| {
            let answer = answers
                .remove(&task.id)
                .expect("every listed task was evaluated");
            let mut row = row(task, answer, shown, view);
            row.children = branch(Some(&task.id), inside, shown, view, answers);
            row
        })
        .collect()
}

fn row(task: &Task, answer: Answer, shown: &Shown, view: &View<'_>) -> Row {
    let total = |demands: &[Demand]| demands.iter().map(|demand| demand.requests).sum();
    let picks = answer.preview.as_ref().filter(|_| task.is_work());
    let replay = answer
        .demands
        .as_deref()
        .zip(picks)
        .map(|(demands, picks)| {
            let replayed: Vec<Replayed> = demands
                .iter()
                .enumerate()
                .map(|(at, demand)| Replayed {
                    iq: demand.iq,
                    requests: demand.requests,
                    model: picked(picks.at(DIFFICULTIES + at)),
                })
                .collect();
            replayed
        });
    let (mix, refused) = replay
        .as_deref()
        .map(|replayed| mix(replayed, answer.demands.as_deref().map_or(0, total)))
        .unzip();
    let chat = task.kind == Kind::Chat;
    Row {
        id: task.id.clone(),
        title: task.title.clone(),
        description: task.description.clone(),
        module: task.module.clone(),
        choice: view.choice(&task.id),
        jobs: answer.demands.as_deref().map(|demands| JobCount {
            days: answer.days,
            total: total(demands),
        }),
        mix,
        refused,
        typical_eq: answer.typical_eq,
        ranges: picks.map(ranges).unwrap_or_default(),
        demand: replay.as_deref().map(steps),
        order: order(task, answer.preview.as_ref(), shown, view),
        // Both belong to a request routing answers; in a chat the person picks
        // the model and its speed.
        below_bar: (!chat).then(|| view.below_bar(&task.id)),
        speed: (!chat).then(|| view.speed(&task.id)),
        panels: answer.panels,
        children: Vec::new(),
    }
}

/// Recorded requests of one difficulty with the model they would get now.
struct Replayed {
    iq: u8,
    requests: u64,
    model: Option<String>,
}

fn picked(outcome: &PointOutcome) -> Option<String> {
    let route = &outcome.as_ref().ok()?.route;
    Some(format!("{}/{}", route.provider, route.model))
}

fn percent(part: u64, total: u64) -> f64 {
    if total == 0 {
        return 0.0;
    }
    (part as f64 * 1000.0 / total as f64).round() / 10.0
}

fn mix(replayed: &[Replayed], total: u64) -> (Vec<Share>, Refused) {
    let mut by_model: BTreeMap<Option<&str>, u64> = BTreeMap::new();
    for part in replayed {
        *by_model.entry(part.model.as_deref()).or_default() += part.requests;
    }
    let refused = by_model.remove(&None).unwrap_or(0);
    let mut shares: Vec<Share> = by_model
        .into_iter()
        .filter_map(|(model, jobs)| {
            Some(Share {
                model: model?.to_owned(),
                jobs,
                percent: percent(jobs, total),
            })
        })
        .collect();
    // Stable, so models with the same count stay in the order of their ids.
    shares.sort_by_key(|share| std::cmp::Reverse(share.jobs));
    let refused = Refused {
        jobs: refused,
        percent: percent(refused, total),
    };
    (shares, refused)
}

fn steps(replayed: &[Replayed]) -> Vec<Step> {
    let mut by_step: BTreeMap<(u8, Option<&str>), u64> = BTreeMap::new();
    let last = 100 / STEP - 1;
    for part in replayed {
        let step = (part.iq / STEP).min(last);
        *by_step.entry((step, part.model.as_deref())).or_default() += part.requests;
    }
    let mut steps: Vec<Step> = by_step
        .into_iter()
        .map(|((step, model), jobs)| Step {
            from_iq: step * STEP,
            to_iq: if step == last {
                100
            } else {
                step * STEP + STEP - 1
            },
            jobs,
            model: model.map(str::to_owned),
        })
        .collect();
    steps.sort_by_key(|step| (step.from_iq, std::cmp::Reverse(step.jobs)));
    steps
}

/// Neighbouring difficulties with the same model, as one range.
fn ranges(preview: &TaskPreview) -> Vec<Range> {
    let mut ranges: Vec<Range> = Vec::new();
    for iq in 0..DIFFICULTIES {
        let model = picked(preview.at(iq));
        let iq = iq as u8;
        match ranges.last_mut() {
            Some(range) if range.model == model => range.to_iq = iq,
            _ => ranges.push(Range {
                from_iq: iq,
                to_iq: iq,
                model,
            }),
        }
    }
    ranges
}

fn order(task: &Task, preview: Option<&TaskPreview>, shown: &Shown, view: &View<'_>) -> Order {
    let setting = view.order(&task.id);
    let entries = setting
        .value
        .into_iter()
        .map(|value| {
            let pin = shown.known.entry(&value);
            let model = format!("{}/{}", pin.provider, pin.model);
            let fixed = shown.known.fixed(&model, task.kind);
            // A task that follows its order gets the state of each entry with
            // its picks. A list that waits unused is read from the models.
            let followed = preview
                .and_then(|preview| preview.ladder.as_ref())
                .and_then(|ladder| ladder.iter().find(|entry| entry.value == value))
                .map(|entry| entry.state.clone());
            let readiness = followed.or_else(|| {
                if fixed.is_some() {
                    return Some(Readiness::Unavailable("not_available".into()));
                }
                preview?
                    .candidates
                    .iter()
                    .find(|candidate| {
                        candidate.provider == pin.provider && candidate.model == pin.model
                    })
                    .map(|candidate| candidate.readiness.clone())
            });
            let (state, reason) = match readiness {
                None if fixed.is_none() => ("ready", None),
                Some(Readiness::Ready) => ("ready", None),
                Some(Readiness::OutOfQuota { .. }) => ("out_of_quota", None),
                None => ("unavailable", None),
                Some(Readiness::Unavailable(reason)) => ("unavailable", Some(reason)),
            };
            Entry {
                reason: match fixed.filter(|_| state == "unavailable") {
                    Some(fixed) => Some(fixed.code().to_owned()),
                    None => reason,
                },
                value,
                model,
                variant: pin.variant,
                state,
            }
        })
        .collect();
    Order {
        source: setting.source,
        locked: setting.locked,
        entries,
    }
}
