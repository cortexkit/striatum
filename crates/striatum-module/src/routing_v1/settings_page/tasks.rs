//! The tasks on the page: how each chooses its models, and what its recorded
//! requests would get under the settings shown.

use std::sync::atomic::{AtomicUsize, Ordering};

use super::jobs::{median_eq, Demand, Jobs};
use super::*;
use crate::config_policy::consumer_matches;
use crate::routing_v1::task_preview::{
    preview_with_reach, DemandPoint, PointOutcome, Readiness, TaskPreview, TaskRequest,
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
    /// It answers with a small decision model. The page shows its picks like
    /// those of other work, but nothing that compares chat scores.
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

    /// Whether routing picks one model for each request, so that the page can
    /// replay the recorded ones.
    fn replays(&self) -> bool {
        matches!(self.kind, Kind::Work | Kind::Decision)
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
#[derive(Default)]
pub(super) struct Answer {
    pub typical_eq: u8,
    /// `None` when the counts can't be read, or don't apply to the task.
    pub demands: Option<Vec<Demand>>,
    days: u32,
    /// `None` while the catalog can't be used, and for tasks without picks. Its
    /// points are the 101 difficulties at `typical_eq`, then `demands`.
    pub preview: Option<TaskPreview>,
    /// What each panel class of the task seats, by its settings key.
    panels: BTreeMap<&'static str, Seated>,
}

pub(super) type Answers = BTreeMap<String, Answer>;

pub(super) const DIFFICULTIES: usize = 101;

/// The most threads one page uses. Live requests come first, so it also never
/// takes more than half of the processors.
const MOST_THREADS: usize = 6;

/// One piece of work for a thread: a task's picks, or one of its panels.
#[derive(Clone, Copy)]
enum Part {
    Picks { task: usize, notice_eq: Option<u8> },
    Panel { task: usize, class: &'static str },
}

enum Done {
    Picks(TaskPreview),
    Panel(&'static str, Seated),
}

/// Every part of one evaluation, with the demands its picks are asked for.
type Parts = Vec<(Part, Vec<DemandPoint>)>;

/// Ask routing about every task shown, for the difficulties the recorded `jobs`
/// had.
pub(super) async fn evaluate(
    shown: &Arc<Shown>,
    jobs: Option<Arc<Jobs>>,
    caller: &Caller,
    deps: &OwnedDeps,
) -> Result<Answers, Unanswered> {
    let asked = Arc::clone(shown);
    let (mut answers, parts) =
        on_blocking_thread(move || Ok(questions(&asked, jobs.as_deref()))).await?;
    for (task, done) in run(shown, parts, caller, deps).await? {
        match done {
            Done::Picks(preview) => answers[task].preview = Some(preview),
            Done::Panel(class, seated) => {
                answers[task].panels.insert(class, seated);
            }
        }
    }
    let ids = shown.tasks.iter().map(|task| task.id.clone());
    Ok(ids.zip(answers).collect())
}

/// The answers as far as the recorded `jobs` give them, one for each task, and
/// the parts whose results complete them.
fn questions(shown: &Shown, jobs: Option<&Jobs>) -> (Vec<Answer>, Parts) {
    let answers: Vec<Answer> = shown
        .tasks
        .iter()
        .map(|task| {
            let demands = jobs
                .filter(|_| task.replays())
                .map(|jobs| jobs.of(task, &shown.tasks));
            Answer {
                typical_eq: demands
                    .as_deref()
                    .and_then(median_eq)
                    .unwrap_or(task.declared_eq),
                demands,
                days: jobs.map_or(0, |jobs| jobs.days),
                ..Default::default()
            }
        })
        .collect();
    let mut parts = Vec::new();
    if shown.ready() {
        for (at, task) in shown.tasks.iter().enumerate() {
            let points = match task.kind {
                Kind::Work | Kind::Decision => points(&answers[at]),
                // Without a demand the preview still says how difficult a job each
                // model is good enough for, which the cells of a panel task show.
                Kind::Panel => Vec::new(),
                Kind::Chat => continue,
            };
            let notice_eq = (task.is_work()
                && !answers[at].demands.as_ref().is_some_and(Vec::is_empty))
            .then_some(answers[at].typical_eq);
            parts.push((
                Part::Picks {
                    task: at,
                    notice_eq,
                },
                points,
            ));
            for (_, class) in panel_classes(&task.id) {
                parts.push((Part::Panel { task: at, class }, Vec::new()));
            }
        }
    }
    (answers, parts)
}

/// A quick setup level is a share of the strongest automatic score after any
/// plans are switched. The prepared previews know the scores without replaying jobs.
pub(super) async fn strongest(
    shown: &Arc<Shown>,
    draft: &Draft,
    caller: &Caller,
    deps: &OwnedDeps,
) -> Result<Option<f64>, Refusal> {
    if !shown.ready() {
        return Ok(None);
    }
    let parts = automatic_picks(shown, &View::new(draft, &shown.known.subjects));
    Ok(run(shown, parts, caller, deps)
        .await?
        .into_iter()
        .filter_map(|(_, done)| match done {
            Done::Picks(preview) => preview.quality.map(|quality| quality.strongest.elo),
            Done::Panel(..) => None,
        })
        .filter(|score| *score > 0.0)
        .max_by(f64::total_cmp))
}

fn automatic_picks(shown: &Shown, view: &View<'_>) -> Parts {
    shown
        .tasks
        .iter()
        .enumerate()
        .filter(|(_, task)| task.is_work() && view.choice(&task.id).value == Choice::Automatic)
        .map(|(task, _)| {
            (
                Part::Picks {
                    task,
                    notice_eq: None,
                },
                Vec::new(),
            )
        })
        .collect()
}

fn points(answer: &Answer) -> Vec<DemandPoint> {
    let point = |iq, eq| DemandPoint {
        iq: f64::from(iq),
        eq: Some(f64::from(eq)),
    };
    (0..DIFFICULTIES as u8)
        .map(|iq| point(iq, answer.typical_eq))
        .chain(
            answer
                .demands
                .iter()
                .flatten()
                .map(|demand| point(demand.iq, demand.eq)),
        )
        .collect()
}

/// Work through the parts on the blocking pool, where the scoring can't hold up
/// a runtime worker. The caller must not hold a thread of that pool: with
/// every thread held by a caller, no part would ever start.
async fn run(
    shown: &Arc<Shown>,
    parts: Parts,
    caller: &Caller,
    deps: &OwnedDeps,
) -> Result<Vec<(usize, Done)>, Refusal> {
    let processors = std::thread::available_parallelism().map_or(1, usize::from);
    let threads = MOST_THREADS.min(processors / 2).max(1).min(parts.len());
    let parts = Arc::new(parts);
    let next = Arc::new(AtomicUsize::new(0));
    let workers: Vec<_> = (0..threads)
        .map(|_| {
            let (shown, parts, next) = (Arc::clone(shown), Arc::clone(&parts), Arc::clone(&next));
            let (caller, deps) = (caller.clone(), deps.clone());
            tokio::spawn(crate::run_route_handler_off_async_workers(async move {
                let deps = deps.borrow();
                let mut done = Vec::new();
                while let Some((part, points)) = parts.get(next.fetch_add(1, Ordering::Relaxed)) {
                    let answer = match answer(*part, points, &shown, &caller, &deps).await {
                        Ok(answer) => answer,
                        Err(refusal) => {
                            // Nobody reads the other parts of a refused page.
                            next.store(parts.len(), Ordering::Relaxed);
                            return Ok(Err(refusal));
                        }
                    };
                    done.push(answer);
                }
                Ok(Ok(done))
            }))
        })
        .collect();
    let mut done = Vec::new();
    let mut refused = None;
    // Wait for every thread, also after a refusal: the next page must not run
    // beside what is left of this one.
    for worker in workers {
        match worker.await {
            Ok(Ok(Ok(parts))) => done.extend(parts),
            Ok(Ok(Err(refusal))) => refused = refused.or(Some(refusal)),
            Ok(Err(error)) => refused = refused.or(Some(stopped(error))),
            Err(error) => refused = refused.or(Some(stopped(error))),
        }
    }
    refused.map_or(Ok(done), Err)
}

fn stopped(error: impl std::fmt::Display) -> Refusal {
    provider_refusal(
        "internal_error",
        format!("routing couldn't work out what the settings would pick: {error}"),
    )
}

async fn answer(
    part: Part,
    points: &[DemandPoint],
    shown: &Shown,
    caller: &Caller,
    deps: &Deps<'_>,
) -> Result<(usize, Done), Refusal> {
    let snapshot = shown.profiles.clone();
    let profiles = move |task: &str, iq, routes: &[striatum_core::RouteId<&str>]| {
        select::profiles_from(&snapshot, task, iq, routes)
    };
    match part {
        Part::Picks { task, notice_eq } => {
            let request = TaskRequest {
                consumer: &shown.tasks[task].id,
                accounts: &shown.accounts,
                inputs: &shown.inputs,
                runner: None,
                points,
                out_of_quota: &BTreeSet::new(),
                cost_at: None,
            };
            let preview = preview_with_reach(request, caller, deps, &profiles, notice_eq).await?;
            Ok((task, Done::Picks(preview)))
        }
        Part::Panel { task, class } => {
            let seated = seated(&shown.tasks[task].id, class, shown, caller, deps, &profiles).await;
            Ok((task, Done::Panel(class, seated)))
        }
    }
}

#[derive(Serialize)]
struct Panel {
    class: &'static str,
    wanted: Setting<usize>,
    #[serde(flatten)]
    seated: Seated,
}

#[derive(Clone, Default, Serialize)]
struct Seated {
    seats: Vec<Seat>,
    /// Why fewer models than wanted get a seat.
    missing: Option<String>,
}

#[derive(Clone, Serialize)]
struct Seat {
    model: String,
    variant: Option<String>,
}

/// One panel, seated by the dry run of `route.what_if`.
async fn seated(
    task: &str,
    class: &str,
    shown: &Shown,
    caller: &Caller,
    deps: &Deps<'_>,
    profiles: &select::ProfileLookup,
) -> Seated {
    // The dry run repairs the accounts it reads. Its own copy keeps the panels
    // from depending on the order in which the threads finish.
    let accounts = shown.accounts.fork();
    let evaluated = async {
        let (request, policy) = super::super::what_if::panel_request(
            &json!({"class": class, "consumer": task}),
            &shown.config,
        )?;
        let dry = panels::DryRun {
            accounts: &accounts,
            inputs: &shown.inputs,
            profile_lookup: profiles,
        };
        panels::evaluate_panel(&request, policy, caller, deps, &dry).await
    }
    .await;
    match evaluated {
        Ok(evaluated) => Seated {
            missing: evaluated
                .shortfall
                .map(|shortfall| shortfall.code.as_str().to_owned()),
            seats: evaluated
                .seats
                .into_iter()
                .map(|seat| Seat {
                    model: striatum_core::make_capacity_key(
                        &seat.answer.route.provider,
                        &seat.answer.route.model,
                    ),
                    variant: seat.answer.route.variant,
                })
                .collect(),
        },
        Err(refusal) => {
            let reason = refusal.detail.get("reason").and_then(Value::as_str);
            Seated {
                seats: Vec::new(),
                missing: Some(reason.unwrap_or(refusal.code.as_str()).to_owned()),
            }
        }
    }
}

/// Every panel class of a task, or nothing for a task without panels.
fn panels(
    task: &Task,
    seated: &BTreeMap<&'static str, Seated>,
    shown: &Shown,
    view: &View<'_>,
) -> Option<Vec<Panel>> {
    (task.kind == Kind::Panel).then(|| {
        panel_classes(&task.id)
            .into_iter()
            .filter_map(|(_, class)| {
                Some(Panel {
                    class,
                    wanted: view.panel_seats(class)?,
                    seated: seated.get(class).cloned().unwrap_or_else(|| Seated {
                        seats: Vec::new(),
                        missing: shown.unavailable().map(str::to_owned),
                    }),
                })
            })
            .collect()
    })
}

#[derive(Serialize)]
struct Speed {
    #[serde(flatten)]
    setting: Setting<crate::tier_settings::Tier>,
    /// Left out when every plan and model runs at the task's speed.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    exceptions: Vec<crate::settings_page::SpeedException>,
}

#[derive(Serialize)]
pub(super) struct Row {
    pub id: String,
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
    speed: Option<Speed>,
    panels: Option<Vec<Panel>>,
    pub children: Vec<Row>,
}

impl Row {
    pub fn picks(&self) -> impl Serialize + '_ {
        #[derive(Serialize)]
        struct Picks<'a> {
            mix: &'a Option<Vec<Share>>,
            refused: &'a Option<Refused>,
            ranges: &'a [Range],
        }
        Picks {
            mix: &self.mix,
            refused: &self.refused,
            ranges: &self.ranges,
        }
    }

    pub fn seats(&self) -> impl Iterator<Item = (&'static str, Vec<String>)> + '_ {
        self.panels.iter().flatten().map(|panel| {
            (
                panel.class,
                panel
                    .seated
                    .seats
                    .iter()
                    .map(|seat| seat.model.clone())
                    .collect(),
            )
        })
    }

    pub fn price_unknown(&self) -> bool {
        self.panels
            .iter()
            .flatten()
            .any(|panel| panel.seated.missing.as_deref() == Some("price_unknown"))
    }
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
pub(super) fn rows(shown: &Shown, view: &View<'_>, answers: &Answers) -> Vec<Row> {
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
    branch(None, &inside, shown, view, answers)
}

fn branch(
    parent: Option<&str>,
    inside: &BTreeMap<Option<&str>, Vec<&Task>>,
    shown: &Shown,
    view: &View<'_>,
    answers: &Answers,
) -> Vec<Row> {
    let tasks = inside.get(&parent).into_iter().flatten();
    tasks
        .map(|task| {
            let answer = &answers[&task.id];
            let mut row = row(task, answer, shown, view);
            row.children = branch(Some(&task.id), inside, shown, view, answers);
            row
        })
        .collect()
}

fn row(task: &Task, answer: &Answer, shown: &Shown, view: &View<'_>) -> Row {
    let total = |demands: &[Demand]| demands.iter().map(|demand| demand.requests).sum();
    let picks = answer.preview.as_ref().filter(|_| task.replays());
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
        speed: (!chat).then(|| Speed {
            setting: view.speed(&task.id),
            exceptions: view.speed_exceptions(&task.id),
        }),
        panels: panels(task, &answer.panels, shown, view),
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
    Some(striatum_core::make_capacity_key(
        &route.provider,
        &route.model,
    ))
}

pub(super) fn percent(part: u64, total: u64) -> f64 {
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
            let model = striatum_core::make_capacity_key(&pin.provider, &pin.model);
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
