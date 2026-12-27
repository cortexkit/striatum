//! `route.settings_page`: the routing settings page as saved or for a draft.
//!
//! The person's edits live in [`crate::settings_page`]; this adds what depends
//! on the running system: the registered tasks, the models and accounts this
//! computer has, and what routing would pick under the settings shown. Every
//! pick comes from [`super::task_preview`], so it equals `route.what_if`.
//!
//! Nothing here writes, reserves, records or sends anything.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use cortexkit_role_routing::errors::Refusal;
use serde::Serialize;
use serde_json::{json, Value};

use super::{
    on_blocking_thread, provider_refusal, refuse_unknown_members, select, store_refusal, Caller,
    Deps, OwnedDeps, Unanswered,
};
#[cfg(test)]
use crate::catalog_trust::page_catalog;
use crate::catalog_trust::{page_finding, Finding, PageCatalog, PageState};
use crate::settings_page::{
    open_draft, Base, Change, Choice, Draft, Edit, Locked, PaidChoice, Setting, View,
};

mod capture;
mod comparison;
mod jobs;
pub(crate) use jobs::keep_recorded_demands_warm;
mod models;
mod notices;
mod plans;
pub(super) use plans::quota_returns_at;
mod tasks;

#[cfg(all(test, any(target_os = "linux", target_os = "macos", windows)))]
pub(super) mod tests;

#[derive(Serialize)]
struct Page<'a> {
    base: &'a Base,
    edits: &'a [Edit],
    catalog: PageCatalog,
    quality_scale: QualityScale,
    /// Older versions rechecked the first available account on every turn.
    /// This rule applies whether the preferred or fallback accounts go first.
    ordered_keeps_account: bool,
    paid_keys: Setting<crate::config_overrides::PaidKeys>,
    tasks: Vec<tasks::Row>,
    plans: Vec<plans::Row>,
    models: Vec<models::Row>,
    notices: Vec<notices::Notice>,
    quick_setup: Option<crate::settings_page::Answers>,
    /// There only while its question is open.
    #[serde(skip_serializing_if = "Option::is_none")]
    paid_choice: Option<PaidChoice>,
    /// Groups of keys that a person keeps from routing, there only if any.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    keys_withheld: Vec<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    changes: Option<comparison::Comparison>,
}

/// The scores are null while the catalog can't be used, and when no automatic
/// task has a model with a score.
#[derive(Serialize)]
struct QualityScale {
    top_score: Setting<Option<f64>>,
    strongest_score: Option<f64>,
    min: Option<f64>,
    max: Option<f64>,
    marks: Vec<Mark>,
}

#[derive(Serialize)]
struct Mark {
    model: String,
    score: f64,
}

pub(super) async fn serve(
    params: Value,
    caller: Caller,
    deps: OwnedDeps,
) -> Result<Value, Unanswered> {
    // Keep the page's large future out of the shared dispatcher's frame.
    Box::pin(page(params, caller, deps)).await
}

async fn page(mut params: Value, caller: Caller, deps: OwnedDeps) -> Result<Value, Unanswered> {
    if !super::reads::local_settings_client(&caller) {
        return Err(provider_refusal(
            "not_permitted",
            "Only a local settings client can open the routing settings page.",
        )
        .into());
    }
    refuse_unknown_members(&params, &["base", "edits", "change"])?;
    let change = params
        .get_mut("change")
        .map(Value::take)
        .filter(|change| !change.is_null());
    // A change without its base could land on newer settings than the ones the
    // person was looking at.
    let base_required = change.is_some();
    let _turn = turn().await;
    let (draft, deps) = on_blocking_thread(move || {
        let draft = open_draft(&params, deps.settings.path(), base_required)?;
        Ok((draft, deps))
    })
    .await?;
    let finding = page_finding(&deps.broca_credentials).await;
    let (mut work, quick_setup) = on_blocking_thread(move || {
        let mut work = Work::open(draft, change.is_some(), &finding, &deps)?;
        let Some(change) = change else {
            return Ok((work, None));
        };
        match Change::parse(change)? {
            Change::QuickSetup(answers) if answers.needs_strongest() => {
                let switched = work
                    .draft
                    .switch_plans(&work.shown.known.subjects, &answers)?;
                let shown = work.shown_with(&switched)?;
                Ok((work, Some((answers, switched, shown))))
            }
            change => {
                let adjusted = work.draft.change(&work.shown.known.subjects, &change)?;
                work.adjust(adjusted)?;
                Ok((work, None))
            }
        }
    })
    .await?;
    if let Some((answers, switched, shown)) = quick_setup {
        let strongest = tasks::strongest(&shown, &switched, &caller, &work.deps).await?;
        work = on_blocking_thread(move || {
            let adjusted =
                switched.set_level_and_reserve(&shown.known.subjects, &answers, strongest)?;
            work.adjust(adjusted)?;
            Ok(work)
        })
        .await?;
    }
    let jobs = work.capture.jobs.clone();
    let answers = tasks::evaluate(&work.shown, jobs.clone(), &caller, &work.deps).await?;
    let mut saved = None;
    if work.before.is_none() && work.draft.has_changes() {
        let (kept, shown) = on_blocking_thread(move || {
            let shown = work.saved_shown()?;
            Ok((work, shown))
        })
        .await?;
        work = kept;
        let answers = tasks::evaluate(&shown, jobs, &caller, &work.deps).await?;
        saved = Some((shown, answers));
    }
    on_blocking_thread(move || work.reply(&answers, saved)).await
}

/// One request between its steps. Each step runs on a blocking thread and hands
/// this back, so that none is held while the picks are worked out.
struct Work {
    capture: Arc<capture::Capture>,
    /// What the picks read: the capture in place of the live state.
    deps: OwnedDeps,
    accounts: crate::account_selection::Sweep,
    /// Whether this is the page as saved, which later comparisons start from.
    open: bool,
    saved: Draft,
    /// The answers for the saved settings, when an earlier page left them.
    before: Option<Arc<comparison::Answers>>,
    /// The page under the saved settings, when the request already needed it.
    saved_shown: Option<Arc<Shown>>,
    draft: Draft,
    shown: Arc<Shown>,
}

impl Work {
    fn open(
        draft: Draft,
        changing: bool,
        finding: &Finding,
        deps: &OwnedDeps,
    ) -> Result<Self, Refusal> {
        let saved = draft.saved();
        let current = capture::Current::read(finding, &deps.borrow())?;
        let open = !changing && draft.edits().is_empty();
        let reusable = (!open).then(|| current.kept(&saved)).flatten();
        let (capture, before) = if let Some((capture, before)) = reusable {
            (capture, Some(before))
        } else {
            (current.capture(&saved, &deps.borrow())?, None)
        };
        let deps = capture.deps(deps);
        let accounts = capture.accounts();
        let shown = Arc::new(capture.shown(&draft, &accounts, &deps.borrow())?);
        Ok(Self {
            capture,
            deps,
            accounts,
            open,
            saved,
            before,
            saved_shown: None,
            draft,
            shown,
        })
    }

    /// The page under `draft`. A draft with the same settings shares it.
    fn shown_with(&self, draft: &Draft) -> Result<Arc<Shown>, Refusal> {
        if Arc::ptr_eq(self.draft.config(), draft.config()) {
            return Ok(Arc::clone(&self.shown));
        }
        self.capture
            .shown(draft, &self.accounts, &self.deps.borrow())
            .map(Arc::new)
    }

    /// Go on with `adjusted` in place of the draft.
    fn adjust(&mut self, adjusted: Draft) -> Result<(), Refusal> {
        let shown = self.shown_with(&adjusted)?;
        if !Arc::ptr_eq(&shown, &self.shown) {
            let previous = std::mem::replace(&mut self.shown, shown);
            if self.before.is_none() && self.draft.edits().is_empty() {
                self.saved_shown = Some(previous);
            }
        }
        self.draft = adjusted;
        Ok(())
    }

    fn saved_shown(&self) -> Result<Arc<Shown>, Refusal> {
        match &self.saved_shown {
            Some(shown) => Ok(Arc::clone(shown)),
            None => self
                .capture
                .shown(&self.saved, &self.accounts, &self.deps.borrow())
                .map(Arc::new),
        }
    }

    /// The reply, once the picks are known. `saved` holds those under the saved
    /// settings, unless an earlier page left them or nothing is compared.
    fn reply(
        self,
        answers: &tasks::Answers,
        saved: Option<(Arc<Shown>, tasks::Answers)>,
    ) -> Result<Value, Refusal> {
        let (draft, shown, capture) = (&self.draft, &self.shown, &self.capture);
        let (tasks, summary) = summarized(shown, draft, capture, answers)?;
        let view = View::new(draft, &shown.known.subjects);
        let quality_scale = quality_scale(shown, &view, answers);
        let quick_setup = shown
            .ready()
            .then(|| view.quick_setup(quality_scale.strongest_score))
            .flatten();
        let before = match saved {
            Some((shown, answers)) => {
                let (_, summary) = summarized(&shown, &self.saved, capture, &answers)?;
                Some(Arc::new(summary))
            }
            None => self.before.clone(),
        };
        let changes = before.filter(|_| draft.has_changes()).map(|before| {
            comparison::Comparison::between(&before, &summary, draft.changes(&shown.known.subjects))
        });
        let notices = summary.notices.clone();
        let page = Page {
            base: draft.base(),
            edits: draft.edits(),
            catalog: capture.catalog.clone(),
            quality_scale,
            ordered_keeps_account: true,
            paid_keys: view.paid_keys(),
            tasks,
            plans: plans::rows(shown, &view, &self.deps.borrow()),
            models: models::rows(shown, &view, answers),
            notices,
            quick_setup,
            paid_choice: paid_choice(shown, &view),
            keys_withheld: self
                .deps
                .borrow()
                .broca_credentials
                .lock()
                .map(|credentials| credentials.withheld_groups().to_vec())
                .unwrap_or_default(),
            changes,
        };
        let reply = serde_json::to_value(page).map_err(store_refusal)?;
        if self.open {
            capture.keep(summary);
        }
        Ok(reply)
    }
}

/// The task rows, and what a later comparison needs of these answers.
fn summarized(
    shown: &Shown,
    draft: &Draft,
    capture: &capture::Capture,
    answers: &tasks::Answers,
) -> Result<(Vec<tasks::Row>, comparison::Answers), Refusal> {
    let view = View::new(draft, &shown.known.subjects);
    let mut summary = comparison::Answers::read(shown, &view, answers, capture)?;
    let rows = tasks::rows(shown, &view, answers);
    summary.rows(&rows);
    Ok((rows, summary))
}

/// Only one evaluation of many tasks runs at a time; the next one waits here.
/// They use several threads each, and requests for work come first.
pub(super) async fn turn() -> tokio::sync::MutexGuard<'static, ()> {
    static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    TURN.lock().await
}

/// The running system as seen under one draft's settings.
struct Shown {
    state: PageState,
    config: Arc<crate::config_overrides::LiveConfig>,
    accounts: crate::account_selection::Sweep,
    inputs: select::RequestInputs,
    profiles: Arc<crate::task_profile_refresh::ProfileSnapshot>,
    tasks: Vec<tasks::Task>,
    known: models::Known,
}

impl Shown {
    /// `accounts` is the state captured for the request. Pages under different
    /// settings can start from the same capture; each works on its own copy.
    #[cfg(test)]
    fn read(
        draft: &Draft,
        accounts: &crate::account_selection::Sweep,
        deps: &Deps<'_>,
        state: PageState,
    ) -> Result<Self, Refusal> {
        let config = Arc::clone(draft.config());
        let inputs = select::RequestInputs::read_with_config(deps, config.clone(), config.clone())?;
        Self::new(
            accounts,
            inputs,
            crate::task_profile_refresh::cache().snapshot(),
            deps,
            state,
        )
    }

    fn new(
        accounts: &crate::account_selection::Sweep,
        inputs: select::RequestInputs,
        profiles: Arc<crate::task_profile_refresh::ProfileSnapshot>,
        deps: &Deps<'_>,
        state: PageState,
    ) -> Result<Self, Refusal> {
        let config = inputs.operator_config.clone();
        let accounts = accounts.fork();
        let registry = inputs.consumers();
        let tasks = tasks::listed(&registry);
        let known = models::Known::read(&config, &registry, &tasks, &inputs, &accounts, deps)?;
        Ok(Self {
            state,
            config,
            accounts,
            inputs,
            profiles,
            tasks,
            known,
        })
    }

    fn ready(&self) -> bool {
        self.state == PageState::Ready
    }

    /// Why nothing is picked, while the catalog can't be used.
    fn unavailable(&self) -> Option<&'static str> {
        match self.state {
            PageState::Ready => None,
            PageState::NotLoaded => Some("catalog_not_loaded"),
            PageState::Withdrawn => Some("catalog_withdrawn"),
        }
    }
}

/// Whether a person still has to decide about a paid key. Before the catalog is
/// there, nobody knows yet which models that key could run.
fn paid_choice(shown: &Shown, view: &View<'_>) -> Option<PaidChoice> {
    if !shown.ready() {
        return None;
    }
    let tasks = shown
        .tasks
        .iter()
        .filter(|task| matches!(task.kind, tasks::Kind::Work | tasks::Kind::Panel))
        .map(|task| task.id.as_str());
    view.paid_choice(tasks, &shown.known.pickable())
}

/// The scale and the models on it: those some automatic task may pick.
fn quality_scale(shown: &Shown, view: &View<'_>, answers: &tasks::Answers) -> QualityScale {
    let mut top_score = view.quality_scale();
    let automatic: Vec<&str> = shown
        .tasks
        .iter()
        .filter(|task| task.is_work() && view.choice(&task.id).value == Choice::Automatic)
        .map(|task| task.id.as_str())
        .collect();
    let strongest = automatic
        .iter()
        .filter_map(|task| answers.get(*task)?.preview.as_ref()?.quality)
        .map(|quality| quality.strongest.elo)
        .filter(|score| *score > 0.0)
        .max_by(f64::total_cmp);
    let mut marks: BTreeMap<&str, f64> = BTreeMap::new();
    for task in &automatic {
        let candidates = answers
            .get(*task)
            .and_then(|answer| answer.preview.as_ref())
            .into_iter()
            .flat_map(|preview| &preview.candidates);
        for candidate in candidates.filter(|candidate| candidate.refused_by.is_none()) {
            let id = format!("{}/{}", candidate.provider, candidate.model);
            let Some((id, model)) = shown.known.models.get_key_value(&id) else {
                continue;
            };
            if let Some(scores) = model.scores().filter(|_| model.runs()) {
                marks.insert(id, scores.iq);
            }
        }
    }
    let mut marks: Vec<Mark> = marks
        .into_iter()
        .map(|(model, score)| Mark {
            model: model.to_owned(),
            score,
        })
        .collect();
    marks.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then_with(|| a.model.cmp(&b.model))
    });
    // Below the weakest model every difficulty would go to every model.
    let min = marks
        .last()
        .map(|mark| (mark.score / 100.0).floor() * 100.0)
        .filter(|_| strongest.is_some());
    (top_score.min, top_score.max) = (min, strongest);
    if !shown.ready() {
        top_score.locked = Some(Locked::CatalogUnavailable);
    }
    QualityScale {
        top_score,
        strongest_score: strongest,
        min,
        max: strongest,
        marks,
    }
}
