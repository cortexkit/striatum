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

use super::{provider_refusal, refuse_unknown_members, select, store_refusal, Caller, Deps};
use crate::catalog_trust::{page_state, PageState};
use crate::settings_page::{held, Base, Change, Choice, Draft, Edit, Locked, Setting, View};

mod jobs;
mod models;
mod plans;
mod tasks;

#[cfg(all(test, any(target_os = "linux", target_os = "macos", windows)))]
mod tests;

#[derive(Serialize)]
struct Page<'a> {
    base: &'a Base,
    edits: &'a [Edit],
    catalog: Catalog,
    quality_scale: QualityScale,
    tasks: Vec<tasks::Row>,
    plans: Vec<plans::Row>,
    models: Vec<models::Row>,
}

/// `id` names the loaded facts and stays while they are withdrawn. It is null
/// for facts from a Model Catalog that doesn't name them.
#[derive(Serialize)]
struct Catalog {
    state: PageState,
    id: Option<String>,
    version: Option<String>,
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
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
) -> Result<Value, Refusal> {
    // Keep the page's large future out of the shared dispatcher's frame.
    Box::pin(page(params, caller, deps)).await
}

async fn page(params: &Value, caller: &Caller, deps: &Deps<'_>) -> Result<Value, Refusal> {
    require_local_settings_client(caller)?;
    refuse_unknown_members(params, &["base", "edits", "change"])?;
    let mut draft = requested_draft(params)?.open(deps)?;
    let _turn = turn().await;
    let state = page_state(deps.broca_credentials).await;
    let accounts = crate::account_selection::Sweep::capture(deps.store)
        .map_err(store_refusal)?
        .sharing_answers();
    let mut shown = Shown::read(&draft, &accounts, deps, state)?;
    if let Some(change) = params.get("change").filter(|change| !change.is_null()) {
        let change = Change::parse(change.clone()).map_err(refused)?;
        draft = draft
            .change(&shown.known.subjects, &change)
            .map_err(refused)?;
        shown = Shown::read(&draft, &accounts, deps, state)?;
    }
    let shown = Arc::new(shown);
    let jobs = jobs::read(deps).await;
    let answers = tasks::evaluate(&shown, jobs.as_ref(), caller, deps).await?;
    let view = View::new(&draft, &shown.known.subjects);
    let mut page = Page {
        base: draft.base(),
        edits: draft.edits(),
        catalog: catalog(state, deps)?,
        quality_scale: quality_scale(&shown, &view, &answers),
        tasks: Vec::new(),
        plans: plans::rows(&shown, &view, deps),
        models: models::rows(&shown, &view, &answers),
    };
    page.tasks = tasks::rows(&shown, &view, answers);
    serde_json::to_value(page).map_err(store_refusal)
}

/// Only one evaluation of many tasks runs at a time; the next one waits here.
/// They use several threads each, and requests for work come first.
pub(super) async fn turn() -> tokio::sync::MutexGuard<'static, ()> {
    static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    TURN.lock().await
}

/// The person at this computer, through a route that is not an agent's.
fn require_local_settings_client(caller: &Caller) -> Result<(), Refusal> {
    let operator = caller
        .binding
        .is_some_and(|(channel, epoch)| crate::head_choices::operator_route(channel, epoch));
    if caller.principal == "direct" && operator {
        return Ok(());
    }
    Err(provider_refusal(
        "not_permitted",
        "Only a local settings client can open the routing settings page.",
    ))
}

fn refused(refusal: crate::settings_page::Refusal) -> Refusal {
    super::reads::choice_error(refusal.into())
}

/// The draft a request carries, before it is checked against the settings.
enum RequestedDraft {
    Saved,
    Edited(Base, Vec<Edit>),
}

fn requested_draft(params: &Value) -> Result<RequestedDraft, Refusal> {
    let member = |name: &str| params.get(name).filter(|value| !value.is_null());
    let (base, edits) = (member("base"), member("edits"));
    if base.is_none() && edits.is_none() && member("change").is_none() {
        return Ok(RequestedDraft::Saved);
    }
    // A change without its base could land on newer settings than the ones the
    // person was looking at.
    let required = |name: &str, value: Option<&Value>| {
        value.cloned().ok_or_else(|| {
            Refusal::invalid_request(name, format!("{name} is required with edits or a change"))
        })
    };
    let base = serde_json::from_value(required("base", base)?)
        .map_err(|error| Refusal::invalid_request("base", error.to_string()))?;
    let edits = serde_json::from_value(required("edits", edits)?)
        .map_err(|error| Refusal::invalid_request("edits", error.to_string()))?;
    Ok(RequestedDraft::Edited(base, edits))
}

impl RequestedDraft {
    fn open(self, deps: &Deps<'_>) -> Result<Draft, Refusal> {
        let saved = held(deps.operator_config_path).map_err(refused)?;
        match self {
            Self::Saved => Ok(Draft::unedited(&saved)),
            Self::Edited(base, edits) => Draft::open(&saved, &base, &edits).map_err(refused),
        }
    }
}

/// The running system as seen under one draft's settings.
struct Shown {
    state: PageState,
    config: Arc<crate::config_overrides::LiveConfig>,
    accounts: crate::account_selection::Sweep,
    inputs: select::RequestInputs,
    tasks: Vec<tasks::Task>,
    known: models::Known,
}

impl Shown {
    /// `accounts` is the state captured for the request. Pages under different
    /// settings can start from the same capture; each works on its own copy.
    fn read(
        draft: &Draft,
        accounts: &crate::account_selection::Sweep,
        deps: &Deps<'_>,
        state: PageState,
    ) -> Result<Self, Refusal> {
        let listed = deps
            .broca_credentials
            .lock()
            .map_err(store_refusal)?
            .listing_version()
            .is_some();
        if !listed {
            let mut refusal = provider_refusal(
                "routing_not_ready",
                "Routing is still loading the vault's list of logins, so it can't show the settings page yet. Try again in a second.",
            );
            refusal.detail.insert("retryable".into(), json!(true));
            refusal.detail.insert("retry_after_ms".into(), json!(1000));
            return Err(refusal);
        }
        let config = Arc::clone(draft.config());
        let accounts = accounts.fork();
        let inputs = select::RequestInputs::read_with_config(deps, config.clone(), config.clone())?;
        let registry = super::consumers::effective(&config);
        let tasks = tasks::listed(&registry);
        let known = models::Known::read(&config, &registry, &tasks, &inputs, &accounts, deps)?;
        Ok(Self {
            state,
            config,
            accounts,
            inputs,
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

fn catalog(state: PageState, deps: &Deps<'_>) -> Result<Catalog, Refusal> {
    let credentials = deps.broca_credentials.lock().map_err(store_refusal)?;
    Ok(Catalog {
        state,
        id: credentials.loaded_catalog_trust().flatten(),
        version: credentials
            .loaded_catalog_version()
            .map(|version| version.to_string()),
    })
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
