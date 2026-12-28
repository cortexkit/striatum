use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use subc_protocol::config::{
    ConfigAppliedRequest, ConfigGetReply, ConfigGetRequest, ConfigStatus, ConfigView, Layer,
    CONFIG_APPLIED_OP, CONFIG_GET_OP,
};
use tokio::{sync::Semaphore, time::Instant};

use super::{
    is_global_fleet_snapshot,
    session::{applied_request, Wire},
};
use crate::project_settings::{DelegatedProviders, Overrides};
use subc_client_rs::config::ConfigError;

const CALL_TIMEOUT: Duration = Duration::from_secs(1);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
const RETRY_DELAY: Duration = Duration::from_secs(1);
const ABSENCE_DELAY: Duration = Duration::from_secs(30);
// The daemon limits project-scoped config.get calls per module connection.
const MAX_PROJECT_GETS: usize = 8;
const BUSY_BACKOFFS: [Duration; 2] = [Duration::from_millis(50), Duration::from_millis(100)];

type RequestView = tokio::sync::OnceCell<ProjectLookup>;

#[derive(Clone, Default)]
pub(crate) struct ProjectLookup {
    ordinary: Option<Arc<Overrides>>,
    pub(crate) delegated: DelegatedProject,
}

#[derive(Clone, Default)]
pub(crate) enum DelegatedProject {
    #[default]
    Waiting,
    Absent,
    Current(Arc<Overrides>),
    Overlap {
        active: Arc<Overrides>,
        pending: Arc<Overrides>,
    },
}

impl DelegatedProject {
    fn active_view(&self) -> Option<&Overrides> {
        // A pending view can narrow the provider rule but does not supply
        // runner or other routing preferences before it is confirmed.
        match self {
            Self::Current(view) | Self::Overlap { active: view, .. } => Some(view.as_ref()),
            Self::Waiting | Self::Absent => None,
        }
    }

    fn rules(&self) -> Option<(&DelegatedProviders, Option<&DelegatedProviders>)> {
        match self {
            Self::Waiting => None,
            Self::Absent => Some((&DelegatedProviders::Omitted, None)),
            Self::Current(view) => Some((&view.delegated_providers, None)),
            Self::Overlap { active, pending } => {
                let active = &active.delegated_providers;
                let pending = &pending.delegated_providers;
                Some((active, (active != pending).then_some(pending)))
            }
        }
    }
}

/// A panel uses the same scoped view, or the same fallback, for every seat.
#[derive(Clone, Default)]
pub(crate) struct RequestViews(Arc<Mutex<HashMap<String, Arc<RequestView>>>>);

impl RequestViews {
    pub(crate) async fn get(&self, path: &Path, project: &str) -> Option<Arc<Overrides>> {
        self.lookup(path, project).await.ordinary
    }

    pub(crate) async fn lookup(&self, path: &Path, project: &str) -> ProjectLookup {
        let view = self
            .0
            .lock()
            .unwrap()
            .entry(project.into())
            .or_default()
            .clone();
        view.get_or_init(|| lookup(path, project)).await.clone()
    }
}

pub(super) struct Projects {
    state: Mutex<State>,
    gets: Semaphore,
}

impl Default for Projects {
    fn default() -> Self {
        Self {
            state: Mutex::default(),
            gets: Semaphore::new(MAX_PROJECT_GETS),
        }
    }
}

#[derive(Default)]
struct State {
    enabled: bool,
    global: Option<Arc<ConfigView>>,
    projects: HashMap<String, Arc<Slot>>,
}

#[derive(Default)]
struct Slot {
    // A miss and a change notice for the same project must not race to publish
    // different views. Requests for other projects never wait for this lock.
    fetch: tokio::sync::Mutex<()>,
    // A timed-out request can read the published state even while a refresh
    // is waiting for the service to confirm its acknowledgement.
    cached: Mutex<Cached>,
    warnings: Mutex<Warnings>,
}

#[derive(Default)]
struct Cached {
    ordinary: Option<Arc<Overrides>>,
    current: Option<Arc<Overrides>>,
    pending: Option<Pending>,
    first_miss: Option<Instant>,
    outcome: Outcome,
    retry_at: Option<Instant>,
    waiting_after_deadline: bool,
}

struct Pending {
    active: Option<Arc<Overrides>>,
    view: Arc<Overrides>,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Outcome {
    #[default]
    Cold,
    Current,
    Unavailable,
    Unknown,
    Absent,
}

impl Cached {
    fn snapshot(&self) -> ProjectLookup {
        if matches!(self.outcome, Outcome::Unknown | Outcome::Absent) {
            self.with_ordinary(Some(Arc::default()), self.outcome == Outcome::Absent)
        } else {
            self.fallback()
        }
    }

    fn fallback(&self) -> ProjectLookup {
        self.with_ordinary(self.ordinary.clone(), false)
    }

    fn with_ordinary(&self, ordinary: Option<Arc<Overrides>>, absent: bool) -> ProjectLookup {
        let delegated = match &self.pending {
            Some(Pending {
                active: Some(active),
                view,
            }) => DelegatedProject::Overlap {
                active: active.clone(),
                pending: view.clone(),
            },
            Some(_) => DelegatedProject::Waiting,
            None if absent => DelegatedProject::Absent,
            None => self
                .current
                .clone()
                .map_or(DelegatedProject::Waiting, DelegatedProject::Current),
        };
        ProjectLookup {
            ordinary,
            delegated,
        }
    }

    fn miss(&mut self, now: Instant) {
        self.ordinary = None;
        let first = *self.first_miss.get_or_insert(now);
        self.outcome = if now.duration_since(first) >= ABSENCE_DELAY {
            self.current = None;
            self.pending = None;
            Outcome::Absent
        } else {
            Outcome::Unknown
        };
        self.retry_at = Some(now + RETRY_DELAY);
    }

    fn current(&mut self, view: Arc<Overrides>) {
        self.current = Some(view);
        self.pending = None;
        self.first_miss = None;
    }

    fn delivered(&mut self, view: Arc<Overrides>) {
        self.current(view.clone());
        self.ordinary = Some(view);
        self.outcome = Outcome::Current;
        self.retry_at = None;
    }

    fn retry_unavailable(&mut self) {
        self.outcome = Outcome::Unavailable;
        self.retry_at = Some(Instant::now() + RETRY_DELAY);
    }

    fn failed(&mut self) {
        // Only an uninterrupted series of unknown_project replies can prove
        // absence. A failed lookup says nothing about whether it exists.
        self.first_miss = None;
        self.retry_unavailable();
    }
}

#[derive(Default)]
struct Warnings {
    unavailable: bool,
    unknown_project: bool,
    ignored_policy: bool,
    unknown: BTreeSet<String>,
}

fn sessions() -> &'static Mutex<HashMap<PathBuf, Weak<Wire>>> {
    static SESSIONS: OnceLock<Mutex<HashMap<PathBuf, Weak<Wire>>>> = OnceLock::new();
    SESSIONS.get_or_init(Default::default)
}

pub(crate) async fn project_view(path: &Path, project: &str) -> Option<Arc<Overrides>> {
    lookup(path, project).await.ordinary
}

async fn lookup(path: &Path, project: &str) -> ProjectLookup {
    let Some(wire) = sessions().lock().unwrap().get(path).and_then(Weak::upgrade) else {
        return ProjectLookup::default();
    };
    let slot = wire
        .projects
        .state
        .lock()
        .unwrap()
        .projects
        .entry(project.into())
        .or_default()
        .clone();
    match tokio::time::timeout(REQUEST_TIMEOUT, slot.load(&wire, project, false)).await {
        Ok(view) => view,
        Err(_) => {
            slot.warn_unavailable(project, "project settings lookup timed out");
            // Refreshes queued ahead of this request can outlast its budget;
            // the last delivered view still applies, as it would after a
            // failed refresh.
            let mut cache = slot.cached.lock().unwrap();
            cache.failed();
            let view = cache.fallback();
            cache.waiting_after_deadline |= matches!(view.delegated, DelegatedProject::Waiting);
            view
        }
    }
}

pub(crate) fn cached_project_view(path: &Path, project: &str) -> Option<Arc<Overrides>> {
    let wire = sessions().lock().unwrap().get(path)?.upgrade()?;
    let slot = wire
        .projects
        .state
        .lock()
        .unwrap()
        .projects
        .get(project)?
        .clone();
    let view = slot.cached.lock().unwrap().ordinary.clone();
    view
}

impl Projects {
    pub(super) fn enable(&self, wire: &Arc<Wire>, path: &Path) {
        let mut state = self.state.lock().unwrap();
        state.enabled = true;
        if state.global.is_some() {
            register(path, wire);
        }
    }

    pub(super) fn set_global(&self, wire: &Arc<Wire>, path: &Path, view: Arc<ConfigView>) {
        let mut state = self.state.lock().unwrap();
        if state.global.replace(view).is_none() && state.enabled {
            register(path, wire);
        }
    }

    pub(super) fn refresh_cached(&self, wire: &Arc<Wire>, project: &str) {
        let slot = self.state.lock().unwrap().projects.get(project).cloned();
        if let Some(slot) = slot {
            let id = project.to_owned();
            let wire = Arc::clone(wire);
            tokio::spawn(async move {
                slot.load(&wire, &id, true).await;
            });
        }
    }
}

fn register(path: &Path, wire: &Arc<Wire>) {
    let mut sessions = sessions().lock().unwrap();
    sessions.retain(|_, wire| wire.strong_count() != 0);
    sessions.insert(path.into(), Arc::downgrade(wire));
}

impl Slot {
    async fn load(&self, wire: &Wire, project: &str, refresh: bool) -> ProjectLookup {
        let _fetch = self.fetch.lock().await;
        let (previous, previous_ordinary, had_lookup) = {
            let cache = self.cached.lock().unwrap();
            let snapshot = cache.snapshot();
            if !refresh
                && cache
                    .retry_at
                    .map_or(cache.ordinary.is_some(), |at| at > Instant::now())
            {
                return snapshot;
            }
            (
                snapshot,
                cache.ordinary.clone(),
                cache.outcome != Outcome::Cold,
            )
        };
        match fetch(wire, project, self).await {
            Ok(Some(delivery)) => self.accept(wire, project, delivery).await,
            Ok(None) => {
                self.cached.lock().unwrap().miss(Instant::now());
                let mut warnings = self.warnings.lock().unwrap();
                if !std::mem::replace(&mut warnings.unknown_project, true) {
                    tracing::warn!(
                        project_id = project,
                        "unknown_project: the service did not list the requested project"
                    );
                }
            }
            Err(reason) => {
                self.cached.lock().unwrap().failed();
                self.warn_unavailable(project, &reason);
            }
        }
        let (snapshot, ordinary_changed, deadline_recovery) = {
            let mut cache = self.cached.lock().unwrap();
            let ordinary_changed = previous_ordinary
                .as_ref()
                .zip(cache.ordinary.as_ref())
                .is_some_and(|(previous, view)| !previous.same_routing_preferences(view));
            let snapshot = cache.snapshot();
            // A request can have waited before this refresh published its first
            // view. That recovery needs a wake even when the slot started cold.
            let deadline_recovery = snapshot.delegated.rules().is_some()
                && std::mem::take(&mut cache.waiting_after_deadline);
            (snapshot, ordinary_changed, deadline_recovery)
        };
        if let Some(view) = &snapshot.ordinary {
            self.warn_about_view(project, view);
        }
        // A single unknown_project reply drops the ordinary view, but
        // delegated routing keeps using the active view until absence is confirmed.
        let delegated_changed = had_lookup
            && snapshot.delegated.rules().is_some_and(|rules| {
                Some(rules) != previous.delegated.rules()
                    || matches!(previous.delegated, DelegatedProject::Absent)
                        && !matches!(snapshot.delegated, DelegatedProject::Absent)
                    || previous
                        .delegated
                        .active_view()
                        .zip(snapshot.delegated.active_view())
                        .is_some_and(|(previous, view)| !previous.same_routing_preferences(view))
            });
        drop(_fetch);
        if ordinary_changed || delegated_changed || deadline_recovery {
            wire.wake.changed();
        }
        snapshot
    }

    async fn accept(&self, wire: &Wire, project: &str, delivery: Delivery) {
        let Delivery {
            active,
            pending,
            outcome,
            report,
        } = delivery;
        {
            let mut cache = self.cached.lock().unwrap();
            // The active view is already current on the service. In particular,
            // reporting a catch-up attempt cannot take it away. A pending view
            // can only narrow it until the service confirms receipt of the ack.
            match (&outcome, pending) {
                (Ok(view), false) => cache.current(view.clone()),
                (Ok(view), true) => {
                    if let Some(active) = &active {
                        cache.current(active.clone());
                    }
                    cache.pending = Some(Pending {
                        active: active.clone(),
                        view: view.clone(),
                    });
                }
                (Err(_), _) if active.is_some() => {
                    cache.current.clone_from(&active);
                    cache.pending = None;
                }
                _ => {}
            }
            if report.is_some() {
                cache.retry_unavailable();
            }
        }
        if let Some(report) = &report {
            if let Err(error) = wire.call(CONFIG_APPLIED_OP, report, CALL_TIMEOUT).await {
                self.cached.lock().unwrap().failed();
                self.warn_unavailable(project, &error.to_string());
                return;
            }
        }
        let mut cache = self.cached.lock().unwrap();
        match outcome {
            Ok(view) => cache.delivered(view),
            Err(reasons) => {
                cache.failed();
                if pending && report.is_some() {
                    if cache.ordinary.is_none() {
                        cache.ordinary = active;
                    }
                    if cache.ordinary.is_some() && cache.pending.is_none() {
                        cache.retry_at = None;
                    }
                }
                self.warn_unavailable(project, &reasons.join("; "));
            }
        }
    }

    fn warn_unavailable(&self, project_id: &str, reason: &str) {
        let mut warnings = self.warnings.lock().unwrap();
        if !std::mem::replace(&mut warnings.unavailable, true) {
            tracing::warn!(project_id, reason, "project settings unresolved");
        }
    }

    fn warn_about_view(&self, project_id: &str, view: &Overrides) {
        let mut warnings = self.warnings.lock().unwrap();
        if view.ignored_policy && !std::mem::replace(&mut warnings.ignored_policy, true) {
            tracing::warn!(
                project_id,
                "ignored user-only fields in project routing settings"
            );
        }
        for name in &view.names {
            if !crate::routing_v1::consumers::is_declared_or_builtin(name)
                && warnings.unknown.insert(name.clone())
            {
                tracing::warn!(
                    project_id,
                    consumer = name,
                    "unknown consumer in project routing settings"
                );
            }
        }
    }
}

struct Delivery {
    active: Option<Arc<Overrides>>,
    pending: bool,
    outcome: Result<Arc<Overrides>, Vec<String>>,
    report: Option<ConfigAppliedRequest>,
}

async fn get_project_config(
    wire: &Wire,
    project: &str,
    slot: &Slot,
) -> Result<serde_json::Value, ConfigError> {
    let mut request = ConfigGetRequest::new();
    request.project_id = Some(project.into());
    let mut backoffs = BUSY_BACKOFFS.into_iter();
    loop {
        let result = {
            let _permit = wire
                .projects
                .gets
                .acquire()
                .await
                .map_err(|_| ConfigError::ConnectionClosed)?;
            wire.call(CONFIG_GET_OP, &request, CALL_TIMEOUT).await
        };
        if matches!(&result, Err(ConfigError::Refused(error)) if error.code == "config_busy") {
            if let Some(delay) = backoffs.next() {
                slot.cached.lock().unwrap().failed();
                tracing::debug!(
                    project_id = project,
                    ?delay,
                    "config_busy: retrying project settings lookup"
                );
                tokio::time::sleep(delay).await;
                continue;
            }
        }
        return result;
    }
}

async fn fetch(wire: &Wire, project: &str, slot: &Slot) -> Result<Option<Delivery>, String> {
    let body = match get_project_config(wire, project, slot).await {
        Ok(body) => body,
        Err(ConfigError::Refused(error)) if error.code == "unknown_project" => return Ok(None),
        Err(error) => return Err(error.to_string()),
    };
    let reply: ConfigGetReply = serde_json::from_value(body).map_err(|error| error.to_string())?;
    check_slots(&reply, project)?;
    let global = wire
        .projects
        .state
        .lock()
        .unwrap()
        .global
        .clone()
        .ok_or("no global settings")?;
    let decode = |view: &ConfigView| {
        if view.layers.iter().any(|layer| {
            let scope_ok = match layer.layer.known_layer() {
                Some(Layer::Fleet) => is_global_fleet_snapshot(layer),
                Some(Layer::User) => {
                    layer.project_id.as_deref().is_none_or(|id| id == project)
                        && layer.workspace_id.is_none()
                }
                Some(Layer::Project) => layer.project_id.as_deref() == Some(project),
                Some(Layer::Workspace) | None => {
                    layer.project_id.as_deref().is_none_or(|id| id == project)
                }
                _ => false,
            };
            !scope_ok || layer.module_id != wire.module_id()
        }) {
            return Err(vec![
                "config.get returned invalid project settings layer identities".into(),
            ]);
        }
        let overrides = Overrides::read(&global.effective, view)?;
        // Without approved project settings the daemon returns the active
        // global view, tagged with the requested project ID.
        if view.status.is_active() && view.attempt.is_none() && !Overrides::has_scoped_layer(view) {
            return Ok(Arc::new(Overrides {
                delegated_providers: overrides.delegated_providers,
                ..Overrides::default()
            }));
        }
        Ok(Arc::new(overrides))
    };
    let active = reply.active.as_ref();
    let (view, active) = if let Some(pending) = reply.pending.as_ref() {
        (pending, active.and_then(|view| decode(view).ok()))
    } else {
        (
            active.ok_or("config.get returned no project settings view")?,
            None,
        )
    };
    let outcome = decode(view);
    let report = view
        .attempt
        .map(|attempt| applied_request(view, attempt, &outcome));
    Ok(Some(Delivery {
        active,
        pending: reply.pending.is_some(),
        outcome,
        report,
    }))
}

fn check_slots(reply: &ConfigGetReply, project: &str) -> Result<(), String> {
    for view in reply.active.iter().chain(reply.pending.iter()) {
        if view.project_id.as_deref() != Some(project) {
            return Err("config.get returned a different project id".into());
        }
    }
    if let Some(view) = &reply.active {
        if !matches!(
            (&view.status, view.generation, view.attempt),
            (ConfigStatus::Active, 1.., _) | (ConfigStatus::Unstamped, 0, None)
        ) {
            return Err("config.get returned an invalid active project settings view".into());
        }
    }
    if let Some(view) = &reply.pending {
        if !matches!(
            (&view.status, view.generation, view.attempt),
            (ConfigStatus::Pending, 1.., Some(_))
        ) {
            return Err("config.get returned an invalid pending project settings view".into());
        }
    }
    Ok(())
}
