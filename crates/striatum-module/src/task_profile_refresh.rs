//! Background-only task aggregation and atomic publication for store-free selects.
//!
//! The closed tasks of the profile window stay in memory, so an hourly pass reads
//! only what changed and a new model list needs no task read at all. A full read
//! every 24 hours corrects what the hourly passes can't see.

mod samples;

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, RwLock};
use std::time::Duration;

use sha2::{Digest, Sha256};
use striatum_core::model_facts::BasketDimension;
use striatum_core::model_router::RouteTaskProfiles;
use striatum_core::task_profile::{
    iq_bucket, ClosedTask, TaskProfile, TaskProfileIndex, IQ_BUCKET_WIDTH, PROFILE_REFRESH_MS,
    PROFILE_WINDOW_MS,
};
use striatum_core::{model_identity::RouteLookup, ModelFact, RouteId, RouteStateStore};
#[cfg(test)]
use striatum_store::ClosedTaskUsage;
use striatum_store::{
    ProviderTokenReporting, PublishedEfforts, ReasoningCatalog, SqliteRouteStateStore,
};
use tokio::time::Instant;

use samples::{ModelKey, Samples};

#[derive(Default)]
pub(crate) struct ProfileSnapshot {
    cells: HashMap<(String, u8), Cell>,
    pub(crate) providers_without_cache_write_reports: HashSet<String>,
}

/// The profiles of one workload and requested capability level. There can be
/// about a hundred cells, each covering every route with every effort, so a map
/// of owned profiles per cell takes tens of megabytes. The cells share one index
/// of the routes, and routes served by the same population share its profile.
#[derive(Debug)]
struct Cell {
    routes: Arc<HashMap<RouteId, usize>>,
    /// Position in `profiles` for each route in `routes`; `NO_PROFILE` when the
    /// cell has none for it.
    by_route: Box<[u32]>,
    profiles: Box<[TaskProfile]>,
}

const NO_PROFILE: u32 = u32::MAX;

impl Cell {
    fn get<S: AsRef<str>>(&self, route: &RouteId<S>) -> Option<&TaskProfile> {
        let profile = self.by_route[*self.routes.get(route as &dyn RouteLookup)?];
        (profile != NO_PROFILE).then(|| &self.profiles[profile as usize])
    }

    /// `None` when no route has a profile here. `columns` names each fact's
    /// position in `routes`; when two facts share a route, the later one's wins.
    fn build(
        routes: &Arc<HashMap<RouteId, usize>>,
        columns: &[usize],
        profiles: impl Iterator<Item = Option<TaskProfile>>,
    ) -> Option<Self> {
        let mut by_route = vec![NO_PROFILE; routes.len()].into_boxed_slice();
        let mut distinct: Vec<TaskProfile> = Vec::new();
        for (column, profile) in columns.iter().zip(profiles) {
            let Some(profile) = profile else { continue };
            // Few populations serve one cell, so a scan finds an equal profile.
            let at = distinct
                .iter()
                .position(|known| *known == profile)
                .unwrap_or_else(|| {
                    distinct.push(profile);
                    distinct.len() - 1
                });
            by_route[*column] = u32::try_from(at).expect("fewer profiles than routes");
        }
        (!distinct.is_empty()).then(|| Self {
            routes: Arc::clone(routes),
            by_route,
            profiles: distinct.into_boxed_slice(),
        })
    }
}

/// Equal when both answer every route alike.
#[cfg(test)]
impl PartialEq for Cell {
    fn eq(&self, other: &Self) -> bool {
        self.routes
            .keys()
            .chain(other.routes.keys())
            .all(|route| self.get(route) == other.get(route))
    }
}

#[derive(Default)]
pub(crate) struct ProfileCache(RwLock<Option<Arc<ProfileSnapshot>>>);

impl ProfileCache {
    pub(crate) fn snapshot(&self) -> Arc<ProfileSnapshot> {
        static EMPTY: OnceLock<Arc<ProfileSnapshot>> = OnceLock::new();
        self.published_snapshot()
            .unwrap_or_else(|| Arc::clone(EMPTY.get_or_init(Arc::default)))
    }

    /// An empty published history is usable; an initial cache has no snapshot yet.
    pub(crate) fn published_snapshot(&self) -> Option<Arc<ProfileSnapshot>> {
        self.0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn try_snapshot(&self) -> Option<Arc<ProfileSnapshot>> {
        self.0.try_read().ok()?.clone()
    }

    fn publish(&self, snapshot: ProfileSnapshot) {
        *self
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::new(snapshot));
    }

    fn publish_empty_if_unpublished(&self) {
        self.0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_or_insert_with(Arc::default);
    }
}

pub(crate) fn cache() -> &'static ProfileCache {
    static CACHE: OnceLock<ProfileCache> = OnceLock::new();
    CACHE.get_or_init(ProfileCache::default)
}

#[cfg(test)]
pub(crate) fn publish_snapshot_for_test(snapshot: ProfileSnapshot) {
    cache().publish(snapshot);
}

#[cfg(test)]
pub(crate) fn reset_snapshot_for_test() {
    *cache().0.write().unwrap() = None;
}

impl ProfileSnapshot {
    /// Admissions without a workload use the median output across populated
    /// workload and requested capability levels on the exact route, not a
    /// sibling model's profile.
    pub(crate) fn typical_output(&self, fact: &ModelFact) -> Option<f64> {
        let route = fact.route_id();
        let mut output: Vec<_> = self
            .cells
            .values()
            .filter_map(|cell| {
                let tokens = &cell.get(&route)?.tokens;
                let output = tokens.output_excluding_reasoning + tokens.reasoning;
                (output.is_finite() && output > 0.0).then_some(output)
            })
            .collect();
        output.sort_unstable_by(f64::total_cmp);
        output.get(output.len() / 2).copied()
    }

    /// A partial map must not mix profile pricing and cold-start pricing in one select.
    pub(crate) fn lookup(
        &self,
        workload: &str,
        iq: f64,
        shortlist: &[RouteId<&str>],
    ) -> RouteTaskProfiles {
        let Some(bucket) = iq_bucket(iq) else {
            return RouteTaskProfiles::new();
        };
        let Some(cell) = self.cells.get(&(workload.to_owned(), bucket)) else {
            return RouteTaskProfiles::new();
        };
        let mut selected = RouteTaskProfiles::new();
        for route in shortlist {
            let Some(profile) = cell.get(route) else {
                return RouteTaskProfiles::new();
            };
            selected.insert(route.to_owned_id(), profile.clone());
        }
        selected
    }

    #[cfg(test)]
    pub(crate) fn lookup_facts(
        &self,
        workload: &str,
        iq: f64,
        facts: &[ModelFact],
    ) -> RouteTaskProfiles {
        self.lookup(
            workload,
            iq,
            &facts.iter().map(ModelFact::route_id).collect::<Vec<_>>(),
        )
    }
}

fn build_profiles(samples: &Samples, facts: &[ModelFact]) -> ProfileSnapshot {
    let tasks = samples.closed_tasks(facts);
    let index = TaskProfileIndex::new(&tasks);
    build_cells(&tasks, facts, |fact, workload, bucket| {
        index.compute_profile(fact, workload, bucket)
    })
}

/// The profiles of tasks that a test read itself.
#[cfg(test)]
pub(crate) fn build_snapshot(rows: &[ClosedTaskUsage], facts: &[ModelFact]) -> ProfileSnapshot {
    build_profiles(&Samples::new(rows.to_vec()), facts)
}

fn build_cells(
    tasks: &[ClosedTask<'_>],
    facts: &[ModelFact],
    profile: impl Fn(&ModelFact, &str, u8) -> Option<TaskProfile>,
) -> ProfileSnapshot {
    let workloads: HashSet<_> = tasks.iter().map(|task| task.workload).collect();
    let mut snapshot = ProfileSnapshot::default();
    if workloads.is_empty() {
        return snapshot;
    }
    let mut routes = HashMap::new();
    let columns: Vec<usize> = facts
        .iter()
        .map(|fact| {
            let route = fact.route_id().to_owned_id();
            let next = routes.len();
            *routes.entry(route).or_insert(next)
        })
        .collect();
    routes.shrink_to_fit();
    let routes = Arc::new(routes);
    for workload in workloads {
        for bucket in 0..=100 / IQ_BUCKET_WIDTH {
            let profiles = facts.iter().map(|fact| profile(fact, workload, bucket));
            if let Some(cell) = Cell::build(&routes, &columns, profiles) {
                snapshot.cells.insert((workload.to_owned(), bucket), cell);
            }
        }
    }
    snapshot
}

fn expand_variants(
    facts: &mut Vec<ModelFact>,
    observed: &[ModelKey],
    catalog: &ReasoningCatalog,
    aliases: &std::collections::BTreeMap<String, String>,
) {
    // Efforts can be published without separate fact rows. Prefer the generic
    // row's rates, while retaining an exact variant's own rates when present.
    facts.sort_by(|a, b| {
        (&a.provider_id, &a.model_id, &a.variant).cmp(&(&b.provider_id, &b.model_id, &b.variant))
    });
    let mut templates = HashMap::new();
    let mut known = HashSet::new();
    for fact in facts.iter() {
        templates
            .entry((fact.provider_id.clone(), fact.model_id.clone()))
            .or_insert_with(|| fact.clone());
        known.insert((
            fact.provider_id.clone(),
            fact.model_id.clone(),
            fact.variant.clone(),
        ));
    }
    let mut variants: Vec<_> = observed
        .iter()
        .map(|key| (key.provider.clone(), key.model.clone(), key.variant.clone()))
        .collect();
    for ((provider, model), _) in &templates {
        if let Some(PublishedEfforts::Published(efforts)) =
            crate::variant_policy::published(catalog, aliases, provider, model)
        {
            variants.extend(
                efforts
                    .iter()
                    .map(|effort| (provider.clone(), model.clone(), Some(effort.clone()))),
            );
        }
    }
    for (provider, model, variant) in variants {
        if !known.insert((provider.clone(), model.clone(), variant.clone())) {
            continue;
        }
        if let Some(template) = templates.get(&(provider, model)) {
            let mut fact = template.clone();
            fact.variant = variant;
            facts.push(fact);
        }
    }
}

/// Everything that decides which facts profiles are built with, apart from the
/// tasks.
struct ModelInputs {
    facts: Vec<ModelFact>,
    settings: Arc<crate::config_overrides::LiveConfig>,
    aliases: std::collections::BTreeMap<String, String>,
    efforts: ReasoningCatalog,
}

impl ModelInputs {
    fn read(
        store: &SqliteRouteStateStore,
        path: &Path,
        credentials: Option<&crate::SharedBrocaCredentials>,
    ) -> Result<Self, String> {
        let mut facts = store.get_facts().map_err(|error| error.to_string())?;
        let settings = crate::config_overrides::live_config(path);
        settings.apply(&mut facts);
        let aliases = credentials
            .and_then(|credentials| credentials.lock().ok())
            .map(|credentials| credentials.catalog_targets(&facts))
            .unwrap_or_default();
        striatum_core::score_alias::append_alias_rows(&mut facts, &aliases);
        Ok(Self {
            facts,
            settings,
            aliases,
            efforts: store
                .reasoning_catalog()
                .map_err(|error| error.to_string())?,
        })
    }

    /// One row for each model and effort that can have a profile.
    fn facts_for(self, samples: &Samples) -> Vec<ModelFact> {
        let mut facts = self.facts;
        expand_variants(&mut facts, &samples.models(), &self.efforts, &self.aliases);
        self.settings.apply(&mut facts);
        facts
    }
}

/// A digest of all that profiles take from `facts`: which models and efforts
/// there are, their families and their rates. A new model list often changes
/// only other things, such as scores.
fn profile_inputs_digest(facts: &[ModelFact]) -> [u8; 32] {
    let mut facts: Vec<_> = facts.iter().collect();
    // Efforts without a stored row are added in no fixed order.
    facts.sort_by_key(|fact| (&fact.provider_id, &fact.model_id, &fact.variant));
    let mut hash = Sha256::new();
    for fact in facts {
        for text in [
            Some(fact.provider_id.as_str()),
            Some(fact.model_id.as_str()),
            fact.variant.as_deref(),
            fact.grand_family_id(),
        ] {
            hash.update([u8::from(text.is_some())]);
            let text = text.unwrap_or_default();
            hash.update((text.len() as u64).to_le_bytes());
            hash.update(text);
        }
        for dimension in BasketDimension::ALL {
            let rate = fact.basket_rate(dimension);
            hash.update([u8::from(rate.is_some())]);
            hash.update(rate.unwrap_or_default().to_bits().to_le_bytes());
        }
    }
    hash.finalize().into()
}

/// What stays in memory between two passes.
#[derive(Clone)]
struct Kept {
    samples: Samples,
    /// Whether each provider seen in the window reported cache writes.
    reports_cache_write: HashMap<String, bool>,
    /// The time up to which usage is known, and that of the last full read.
    read_at_ms: i64,
    read_fully_at_ms: i64,
    /// [`profile_inputs_digest`] of the facts in the published profiles.
    built_with: [u8; 32],
}

fn note_reporting(known: &mut HashMap<String, bool>, rows: Vec<ProviderTokenReporting>) {
    for row in rows {
        *known.entry(row.provider_id).or_default() |= row.reports_cache_write;
    }
}

/// How old the last full read may get. An hourly pass that starts slightly early
/// must not put the full read off by another hour.
const FULL_READ_AFTER_MS: i64 = 24 * 60 * 60 * 1_000 - PROFILE_REFRESH_MS / 2;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Pass {
    /// Read every closed task of the window.
    Full,
    /// Read what changed since the last pass.
    Changes,
    /// Read only the model facts.
    Models,
}

impl Pass {
    /// The hourly pass that is due at `now`.
    fn hourly(kept: Option<&Kept>, now: i64) -> Self {
        match kept {
            // After the clock was set back, the times of the last pass say
            // nothing about what is new.
            Some(kept)
                if now >= kept.read_at_ms && now - kept.read_fully_at_ms < FULL_READ_AFTER_MS =>
            {
                Self::Changes
            }
            _ => Self::Full,
        }
    }

    /// Names the pass in the log of slow jobs.
    fn job(self) -> &'static str {
        match self {
            Self::Full => "task_profile_refresh",
            Self::Changes => "task_profile_hourly",
            Self::Models => "task_profile_rebuild",
        }
    }

    /// Bring `kept` up to `now` and return its profiles, or nothing when a new
    /// model list changes none of them. `kept` changes only after every read
    /// succeeded, so a failed pass leaves its times and the next one covers them.
    fn run(
        self,
        kept: &mut Option<Kept>,
        store: &SqliteRouteStateStore,
        path: &Path,
        now: i64,
        credentials: Option<&crate::SharedBrocaCredentials>,
    ) -> Result<Option<ProfileSnapshot>, String> {
        let failed = |error: striatum_core::RouteStateStoreError| error.to_string();
        let models = || ModelInputs::read(store, path, credentials);
        let (kept, facts) = match (self, kept) {
            (Self::Changes, Some(kept)) => {
                let changes = store
                    .task_usage_changes(kept.read_at_ms, now)
                    .map_err(failed)?;
                let models = models()?;
                kept.samples.update(
                    changes.closed,
                    &changes.open,
                    now.saturating_sub(PROFILE_WINDOW_MS),
                );
                note_reporting(&mut kept.reports_cache_write, changes.reporting);
                kept.read_at_ms = now;
                let facts = models.facts_for(&kept.samples);
                kept.built_with = profile_inputs_digest(&facts);
                (kept, facts)
            }
            (Self::Models, Some(kept)) => {
                let facts = models()?.facts_for(&kept.samples);
                let digest = profile_inputs_digest(&facts);
                if digest == kept.built_with {
                    return Ok(None);
                }
                kept.built_with = digest;
                (kept, facts)
            }
            (_, kept) => {
                let samples = Samples::new(store.closed_task_usage(now).map_err(failed)?);
                let facts = models()?.facts_for(&samples);
                let mut reports_cache_write = HashMap::new();
                note_reporting(
                    &mut reports_cache_write,
                    store.provider_token_reporting(now).map_err(failed)?,
                );
                let kept = kept.insert(Kept {
                    samples,
                    reports_cache_write,
                    read_at_ms: now,
                    read_fully_at_ms: now,
                    built_with: profile_inputs_digest(&facts),
                });
                (kept, facts)
            }
        };
        let mut snapshot = build_profiles(&kept.samples, &facts);
        snapshot.providers_without_cache_write_reports = kept
            .reports_cache_write
            .iter()
            .filter(|(_, reports)| !**reports)
            .map(|(provider, _)| provider.clone())
            .collect();
        Ok(Some(snapshot))
    }
}

/// Run one pass and publish its profiles. Returns whether there were new ones.
fn run_pass(
    pass: Pass,
    cache: &ProfileCache,
    kept: &mut Option<Kept>,
    store: &SqliteRouteStateStore,
    path: &Path,
    now: i64,
    credentials: Option<&crate::SharedBrocaCredentials>,
) -> Result<bool, String> {
    let next = pass.run(kept, store, path, now, credentials)?;
    let changed = next.is_some();
    if let Some(next) = next {
        cache.publish(next);
    }
    Ok(changed)
}

#[cfg(test)]
fn refresh(
    store: &SqliteRouteStateStore,
    path: &Path,
    now: i64,
    credentials: Option<&crate::SharedBrocaCredentials>,
) -> Result<ProfileSnapshot, String> {
    let snapshot = Pass::Full.run(&mut None, store, path, now, credentials)?;
    Ok(snapshot.expect("a full read always builds profiles"))
}

#[cfg(test)]
pub(crate) fn refresh_cache(
    cache: &ProfileCache,
    store: &SqliteRouteStateStore,
    path: &Path,
    now: i64,
    credentials: Option<&crate::SharedBrocaCredentials>,
) -> Result<(), String> {
    run_pass(Pass::Full, cache, &mut None, store, path, now, credentials).map(|_| ())
}

/// How often the loop looks for a new model list. All changes between two looks
/// share one rebuild.
const MODEL_CHECK: Duration = Duration::from_secs(5);
const MAX_FIRST_REFRESH_BACKOFF: Duration = Duration::from_secs(60);
const HISTORY_STARTUP_WAIT: Duration = Duration::from_secs(120);

#[derive(Default)]
struct RefreshSchedule {
    loaded: bool,
    /// Earliest retry and the delay used to set that deadline.
    first_retry: Option<(Instant, Duration)>,
}

impl RefreshSchedule {
    fn pass(
        &self,
        hourly: bool,
        tick: Instant,
        kept: Option<&Kept>,
        now: i64,
        models_changed: bool,
    ) -> Option<Pass> {
        match self.first_retry {
            // Retry the first load on the short polling interval. The hourly
            // refresh must not bypass the backoff after an error.
            Some((retry_at, _)) => (!hourly && tick >= retry_at).then_some(Pass::Full),
            None if hourly => Some(Pass::hourly(kept, now)),
            None if kept.is_some() && models_changed => Some(Pass::Models),
            None => None,
        }
    }

    fn completed(&mut self, completed_at: Instant, succeeded: bool) {
        // A fallback snapshot makes quoting possible but doesn't end startup retries.
        self.loaded |= succeeded;
        self.first_retry = if self.loaded {
            None
        } else {
            let delay = self.first_retry.map_or(MODEL_CHECK, |(_, previous)| {
                (previous * 2).min(MAX_FIRST_REFRESH_BACKOFF)
            });
            Some((completed_at + delay, delay))
        };
    }
}

/// Which model list, logins and settings are in use. Two values differ when one
/// of these was replaced in between, which is cheap to check and needs no read of
/// the store. It doesn't say whether the change matters to profiles.
struct AppliedModels {
    /// Replaced each time a model list has been written to the store.
    catalog: Arc<crate::fusiform_catalog::ImportCoverage>,
    /// Logins decide which providers borrow another provider's models.
    logins: Option<String>,
    settings: crate::config_overrides::SnapshotKey,
}

impl AppliedModels {
    fn read(path: &Path, credentials: &crate::SharedBrocaCredentials) -> Self {
        let settings = crate::config_overrides::live_config(path).snapshot_key();
        let credentials = credentials
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self {
            catalog: Arc::clone(&credentials.catalog_import_coverage),
            logins: credentials
                .listing_version()
                .map(|(view, _)| view.to_owned()),
            settings,
        }
    }
}

impl PartialEq for AppliedModels {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.catalog, &other.catalog)
            && self.logins == other.logins
            && self.settings == other.settings
    }
}

/// How long the first refresh lets the first model list go ahead. Without Model
/// Catalog the list never comes, and the refresh then uses the stored one.
const FIRST_CATALOG_WAIT: Duration = Duration::from_secs(60);

/// Wait until this process has applied its first model list. Both jobs run on
/// the one thread for heavy jobs, and a refresh over a long history holds it for
/// up to a minute. Routing makes no choices before the list is applied, so the
/// refresh must not come first.
async fn wait_for_first_catalog(credentials: &crate::SharedBrocaCredentials) {
    let applied = async {
        while credentials
            .lock()
            .is_ok_and(|credentials| credentials.catalog_snapshot.is_none())
        {
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    };
    let _ = tokio::time::timeout(FIRST_CATALOG_WAIT, applied).await;
}

pub(crate) async fn refresh_loop(
    cache: &'static ProfileCache,
    store: Arc<SqliteRouteStateStore>,
    path: PathBuf,
    credentials: crate::SharedBrocaCredentials,
) {
    let deadline = Instant::now() + HISTORY_STARTUP_WAIT;
    let first_failure = tokio::sync::Notify::new();
    let fallback = async {
        // A first read on a large store can take a long time without failing.
        // Only fall back after an error, and don't wait for an in-flight retry.
        first_failure.notified().await;
        tokio::time::sleep_until(deadline).await;
        cache.publish_empty_if_unpublished();
    };
    tokio::join!(
        refresh_with_retries(cache, store, path, credentials, &first_failure),
        fallback,
    );
}

async fn refresh_with_retries(
    cache: &'static ProfileCache,
    store: Arc<SqliteRouteStateStore>,
    path: PathBuf,
    credentials: crate::SharedBrocaCredentials,
    first_failure: &tokio::sync::Notify,
) {
    wait_for_first_catalog(&credentials).await;
    let every = |period| {
        let mut interval = tokio::time::interval(period);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        interval
    };
    let mut hourly = every(Duration::from_millis(PROFILE_REFRESH_MS as u64));
    let mut model_checks = every(MODEL_CHECK);
    let mut kept: Option<Kept> = None;
    let mut applied = AppliedModels::read(&path, &credentials);
    let mut schedule = RefreshSchedule::default();
    loop {
        let is_hourly = tokio::select! {
            biased;
            _ = hourly.tick() => true,
            _ = model_checks.tick() => false,
        };
        // Look before the pass reads the facts: a list applied meanwhile then
        // still differs at the next look.
        let current = AppliedModels::read(&path, &credentials);
        let now = crate::now_ms() as i64;
        let Some(pass) = schedule.pass(
            is_hourly,
            Instant::now(),
            kept.as_ref(),
            now,
            current != applied,
        ) else {
            continue;
        };
        // The job takes the samples along. If it panics they are gone, and the
        // next read starts over, whether it's an hourly pass or a startup retry.
        let mut held = kept.take();
        let store = Arc::clone(&store);
        let path = path.clone();
        let credentials = Arc::clone(&credentials);
        // SQLite reads and statistics never occupy the async request workers.
        let next = striatum_store::job_timing::run(
            pass.job(),
            crate::stage_timing::spawn_heavy_job(move || {
                let published = run_pass(
                    pass,
                    cache,
                    &mut held,
                    &store,
                    &path,
                    now,
                    Some(&credentials),
                );
                (held, published)
            }),
        )
        .await;
        let succeeded = matches!(&next, Ok((_, Ok(_))));
        if !succeeded && !schedule.loaded {
            first_failure.notify_one();
        }
        schedule.completed(Instant::now(), succeeded);
        match next {
            Ok((held, published)) => {
                kept = held;
                // A failed hourly pass never saw this list. One more look at the
                // facts alone follows, and then the next hourly pass.
                if published.is_ok() || pass == Pass::Models {
                    applied = current;
                }
                match published {
                    Ok(true) => crate::memory_trim::schedule(),
                    Ok(false) => {}
                    Err(error) => crate::warn_operator(format!(
                        "[striatum] task profile refresh failed; keeping last snapshot: {error}"
                    )),
                }
            }
            Err(error) => crate::warn_operator(format!(
                "[striatum] task profile refresh worker failed; keeping last snapshot: {error}"
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use striatum_core::task_profile::{ProfileLevel, TokenVector};
    use striatum_core::{DecisionInput, FactSource, UsageObservation};

    const NOW: i64 = 100 * 24 * 60 * 60 * 1_000;
    /// The store counts a task as closed when it wasn't used for this long.
    const TASK_CLOSE_MS: i64 = 24 * 60 * 60 * 1_000;

    #[test]
    fn identity_ranking_refresh_cell_separates_same_rendering_profiles() {
        let mut effort = crate::tests::fact("p", "team");
        effort.variant = Some("small".into());
        let nested = crate::tests::fact("p", "team/small");
        let facts = [effort, nested];
        let tasks: Vec<_> = facts
            .iter()
            .zip([200.0, 1_200.0])
            .flat_map(|(model, output)| {
                (0..20).map(move |_| ClosedTask {
                    workload: "code",
                    model,
                    iq_bucket: iq_bucket(50.0).unwrap(),
                    tokens: TokenVector {
                        output_excluding_reasoning: output,
                        ..Default::default()
                    },
                })
            })
            .collect();
        let snapshot = build_cells(&tasks, &facts, |fact, _, _| {
            let output = if fact.variant.is_some() {
                200.0
            } else {
                1_200.0
            };
            Some(TaskProfile {
                tokens: TokenVector {
                    output_excluding_reasoning: output,
                    ..Default::default()
                },
                level: striatum_core::task_profile::ProfileLevel::OwnCell,
                task_count: 20,
                own_task_count: 20,
                own_weight: 1.0,
                keeps_tokenizer: true,
            })
        });
        assert_eq!(snapshot.typical_output(&facts[0]), Some(200.0));
        assert_eq!(snapshot.typical_output(&facts[1]), Some(1_200.0));
        assert_eq!(snapshot.lookup_facts("code", 50.0, &facts).len(), 2);
    }

    struct Rig {
        dir: PathBuf,
        store: Arc<SqliteRouteStateStore>,
        config: PathBuf,
    }

    impl Rig {
        fn new(label: &str) -> Self {
            let dir = cortexkit_test_support::scratch_root().join(format!(
                "task-profile-{label}-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            let path = dir.join("routing.sqlite");
            let store = Arc::new(
                SqliteRouteStateStore::open(&striatum_store::dev_descriptor(
                    label,
                    path.to_string_lossy(),
                ))
                .unwrap(),
            );
            Self {
                config: dir.join("routing.jsonc"),
                dir,
                store,
            }
        }

        fn model(&self, provider: &str, model: &str) -> ModelFact {
            let mut fact = crate::tests::fact(provider, model);
            fact.family = Some("gpt".into());
            fact.cost_per_m_tok_out = Some(1.0);
            fact.input_rate = Some(1.0);
            fact.cache_read_rate = Some(1.0);
            fact.cache_write_rate = Some(1.0);
            fact.reasoning_rate = Some(1.0);
            self.store.upsert_fact(&fact, FactSource::Override).unwrap();
            fact
        }

        fn task(&self, key: &str, provider: &str, model: &str, iq: f64, tokens: f64) {
            self.store
                .record_decision_with_task_ref(
                    &DecisionInput {
                        decision_id: Some(key.into()),
                        consumer: Some("mason".into()),
                        target_agent: "mason".into(),
                        selected_model_id: Some(model.into()),
                        requirements_json: serde_json::json!({"iq":iq}).to_string(),
                        ..Default::default()
                    },
                    None,
                    None,
                    Some(key),
                )
                .unwrap();
            self.usage(key, key, provider, model, tokens, NOW - 2 * TASK_CLOSE_MS);
        }

        fn usage(
            &self,
            id: &str,
            decision: &str,
            provider: &str,
            model: &str,
            tokens: f64,
            at: i64,
        ) {
            self.store
                .seed_report_usage(
                    &UsageObservation {
                        id: id.into(),
                        route_key: striatum_core::make_route_key(provider, model, None),
                        capacity_key: striatum_core::make_capacity_key(provider, model),
                        provider_id: provider.into(),
                        input_tokens: Some(tokens),
                        cached_read_tokens: Some(0.0),
                        cache_write_tokens: None,
                        output_tokens: tokens,
                        reasoning_tokens: Some(0.0),
                        account_key: None,
                        observed_at: at as f64,
                    },
                    decision,
                )
                .unwrap();
        }

        fn rebuild(&self, cache: &ProfileCache, now: i64) {
            refresh_cache(cache, &self.store, &self.config, now, None).unwrap();
        }
    }

    impl Drop for Rig {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    #[test]
    fn refreshed_snapshot_matches_generated_closed_history() {
        let rig = Rig::new("generated-closed-history");
        let facts = [rig.model("p", "served"), rig.model("p", "unseen")];
        let mut expected_rows = Vec::new();
        let observed_at = NOW - 2 * TASK_CLOSE_MS;
        for (workload, iq) in [("alpha", 31), ("beta", 71)] {
            let start = expected_rows.len();
            for i in (0..24).rev() {
                let task_ref = format!("task-{i:02}");
                let execution = format!("z-{workload}-{task_ref}");
                let earliest = format!("a-{workload}-{task_ref}");
                for (id, demand) in [(&execution, 95), (&earliest, iq)] {
                    rig.store
                        .record_decision_with_task_ref(
                            &DecisionInput {
                                decision_id: Some(id.clone()),
                                consumer: Some(workload.into()),
                                target_agent: "worker".into(),
                                selected_model_id: Some("served".into()),
                                requirements_json: serde_json::json!({"iq": demand}).to_string(),
                                ..Default::default()
                            },
                            None,
                            None,
                            Some(&task_ref),
                        )
                        .unwrap();
                }
                let tokens = f64::from(100 + i);
                rig.usage(&execution, &execution, "p", "served", tokens, observed_at);
                expected_rows.push(ClosedTaskUsage {
                    workload: workload.into(),
                    task_ref,
                    provider_id: Some("p".into()),
                    selected_model_id: Some("served".into()),
                    selected_variant: None,
                    iq_bucket: Some(iq / 10),
                    multi_model: false,
                    multi_provider: false,
                    totals: striatum_store::TaskTokenTotals {
                        fresh_input: Some(tokens),
                        cached_read: Some(0.0),
                        cache_write: None,
                        output_excluding_reasoning: Some(tokens),
                        reasoning: Some(0.0),
                    },
                    closed_at_ms: observed_at,
                });
            }
            expected_rows[start..].reverse();
        }
        // Make the decision timestamps tie so the id, not insertion order,
        // decides which IQ to use for both workloads sharing each task reference.
        rusqlite::Connection::open(rig.dir.join("routing.sqlite"))
            .unwrap()
            .execute(
                "UPDATE model_route_decisions SET created_at = ?1",
                [observed_at - 1],
            )
            .unwrap();

        assert_eq!(rig.store.closed_task_usage(NOW).unwrap(), expected_rows);
        let expected = build_snapshot(&expected_rows, &facts);
        let actual = refresh(&rig.store, &rig.config, NOW, None).unwrap();
        assert_eq!(expected.cells.len(), 22);
        let routes = &actual.cells.values().next().unwrap().routes;
        for cell in actual.cells.values() {
            assert!(
                Arc::ptr_eq(&cell.routes, routes),
                "cells share the route index"
            );
            assert!(cell.profiles.len() <= routes.len());
        }
        assert_eq!(actual.cells, expected.cells);
        assert_eq!(
            actual.providers_without_cache_write_reports,
            HashSet::from(["p".into()])
        );
    }

    #[test]
    #[ignore = "live-sized CPU comparison; run in release with --ignored --nocapture"]
    fn live_sized_profile_refresh_cpu() {
        live_sized_profile_refresh(false);
    }

    #[cfg(feature = "heap-measure")]
    #[test]
    #[ignore = "live-shaped profile-refresh heap profile; run alone"]
    fn live_shaped_profile_heap() {
        live_sized_profile_refresh(true);
    }

    /// The tasks that profiles count, taken from the rows without the kept
    /// samples between them.
    fn closed_tasks<'a>(
        rows: &'a [ClosedTaskUsage],
        facts: &'a [ModelFact],
    ) -> Vec<ClosedTask<'a>> {
        let by_model: HashMap<_, _> = facts
            .iter()
            .map(|fact| {
                (
                    (
                        fact.provider_id.as_str(),
                        fact.model_id.as_str(),
                        fact.variant.as_deref(),
                    ),
                    fact,
                )
            })
            .collect();
        rows.iter()
            .filter_map(|row| {
                if row.multi_model || row.multi_provider {
                    return None;
                }
                let bucket = u8::try_from(row.iq_bucket?).ok()?;
                if bucket > 100 / IQ_BUCKET_WIDTH {
                    return None;
                }
                let model = by_model.get(&(
                    row.provider_id.as_deref()?,
                    row.selected_model_id.as_deref()?,
                    row.selected_variant.as_deref(),
                ))?;
                Some(ClosedTask {
                    workload: &row.workload,
                    model,
                    iq_bucket: bucket,
                    // Unreported dimensions contribute no tokens. Reporting presence is
                    // preserved separately so pricing can name provider omissions.
                    tokens: TokenVector {
                        fresh_input: row.totals.fresh_input.unwrap_or(0.0),
                        cached_read: row.totals.cached_read.unwrap_or(0.0),
                        cache_write: row.totals.cache_write.unwrap_or(0.0),
                        output_excluding_reasoning: row
                            .totals
                            .output_excluding_reasoning
                            .unwrap_or(0.0),
                        reasoning: row.totals.reasoning.unwrap_or(0.0),
                    },
                })
            })
            .collect()
    }

    fn live_sized_profile_refresh(heap: bool) {
        use crate::routing_v1::request_cpu_bench::{cpu_us, representative_fixture, FixtureCounts};
        let fixture = representative_fixture(FixtureCounts {
            subscription_rules: 8,
            exclusion_rules: 8,
            runner_route_rules: 8,
            catalog_facts: if heap { 852 } else { 838 },
            listed_credentials: 40,
        });
        let mut facts = fixture.store().get_facts().unwrap();
        for (i, fact) in facts.iter_mut().enumerate() {
            fact.input_rate = Some(1.0 + (i % 7) as f64);
            fact.cache_read_rate = Some(0.1);
            fact.cache_write_rate = Some(1.25);
            fact.cost_per_m_tok_out = Some(2.0 + (i % 5) as f64);
            fact.reasoning_rate = Some(3.0);
        }
        assert_eq!(facts.len(), if heap { 852 } else { 838 });
        let rig = Rig::new("live-sized-cpu");
        let mut connection = rusqlite::Connection::open(rig.dir.join("routing.sqlite")).unwrap();
        connection.execute("DELETE FROM model_facts", []).unwrap();
        for fact in &facts {
            rig.store.upsert_fact(fact, FactSource::Seed).unwrap();
        }
        let tx = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        tx.execute_batch("CREATE TEMP TABLE cpu_models(n INTEGER PRIMARY KEY,provider TEXT,model TEXT,variant TEXT,route TEXT);").unwrap();
        for (n, fact) in facts.iter().step_by(12).take(67).enumerate() {
            tx.execute(
                "INSERT INTO cpu_models VALUES(?1,?2,?3,?4,?5)",
                rusqlite::params![
                    i64::try_from(n).unwrap(),
                    fact.provider_id,
                    fact.model_id,
                    fact.variant,
                    fact.route_id().legacy_route_key()
                ],
            )
            .unwrap();
        }
        // Match the measured thirty-day row counts. Repeated executions of a
        // task keep one model, workload and IQ demand so they remain eligible.
        tx.execute(
            &format!("WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM n WHERE x<{})
             INSERT INTO model_route_decisions(id,task_id,target_agent,consumer,selected_workload,requirements_json,selected_route_key,selected_model_id,selected_variant,score_json,rejected_json,anchor_version,created_at)
             SELECT 'd-'||x,'task-'||(x%16817),'mason','workload-'||((x%16817)%3),'ephemeral',
                    json_object('iq',((x%16817)%11)*10),m.route,m.model,m.variant,'{{}}','[]',1,?1
              FROM n JOIN cpu_models m ON m.n=(x%16817)%67",if heap {175701} else {181264}), [NOW - 3 * 24 * 60 * 60 * 1000],
        ).unwrap();
        tx.execute(
            &format!("WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM n WHERE x<{})
             INSERT INTO model_route_usage(id,task_id,task_workload,route_key,capacity_key,provider_id,input_tokens,cached_read_tokens,cache_write_tokens,output_tokens,reasoning_tokens,observed_at)
             SELECT 'u-'||x,'task-'||(x%10530),'workload-'||((x%10530)%3),
                    m.route,m.route,m.provider,1000+x%100,100,50,500+x%50,100,?1-x%17*1000
              FROM n JOIN cpu_models m ON m.n=(x%10530)%67",if heap {707464} else {726485}), [NOW - 2 * 24 * 60 * 60 * 1000],
        ).unwrap();
        tx.commit().unwrap();
        #[cfg(feature = "heap-measure")]
        if heap {
            use crate::memory_measurements::{operation, profiler, release};
            if std::env::var_os("STRIATUM_NATIVE_RSS").is_some() {
                let snapshot =
                    crate::memory_measurements::native_rss("task_profile_refresh", || {
                        refresh(&rig.store, &rig.config, NOW, None).unwrap()
                    });
                println!("COUNTS profile_cells={} usage_rows=707465 decisions=175702 facts=852 tasks=10530",snapshot.cells.len());
                return;
            }
            let _profiler = profiler("profile-refresh");
            let snapshot = operation("task_profile_refresh", || {
                refresh(&rig.store, &rig.config, NOW, None).unwrap()
            });
            println!(
                "COUNTS profile_cells={} usage_rows=707465 decisions=175702 facts=852 tasks=10530",
                snapshot.cells.len()
            );
            let cache = ProfileCache::default();
            cache.publish(snapshot);
            let reader = operation("ProfileCache::snapshot", || cache.snapshot());
            release("ProfileSnapshot_reader_extra", reader);
            release("ProfileCache_and_snapshot", cache);
            let rows = operation("closed_task_usage", || {
                rig.store.closed_task_usage(NOW).unwrap()
            });
            release("profile_input_10530_tasks", rows);
            return;
        }
        let read_cpu = cpu_us();
        let rows = rig.store.closed_task_usage(NOW).unwrap();
        eprintln!("profile input read: cpu_us={} tasks={} usage_rows=726486 decisions=181265 facts=838 workloads=3 active_routes=67", cpu_us()-read_cpu, rows.len());
        assert_eq!(rows.len(), 10_530);
        let tasks = closed_tasks(&rows, &facts);
        let index = TaskProfileIndex::new(&tasks);
        let reference = build_cells(&tasks, &facts, |fact, workload, bucket| {
            index.compute_profile(fact, workload, bucket)
        });
        let before = cpu_us();
        let mut built = None;
        for _ in 0..10 {
            built = Some(std::hint::black_box(build_snapshot(&rows, &facts)));
        }
        let build_cpu = (cpu_us() - before) / 10;
        assert!(!reference.cells.is_empty());
        assert_eq!(reference.cells, built.unwrap().cells);
        let before = cpu_us();
        let refreshed = refresh(&rig.store, &rig.config, NOW, None).unwrap();
        let refresh_cpu = cpu_us() - before;
        assert_eq!(refreshed.cells, reference.cells);
        steps_tests::measure_passes(&rig);
        eprintln!(
            "profile aggregation: cpu_us={build_cpu}; end_to_end_refresh_cpu_us={refresh_cpu}"
        );
        assert!(
            build_cpu < 500_000,
            "aggregation exceeded 0.5s CPU: {build_cpu} us"
        );
    }

    #[test]
    fn empty_store_and_nineteen_tagged_tasks_remain_cold() {
        let rig = Rig::new("cold");
        let sol = rig.model("openai", "gpt-6-sol");
        let cache = ProfileCache::default();
        rig.rebuild(&cache, NOW);
        assert!(cache
            .snapshot()
            .lookup_facts("mason", 75.0, std::slice::from_ref(&sol))
            .is_empty());
        for i in 0..19 {
            rig.task(&format!("t-{i}"), "openai", &sol.model_id, 75.0, 1_000.0);
        }
        rig.rebuild(&cache, NOW);
        assert!(cache
            .snapshot()
            .lookup_facts("mason", 75.0, &[sol])
            .is_empty());
    }

    #[test]
    fn iq_demands_read_their_own_sol_buckets_and_lookup_never_reads_the_store() {
        let rig = Rig::new("buckets");
        let sol = rig.model("openai", "gpt-6-sol");
        for i in 0..20 {
            rig.task(&format!("high-{i}"), "openai", &sol.model_id, 75.0, 7_000.0);
            rig.task(&format!("low-{i}"), "openai", &sol.model_id, 45.0, 4_000.0);
        }
        rig.rebuild(cache(), NOW);
        let raw = rusqlite::Connection::open(rig.dir.join("routing.sqlite")).unwrap();
        raw.execute_batch("DROP TABLE model_route_usage; DROP TABLE model_route_decisions;")
            .unwrap();
        for (iq, expected) in [(75.0, 7_000.0), (45.0, 4_000.0)] {
            let lookup = crate::select::task_profiles_for("mason", iq, std::slice::from_ref(&sol));
            let profile =
                &lookup.profiles[&RouteId::from_parts("openai".into(), "gpt-6-sol".into(), None)];
            assert_eq!(profile.level, ProfileLevel::OwnCell);
            assert_eq!(profile.task_count, 20);
            assert_eq!(profile.tokens.output_excluding_reasoning, expected);
            assert_eq!(
                lookup.providers_without_cache_write_reports,
                HashSet::from(["openai".into()])
            );
        }
        assert!(crate::select::task_profiles_for("sidekick", 75.0, &[sol])
            .profiles
            .is_empty());
    }

    #[test]
    fn first_refresh_stays_cold_until_the_complete_map_is_published() {
        let rig = Rig::new("first-publish");
        let sol = rig.model("openai", "gpt-6-sol");
        for i in 0..20 {
            rig.task(&format!("t-{i}"), "openai", &sol.model_id, 75.0, 1_000.0);
        }
        let cache = Arc::new(ProfileCache::default());
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (finish_tx, finish_rx) = std::sync::mpsc::channel();
        let worker_cache = Arc::clone(&cache);
        let store = Arc::clone(&rig.store);
        let path = rig.config.clone();
        let worker = std::thread::spawn(move || {
            let next = refresh(&store, &path, NOW, None).unwrap();
            ready_tx.send(()).unwrap();
            finish_rx.recv().unwrap();
            worker_cache.publish(next);
        });
        ready_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        assert!(cache
            .snapshot()
            .lookup_facts("mason", 75.0, std::slice::from_ref(&sol))
            .is_empty());
        finish_tx.send(()).unwrap();
        worker.join().unwrap();
        assert_eq!(
            cache.snapshot().lookup_facts("mason", 75.0, &[sol]).len(),
            1
        );
    }

    #[test]
    fn refresh_rebuilds_totals_removes_reopened_and_cross_provider_tasks_and_expires_the_window() {
        let rig = Rig::new("rebuild");
        let sol = rig.model("openai", "gpt-6-sol");
        let cache = ProfileCache::default();
        for i in 0..20 {
            rig.task(&format!("t-{i}"), "openai", &sol.model_id, 75.0, 1_000.0);
        }
        rig.rebuild(&cache, NOW);
        let held = cache.snapshot();
        rig.usage("follow-up", "t-0", "openai", &sol.model_id, 1_000.0, NOW);
        rig.rebuild(&cache, NOW);
        assert!(cache
            .snapshot()
            .lookup_facts("mason", 75.0, std::slice::from_ref(&sol))
            .is_empty());
        assert_eq!(
            held.lookup_facts("mason", 75.0, std::slice::from_ref(&sol))
                .len(),
            1
        );
        for i in 1..20 {
            rig.usage(
                &format!("follow-up-{i}"),
                &format!("t-{i}"),
                "openai",
                &sol.model_id,
                1_000.0,
                NOW,
            );
        }
        rig.rebuild(&cache, NOW + TASK_CLOSE_MS);
        let complete = cache
            .snapshot()
            .lookup_facts("mason", 75.0, std::slice::from_ref(&sol));
        let profile = &complete[&sol.route_id().to_owned_id()];
        assert_eq!(profile.task_count, 20);
        // Both executions belong to one task, so every task now totals 2,000.
        assert_eq!(profile.tokens.fresh_input, 2_000.0);
        rig.usage(
            "other-provider",
            "t-0",
            "other",
            &sol.model_id,
            1_000.0,
            NOW,
        );
        rig.rebuild(&cache, NOW + TASK_CLOSE_MS);
        assert!(cache
            .snapshot()
            .lookup_facts("mason", 75.0, std::slice::from_ref(&sol))
            .is_empty());
        rig.rebuild(&cache, NOW + PROFILE_WINDOW_MS + 1);
        assert!(cache.snapshot().cells.is_empty());
    }

    #[test]
    fn refresh_errors_keep_the_last_good_snapshot() {
        let rig = Rig::new("failed");
        let sol = rig.model("openai", "gpt-6-sol");
        let cache = ProfileCache::default();
        for i in 0..20 {
            rig.task(&format!("t-{i}"), "openai", &sol.model_id, 75.0, 1_000.0);
        }
        rig.rebuild(&cache, NOW);
        let held = cache.snapshot();
        let raw = rusqlite::Connection::open(rig.dir.join("routing.sqlite")).unwrap();
        raw.execute_batch("DROP TABLE model_route_usage;").unwrap();
        assert!(refresh_cache(&cache, &rig.store, &rig.config, NOW, None).is_err());
        assert!(Arc::ptr_eq(&held, &cache.snapshot()));
    }

    #[test]
    fn first_refresh_retries_on_model_ticks_with_backoff_from_completion() {
        let rig = Rig::new("first-refresh-retries");
        let raw = rusqlite::Connection::open(rig.dir.join("routing.sqlite")).unwrap();
        raw.execute_batch("ALTER TABLE model_route_usage RENAME TO unavailable_usage;")
            .unwrap();
        let cache = ProfileCache::default();
        let mut schedule = RefreshSchedule::default();
        let mut kept = None;
        let mut began = Instant::now();
        let mut pass = schedule.pass(true, began, None, NOW, false).unwrap();
        assert_eq!(pass, Pass::Full);
        for seconds in [5, 10, 20, 40, 60, 60] {
            assert!(run_pass(pass, &cache, &mut kept, &rig.store, &rig.config, NOW, None).is_err());
            assert!(cache.published_snapshot().is_none());

            // Give the failed read a duration so the next deadline cannot be
            // measured from when the read started.
            let completed = began + Duration::from_secs(7);
            schedule.completed(completed, false);
            let retry = completed + Duration::from_secs(seconds);
            let early = retry - Duration::from_millis(1);
            assert_eq!(schedule.pass(false, early, None, NOW, true), None);
            assert_eq!(schedule.pass(true, retry, None, NOW, false), None);
            pass = schedule.pass(false, retry, None, NOW, false).unwrap();
            assert_eq!(pass, Pass::Full);
            began = retry;
        }

        raw.execute_batch("ALTER TABLE unavailable_usage RENAME TO model_route_usage;")
            .unwrap();
        assert_eq!(
            run_pass(pass, &cache, &mut kept, &rig.store, &rig.config, NOW, None),
            Ok(true)
        );
        let empty = cache
            .published_snapshot()
            .expect("an empty history was published");
        assert!(empty.cells.is_empty());
        schedule.completed(began, true);

        // A later failure must keep the published snapshot and the normal schedule.
        raw.execute_batch("DROP TABLE model_route_usage;").unwrap();
        let later = began + Duration::from_millis(PROFILE_REFRESH_MS as u64);
        let now = NOW + PROFILE_REFRESH_MS;
        let pass = schedule
            .pass(true, later, kept.as_ref(), now, false)
            .unwrap();
        assert!(run_pass(pass, &cache, &mut kept, &rig.store, &rig.config, now, None).is_err());
        assert!(Arc::ptr_eq(&empty, &cache.published_snapshot().unwrap()));
        schedule.completed(later, false);
        let next_model = later + MODEL_CHECK;
        assert_eq!(
            schedule.pass(false, next_model, kept.as_ref(), now, false),
            None
        );
    }

    #[test]
    fn catalog_workload_and_observed_efforts_have_profiles_without_separate_fact_rows() {
        let rig = Rig::new("efforts");
        let sol = rig.model("openai", "gpt-6-sol");
        for i in 0..20 {
            rig.task(&format!("t-{i}"), "openai", &sol.model_id, 75.0, 1_000.0);
        }
        let raw = rusqlite::Connection::open(rig.dir.join("routing.sqlite")).unwrap();
        raw.execute(
            "UPDATE model_route_decisions SET selected_variant='high'",
            [],
        )
        .unwrap();
        let catalog = crate::fusiform_catalog::decode_catalog_get(
            &serde_json::to_vec(&serde_json::json!({
                "catalog_version": 1, "resolved_at_ms": NOW,
                "models": {"openai/gpt-6-sol": {
                "existence":"present",
                    "capability.reasoning_options":[{"type":"effort","values":["high","low"]}],
                    "quality.graded_effort":"high",
                    "capability.reasoning_default":{"type":"effort","value":"high"},
                    "workload.code.effort_default":"low"
                }}
            }))
            .unwrap(),
        )
        .unwrap();
        let (updates, _) = catalog.parts();
        crate::routing_v1::efforts::seed_for_test(
            rig.dir.join("routing.sqlite"),
            "openai/gpt-6-sol",
            updates[0].catalog_efforts.clone().unwrap(),
        );
        let efforts = crate::routing_v1::efforts::Efforts {
            models: rig.store.get_selection_catalog().unwrap().efforts.clone(),
            ..Default::default()
        };
        let workload = efforts.workload("mason", &Default::default(), Some("code"), None);
        let choice = efforts
            .resolve(&sol, &Default::default(), workload, false, None)
            .unwrap();
        assert_eq!(choice.variant.as_deref(), Some("low"));
        let cache = ProfileCache::default();
        rig.rebuild(&cache, NOW);
        let mut high = sol.clone();
        high.variant = Some("high".into());
        let mut low = sol;
        low.variant = choice.variant;
        let profiles = cache
            .snapshot()
            .lookup_facts("mason", 75.0, &[high.clone(), low]);
        assert_eq!(
            profiles
                [&RouteId::from_parts("openai".into(), "gpt-6-sol".into(), Some("high".into()))]
                .level,
            ProfileLevel::OwnCell
        );
        assert_eq!(
            profiles[&RouteId::from_parts("openai".into(), "gpt-6-sol".into(), Some("low".into()))]
                .level,
            ProfileLevel::SameFamilyTier
        );
        assert_eq!(profiles.len(), 2);
        let missing = crate::tests::fact("unknown", "not-in-catalog");
        assert!(cache
            .snapshot()
            .lookup_facts("mason", 75.0, &[high, missing])
            .is_empty());
    }

    /// The refresh loop on a cache of its own, with the time stopped.
    fn start_refresh_loop(
        label: &str,
    ) -> (
        Rig,
        &'static ProfileCache,
        crate::SharedBrocaCredentials,
        tokio::task::JoinHandle<()>,
    ) {
        let rig = Rig::new(label);
        let cache: &'static ProfileCache = Box::leak(Box::default());
        let credentials = crate::SharedBrocaCredentials::default();
        let refresh = tokio::spawn(refresh_loop(
            cache,
            Arc::clone(&rig.store),
            rig.config.clone(),
            Arc::clone(&credentials),
        ));
        (rig, cache, credentials, refresh)
    }

    /// Every refresh publishes a new snapshot, also one without any task.
    async fn refreshed(cache: &ProfileCache, first: &Arc<ProfileSnapshot>) {
        tokio::time::resume();
        tokio::time::timeout(Duration::from_secs(60), async {
            while Arc::ptr_eq(first, &cache.snapshot()) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the refresh runs");
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_refresh_lets_the_first_model_list_go_ahead() {
        let (_rig, cache, credentials, refresh) = start_refresh_loop("after-first-catalog");
        let first = cache.snapshot();
        assert!(cache.published_snapshot().is_none());
        tokio::time::sleep(FIRST_CATALOG_WAIT / 2).await;
        assert!(
            Arc::ptr_eq(&first, &cache.snapshot()),
            "no refresh before the model list is applied"
        );
        let catalog = crate::fusiform_catalog::decode_catalog_get(
            &serde_json::to_vec(
                &serde_json::json!({"catalog_version": 1, "resolved_at_ms": 1, "models": {}}),
            )
            .unwrap(),
        )
        .unwrap();
        credentials.lock().unwrap().catalog_snapshot = Some(catalog);
        refreshed(cache, &first).await;
        assert!(cache.published_snapshot().unwrap().cells.is_empty());
        refresh.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_refresh_does_not_wait_forever_for_a_model_list() {
        let (_rig, cache, _credentials, refresh) = start_refresh_loop("without-catalog");
        let first = cache.snapshot();
        tokio::time::sleep(FIRST_CATALOG_WAIT + Duration::from_secs(1)).await;
        refreshed(cache, &first).await;
        refresh.abort();
    }

    #[test]
    fn expansion_uses_published_options_and_follows_catalog_aliases() {
        let generic = crate::tests::fact("catalog", "sol");
        let mut exact = generic.clone();
        exact.variant = Some("high".into());
        exact.cost_per_m_tok_out = Some(123.0);
        let mut facts = vec![generic, exact];
        let aliases = std::collections::BTreeMap::from([("platform".into(), "catalog".into())]);
        striatum_core::score_alias::append_alias_rows(&mut facts, &aliases);
        let catalog = ReasoningCatalog {
            models: std::collections::BTreeMap::from([(
                "catalog/sol".into(),
                PublishedEfforts::Published(vec!["high".into(), "low".into()]),
            )]),
        };
        expand_variants(&mut facts, &[], &catalog, &aliases);
        for provider in ["catalog", "platform"] {
            assert!(
                !facts.iter().any(|fact| fact.provider_id == provider
                    && fact.variant.as_deref() == Some("curated")),
                "{provider}/curated is not published"
            );
            for variant in ["high", "low"] {
                assert!(
                    facts.iter().any(|fact| fact.provider_id == provider
                        && fact.variant.as_deref() == Some(variant)),
                    "{provider}/{variant}"
                );
            }
        }
        assert_eq!(
            facts
                .iter()
                .find(
                    |fact| fact.provider_id == "catalog" && fact.variant.as_deref() == Some("high")
                )
                .unwrap()
                .cost_per_m_tok_out,
            Some(123.0)
        );
    }

    mod steps_tests;
}
