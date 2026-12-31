//! Whether the model catalog routing has loaded may still be used.
//!
//! Model Catalog records in one small file whether its signed list is verified,
//! withdrawn, or not published yet, with an id that changes on every such
//! change. Routing keeps its own stored copy of the list and can outlive the
//! module that served it, so every call that chooses or prices compares that
//! file with the id its copy was served under. An outage changes neither, so it
//! does not stop routing.

use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use cortexkit_role_routing::{
    errors::{Refusal, RefusalCode},
    ops,
};
use fusiform_protocol::{
    catalog_trust_path, read_catalog_trust, CatalogTrust as Record, CatalogTrustState as State,
    CatalogUse, CODE_CATALOG_WITHDRAWN,
};
use serde::Serialize;
use serde_json::{json, Value};
use tokio::time::Instant;

use crate::causes::{self, common};
use crate::health_report::{Area, Concern};
use crate::{BrocaCredentials, SharedBrocaCredentials};

#[cfg(test)]
#[path = "catalog_trust/tests.rs"]
pub(crate) mod tests;

const MESSAGE: &str = "The model list on this computer is no longer trusted, so routing chose nothing. New requests work again when Model Catalog has a verified list.";
/// How long one reading may answer later calls.
const REUSE: Duration = Duration::from_secs(1);
/// How long a call waits for Model Catalog when there is no file. Callers give
/// up after 3 s, and a selection may still wait 1.5 s for its first prices.
const ASK_WAIT: Duration = Duration::from_secs(1);
/// The connection attempt itself, which outlives the calls waiting for it.
const ASK_LIMIT: Duration = Duration::from_secs(5);

/// A trust record that exists, in the file or in a status reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Trust {
    Read(Record),
    /// It can't be read or understood, so it authorizes nothing. Only a record
    /// that is missing altogether leads to asking for a status.
    Unknown,
}

impl Trust {
    /// Read the file at `path`; `None` when there is none.
    fn read(path: &Path) -> Option<Self> {
        match read_catalog_trust(path) {
            Ok(record) => Some(Self::Read(record)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(_) => Some(Self::Unknown),
        }
    }

    /// Decode the `trust` member of a status reply.
    pub(crate) fn decode(member: &str) -> Self {
        serde_json::from_str(member).map_or(Self::Unknown, Self::Read)
    }

    fn permits(&self, held_id: Option<&str>) -> CatalogUse {
        match self {
            Self::Read(record) => record.permits(held_id),
            Self::Unknown => CatalogUse::Withdrawn,
        }
    }
}

/// What is known about the catalog's trust at one moment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Finding {
    Recorded(Trust),
    /// Model Catalog answered without a trust record: a version from before it
    /// kept one.
    Older,
    /// There is no file and Model Catalog didn't answer.
    Unanswered,
    /// Nothing is recorded now, but the last record seen was a withdrawal.
    StillWithdrawn,
}

/// The id of each catalog part in memory: the model list (or the stored copy's
/// cursor after a restart), the login-page rates, and the plan prices.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Loaded(pub(crate) Vec<Option<String>>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Refused {
    Withdrawn,
    Unknown,
    Changed,
    Pending,
    Unchecked,
}

impl Refused {
    fn typed_causes(self) -> Option<cortexkit_causes::Causes> {
        common::single(self.definition())
    }

    fn definition(self) -> &'static cortexkit_causes::StaticCauseDefinition {
        match self {
            Self::Withdrawn => &common::CATALOG_WITHDRAWN,
            Self::Unknown => &common::CATALOG_UNREADABLE,
            Self::Changed => &common::CATALOG_RELOADING,
            Self::Pending => &common::CATALOG_NOT_CONFIRMED,
            Self::Unchecked => &common::CATALOG_UNREACHABLE,
        }
    }

    fn concern(self) -> Concern {
        let (note, summary) = match self {
            Self::Withdrawn => (
                "model list withdrawn: routing is refusing new requests",
                "The Model Catalog withdrew its model list, so AI Model Routing takes no new requests; running work goes on, and new requests work again by themselves once there is a valid list.",
            ),
            Self::Unknown => (
                "model list trust unreadable: routing is refusing new requests",
                "AI Model Routing can't read whether the Model Catalog's list of models is still valid, so it takes no new requests until it can; running work goes on.",
            ),
            Self::Changed => (
                "model list changed: routing is loading the new one",
                "The Model Catalog has a new model list that AI Model Routing still has to load; new requests work again by themselves once it's loaded.",
            ),
            Self::Pending => (
                "model list has no verified release yet",
                "The Model Catalog has no confirmed model list yet, so AI Model Routing takes no new requests; they work by themselves once there is one.",
            ),
            Self::Unchecked => (
                "model list trust can't be checked",
                "AI Model Routing can't check yet whether its model list is still valid because the Model Catalog doesn't answer; new requests work again by themselves once it does.",
            ),
        };
        Concern {
            area: Area::ModelList,
            note: note.into(),
            summary,
            cause: crate::causes::local_cause(self.definition(), []),
        }
    }
}

fn verdict(finding: &Finding, loaded: &Loaded) -> Result<(), Refused> {
    let trust = match finding {
        Finding::Older => return Ok(()),
        Finding::Unanswered => return Err(Refused::Unchecked),
        Finding::StillWithdrawn => return Err(Refused::Withdrawn),
        Finding::Recorded(Trust::Unknown) => return Err(Refused::Unknown),
        Finding::Recorded(Trust::Read(record)) => record,
    };
    match trust.state {
        State::Withdrawn => return Err(Refused::Withdrawn),
        // With nothing loaded there is nothing to refuse: each operation
        // already says itself that it is waiting for a first catalog.
        State::FirstReleasePending if loaded.0.is_empty() => return Ok(()),
        State::FirstReleasePending => return Err(Refused::Pending),
        State::Verified => {}
    }
    for id in &loaded.0 {
        match trust.permits(id.as_deref()) {
            CatalogUse::Current => {}
            CatalogUse::Refresh => return Err(Refused::Changed),
            CatalogUse::Withdrawn => return Err(Refused::Withdrawn),
        }
    }
    Ok(())
}

#[derive(Debug, Default)]
struct Known {
    recent: Option<(Instant, Finding)>,
    /// Model Catalog answered without a trust record. This lasts until the file
    /// appears, or a crash of an older Model Catalog would stop routing.
    older: bool,
    /// The last verified or withdrawn record seen was a withdrawal. A missing
    /// file doesn't end it, or deleting the file would bring the catalog back.
    ///
    /// The refresh loop stores this beside the catalog, so a restart keeps it,
    /// with two gaps. A computer that never stored a catalog has nowhere to
    /// keep it, and no withdrawn facts to protect. And it is forgotten if
    /// routing dies before the loop's write and the file is gone at the next
    /// start.
    withdrawn: bool,
    withdrawals: u64,
    stored_withdrawn: bool,
    /// A call saw `withdrawn` change and the loop hasn't been woken to store it.
    unannounced: bool,
    woke: Option<Instant>,
}

#[derive(Debug)]
pub(crate) struct CatalogTrust {
    /// `None` only in tests that do not install a data folder.
    path: Option<PathBuf>,
    known: Mutex<Known>,
    supply: Mutex<Option<crate::supply_changed::Catalog>>,
    asking: Arc<tokio::sync::Mutex<()>>,
    /// The threads that read the file, for the test that none is a runtime
    /// worker.
    #[cfg(test)]
    read_on: Mutex<std::collections::HashSet<std::thread::ThreadId>>,
}

impl Default for CatalogTrust {
    fn default() -> Self {
        #[cfg(not(test))]
        return Self::in_data_folder(
            &Path::new(&cortexkit_store_types::resolve_data_home()).join("cortexkit"),
        );
        // Tests never read the person's data folder. One that installs no
        // folder behaves like a computer with an older Model Catalog.
        #[cfg(test)]
        Self {
            path: None,
            known: Mutex::new(Known {
                older: true,
                ..Default::default()
            }),
            supply: Default::default(),
            asking: Default::default(),
            read_on: Default::default(),
        }
    }
}

impl CatalogTrust {
    /// `data` is the CortexKit data folder, which every module shares.
    fn in_data_folder(data: &Path) -> Self {
        Self {
            path: Some(catalog_trust_path(data)),
            known: Default::default(),
            supply: Default::default(),
            asking: Default::default(),
            #[cfg(test)]
            read_on: Default::default(),
        }
    }

    /// Run `work`, which may read the file, on a thread that may block. The
    /// read waits for the disk, and on Windows sleeps while the file is busy,
    /// so async code never makes it on a runtime worker.
    pub(crate) async fn blocking<T: Send + 'static>(
        self: &Arc<Self>,
        work: impl FnOnce(&Self) -> T + Send + 'static,
    ) -> T {
        let trust = Arc::clone(self);
        match crate::stage_timing::spawn_job_blocking(move || work(&trust)).await {
            Ok(result) => result,
            Err(failure) if failure.is_panic() => std::panic::resume_unwind(failure.into_panic()),
            // The blocking pool cancels only while the runtime shuts down, which
            // drops this task too.
            Err(_) => std::future::pending().await,
        }
    }

    /// Read the file now; `None` when there is none. A file ends the assumption
    /// that Model Catalog predates trust records. This blocks: see
    /// [`Self::blocking`], which every caller on a runtime worker uses.
    fn read(&self) -> Option<Trust> {
        let started = Instant::now();
        let path = self.path.as_ref()?;
        #[cfg(test)]
        self.read_on
            .lock()
            .unwrap()
            .insert(std::thread::current().id());
        let trust = Trust::read(path)?;
        let mut known = self.known();
        known.older = false;
        remember(&mut known, started, Finding::Recorded(trust.clone()));
        Some(trust)
    }

    fn known(&self) -> std::sync::MutexGuard<'_, Known> {
        self.known
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn track_supply(&self, wake: crate::preferences_changed::Wake) {
        if let Ok(mut supply) = self.supply.lock() {
            *supply = Some(crate::supply_changed::Catalog::new(wake));
        }
    }

    pub(crate) fn withdraw_supply(&self) {
        let withdrawals = {
            let known = self.known();
            // A stale status can refuse the refresh even though the trust file
            // already permits requests. Only an observed withdrawal clears supply.
            if !known.withdrawn {
                return;
            }
            known.withdrawals
        };
        if let Ok(mut supply) = self.supply.lock() {
            if let Some(supply) = supply.as_mut() {
                supply.withdrawn(withdrawals);
            }
        }
    }

    pub(crate) fn publish_supply(
        &self,
        catalog: &striatum_store::CatalogFactsSnapshot,
        credentials: &BrocaCredentials,
    ) {
        let Ok(mut supply) = self.supply.lock() else {
            return;
        };
        let Some(supply) = supply.as_mut() else {
            return;
        };
        let known = self.known();
        if known.withdrawn
            || known
                .recent
                .as_ref()
                .is_some_and(|(_, finding)| verdict(finding, &credentials.loaded_trust()).is_err())
        {
            return;
        }
        let withdrawals = known.withdrawals;
        drop(known);
        supply.publish(catalog, credentials, withdrawals);
    }

    fn recent(&self) -> Option<Finding> {
        self.known()
            .recent
            .as_ref()
            .filter(|(at, _)| at.elapsed() < REUSE)
            .map(|(_, finding)| finding.clone())
    }

    /// Start from the state the store kept.
    pub(crate) fn restore(&self, withdrawn: bool) {
        let mut known = self.known();
        known.withdrawn = withdrawn;
        known.stored_withdrawn = withdrawn;
    }

    /// Whether the last seen state differs from the one the store keeps.
    pub(crate) fn unsaved(&self) -> bool {
        let known = self.known();
        known.withdrawn != known.stored_withdrawn
    }

    /// Look at the file, and store the last seen state if it changed. A failed
    /// write keeps the state in memory, and the next refresh cycle tries again.
    pub(crate) fn save(&self, store: &striatum_store::SqliteRouteStateStore) {
        self.read();
        if !self.unsaved() {
            return;
        }
        let withdrawn = self.known().withdrawn;
        match crate::account_writer::set_fusiform_catalog_withdrawn(store, withdrawn) {
            Ok(()) => self.known().stored_withdrawn = withdrawn,
            Err(error) => tracing::warn!(%error, "could not store the model catalog's trust state"),
        }
    }

    /// Model Catalog refused a read because its catalog is withdrawn. A file
    /// says so itself, and may already have moved on; without one, the refusal
    /// is the record.
    fn note_withdrawn(&self) {
        if self.read().is_some() {
            return;
        }
        let mut known = self.known();
        set_withdrawn(&mut known, true);
        remember(&mut known, Instant::now(), Finding::StillWithdrawn);
    }

    /// Whether only a new record can release the catalog: there is no file, and
    /// the last record seen withdrew it.
    pub(crate) fn still_withdrawn(&self) -> bool {
        self.read().is_none() && self.known().withdrawn
    }

    /// Record a `catalog.status` answer; `None` when it carried no record. The
    /// file is written before Model Catalog serves, so it wins when it exists.
    pub(crate) fn note_status(&self, trust: Option<Trust>) {
        if self.read().is_some() {
            return;
        }
        let mut known = self.known();
        known.older = trust.is_none();
        let finding = match trust {
            Some(trust) => Finding::Recorded(trust),
            None if known.withdrawn => Finding::StillWithdrawn,
            None => Finding::Older,
        };
        remember(&mut known, Instant::now(), finding);
    }

    /// What is known without asking Model Catalog. This can read the file, so it
    /// blocks like [`Self::read`].
    fn on_record(&self) -> Option<Finding> {
        if let Some(finding) = self.recent() {
            return Some(finding);
        }
        if let Some(trust) = self.read() {
            return Some(Finding::Recorded(trust));
        }
        let known = self.known();
        (known.older && !known.withdrawn).then_some(Finding::Older)
    }

    /// What is known, for a caller that may block. The file is read on the
    /// calling thread.
    async fn current(self: &Arc<Self>, credentials: &SharedBrocaCredentials) -> Finding {
        match self.on_record() {
            Some(finding) => finding,
            None => self.asked(credentials).await,
        }
    }

    async fn asked(self: &Arc<Self>, credentials: &SharedBrocaCredentials) -> Finding {
        self.ask(credentials).await;
        self.recent().unwrap_or_else(|| {
            let mut known = self.known();
            let finding = if known.withdrawn {
                Finding::StillWithdrawn
            } else {
                Finding::Unanswered
            };
            remember(&mut known, Instant::now(), finding.clone());
            finding
        })
    }

    /// Ask Model Catalog for its status. Concurrent calls share one attempt,
    /// owned by its own task so that one call's deadline can't cancel it.
    async fn ask(self: &Arc<Self>, credentials: &SharedBrocaCredentials) {
        let connection = credentials
            .lock()
            .ok()
            .and_then(|credentials| credentials.connection_file_path.clone());
        let Some(connection) = connection else {
            return;
        };
        if let Ok(guard) = Arc::clone(&self.asking).try_lock_owned() {
            let trust = Arc::clone(self);
            tokio::spawn(async move {
                let _guard = guard;
                let answer = tokio::time::timeout(
                    ASK_LIMIT,
                    crate::fusiform_catalog::read_status_trust(&connection),
                )
                .await;
                if let Ok(Ok(answer)) = answer {
                    trust.blocking(|trust| trust.note_status(answer)).await;
                }
            });
        }
        let _ = tokio::time::timeout(ASK_WAIT, self.asking.lock()).await;
    }

    /// Whether data just read under `id` may still be published. This reads the
    /// file again: a refresh can take long enough for trust to change.
    pub(crate) fn confirm(&self, id: Option<&str>) -> CatalogUse {
        match self.read() {
            Some(trust) => trust.permits(id),
            None if self.known().withdrawn => CatalogUse::Withdrawn,
            None => CatalogUse::Current,
        }
    }

    /// Whether moving from data under `previous` to data under `next` crosses a
    /// change of trust, after which nothing older may be carried over.
    pub(crate) fn changed(&self, previous: Option<&str>, next: Option<&str>) -> bool {
        previous != next
            && !(previous.is_none()
                && self
                    .read()
                    .is_some_and(|trust| trust.permits(None) == CatalogUse::Current))
    }

    /// Ask for a refresh at most once per reading. Every refused call would
    /// otherwise leave another wake for the loop to serve.
    fn should_wake(&self) -> bool {
        let mut known = self.known();
        if known.woke.is_some_and(|at| at.elapsed() < REUSE) {
            return false;
        }
        known.woke = Some(Instant::now());
        true
    }

    /// The state for the health report, and why requests are refused. Health
    /// neither asks Model Catalog nor starts a refresh.
    pub(crate) fn health(&self, loaded: &Loaded) -> (Value, Option<Concern>, bool) {
        let finding = self
            .recent()
            .or_else(|| self.read().map(Finding::Recorded))
            .or_else(|| {
                let known = self.known();
                if known.withdrawn {
                    Some(Finding::StillWithdrawn)
                } else {
                    known.older.then_some(Finding::Older)
                }
            });
        let state = match &finding {
            None => "unchecked",
            Some(Finding::Older) => "not_recorded",
            Some(Finding::Unanswered) => "unavailable",
            Some(Finding::StillWithdrawn) => "withdrawn",
            Some(Finding::Recorded(Trust::Unknown)) => "unknown",
            Some(Finding::Recorded(Trust::Read(record))) => match record.state {
                State::Verified => "verified",
                State::Withdrawn => "withdrawn",
                State::FirstReleasePending => "first_release_pending",
            },
        };
        let refused = finding.and_then(|finding| verdict(&finding, loaded).err());
        (
            json!({ "state": state, "refusing": refused.is_some() }),
            refused.map(Refused::concern),
            refused == Some(Refused::Unchecked),
        )
    }
}

fn remember(known: &mut Known, at: Instant, finding: Finding) {
    // Reads can finish out of order; keep the one that started last.
    if known
        .recent
        .as_ref()
        .is_none_or(|(recent, _)| *recent <= at)
    {
        if let Finding::Recorded(Trust::Read(record)) = &finding {
            let withdrawn = match record.state {
                State::Verified => false,
                State::Withdrawn => true,
                State::FirstReleasePending => known.withdrawn,
            };
            set_withdrawn(known, withdrawn);
        }
        known.recent = Some((at, finding));
    }
}

fn set_withdrawn(known: &mut Known, withdrawn: bool) {
    if known.withdrawn != withdrawn {
        known.unannounced = true;
        known.withdrawn = withdrawn;
        if withdrawn {
            known.withdrawals = known.withdrawals.wrapping_add(1);
        }
    }
}

/// The operations that choose from the catalog or return a price from it.
/// Renewals, releases, reports and status reads describe work that already
/// started, and must keep working while the catalog is withdrawn.
fn guards(method: &str, params: &Value) -> bool {
    match method {
        ops::ROUTE_ACCOUNT_FOR => params["mode"] != "renew",
        ops::ROUTE_SELECT
        | ops::ROUTE_SELECT_PANEL
        | ops::ROUTE_SELECT_ENGINE
        | ops::ROUTE_HEAD_CHOICES
        | ops::ROUTE_MEDIA_CHOICES
        | ops::ROUTE_CONSUMER_MODELS
        | ops::ROUTE_BUDGET_QUOTE
        | crate::ROUTE_LADDER_CHOICES_OP
        | crate::ROUTE_WHAT_IF_OP => true,
        _ => false,
    }
}

/// Refuse a call that would choose or price from a catalog routing may not
/// use. Both request surfaces pass through here before their handlers. The
/// account operations may not read the database, so this compares only the file
/// with ids already in memory. Request handlers run on the blocking pool, so
/// the file is read on the calling thread.
pub(crate) async fn check(
    method: &str,
    params: &Value,
    credentials: &SharedBrocaCredentials,
) -> Result<(), Refusal> {
    if !guards(method, params) {
        return Ok(());
    }
    let verdict = judge(credentials).await.0;
    verdict.map_err(|refused| {
        let mut reply = refusal(refused, method, params);
        if crate::routing_v1::early_cause_allowed(method, params) {
            causes::attach_to_fields(&mut reply.detail, refused.typed_causes().as_ref());
        }
        reply
    })
}

/// A read-only catalog request must judge the locally recorded trust without
/// asking the catalog service or waking a rebind.
pub(crate) fn check_on_record(
    method: &str,
    params: &Value,
    credentials: &BrocaCredentials,
) -> Result<(), Refusal> {
    let finding = credentials.catalog_trust.on_record().unwrap_or_else(|| {
        if credentials.catalog_trust.known().withdrawn {
            Finding::StillWithdrawn
        } else {
            Finding::Unanswered
        }
    });
    verdict(&finding, &credentials.loaded_trust()).map_err(|refused| {
        let mut reply = refusal(refused, method, params);
        if crate::routing_v1::early_cause_allowed(method, params) {
            causes::attach_to_fields(&mut reply.detail, refused.typed_causes().as_ref());
        }
        reply
    })
}

/// Whether the loaded catalog may be used, with the credentials it was judged
/// with.
async fn judge(
    credentials: &SharedBrocaCredentials,
) -> (
    Result<(), Refused>,
    std::sync::MutexGuard<'_, BrocaCredentials>,
) {
    let trust = Arc::clone(&lock(credentials).catalog_trust);
    let finding = trust.current(credentials).await;
    judged(credentials, &finding)
}

/// [`judge`] once the catalog's trust is known. This wakes the refresh loop when
/// only the loop can change the answer.
fn judged<'a>(
    credentials: &'a SharedBrocaCredentials,
    finding: &Finding,
) -> (
    Result<(), Refused>,
    std::sync::MutexGuard<'a, BrocaCredentials>,
) {
    let guard = lock(credentials);
    let trust = &guard.catalog_trust;
    if std::mem::take(&mut trust.known().unannounced) {
        guard.catalog_rebind_wake.notify_one();
    }
    let verdict = verdict(finding, &guard.loaded_trust());
    if verdict == Err(Refused::Changed) && trust.should_wake() {
        guard.catalog_rebind_wake.notify_one();
    }
    (verdict, guard)
}

/// Whether the settings page may show choices, prices and scores.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PageState {
    Ready,
    /// No list is loaded, a new one is being read, or its trust can't be
    /// checked yet. Asking again soon can help.
    NotLoaded,
    Withdrawn,
}

/// The model catalog as the settings page names it. The page still shows rules
/// and orders without a usable catalog, so this never refuses.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct PageCatalog {
    pub state: PageState,
    /// The trust id the loaded list was served under, which it keeps when the
    /// list is withdrawn. Null for a list from before such ids.
    pub id: Option<String>,
    pub version: Option<String>,
}

/// What is known about the catalog's trust, for the settings page's operations.
/// They ask from async code, so that nothing holds a blocking thread while it
/// waits for Model Catalog. The wait is no longer than in [`check`].
pub(crate) async fn page_finding(credentials: &SharedBrocaCredentials) -> Finding {
    let trust = Arc::clone(&lock(credentials).catalog_trust);
    match trust.blocking(CatalogTrust::on_record).await {
        Some(finding) => finding,
        None => trust.asked(credentials).await,
    }
}

/// The catalog as the settings page's operations report it.
pub(crate) fn page_catalog(credentials: &SharedBrocaCredentials, finding: &Finding) -> PageCatalog {
    page_catalog_with(credentials, finding, |_| ()).0
}

pub(crate) fn page_catalog_with<T>(
    credentials: &SharedBrocaCredentials,
    finding: &Finding,
    snapshot: impl FnOnce(&BrocaCredentials) -> T,
) -> (PageCatalog, T) {
    let (verdict, guard) = judged(credentials, finding);
    let state = match verdict {
        Err(Refused::Withdrawn | Refused::Unknown) => PageState::Withdrawn,
        Err(Refused::Changed | Refused::Pending | Refused::Unchecked) => PageState::NotLoaded,
        // Selection answers nothing before it has both the models and the
        // prices of the sign-ins that serve them.
        Ok(()) if guard.awaiting_first_catalog() || !guard.billing_catalog.is_loaded() => {
            PageState::NotLoaded
        }
        Ok(()) => PageState::Ready,
    };
    let catalog = PageCatalog {
        state,
        id: guard.loaded_catalog_trust().flatten(),
        version: guard
            .loaded_catalog_version()
            .map(|version| version.to_string()),
    };
    (catalog, snapshot(&guard))
}

/// The ids stay readable after another holder panicked, and each operation
/// reports that failure itself.
fn lock(credentials: &SharedBrocaCredentials) -> std::sync::MutexGuard<'_, BrocaCredentials> {
    credentials
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn not_ready(message: &str) -> Refusal {
    Refusal::with(
        RefusalCode::parse("routing_not_ready"),
        message,
        &json!({"retryable": true, "retry_after_ms": 1000}),
    )
}

fn refusal(refused: Refused, method: &str, params: &Value) -> Refusal {
    let withdrawn = |state| {
        Refusal::with(
            RefusalCode::parse(CODE_CATALOG_WITHDRAWN),
            MESSAGE,
            &json!({ "state": state }),
        )
    };
    let (message, cause, reason) = match refused {
        Refused::Withdrawn => return withdrawn("withdrawn"),
        Refused::Unknown => return withdrawn("unknown"),
        Refused::Changed => (
            "Model Catalog has a new model list and routing is loading it.",
            "catalog_changed",
            "routing is loading a new model list",
        ),
        Refused::Unchecked => (
            "Routing can't check yet whether this computer's model list is still trusted, so it chose nothing.",
            "catalog_unchecked",
            "routing can't check yet whether the model list is still trusted",
        ),
        Refused::Pending => (
            "Routing hasn't loaded its first model catalog yet.",
            "first_catalog_pending",
            "routing hasn't loaded its first model catalog yet",
        ),
    };
    // A runner asks this one right before it sends a person's message. It gets
    // the code that it already gets for every other passing cause, so that it
    // waits and asks again also when it doesn't know `routing_not_ready`.
    if method == ops::ROUTE_ACCOUNT_FOR {
        let message = format!("{message} Retry in 3 seconds.");
        crate::routing_v1::accounts::catalog_not_ready(params, &message, cause, reason)
    } else {
        not_ready(&format!("{message} Retry shortly."))
    }
}

/// Whether a refresh should replace what is loaded because Model Catalog's
/// status names another catalog, even when its version number is unchanged.
pub(crate) fn status_differs(status: Option<&Trust>, loaded: &Loaded) -> bool {
    let Some(Trust::Read(record)) = status else {
        return false;
    };
    loaded.0.iter().any(|held| {
        // A pending release is never the loaded catalog, whatever its id.
        record.state == State::FirstReleasePending || held.as_ref() != Some(&record.id)
    })
}

/// Whether a status says the catalog can't be read, so asking is pointless.
pub(crate) fn status_withdrawn(status: Option<&Trust>) -> bool {
    status.is_some_and(|trust| trust.permits(None) == CatalogUse::Withdrawn)
}

/// Take a refusal of any Model Catalog call: one that says the catalog is
/// withdrawn counts like the record saying so.
pub(crate) async fn note_refusal(credentials: &SharedBrocaCredentials, code: &str) {
    if code == CODE_CATALOG_WITHDRAWN {
        let trust = Arc::clone(&lock(credentials).catalog_trust);
        trust.blocking(CatalogTrust::note_withdrawn).await;
    }
}

/// The trust id a producer's reply carries.
pub(crate) fn reply_id(reply: &Value) -> Option<&str> {
    reply.get("trust_id").and_then(Value::as_str)
}

/// Publish plan prices read outside a catalog refresh, unless they belong to a
/// different catalog than the one loaded. The refresh that loads the newer
/// catalog then reads its prices too.
pub(crate) async fn publish_plan_prices(credentials: &SharedBrocaCredentials, prices: &Value) {
    let Ok(trust) = credentials
        .lock()
        .map(|credentials| Arc::clone(&credentials.catalog_trust))
    else {
        return;
    };
    let id = reply_id(prices);
    let held = id.map(str::to_owned);
    let confirmed = trust
        .blocking(move |trust| trust.confirm(held.as_deref()))
        .await
        == CatalogUse::Current;
    let Ok(mut credentials) = credentials.lock() else {
        return;
    };
    let same_catalog = credentials
        .loaded_catalog_trust()
        .is_none_or(|loaded| loaded.as_deref() == id);
    if confirmed && same_catalog {
        credentials.publish_plan_prices(prices);
    } else {
        credentials.catalog_rebind_wake.notify_one();
    }
}
