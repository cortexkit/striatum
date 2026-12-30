//! Immutable account snapshots. Each migrated table group is authoritative in
//! this state; unmigrated groups continue to use their existing SQL path.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::{cell::RefCell, collections::BTreeSet};

use striatum_core::route_state_store::{RouteStateResult, RouteStateStoreError, StoreErrorKind};
use striatum_store::{
    AccountAdmissionRow, AccountAffinityRow, AccountDemandRow, AccountObservationRow,
    AccountStateBridge, AccountTx, AccountWorkingState, AdmissionReplayRow,
    AdmissionRunEvidenceRows, AffinityRetentionBatch, ContinuationRecord, ObservationEvidence,
    ObservationWrite, SqliteRouteStateStore, V1Recorded,
};

mod admissions;
mod blocks;
mod compact_rows;
mod conversation_hash;
mod inflight;
mod key_search;
mod operations;
mod pin_generations;
mod pin_members;
mod reconcile;
mod run_evidence;
mod shared_text;
pub(crate) use shared_text::SharedText;
mod spending_records;
pub(crate) use spending_records::ReleaseWrite;
pub(crate) use spending_records::{
    published_run_binding, published_run_has_other_hold_issuer, snapshot_run_binding,
    RecoveryWrite, RunBinding,
};
mod waiters;

pub(crate) use admissions::AdmissionState;
pub(crate) use blocks::{published, BlockReads, Published};
pub(crate) use inflight::{InflightLedger, InflightScope};
pub(crate) use waiters::{matched as matched_waiters, CapCount, Waiter, Waiters};

/// A conversation's pin and what runs on it.
pub(crate) struct PinnedRun {
    pub(crate) account_id: String,
    pub(crate) credential_id: String,
    /// The key of the admission that the run was admitted with.
    pub(crate) running: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct AccountState {
    pub(crate) generation: u64,
    selection_salt: Option<Arc<String>>,
    /// Maintained by every admission, affinity and continuation writer and
    /// read by request paths instead of those tables.
    pub(crate) admissions: AdmissionState,
    spending_records: striatum_store::SpendingRecords,
    approval_replays: Arc<crate::routing_v1::budget::ApprovalReplays>,
    /// Remember resolutions that deleted their last row so a reply still in
    /// flight cannot revive the card.
    resolved_cards: Arc<std::collections::BTreeSet<crate::routing_v1::budget::CardIdentity>>,
    unreadable_holds: spending_records::UnreadableHolds,
    pub(crate) run_evidence: run_evidence::RunEvidence,
    dormant_run_evidence: run_evidence::Dormant,
    pub(crate) inflight: InflightLedger,
    /// The block tables as SQL holds them. The writer copies every row a
    /// command changes into this state, so it always equals a fresh load.
    /// Request paths read it through `blocks::BlockReads` and `published`.
    pub(crate) blocks: striatum_store::BlockState,
    /// Conversations refused for concurrency that a free slot is held for.
    /// Memory only: a load starts with none.
    pub(crate) waiters: Waiters,
    /// Old account spellings that an in-process admission may have selected
    /// from a vault roster captured before the writer committed the re-key.
    recent_rekeys: Arc<std::collections::BTreeMap<String, striatum_store::AccountRekey>>,
}

impl AccountState {
    fn running_login(
        &self,
        principal: &str,
        provider: &str,
        now: i64,
        hash: impl FnOnce(&str) -> String,
    ) -> Option<String> {
        let conversation = hash(self.selection_salt.as_deref()?);
        self.login_of_live_run(principal, provider, &conversation, now)
    }

    fn login_of_live_decision(&self, decision_id: &str, now: i64) -> Option<String> {
        self.admissions
            .open
            .iter()
            .filter(|(_, open)| open.model_decision_id.as_deref() == Some(decision_id))
            .find_map(|(_, open)| {
                let row = compact_rows::expand_admission(&open.row);
                self.login_of_live_run(&row.principal, &row.provider, &row.conversation_hash, now)
            })
    }

    fn login_of_live_run(
        &self,
        principal: &str,
        provider: &str,
        conversation: &str,
        now: i64,
    ) -> Option<String> {
        let pin = self
            .admissions
            .affinity(principal, conversation, provider)?;
        self.inflight
            .live_run(provider, &pin.account_id, principal, conversation, now)?;
        Some(pin.credential_id.to_string())
    }

    /// The conversation's pin, if it's still `pin`, and the newest run admitted
    /// on it unless that run is over: finished, released, or without a sign of
    /// life for as long as a started run counts.
    ///
    /// Not every runner reports a start. So an admission past its deadline is
    /// not over, and the grants of its renewals keep it alive.
    ///
    /// A time further ahead than clocks may differ is from a clock that ran
    /// ahead and was corrected since. It is no sign of life, as such a lease
    /// takes no slot either (`InflightEntry::holds`); a grant or a report after
    /// the correction is one. Once the clock gets to the old time hours later,
    /// that time counts again, and a silent run is taken for a running one for
    /// about half an hour. That is rare enough to live with.
    fn run_on_pin(
        &self,
        principal: &str,
        provider: &str,
        conversation: &str,
        pin: (&str, u64),
        now: i64,
    ) -> Option<PinnedRun> {
        let current = self
            .admissions
            .affinity(principal, conversation, provider)
            .filter(|current| (current.pin_id.as_str(), current.pin_generation) == pin)?;
        // Every grant on the pin moves the end of its lease.
        let granted = current
            .lease_valid_until
            .map(|until| until - crate::account_selection::LEASE_MS);
        let latest = now.saturating_add(striatum_store::CLOCK_SKEW_MS);
        let newest_of = |times: &[Option<i64>]| {
            times
                .iter()
                .flatten()
                .copied()
                .filter(|at| *at <= latest)
                .max()
        };
        let mut last_sign = newest_of(&[granted, Some(current.last_used_at)]);
        let mut newest: Option<&admissions::OpenAdmission> = None;
        for (_, open) in self.admissions.open.iter() {
            let row = &open.row;
            if row.pin_generation != pin.1
                || row.pin_id != pin.0
                || row.principal.as_str() != principal
                || row.request_mode.as_str() == "renew"
            {
                continue;
            }
            last_sign = last_sign.max(newest_of(&[
                Some(row.committed_at),
                row.started_at,
                row.last_observed_at,
            ]));
            if newest.is_none_or(|newest| newest.rowid < open.rowid) {
                newest = Some(open);
            }
        }
        Some(PinnedRun {
            account_id: current.account_id.to_string(),
            credential_id: current.credential_id.to_string(),
            running: newest
                .filter(|_| {
                    last_sign.is_some_and(|at| now < at.saturating_add(inflight::STARTED_WINDOW_MS))
                })
                .map(|open| open.row.admission_id.clone()),
        })
    }

    /// This state as the two expiry releases leave it at `now`: the probes of
    /// unstarted admissions past their deadline released (their clocks
    /// reopened one generation on, their authorizations gone, the admissions
    /// expired), then the continuation offers past their deadline released.
    /// These are the transitions the Tick and every command make before
    /// deciding (`AccountCommand::release_expired`), applied in memory with
    /// the same decisions (`BlockState::apply_probe_release`,
    /// `AdmissionState::release_expired_continuations`). A reader sees an
    /// expired item released without sending a command.
    pub(crate) fn as_of(self: Arc<Self>, now: i64) -> Arc<Self> {
        let probes = self.expired_probe_admissions(now);
        if probes.is_empty() && !self.admissions.has_expired_offers(now) {
            return self;
        }
        let mut state = (*self).clone();
        for (principal, admission, owner) in probes {
            // Reopened as of the admission's own deadline, as the command
            // records it (`release_admission_probes`).
            let deadline = state
                .admissions
                .open_admission(&principal, &admission)
                .map_or(now, |open| open.row.admission_valid_until.min(now));
            state.blocks.apply_probe_release(&owner, deadline);
            state.admissions.expire(&principal, &admission);
        }
        state.admissions.release_expired_continuations(now);
        state.inflight.apply(&state.admissions, now);
        state.admissions.pending.clear();
        Arc::new(state)
    }

    fn expired_probe_admissions(&self, now: i64) -> Vec<(String, String, String)> {
        if !self.blocks.enabled() {
            return Vec::new();
        }
        let owners = self.blocks.authorizations().map(|row| row.owner.as_str());
        self.admissions.expired_probe_admissions(owners, now)
    }

    fn close_admission_evidence(&mut self, principal: &str, admission: &str, run: Option<&str>) {
        self.run_evidence.close_admission(
            &mut self.dormant_run_evidence,
            principal,
            admission,
            run,
        );
        if let Some(run) = run.filter(|run| !self.admissions.run_has_started(principal, run)) {
            self.run_evidence
                .close_run(&mut self.dormant_run_evidence, principal, run);
        }
    }

    #[cfg(test)]
    fn load(tx: &AccountTx<'_>) -> RouteStateResult<Self> {
        Self::load_at(tx, crate::account_selection::now_ms())
    }

    // The writer loads inside a read transaction, with no attached working
    // state. Quota readings and the vault roster are deliberately absent.
    fn load_at(tx: &AccountTx<'_>, now: i64) -> RouteStateResult<Self> {
        Self::load_at_with_run_evidence(tx, now, AdmissionRunEvidenceRows::load_for_mirror)
    }

    fn load_at_with_run_evidence(
        tx: &AccountTx<'_>,
        now: i64,
        load_run_evidence: impl FnOnce(&AccountTx<'_>) -> RouteStateResult<AdmissionRunEvidenceRows>,
    ) -> RouteStateResult<Self> {
        let mut rows = tx.load_admission_group()?;
        let sources = std::mem::take(&mut rows.continuation_sources);
        let admissions = AdmissionState::from_rows(rows);
        let (run_evidence, dormant_run_evidence) =
            run_evidence::RunEvidence::from_rows(load_run_evidence(tx)?, &admissions);
        let inflight = InflightLedger::from_admissions(&admissions, sources, now);
        Ok(Self {
            generation: 0,
            selection_salt: tx.existing_salt()?.map(Arc::new),
            admissions,
            spending_records: tx.load_spending_records()?,
            approval_replays: Arc::new(crate::routing_v1::budget::load_card_replays(tx)?),
            resolved_cards: Arc::default(),
            unreadable_holds: Default::default(),
            run_evidence,
            dormant_run_evidence,
            inflight,
            blocks: tx.load_block_state()?,
            waiters: Waiters::default(),
            recent_rekeys: Default::default(),
        })
    }
}
/// Keyed SQL reads a pruning command makes to recompute a derived index whose
/// source row it deleted. Counted apart from request-path reads, which the
/// admission state must not need.
static MAINTENANCE_READS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static CONTINUATION_SOURCE_READS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

#[cfg(test)]
pub(crate) fn continuation_source_reads() -> u64 {
    CONTINUATION_SOURCE_READS.load(Ordering::Relaxed)
}

#[cfg(test)]
pub(crate) fn maintenance_reads() -> u64 {
    MAINTENANCE_READS.load(Ordering::Relaxed)
}

/// The sanctioned request-path SQL reads of the admission group: a primary-key
/// lookup of an admission the state does not hold because it is closed or
/// absent, or of a continuation's stored bodies, which the state never holds.
/// Their SQL carries `striatum_store::KEYED_EXCEPTION`, and the store keeps
/// their count. Every other request read of the group is answered from the
/// state.
fn keyed_exception() {
    striatum_store::note_keyed_exception();
}

/// The error a command returns when SQL and its working state disagree. The
/// writer goes by its kind, rolls the batch back and reloads the state.
fn diverged(detail: String) -> RouteStateStoreError {
    tracing::error!(%detail, "account state diverged from SQL; reloading");
    RouteStateStoreError::new(
        StoreErrorKind::Diverged,
        format!("{}: {detail}", striatum_store::STATE_DIVERGED),
    )
}

/// The admission an account request names, if the published state holds it
/// open. No SQL read: an id that is not open is checked by key later, inside
/// the writer command or, if the request is refused before reaching the
/// writer, by [`closed_admission`]. A private projection has no state and
/// reads SQL, returning the row in any state.
pub(crate) fn open_preflight_admission(
    store: &SqliteRouteStateStore,
    principal: &str,
    admission_id: &str,
    now_ms: i64,
) -> RouteStateResult<Option<AccountAdmissionRow>> {
    if store.is_private_account_copy() {
        return store.account_read(|tx| tx.admission(principal, admission_id));
    }
    Ok(published_at(store, now_ms)?
        .admissions
        .open_admission(principal, admission_id)
        .map(|open| compact_rows::expand_admission(&open.row)))
}

pub(crate) fn open_preflight_replay(
    store: &SqliteRouteStateStore,
    principal: &str,
    admission_id: &str,
    now_ms: i64,
) -> RouteStateResult<Option<AdmissionReplayRow>> {
    if store.is_private_account_copy() {
        return store.account_read(|tx| tx.admission_for_replay(principal, admission_id));
    }
    Ok(published_at(store, now_ms)?
        .admissions
        .open_admission(principal, admission_id)
        .map(expand_open_replay))
}

fn expand_open_replay(open: &admissions::OpenAdmission) -> AdmissionReplayRow {
    AdmissionReplayRow {
        row: compact_rows::expand_admission(&open.row),
        original_without_model_decision: open.input_size_class.is_some()
            && open.model_decision_id.is_none(),
        original_model_decision_id: open.model_decision_id.as_deref().map(str::to_owned),
    }
}

/// Keyed exception for a request refused before its writer command: a
/// closed admission of the same id must still replay its stored answer. One
/// primary-key read on a pooled reader. A projection already read SQL in
/// [`open_preflight_admission`].
pub(crate) fn closed_admission(
    store: &SqliteRouteStateStore,
    principal: &str,
    admission_id: &str,
) -> RouteStateResult<Option<AdmissionReplayRow>> {
    if store.is_private_account_copy() {
        return Ok(None);
    }
    keyed_exception();
    store.account_read(|tx| tx.admission_for_replay(principal, admission_id))
}

impl AccountWorkingState for AccountState {
    fn fork(&self) -> Box<dyn AccountWorkingState> {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }

    fn apply_block_rows(&mut self, rows: &striatum_store::BlockRows) {
        self.blocks.apply(rows);
    }

    fn blocks(&self) -> Option<&striatum_store::BlockState> {
        Some(&self.blocks)
    }
}

/// The longest a reader waits for the first publication of the state.
const FIRST_LOAD_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

/// A shorter first-load bound a test sets, in milliseconds; 0 keeps
/// [`FIRST_LOAD_WAIT`].
#[cfg(test)]
static FIRST_LOAD_WAIT_FOR_TEST: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

fn first_load_wait() -> std::time::Duration {
    #[cfg(test)]
    match FIRST_LOAD_WAIT_FOR_TEST.load(Ordering::Relaxed) {
        0 => {}
        ms => return std::time::Duration::from_millis(ms),
    }
    FIRST_LOAD_WAIT
}

/// Publication swaps one Arc under a short write lock;
/// readers only hold the read lock long enough to clone it. This provides
/// atomic snapshot publication without another synchronization dependency.
#[derive(Default)]
struct StateOwner {
    published: RwLock<Option<Arc<AccountState>>>,
    ready: (Mutex<Option<RouteStateResult<()>>>, Condvar),
    reload: AtomicBool,
    #[cfg(test)]
    loads: Arc<std::sync::atomic::AtomicU64>,
    #[cfg(test)]
    load_hook: Mutex<Option<Box<dyn Fn() -> RouteStateResult<()> + Send>>>,
    #[cfg(test)]
    load_now_ms: Option<i64>,
}

impl AccountStateBridge for StateOwner {
    fn load(&self, tx: &AccountTx<'_>) -> RouteStateResult<Box<dyn AccountWorkingState>> {
        #[cfg(test)]
        {
            self.loads.fetch_add(1, Ordering::Relaxed);
            if let Some(hook) = self.load_hook.lock().unwrap().as_ref() {
                hook()?;
            }
        }
        #[cfg(test)]
        let now = self
            .load_now_ms
            .unwrap_or_else(crate::account_selection::now_ms);
        #[cfg(not(test))]
        let now = crate::account_selection::now_ms();
        let mut state = AccountState::load_at(tx, now)?;
        if let Some(published) = self.published.read().unwrap().as_ref() {
            state.recent_rekeys = Arc::clone(&published.recent_rekeys);
            state.unreadable_holds = published.unreadable_holds.clone();
            state.resolved_cards = Arc::clone(&published.resolved_cards);
        }
        Ok(Box::new(state))
    }

    fn publish(&self, state: &dyn AccountWorkingState, generation: u64) {
        let mut state = state
            .as_any()
            .downcast_ref::<AccountState>()
            .unwrap()
            .clone();
        state.generation = generation;
        *self.published.write().unwrap() = Some(Arc::new(state));
        *self.ready.0.lock().unwrap() = Some(Ok(()));
        self.ready.1.notify_all();
    }

    fn snapshot(&self) -> RouteStateResult<Arc<dyn std::any::Any + Send + Sync>> {
        self.published_snapshot().map(|snapshot| snapshot as _)
    }

    fn failed(&self, error: &RouteStateStoreError) {
        *self.ready.0.lock().unwrap() = Some(Err(error.clone()));
        self.ready.1.notify_all();
    }

    fn reload_requested(&self) -> bool {
        self.reload.swap(false, Ordering::AcqRel)
    }

    fn request_reload(&self) {
        self.reload.store(true, Ordering::Release);
        // Before anything is published, a reload is a new first load:
        // readers wait for it (within the bound) rather than answering the
        // failure of the load before it and queueing yet another.
        if self.published.read().unwrap().is_none() {
            *self.ready.0.lock().unwrap() = None;
        }
    }

    fn load_wait(&self) -> std::time::Duration {
        first_load_wait()
    }
}

impl StateOwner {
    fn published_snapshot(&self) -> RouteStateResult<Arc<AccountState>> {
        if let Some(snapshot) = self.published.read().unwrap().clone() {
            return Ok(snapshot);
        }
        // The writer reports every outcome of the first load, but a reader
        // never waits on it without a bound.
        let (ready, waited) = self
            .ready
            .1
            .wait_timeout_while(self.ready.0.lock().unwrap(), first_load_wait(), |ready| {
                ready.is_none()
            })
            .unwrap();
        if waited.timed_out() {
            return Err(striatum_store::still_loading(first_load_wait()));
        }
        if let Some(Err(error)) = ready.as_ref() {
            return Err(error.clone());
        }
        drop(ready);
        let snapshot = self
            .published
            .read()
            .unwrap()
            .clone()
            .expect("ready state must be published");
        Ok(snapshot)
    }
}

/// The published state as request paths read it at `now`: expired probes
/// and continuation offers already released ([`AccountState::as_of`]).
/// [`snapshot`] is the state exactly as stored, for the writer and tests.
pub(crate) fn published_at(
    store: &SqliteRouteStateStore,
    now: i64,
) -> RouteStateResult<Arc<AccountState>> {
    let mut state = snapshot(store)?;
    // The clock was ahead and has been corrected since. Blocks from that time
    // would hold until the clock gets there again, so they are set right before
    // anything is decided on them.
    if state.blocks.has_future_times(now) && !store.is_private_account_copy() {
        match crate::account_writer::pull_back_future_times(store, now) {
            Ok(()) => state = snapshot(store)?,
            Err(error) => {
                tracing::warn!(%error, "stored times ahead of the clock could not be set right");
            }
        }
    }
    Ok(state.as_of(now))
}

#[cfg(test)]
pub(crate) fn assert_load_equivalent(store: &SqliteRouteStateStore, now: i64) {
    let published = snapshot(store).unwrap();
    let mut loaded = store
        .account_read(|tx| AccountState::load_at(tx, now))
        .unwrap();
    // Publication generations count commits and are not stored in SQL.
    loaded.generation = published.generation;
    // An admission prepared before a carry cannot survive process restart.
    loaded.recent_rekeys = published.recent_rekeys.clone();
    assert_eq!(
        *published, loaded,
        "published account state differs from a fresh SQL load"
    );
}

#[cfg(test)]
pub(crate) static SNAPSHOT_COUNT: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

pub(crate) fn snapshot(store: &SqliteRouteStateStore) -> RouteStateResult<Arc<AccountState>> {
    #[cfg(test)]
    SNAPSHOT_COUNT.fetch_add(1, Ordering::Relaxed);
    initialize(store)?;
    #[cfg(test)]
    {
        // Fail the test on block-table writes that bypass the account writer.
        // Writes marked as fixture setup (for example, by `with_writer_for_test`)
        // are not violations; reload the state below if those writes changed it.
        let bypasses = store.block_tables_written_outside_command();
        assert!(
            bypasses.is_empty(),
            "block tables written outside an account command (table, thread): {bypasses:?}"
        );
        store.reload_account_state_if_pending_for_test()?;
    }
    captured_snapshot(store)
}

/// Observe the published state without queuing a load or publishing a replacement.
pub(crate) fn captured_snapshot(
    store: &SqliteRouteStateStore,
) -> RouteStateResult<Arc<AccountState>> {
    store
        .account_state_bridge()
        .ok_or_else(|| {
            RouteStateStoreError::new(
                StoreErrorKind::Loading,
                "account state has not been published",
            )
        })?
        .snapshot()?
        .downcast::<AccountState>()
        .map_err(|_| RouteStateStoreError::other("account state publisher has the wrong type"))
}

/// A verdict can arrive after the writer closed the run but before the end
/// handler gives Budget that notification. Only a run in the current snapshot
/// can take ownership of an arriving hold. The writer is already initialized;
/// this check never starts it or requests a reload.
pub(crate) fn spending_run_is_open(
    store: &SqliteRouteStateStore,
    principal: &str,
    id: &str,
) -> bool {
    let Some((principal, key)) =
        crate::routing_v1::accounts::allocator_admission_identity(principal, id)
    else {
        return false;
    };
    store
        .account_state_bridge()
        .and_then(|bridge| bridge.snapshot().ok())
        .and_then(|snapshot| snapshot.downcast::<AccountState>().ok())
        .is_some_and(|snapshot| {
            snapshot
                .admissions
                .open_admission(&principal, &key)
                .is_some()
        })
}

pub(crate) fn published_spending_records(
    store: &SqliteRouteStateStore,
) -> Option<striatum_store::SpendingRecords> {
    let snapshot = store
        .account_state_bridge()?
        .snapshot()
        .ok()?
        .downcast::<AccountState>()
        .ok()?;
    Some(snapshot.spending_records.clone())
}

pub(crate) fn published_card_resolution(
    store: &SqliteRouteStateStore,
    card: &crate::routing_v1::budget::CardIdentity,
) -> bool {
    store
        .account_state_bridge()
        .and_then(|bridge| bridge.snapshot().ok())
        .and_then(|snapshot| snapshot.downcast::<AccountState>().ok())
        .is_some_and(|snapshot| snapshot.resolved_cards.contains(card))
}

/// Compare published `AccountState` with a fresh SQL load. Publication
/// generation, the guard for already prepared admissions and the tombstones
/// for in-flight card replies are process-local.
/// Neither includes recheck clocks for non-observation blocks whose source is
/// absent or no longer an origin; `assert_canonical_block_clocks_for_test`
/// checks that those rows have no leftover claim state.
#[cfg(test)]
pub(crate) fn assert_fresh_load_for_test(store: &SqliteRouteStateStore, now: i64, context: &str) {
    // Capture memory first: loading SQL must not repair the value being checked.
    let mut memory = (*snapshot(store).unwrap()).clone();
    memory.generation = 0;
    memory.recent_rekeys = Default::default();
    memory.resolved_cards = Default::default();
    let loaded = store
        .account_transaction(|tx| AccountState::load_at(tx, now))
        .unwrap();
    assert_eq!(
        memory, loaded,
        "{context}: published account state differs from a fresh load"
    );
}

/// A module command computes on typed working state, then persists its effects
/// through the store transaction. Only private SQL projections omit the state.
///
/// The transaction stays private: a caller that could reach it would write
/// tables that the working state mirrors without changing the state.
pub(crate) struct AccountCommand<'a> {
    sql: &'a AccountTx<'a>,
    state: Option<&'a mut AccountState>,
    now_ms: i64,
    visited_accounts: RefCell<BTreeSet<(String, String)>>,
    /// Binding one of these reports adds its evidence without reading the row back.
    unbound_evidence: std::collections::BTreeMap<String, AccountObservationRow>,
}

impl<'a> AccountCommand<'a> {
    pub(crate) fn new(
        sql: &'a AccountTx<'a>,
        state: Option<&'a mut (dyn AccountWorkingState + 'static)>,
    ) -> Self {
        Self {
            sql,
            now_ms: crate::account_selection::now_ms(),
            visited_accounts: RefCell::default(),
            unbound_evidence: Default::default(),
            state: state.map(|state| {
                state
                    .as_any_mut()
                    .downcast_mut::<AccountState>()
                    .expect("module working state")
            }),
        }
    }
    /// The transaction itself, for a test that runs a store operation which
    /// no command offers.
    #[cfg(test)]
    pub(crate) fn sql_for_test(&self) -> &AccountTx<'_> {
        self.sql
    }
    #[cfg(test)]
    pub(crate) fn existing_salt(&self) -> RouteStateResult<Option<String>> {
        match &self.state {
            Some(state) => Ok(state.selection_salt.as_deref().cloned()),
            None => self.sql.existing_salt(),
        }
    }
    pub(crate) fn salt(
        &mut self,
        now: i64,
        fresh: impl FnOnce() -> String,
    ) -> RouteStateResult<String> {
        #[cfg(test)]
        let _writer_entry = striatum_store::writer_entry_trace::enter("account_command::salt");
        let Some(state) = self.state.as_deref_mut() else {
            return self.sql.salt(now, fresh);
        };
        if let Some(salt) = &state.selection_salt {
            return Ok(salt.as_ref().clone());
        }
        let salt = fresh();
        self.sql.insert_selection_salt(&salt, now)?;
        state.selection_salt = Some(Arc::new(salt.clone()));
        Ok(salt)
    }
}

// Reads of the admission group. A command answers them from its working state,
// which already holds every earlier change of its batch.
// Without a state (private SQL projections) they are the SQL reads.
impl AccountCommand<'_> {
    /// Counts only holds assigned to the requested model's effective count.
    pub(crate) fn inflight_count_for_model(
        &mut self,
        caps: &crate::concurrency_caps::ResolvedCaps,
        provider: &str,
        account: &str,
        model: &str,
        now: i64,
    ) -> usize {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::inflight_count_for_model");
        let state = self
            .state
            .as_deref_mut()
            .expect("ledger needs module state");
        state.inflight.touch(provider, account, now);
        state
            .inflight
            .count_for_model(caps, provider, account, model, now)
    }

    /// When the request's cap count on `account` first falls below `cap`,
    /// read from the working state like the count itself.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn inflight_next_free_at(
        &self,
        caps: &crate::concurrency_caps::ResolvedCaps,
        provider: &str,
        account: &str,
        model: &str,
        cap: u64,
        now: i64,
    ) -> Option<i64> {
        self.state.as_deref().and_then(|state| {
            state
                .inflight
                .next_free_at(caps, provider, account, model, cap, now)
        })
    }

    /// Whether the conversation already holds a live slot in the same
    /// effective scope used by `inflight_count_for_model`.
    pub(crate) fn inflight_conversation(
        &self,
        caps: &crate::concurrency_caps::ResolvedCaps,
        provider: &str,
        account: &str,
        model: &str,
        principal: &str,
        conversation: &str,
        now: i64,
    ) -> bool {
        self.state.as_deref().is_some_and(|state| {
            state.inflight.conversation(
                caps,
                provider,
                account,
                model,
                principal,
                conversation,
                now,
            )
        })
    }

    /// As [`Published::run_on_pin`], after everything that was committed since
    /// that was read. `now` is the request's own time, so only such a change can
    /// make the two differ.
    pub(crate) fn run_on_pin(
        &self,
        principal: &str,
        provider: &str,
        pin: (&str, u64),
        now: i64,
        hash: impl FnOnce(&str) -> String,
    ) -> Option<PinnedRun> {
        let state = self.state.as_deref()?;
        let conversation = hash(state.selection_salt.as_deref()?);
        state.run_on_pin(principal, provider, &conversation, pin, now)
    }

    pub(crate) fn live_admission_on_older_pin(
        &self,
        current: &AccountAffinityRow,
        pin: (&str, u64),
    ) -> Option<AccountAdmissionRow> {
        self.admission_state()?
            .live_admission_on_older_pin(current, pin, self.now_ms)
    }

    /// The admission that the newest live run of a conversation on `account`
    /// was admitted with. A run that an earlier `continue` moved has a
    /// reservation there; its own admission is the one it started with.
    pub(crate) fn live_run_on_pin(
        &self,
        principal: &str,
        conversation: &str,
        provider: &str,
        account: &str,
    ) -> Option<String> {
        let state = self.state.as_deref()?;
        let (admission, run) =
            state
                .inflight
                .live_run(provider, account, principal, conversation, self.now_ms)?;
        Some(
            run.and_then(|run| state.admissions.continued_from(principal, run, admission))
                .unwrap_or(admission)
                .to_owned(),
        )
    }

    /// Evidence that the live run already had this extra checked. Uncertain
    /// evidence requires another question, not permission to spend.
    pub(crate) fn was_asked_about_paid_extra(
        &self,
        pin: &AccountAffinityRow,
        run: &str,
        holds_now: impl FnOnce(&cortexkit_role_routing::account::BudgetHold) -> bool,
    ) -> bool {
        use crate::routing_v1::budget::{marked_extra, same_hold, stored_hold};
        use admissions::RunChoice;
        let Some(state) = self.admission_state() else {
            return false;
        };
        match state.current_choice(pin, run) {
            Some(RunChoice::Admitted(row)) => marked_extra(&row.reply_json).is_some(),
            Some(RunChoice::Offered(row)) => marked_extra(&row.reply_json).flatten().is_some(),
            // A renewal can belong to another run sharing this conversation.
            Some(RunChoice::Renewed(row)) => {
                marked_extra(&row.reply_json).flatten().is_some_and(|hold| {
                    let used = state.latest_used_reservation(&pin.principal, run);
                    [Some(run), used.as_deref()]
                        .into_iter()
                        .flatten()
                        .filter_map(|id| state.open_admission(&pin.principal, id))
                        .filter_map(|open| stored_hold(&open.row.reply_json).ok().flatten())
                        .any(|own| same_hold(&own, &hold))
                        || holds_now(&hold)
                })
            }
            None => false,
        }
    }

    /// The ledger and the waiters of the working state, for the concurrency
    /// check. `None` when this view has no working state (a private copy
    /// built for a preview or a test), which keeps neither.
    pub(crate) fn concurrency_view(&self) -> Option<(&InflightLedger, &Waiters)> {
        self.state
            .as_deref()
            .map(|state| (&state.inflight, &state.waiters))
    }

    /// Make the conversation a waiter, or update its wait, after a computed
    /// `concurrency_full` refusal.
    pub(crate) fn record_waiter(
        &mut self,
        conversation: waiters::Conversation,
        class: cortexkit_role_routing::declarations::ConsumerPriority,
        retry_at_ms: i64,
        counts: Vec<CapCount>,
        now: i64,
    ) {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::record_waiter");
        if let Some(state) = self.state.as_deref_mut() {
            state
                .waiters
                .record(conversation, class, retry_at_ms, counts, now);
        }
    }

    /// Move a waiting conversation's retry time to the one its answer gave.
    pub(crate) fn retime_waiter(
        &mut self,
        conversation: &waiters::Conversation,
        retry_at_ms: i64,
        now: i64,
    ) {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::retime_waiter");
        if let Some(state) = self.state.as_deref_mut() {
            state.waiters.retime(conversation, retry_at_ms, now);
        }
    }

    /// The conversation took a slot on `count`, which ends a wait on it.
    pub(crate) fn took_slot(&mut self, conversation: &waiters::Conversation, count: &CapCount) {
        #[cfg(test)]
        let _writer_entry = striatum_store::writer_entry_trace::enter("account_command::took_slot");
        if let Some(state) = self.state.as_deref_mut() {
            state.waiters.took(conversation, count);
        }
    }

    // A replay or a read-only writer command can visit an account without a
    // lifecycle effect. Remember its key so command cleanup still drops lapsed
    // entries without scanning any other account or changing durable rows.
    fn visit_account(&self, provider: &str, account: &str) {
        if self.state.is_some() {
            self.visited_accounts
                .borrow_mut()
                .insert((provider.to_owned(), account.to_owned()));
        }
    }

    /// A writer count also discards lapsed entries for the account it visits.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "cap enforcement will consume ledger counts")
    )]
    pub(crate) fn inflight_count(
        &mut self,
        provider: &str,
        account: &str,
        scope: InflightScope<'_>,
        now: i64,
    ) -> usize {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::inflight_count");
        let state = self
            .state
            .as_deref_mut()
            .expect("ledger needs module state");
        state.inflight.touch(provider, account, now);
        state.inflight.count(provider, account, scope, now)
    }

    fn admission_state(&self) -> Option<&AdmissionState> {
        self.state.as_deref().map(|state| &state.admissions)
    }

    #[cfg(test)]
    pub(crate) fn latest_indexed_admission(
        &self,
        principal: &str,
        hash: &str,
        provider: &str,
    ) -> Option<String> {
        self.admission_state()?
            .latest_admission_id(principal, hash, provider)
    }

    pub(crate) fn now_ms(&self) -> i64 {
        self.now_ms
    }

    pub(crate) fn selection_salt(&self) -> Option<&str> {
        Some(self.state.as_deref()?.selection_salt.as_deref()?.as_str())
    }

    pub(crate) fn media_jobs_on_pin<'a>(
        &'a self,
        pin: &'a str,
    ) -> impl Iterator<Item = &'a admissions::OpenAdmission> + 'a {
        self.admission_state()
            .into_iter()
            .flat_map(move |state| state.media_jobs_on_pin(pin))
    }

    pub(crate) fn open_admission_route(&self, principal: &str, id: &str) -> Option<(&str, &str)> {
        let open = self.admission_state()?.open_admission(principal, id)?;
        Some((open.row.provider.as_str(), open.row.model.as_str()))
    }

    pub(crate) fn v1_admission(
        &self,
        principal: &str,
        id: &str,
    ) -> RouteStateResult<Option<V1Recorded>> {
        self.sql.v1_admission(principal, id)
    }

    pub(crate) fn open_parent_pin_for_replay(
        &self,
        principal: &str,
        id: &str,
        provider: &str,
    ) -> Option<&str> {
        let parent = &self.admission_state()?.open_admission(principal, id)?.row;
        (parent.provider == provider && matches!(parent.state.as_str(), "reserved" | "started"))
            .then_some(parent.pin_id.as_str())
    }

    pub(crate) fn affinity_for_replay(
        &self,
        row: &AccountAdmissionRow,
    ) -> Option<AccountAffinityRow> {
        self.admission_state()?
            .affinity(&row.principal, &row.conversation_hash, &row.provider)
            .map(compact_rows::expand_affinity)
    }

    /// An open admission from the state; a closed or absent one costs one
    /// keyed exception.
    pub(crate) fn admission(
        &self,
        principal: &str,
        admission_id: &str,
    ) -> RouteStateResult<Option<AccountAdmissionRow>> {
        let Some(state) = self.admission_state() else {
            return self.sql.admission(principal, admission_id);
        };
        if let Some(open) = state.open_admission(principal, admission_id) {
            self.visit_account(&open.row.provider, &open.row.account_id);
            return Ok(Some(compact_rows::expand_admission(&open.row)));
        }
        keyed_exception();
        let row = self.sql.admission_by_key(principal, admission_id)?;
        if let Some(row) = &row {
            self.visit_account(&row.provider, &row.account_id);
        }
        Ok(row)
    }

    pub(crate) fn admission_for_replay(
        &self,
        principal: &str,
        admission_id: &str,
    ) -> RouteStateResult<Option<AdmissionReplayRow>> {
        let Some(state) = self.admission_state() else {
            return self.sql.admission_for_replay(principal, admission_id);
        };
        if let Some(open) = state.open_admission(principal, admission_id) {
            self.visit_account(&open.row.provider, &open.row.account_id);
            return Ok(Some(expand_open_replay(open)));
        }
        keyed_exception();
        let row = self.sql.admission_for_replay(principal, admission_id)?;
        if let Some(row) = &row {
            self.visit_account(&row.row.provider, &row.row.account_id);
        }
        Ok(row)
    }

    pub(crate) fn search_terms(
        &self,
        principal: &str,
        id: &str,
    ) -> Option<&crate::account_selection::other_key::OpenTerms> {
        self.admission_state()?
            .open_admission(principal, id)?
            .search_terms
            .as_deref()
    }

    /// Resolve a fork's current parent binding without changing the original
    /// admission's provenance. Live runs use the latest used continuation
    /// held in memory for resuming that run.
    pub(crate) fn fork_parent(
        &self,
        principal: &str,
        id: &str,
        provider: &str,
    ) -> RouteStateResult<Option<AccountAdmissionRow>> {
        let live = self
            .admission_state()
            .and_then(|state| state.open_admission(principal, id));
        let (mut parent, moved) = if let Some(open) = live {
            (compact_rows::expand_admission(&open.row), false)
        } else {
            keyed_exception();
            let Some(found) = self.sql.fork_parent_by_key(principal, id)? else {
                return Ok(None);
            };
            found
        };
        if parent.provider != provider
            || !matches!(
                parent.state.as_str(),
                "reserved" | "started" | "finished" | "released"
            )
        {
            return Ok(None);
        }
        let current = if live.is_some() {
            self.latest_used_continuation(principal, id)?
        } else if moved {
            keyed_exception();
            self.sql.fork_used_binding_by_key(principal, id)?
        } else {
            None
        };
        if moved && current.is_none() {
            return Ok(None);
        }
        if let Some(current) = current {
            parent.account_id = current.account_id;
            parent.credential_id = current.credential_id;
            parent.pin_id = current.pin_id;
            parent.pin_generation = current.pin_generation;
        }
        self.visit_account(provider, &parent.account_id);
        Ok(Some(parent))
    }

    /// The admission only if it is open (`reserved`, `started`, `expired`),
    /// for a caller that has already handled closed ones, or for whom a
    /// closed one means the same as none. No SQL read with a state.
    pub(crate) fn open_admission(
        &self,
        principal: &str,
        admission_id: &str,
    ) -> RouteStateResult<Option<AccountAdmissionRow>> {
        match self.admission_state() {
            Some(state) => Ok(state.open_admission(principal, admission_id).map(|open| {
                self.visit_account(&open.row.provider, &open.row.account_id);
                compact_rows::expand_admission(&open.row)
            })),
            None => Ok(self
                .sql
                .admission(principal, admission_id)?
                .filter(|row| matches!(row.state.as_str(), "reserved" | "started" | "expired"))),
        }
    }

    pub(crate) fn open_admission_for_replay(
        &self,
        principal: &str,
        admission_id: &str,
    ) -> RouteStateResult<Option<AdmissionReplayRow>> {
        match self.admission_state() {
            Some(state) => Ok(state.open_admission(principal, admission_id).map(|open| {
                self.visit_account(&open.row.provider, &open.row.account_id);
                expand_open_replay(open)
            })),
            None => Ok(self
                .sql
                .admission_for_replay(principal, admission_id)?
                .filter(|row| {
                    matches!(row.row.state.as_str(), "reserved" | "started" | "expired")
                })),
        }
    }

    /// Only the writer's open admission can name a predecessor's spending hold.
    pub(crate) fn saved_budget_hold(
        &self,
        principal: &str,
        id: &str,
    ) -> serde_json::Result<Option<(cortexkit_role_routing::account::BudgetHold, bool)>> {
        let Some(open) = self
            .admission_state()
            .and_then(|state| state.open_admission(principal, id))
        else {
            return Ok(None);
        };
        let row = &open.row;
        if row.state.as_str() == "expired" {
            return Ok(None);
        }
        crate::routing_v1::budget::saved_hold(row.request_mode.as_str(), &row.reply_json)
    }

    /// Success needs both the admission and its probe metadata. Open runs use
    /// memory; a closed run reads the row and metadata in one keyed exception.
    pub(crate) fn admission_for_success(
        &self,
        principal: &str,
        id: &str,
    ) -> RouteStateResult<Option<striatum_store::AdmissionStateRow>> {
        if let Some(open) = self
            .admission_state()
            .and_then(|state| state.open_admission(principal, id))
        {
            return Ok(Some(striatum_store::AdmissionStateRow {
                row: compact_rows::expand_admission(&open.row),
                input_size_class: open.input_size_class,
                model_decision_id: open.model_decision_id.clone(),
                rowid: open.rowid,
                decision_context: None,
                normalized_request: None,
            }));
        }
        self.sql.admission_success_by_key(principal, id)
    }

    /// The size class an open admission's probe was scoped to. A caller
    /// finishing the admission reads it first, while it is still open.
    pub(crate) fn admission_size_class(
        &self,
        principal: &str,
        admission_id: &str,
    ) -> RouteStateResult<Option<u32>> {
        match self.admission_state() {
            Some(state) => Ok(state
                .open_admission(principal, admission_id)
                .and_then(|open| {
                    self.visit_account(&open.row.provider, &open.row.account_id);
                    open.input_size_class
                })),
            None => self.sql.admission_size_class(principal, admission_id),
        }
    }

    pub(crate) fn affinity(
        &self,
        principal: &str,
        hash: &str,
        provider: &str,
    ) -> RouteStateResult<Option<AccountAffinityRow>> {
        match self.admission_state() {
            Some(state) => Ok(state.affinity(principal, hash, provider).map(|row| {
                self.visit_account(&row.provider, &row.account_id);
                compact_rows::expand_affinity(row)
            })),
            None => self.sql.affinity(principal, hash, provider),
        }
    }

    pub(crate) fn pin_has_started(&self, affinity: &AccountAffinityRow) -> RouteStateResult<bool> {
        self.visit_account(&affinity.provider, &affinity.account_id);
        match self.admission_state() {
            Some(state) => Ok(state.pin_has_started(affinity)),
            None => self.sql.pin_has_started(affinity),
        }
    }

    /// A rule change that keeps the login must wait until the last active
    /// grant on the old generation ends. Look only in the working state:
    /// closed rows cannot conflict, and the newest row need not be active.
    pub(crate) fn active_pin_grant_retry_after_s(
        &self,
        pin: &AccountAffinityRow,
    ) -> RouteStateResult<Option<u64>> {
        let state = self.admission_state().ok_or_else(|| {
            RouteStateStoreError::other("pin cost changes require the working admission state")
        })?;
        let conversation = conversation_hash::ConversationHash::from(&pin.conversation_hash);
        Ok(state
            .open
            .iter()
            .map(|(_, open)| &open.row)
            .filter(|row| {
                row.principal.as_str() == pin.principal
                    && row.provider.as_str() == pin.provider
                    && row.conversation_hash == conversation
                    && row.pin_id == pin.pin_id
                    && row.pin_generation == pin.pin_generation
            })
            .filter_map(|row| match row.state.as_str() {
                "reserved" => Some(row.admission_valid_until),
                "started" => Some(row.lease_valid_until),
                _ => None,
            })
            .filter(|until| *until > self.now_ms)
            .max()
            .map(|until| (until.saturating_sub(self.now_ms) as u64).div_ceil(1_000)))
    }

    pub(crate) fn parent_used_account(
        &self,
        principal: &str,
        hash: &str,
        provider: &str,
        now: i64,
    ) -> RouteStateResult<Option<String>> {
        match self.admission_state() {
            Some(state) => Ok(state
                .parent_used_account(principal, hash, provider, now)
                .inspect(|account| {
                    self.visit_account(provider, account);
                })),
            None => self.sql.parent_used_account(principal, hash, provider, now),
        }
    }

    pub(crate) fn media_parent_used_account(
        &self,
        principal: &str,
        hash: &str,
        provider: &str,
        now: i64,
    ) -> RouteStateResult<Option<String>> {
        match self.admission_state() {
            Some(state) => Ok(state
                .media_parent_used_account(principal, hash, provider, now)
                .inspect(|account| self.visit_account(provider, account))),
            None => self
                .sql
                .media_parent_used_account(principal, hash, provider, now),
        }
    }

    pub(crate) fn demand(
        &self,
        provider: &str,
        account_id: &str,
        committed_after: Option<i64>,
    ) -> RouteStateResult<Vec<AccountDemandRow>> {
        self.visit_account(provider, account_id);
        match self.admission_state() {
            Some(state) => Ok(state.demand(provider, account_id, committed_after)),
            None => self.sql.demand(provider, account_id, committed_after),
        }
    }

    /// Two numbers from the indexes, however long the account's history is.
    pub(crate) fn account_runs(
        &self,
        provider: &str,
        account: &str,
    ) -> RouteStateResult<striatum_core::accounts::AccountRuns> {
        self.visit_account(provider, account);
        if let Some(state) = self.state.as_deref() {
            return Ok(striatum_core::accounts::AccountRuns {
                in_progress: state.inflight.count(
                    provider,
                    account,
                    InflightScope::Account,
                    self.now_ms,
                ),
                last_admitted_ms: state.admissions.last_committed_at(
                    provider,
                    account,
                    self.now_ms,
                ),
            });
        }
        // A private copy for a preview or a test has no ledger.
        let rows = self.sql.demand(provider, account, None)?;
        Ok(striatum_core::accounts::AccountRuns {
            in_progress: rows
                .iter()
                .filter(|row| matches!(row.state.as_str(), "reserved" | "started"))
                .count(),
            last_admitted_ms: rows
                .iter()
                .map(|row| row.committed_at)
                .filter(|at| *at <= self.now_ms)
                .max(),
        })
    }

    /// A continuation's stored request and answer. The state holds no
    /// bodies, and an answer that made no offer (a hold or refusal) or an
    /// offer already used or released is not in memory at all, so with a
    /// state this is always one keyed exception, inside the writer command.
    pub(crate) fn continuation(
        &self,
        principal: &str,
        selection: &str,
    ) -> RouteStateResult<Option<V1Recorded>> {
        if self.admission_state().is_none() {
            return self.sql.continuation(principal, selection);
        }
        keyed_exception();
        self.sql.continuation_by_key(principal, selection)
    }

    pub(crate) fn continued_reservation(
        &self,
        principal: &str,
        admission_id: &str,
        run_id: &str,
        decision: &str,
    ) -> RouteStateResult<Option<String>> {
        match self.admission_state() {
            Some(state) => {
                Ok(state.continued_reservation(principal, admission_id, run_id, decision))
            }
            None => self
                .sql
                .continued_reservation(principal, admission_id, run_id, decision),
        }
    }

    pub(crate) fn continuation_has_used_successor(
        &self,
        principal: &str,
        admission_id: &str,
        run_id: &str,
        previous: &str,
    ) -> RouteStateResult<bool> {
        match self.admission_state() {
            Some(state) => Ok(state.has_used_successor(principal, admission_id, run_id, previous)),
            None => {
                self.sql
                    .continuation_has_used_successor(principal, admission_id, run_id, previous)
            }
        }
    }

    /// The credentials a run reported signed out, from the state. The SQL
    /// form reads `account_observation`, which has no index for it.
    pub(crate) fn signed_out_credentials(
        &self,
        principal: &str,
        admission_id: &str,
        run_id: &str,
    ) -> RouteStateResult<Vec<String>> {
        match self.admission_state() {
            Some(state) => state
                .signed_out_credentials(principal, admission_id, run_id)
                .map_err(RouteStateStoreError::other),
            None => self
                .sql
                .signed_out_credentials(principal, admission_id, run_id),
        }
    }

    /// If the in-memory run evidence is unavailable, the caller cannot know which keys to exclude.
    pub(crate) fn run_evidence(&self) -> RouteStateResult<&run_evidence::RunEvidence> {
        self.state
            .as_deref()
            .map(|state| &state.run_evidence)
            .ok_or_else(|| RouteStateStoreError::other("run evidence is not loaded"))
    }

    /// A caller must not attest run evidence without the in-memory admission state.
    pub(crate) fn run_has_started(&self, principal: &str, run: &str) -> RouteStateResult<bool> {
        self.admission_state()
            .map(|state| state.run_has_started(principal, run))
            .ok_or_else(|| RouteStateStoreError::other("admission state is not loaded"))
    }

    /// The reservation admission of the original's newest used offer. The
    /// chain names it; an open reservation comes from the state and a closed
    /// one costs one keyed exception.
    pub(crate) fn latest_used_continuation(
        &self,
        principal: &str,
        admission_id: &str,
    ) -> RouteStateResult<Option<AccountAdmissionRow>> {
        let Some(state) = self.admission_state() else {
            return self.sql.latest_used_continuation(principal, admission_id);
        };
        match state.latest_used_reservation(principal, admission_id) {
            Some(reservation) => self.admission(principal, &reservation),
            None => Ok(None),
        }
    }
}

// Each admission, affinity and continuation writer runs its SQL and then the
// same change on the working state, inside one writer command. A command offers
// no other way to write those tables.
// The continuation transitions are the reverse: the state decides them and its
// decided writes are persisted by key. Without a state (private SQL
// projections) they are the SQL writers alone.
impl AccountCommand<'_> {
    fn admissions(&mut self) -> Option<&mut AdmissionState> {
        self.state.as_deref_mut().map(|state| &mut state.admissions)
    }

    pub(crate) fn set_search_terms(
        &mut self,
        principal: &str,
        id: &str,
        terms: crate::account_selection::other_key::OpenTerms,
    ) {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::set_search_terms");
        if let Some(state) = self.admissions() {
            state.set_search_terms(principal, id, terms);
        }
    }

    /// Mirror router-attested run-only evidence separately from reports that require binding.
    pub(crate) fn insert_observation<'r>(
        &mut self,
        write: impl Into<ObservationWrite<'r>>,
    ) -> RouteStateResult<()> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::insert_observation");
        let write = write.into();
        let (row, evidence) = write.parts();
        self.sql.insert_observation(write)?;
        let Some(state) = self.state.as_deref_mut() else {
            return Ok(());
        };
        if evidence == ObservationEvidence::RunOnlyBillingRefusal {
            state.run_evidence.record_run_only_observation(
                &mut state.dormant_run_evidence,
                &state.admissions,
                row,
            );
        }
        if row.admission_id.is_none()
            || !matches!(row.kind.as_str(), "signed_out" | "credential_refused")
        {
            return Ok(());
        }
        if row.bound {
            self.mirror_bound_observation(row, &row.effects_json, None);
        } else {
            self.unbound_evidence
                .insert(row.observation_id.clone(), row.clone());
        }
        Ok(())
    }

    /// Mirror evidence only after binding, using the writer's effects, not the report's claims.
    pub(crate) fn set_observation_effects(
        &mut self,
        observation_id: &str,
        bound: bool,
        effects_json: &str,
        original: Option<&AccountAdmissionRow>,
    ) -> RouteStateResult<()> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::set_observation_effects");
        self.sql
            .set_observation_effects(observation_id, bound, effects_json)?;
        if bound {
            if let Some(row) = self.unbound_evidence.remove(observation_id) {
                self.mirror_bound_observation(&row, effects_json, original);
            }
        }
        Ok(())
    }

    fn mirror_bound_observation(
        &mut self,
        row: &AccountObservationRow,
        effects_json: &str,
        original: Option<&AccountAdmissionRow>,
    ) {
        let (Some(state), Some(admission)) = (self.state.as_deref_mut(), &row.admission_id) else {
            return;
        };
        if row.kind == "signed_out" {
            state
                .admissions
                .record_signed_out(&row.principal, admission, &row.observation_json);
        }
        state.run_evidence.record_bound_observation(
            &mut state.dormant_run_evidence,
            &state.admissions,
            row,
            admission,
            effects_json,
            original,
        );
    }

    /// Apply a change SQL has already made to the state.
    fn mirror(&mut self, change: impl FnOnce(&mut AdmissionState)) {
        if let Some(state) = self.state.as_deref_mut() {
            change(&mut state.admissions);
            state.inflight.apply(&state.admissions, self.now_ms);
            state.admissions.pending.clear();
        }
    }

    /// As [`Self::mirror`], for a change SQL reported as applied or not. The
    /// state must agree; if it does not, the command fails, so SQL and the
    /// state's fork both roll back, and the writer reloads the state.
    fn mirror_checked(
        &mut self,
        sql_changed: bool,
        writer: &str,
        change: impl FnOnce(&mut AdmissionState) -> bool,
    ) -> RouteStateResult<()> {
        let Some(state) = self.state.as_deref_mut() else {
            return Ok(());
        };
        let applied = change(&mut state.admissions);
        state.inflight.apply(&state.admissions, self.now_ms);
        state.admissions.pending.clear();
        if applied != sql_changed {
            return Err(diverged(format!(
                "{writer}: SQL changed {sql_changed}, state changed {applied}"
            )));
        }
        Ok(())
    }

    /// Run a state-deciding change as the continuation writers do, for tests
    /// that set the state up by hand.
    #[cfg(test)]
    pub(crate) fn decide_for_test(
        &mut self,
        change: impl FnOnce(&mut AdmissionState),
    ) -> RouteStateResult<()> {
        self.decide(change)
    }

    /// Decide a change on the state, then persist the writes it decided.
    fn decide<T>(&mut self, change: impl FnOnce(&mut AdmissionState) -> T) -> RouteStateResult<T> {
        let sql = self.sql;
        let state = self
            .state
            .as_deref_mut()
            .expect("decide needs a working state");
        let decided = change(&mut state.admissions);
        state.inflight.apply(&state.admissions, self.now_ms);
        for effect in std::mem::take(&mut state.admissions.pending) {
            match effect {
                admissions::Effect::Observed {
                    admission,
                    previous,
                    at,
                } => {
                    if !sql.set_admission_last_observed(&admission.0, &admission.1, previous, at)? {
                        return Err(diverged(format!(
                            "admission {admission:?} observation time differs from state"
                        )));
                    }
                }
                admissions::Effect::Admission { row, from } => {
                    if !sql.set_admission_lifecycle(&row, &from)? {
                        return Err(diverged(format!(
                            "admission {} was not {from} in SQL",
                            row.admission_id
                        )));
                    }
                    if from != "started" && row.state == "started" {
                        state.run_evidence.start_admission(
                            &mut state.dormant_run_evidence,
                            &row.principal,
                            &row.admission_id,
                            row.run_id.as_deref(),
                            &row.credential_id,
                        );
                    } else if matches!(row.state.as_str(), "released" | "finished") {
                        state.close_admission_evidence(
                            &row.principal,
                            &row.admission_id,
                            row.run_id.as_deref(),
                        );
                    }
                }
                admissions::Effect::LeaseEnded {
                    conversation,
                    pin_id,
                    pin_generation,
                    previous,
                    at,
                } => {
                    if !sql.set_affinity_lease_end(
                        &(
                            conversation.0.to_string(),
                            conversation.1.to_string(),
                            conversation.2.to_string(),
                        ),
                        (&pin_id, pin_generation),
                        previous,
                        at,
                    )? {
                        return Err(diverged(format!(
                            "affinity {conversation:?} is not pin {pin_id} generation \
                             {pin_generation} with lease {previous:?} in SQL"
                        )));
                    }
                }
                admissions::Effect::Unchanged { admission, from } => {
                    if sql.admission_in_states(&admission.0, &admission.1, &from)? {
                        return Err(diverged(format!(
                            "admission {} is {from:?} in SQL but not open so in state",
                            admission.1
                        )));
                    }
                }
                admissions::Effect::Offer {
                    selection,
                    used_at,
                    released_at,
                } => {
                    if !sql.settle_continuation_offer(
                        &selection.0,
                        &selection.1,
                        used_at,
                        released_at,
                    )? {
                        return Err(diverged(format!("offer {selection:?} is not open in SQL")));
                    }
                }
            }
        }
        Ok(decided)
    }

    pub(crate) fn insert_admission(&mut self, row: &AccountAdmissionRow) -> RouteStateResult<()> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::insert_admission");
        self.sql.insert_admission(row)?;
        let rowid = self.sql.last_insert_rowid();
        self.mirror(|state| state.insert_admission(row, rowid));
        if let Some(state) = self.state.as_deref_mut() {
            state.inflight.update(row, self.now_ms);
            if row.state == "started" {
                state.run_evidence.start_admission(
                    &mut state.dormant_run_evidence,
                    &row.principal,
                    &row.admission_id,
                    row.run_id.as_deref(),
                    &row.credential_id,
                );
            }
        }
        Ok(())
    }

    pub(crate) fn record_admission_probe_scope(
        &mut self,
        principal: &str,
        id: &str,
        size: u32,
        decision: Option<&str>,
    ) -> RouteStateResult<()> {
        #[cfg(test)]
        let _writer_entry = striatum_store::writer_entry_trace::enter(
            "account_command::record_admission_probe_scope",
        );
        if self
            .sql
            .record_admission_probe_scope(principal, id, size, decision)?
        {
            self.mirror(|state| state.set_probe_scope(principal, id, size, decision));
        }
        Ok(())
    }

    pub(crate) fn mark_admission_expired(
        &mut self,
        principal: &str,
        admission_id: &str,
    ) -> RouteStateResult<bool> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::mark_admission_expired");
        let changed = self.sql.mark_admission_expired(principal, admission_id)?;
        self.mirror_checked(changed, "mark_admission_expired", |state| {
            state.expire(principal, admission_id)
        })?;
        if changed {
            self.close_attached_renewals(principal, admission_id, self.now_ms)?;
        }
        Ok(changed)
    }

    pub(crate) fn extend_admission_deadlines(
        &mut self,
        principal: &str,
        id: &str,
        start: Option<i64>,
        lease: i64,
    ) -> RouteStateResult<()> {
        #[cfg(test)]
        let _writer_entry = striatum_store::writer_entry_trace::enter(
            "account_command::extend_admission_deadlines",
        );
        if !self
            .sql
            .extend_admission_deadlines(principal, id, start, lease)?
        {
            return Err(diverged(format!("renewal owner {id} is not live in SQL")));
        }
        if let Some(state) = self.state.as_deref_mut() {
            let row = state
                .admissions
                .extend_deadlines(principal, id, start, lease)
                .ok_or_else(|| diverged(format!("renewal owner {id} is not open in memory")))?;
            state.inflight.update(&row, self.now_ms);
        }
        Ok(())
    }

    fn close_attached_renewals(
        &mut self,
        principal: &str,
        owner: &str,
        at: i64,
    ) -> RouteStateResult<()> {
        let ids = self
            .admission_state()
            .map_or_else(Vec::new, |state| state.attached_renewals(principal, owner));
        for id in ids {
            let changed = self.sql.mark_admission_finished(principal, &id, at)?;
            self.mirror_checked(changed, "close_attached_renewal", |state| {
                state.finish(principal, &id, at)
            })?;
        }
        Ok(())
    }

    fn expire_renewal_owners(&mut self, now: i64) -> RouteStateResult<()> {
        let lapsed = self
            .admission_state()
            .map_or_else(Vec::new, |state| state.lapsed_renewal_owners(now));
        for (principal, owner) in lapsed {
            self.mark_admission_expired(&principal, &owner)?;
        }
        Ok(())
    }

    pub(crate) fn mark_admission_started(
        &mut self,
        principal: &str,
        admission_id: &str,
        run_id: Option<&str>,
        at: i64,
        late: bool,
    ) -> RouteStateResult<bool> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::mark_admission_started");
        self.start_admission(principal, admission_id, run_id, at, late, None)
    }

    pub(crate) fn start_admission(
        &mut self,
        principal: &str,
        admission_id: &str,
        run_id: Option<&str>,
        at: i64,
        late: bool,
        known: Option<&AccountAdmissionRow>,
    ) -> RouteStateResult<bool> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::start_admission");
        let closed;
        let terminal_start = if known.is_some() {
            known
        } else if self
            .admission_state()
            .is_some_and(|state| state.open_admission(principal, admission_id).is_none())
        {
            closed = self.admission(principal, admission_id)?;
            closed.as_ref()
        } else {
            None
        }
        .filter(|row| row.state == "finished" && row.run_id.is_none() && row.started_at.is_none());
        let changed = self
            .sql
            .mark_admission_started(principal, admission_id, run_id, at, late)?;
        self.mirror_checked(changed, "mark_admission_started", |state| {
            state.start(principal, admission_id, run_id, at, late)
        })?;
        if let Some(state) = self.state.as_deref_mut().filter(|_| changed) {
            if let Some(open) = state.admissions.open_admission(principal, admission_id) {
                state.run_evidence.start_admission(
                    &mut state.dormant_run_evidence,
                    principal,
                    admission_id,
                    run_id,
                    &open.row.credential_id,
                );
            }
        }
        if let Some(row) = terminal_start {
            self.mirror(|state| state.record_terminal_start(row));
        }
        Ok(changed)
    }

    pub(crate) fn observe_admission(
        &mut self,
        row: &AccountAdmissionRow,
        at: i64,
    ) -> RouteStateResult<()> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::observe_admission");
        self.visit_account(&row.provider, &row.account_id);
        if self.state.is_none() {
            return self.sql.observe_admission(row, at);
        }
        self.decide(|state| state.observe_admission(row, at))
    }

    /// Only open media rows can still be used to ask for a different key.
    pub(crate) fn record_media_contact(
        &mut self,
        principal: &str,
        id: &str,
    ) -> RouteStateResult<bool> {
        let Some(state) = self.admission_state() else {
            return Ok(false);
        };
        let Some(open) = state.open_admission(principal, id) else {
            return Ok(false);
        };
        let owner = striatum_store::attached_renewal_owner(&open.row.reply_json);
        let attached = owner.is_some();
        let id = owner.as_deref().unwrap_or(id);
        let Some(open) = state.open_admission(principal, id) else {
            return Ok(attached);
        };
        let previous = open.row.reply_json.as_str();
        let Some(reply) = crate::account_selection::media_admission::contact_reply(previous)?
        else {
            return Ok(attached);
        };
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::record_media_contact");
        if !self
            .sql
            .set_admission_reply(principal, id, previous, &reply)?
        {
            return Err(diverged(format!("admission {id} reply differs from state")));
        }
        self.mirror(|state| state.set_admission_reply(principal, id, reply));
        Ok(attached)
    }

    pub(crate) fn mark_admission_released(
        &mut self,
        principal: &str,
        admission_id: &str,
        at: i64,
    ) -> RouteStateResult<bool> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::mark_admission_released");
        let changed = self
            .sql
            .mark_admission_released(principal, admission_id, at)?;
        if changed {
            self.retain_closing_move_hold(principal, admission_id)?;
        }
        self.mirror_checked(changed, "mark_admission_released", |state| {
            state.release(principal, admission_id, at)
        })?;
        if let Some(state) = self.state.as_deref_mut().filter(|_| changed) {
            state.close_admission_evidence(principal, admission_id, None);
        }
        if changed {
            self.close_attached_renewals(principal, admission_id, at)?;
        }
        Ok(changed)
    }

    pub(crate) fn mark_admission_finished(
        &mut self,
        principal: &str,
        admission_id: &str,
        at: i64,
    ) -> RouteStateResult<bool> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::mark_admission_finished");
        let run = self.started_run(principal, admission_id);
        let changed = self
            .sql
            .mark_admission_finished(principal, admission_id, at)?;
        if changed {
            self.retain_closing_move_hold(principal, admission_id)?;
        }
        self.mirror_checked(changed, "mark_admission_finished", |state| {
            state.finish(principal, admission_id, at)
        })?;
        if let Some(state) = self.state.as_deref_mut().filter(|_| changed) {
            state.close_admission_evidence(principal, admission_id, run.as_deref());
        }
        if changed {
            self.close_attached_renewals(principal, admission_id, at)?;
        }
        Ok(changed)
    }

    fn started_run(&self, principal: &str, admission: &str) -> Option<String> {
        let open = self
            .admission_state()?
            .open_admission(principal, admission)?;
        open.row
            .run_id
            .clone()
            .filter(|_| open.row.state == "started")
    }

    /// A later step's finish also closes earlier steps, but is not evidence
    /// about how they served. Keep those changes limited to their lifecycle.
    /// `None` means the named admission did not transition.
    pub(crate) fn finish_run(
        &mut self,
        observer: &str,
        admission: &AccountAdmissionRow,
        reported_run: Option<&str>,
        now: i64,
    ) -> RouteStateResult<Option<bool>> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::finish_run");
        let principal = &admission.principal;
        if crate::account_selection::media_admission::has_provisional_pin(&admission.reply_json) {
            if !self.mark_admission_finished(observer, &admission.admission_id, now)? {
                return Ok(None);
            }
            // End the grant's own lease even off the current pin. If its pin
            // is current, other admissions on it may still be using affinity.
            let current_ended = self.end_lease_after_finish(admission, now)?;
            let grant_held_lease = admission.lease_valid_until > now
                && (admission.started_at.is_some()
                    || (admission.state == "reserved" && admission.admission_valid_until > now));
            return Ok(Some(grant_held_lease || current_ended));
        }
        let run = admission.run_id.as_deref();
        // Find the cutoff before the finish removes the named row from the open set.
        let earlier = match run {
            Some(run)
                if observer == principal
                    && reported_run.is_none_or(|reported| reported == run)
                    && matches!(admission.state.as_str(), "started" | "reserved" | "expired") =>
            {
                self.earlier_run_steps(principal, &admission.admission_id, run)?
            }
            _ => Vec::new(),
        };
        if !self.mark_admission_finished(observer, &admission.admission_id, now)? {
            return Ok(None);
        }
        let Some(run) = run else {
            return self.end_lease_after_finish(admission, now).map(Some);
        };
        // Close all of the earlier steps before testing for open admissions
        // on any shared pin, so a sibling cannot keep that pin's lease alive.
        for (step, _) in &earlier {
            self.mark_admission_finished(principal, &step.admission_id, now)?;
        }
        let lease_ended = self.end_lease_after_finish(admission, now)?;
        self.finish_continuations(principal, &admission.admission_id, run, now)?;
        for (step, cutoff) in &earlier {
            self.end_lease_after_finish(step, now)?;
            self.finish_continuations_before(
                principal,
                &step.admission_id,
                run,
                now,
                Some(*cutoff),
            )?;
        }
        Ok(Some(lease_ended))
    }

    fn earlier_run_steps(
        &self,
        principal: &str,
        admission_id: &str,
        run: &str,
    ) -> RouteStateResult<Vec<(AccountAdmissionRow, i64)>> {
        if let Some(state) = self.admission_state() {
            return Ok(state
                .open_admission(principal, admission_id)
                .map_or_else(Vec::new, |open| {
                    state.earlier_started_admissions(principal, run, open.rowid)
                }));
        }
        // Store copies opened without the live in-memory account state (what-if
        // and rehearsal tools) have no index, so read the open admissions from
        // the store; their rowids match the index's.
        let open = self.sql.load_admission_group()?.open;
        let Some(cutoff) = open
            .iter()
            .find(|open| open.row.principal == principal && open.row.admission_id == admission_id)
            .map(|open| open.rowid)
        else {
            return Ok(Vec::new());
        };
        Ok(open
            .into_iter()
            .filter(|open| {
                open.rowid < cutoff
                    && open.row.principal == principal
                    && open.row.state == "started"
                    && open.row.run_id.as_deref() == Some(run)
            })
            .map(|open| (open.row, cutoff))
            .collect())
    }

    pub(crate) fn put_affinity(
        &mut self,
        row: &AccountAffinityRow,
        expected: Option<(&str, u64)>,
    ) -> RouteStateResult<bool> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::put_affinity");
        self.visit_account(&row.provider, &row.account_id);
        let changed = self.sql.put_affinity(row, expected)?;
        self.mirror_checked(changed, "put_affinity", |state| {
            state.put_affinity(row, expected)
        })?;
        Ok(changed)
    }

    pub(crate) fn promote_grant_pin(
        &mut self,
        row: &AccountAffinityRow,
        baseline: Option<(&str, u64)>,
        grant: &striatum_store::AdmissionStateRow,
    ) -> RouteStateResult<bool> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::promote_grant_pin");
        let changed = self.put_affinity(row, baseline)?;
        if changed {
            self.mirror(|state| state.seed_promoted_pin(grant));
        }
        Ok(changed)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn touch_affinity(
        &mut self,
        principal: &str,
        conversation_hash: &str,
        provider: &str,
        expected: (&str, u64),
        last_used_at: i64,
        expires_at: i64,
        lease_valid_until: Option<i64>,
    ) -> RouteStateResult<bool> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::touch_affinity");
        let changed = self.sql.touch_affinity(
            principal,
            conversation_hash,
            provider,
            expected,
            last_used_at,
            expires_at,
            lease_valid_until,
        )?;
        self.mirror_checked(changed, "touch_affinity", |state| {
            state.touch_affinity(
                principal,
                conversation_hash,
                provider,
                expected,
                last_used_at,
                expires_at,
                lease_valid_until,
            )
        })?;
        Ok(changed)
    }

    pub(crate) fn end_lease(&mut self, pin_id: &str, at: i64) -> RouteStateResult<bool> {
        #[cfg(test)]
        let _writer_entry = striatum_store::writer_entry_trace::enter("account_command::end_lease");
        let changed = self.sql.end_lease(pin_id, at)?;
        self.mirror_checked(changed, "end_lease", |state| state.end_lease(pin_id, at))?;
        Ok(changed)
    }

    pub(crate) fn end_lease_after_finish(
        &mut self,
        admission: &AccountAdmissionRow,
        at: i64,
    ) -> RouteStateResult<bool> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::end_lease_after_finish");
        let pin = &admission.pin_id;
        let generation = admission.pin_generation;
        let remaining = match self.admission_state() {
            Some(state) => state.pin_has_open_admissions(pin, generation),
            None => self.sql.pin_has_open_admissions(pin, generation)?,
        };
        if remaining {
            return Ok(false);
        }
        self.end_lease(pin, at)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_continuation<'r>(
        &mut self,
        principal: &str,
        selection: &str,
        record: impl Into<ContinuationRecord<'r>>,
        run: &str,
        admission: &str,
        previous: &str,
        offer: Option<(&str, &str, i64)>,
    ) -> RouteStateResult<()> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::record_continuation");
        let record = record.into();
        let (saved, marker) = match &record {
            ContinuationRecord::Plain(saved) => (*saved, None),
            ContinuationRecord::Billing { record, marker } => (*record, Some(*marker)),
        };
        let card = if saved.answer_json.contains("\"card_id\"") {
            crate::routing_v1::budget::recorded_card_replay(
                (principal.to_owned(), admission.to_owned()),
                saved,
            )?
        } else {
            None
        };
        let exhausted_account = self.sql.record_continuation(
            principal, selection, record, run, admission, previous, offer,
        )?;
        if let Some(key) = card {
            self.note_card_replay(principal, selection, key);
        }
        let rowid = self.sql.last_insert_rowid();
        let source = if offer.is_some() && self.state.is_some() {
            let state = self.admission_state().expect("checked above");
            let left = state
                .chains
                .get(&(principal.into(), admission.to_owned()))
                .and_then(|chain| chain.runs.get(run))
                .and_then(|rows| rows.values().find(|row| row.decision_id == previous))
                .map(|row| row.reservation_id.clone())
                .unwrap_or_else(|| admission.to_owned());
            if state.open_admission(principal, &left).is_none() {
                // Real continuation requests require an open source. Keep the
                // low-level writer coherent for old or synthetic closed sources,
                // but make an unexpected production lookup visible.
                tracing::warn!(%principal, admission_id = %left, "continuation source is not open; using keyed admission lookup");
                CONTINUATION_SOURCE_READS.fetch_add(1, Ordering::Relaxed);
            }
            self.admission(principal, &left)?
                .map(|row| striatum_store::ContinuationSourceRow {
                    principal: principal.to_owned(),
                    selection_id: selection.to_owned(),
                    run_id: run.to_owned(),
                    left_admission_id: left,
                    provider: row.provider,
                    account_id: row.account_id,
                    used_at_ms: None,
                })
        } else {
            None
        };
        self.mirror(|state| {
            state.record_continuation(principal, selection, run, admission, previous, offer, rowid)
        });
        if let (Some(state), Some(marker), Some(account)) = (
            self.state.as_deref_mut(),
            marker,
            exhausted_account.as_deref(),
        ) {
            state
                .run_evidence
                .record_billing(principal, run, admission, selection, account, marker);
            state
                .dormant_run_evidence
                .supersede(principal, run, admission, marker);
        }
        if let (Some(state), Some(source)) = (self.state.as_deref_mut(), source) {
            state.inflight.cache_source(source);
        }
        Ok(())
    }

    pub(crate) fn release_expired_continuations(&mut self, now: i64) -> RouteStateResult<()> {
        #[cfg(test)]
        let _writer_entry = striatum_store::writer_entry_trace::enter(
            "account_command::release_expired_continuations",
        );
        if self.state.is_none() {
            return self.sql.release_expired_continuations(now);
        }
        self.decide(|state| state.release_expired_continuations(now))
    }

    pub(crate) fn use_continuation(&mut self, decision: &str, now: i64) -> RouteStateResult<()> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::use_continuation");
        // Report delivery runs directly on the store writer. Evaluate windows
        // at the report's received time, just as the durable start does, rather
        // than sampling another clock after the report has waited in the queue.
        self.now_ms = now;
        if self.state.is_none() {
            return self.sql.use_continuation(decision, now);
        }
        self.decide(|state| state.use_continuation(decision, now))
    }

    pub(crate) fn use_observed_continuation(
        &mut self,
        principal: &str,
        admission: &str,
        run: &str,
        account: &str,
        credential: Option<&str>,
        now: i64,
    ) -> RouteStateResult<bool> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::use_observed_continuation");
        let Some(state) = self.admission_state() else {
            return self
                .sql
                .use_observed_continuation(principal, admission, run, account, credential, now);
        };
        let Some(decision) =
            state.observed_continuation(principal, admission, run, account, credential, now)
        else {
            return Ok(false);
        };
        self.decide(|state| state.use_continuation(&decision, now))?;
        Ok(true)
    }

    pub(crate) fn finish_continuations(
        &mut self,
        principal: &str,
        admission: &str,
        run: &str,
        now: i64,
    ) -> RouteStateResult<()> {
        self.finish_continuations_before(principal, admission, run, now, None)
    }

    fn finish_continuations_before(
        &mut self,
        principal: &str,
        admission: &str,
        run: &str,
        now: i64,
        before_rowid: Option<i64>,
    ) -> RouteStateResult<()> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::finish_continuations");
        if self.state.is_none() {
            return self
                .sql
                .finish_continuations(principal, admission, run, now, before_rowid);
        }
        self.decide(|state| {
            state.finish_continuations(principal, admission, run, now, before_rowid)
        })
    }

    /// The working state supplies the probe authorizations' owners and
    /// decides which name expired unstarted admissions; SQL releases those
    /// probes and expires the admissions.
    pub(crate) fn release_expired_admission_probes(&mut self, now: i64) -> RouteStateResult<()> {
        #[cfg(test)]
        let _writer_entry = striatum_store::writer_entry_trace::enter(
            "account_command::release_expired_admission_probes",
        );
        let Some(state) = self.admission_state() else {
            self.sql.release_expired_admission_probes(now)?;
            return Ok(());
        };
        let owners = self.probe_authorization_owners()?;
        let expired = state.expired_probe_admissions(owners.iter().map(String::as_str), now);
        let chosen: Vec<(String, String)> = expired
            .iter()
            .map(|(principal, admission, _)| (principal.clone(), admission.clone()))
            .collect();
        let released = self.sql.release_admission_probes(expired, now)?;
        // The state chose only admissions it holds as unstarted; SQL must have
        // released every one of them, and expired exactly those the state
        // holds as reserved.
        if released.released != chosen.len() {
            return Err(diverged(format!(
                "release_expired_admission_probes: state chose {} unstarted admissions, \
                 SQL released {}",
                chosen.len(),
                released.released
            )));
        }
        for (principal, admission) in &chosen {
            let sql_expired = released
                .expired
                .iter()
                .any(|(p, a)| p == principal && a == admission);
            self.mirror_checked(sql_expired, "release_expired_admission_probes", |state| {
                state.expire(principal, admission)
            })?;
            if sql_expired {
                self.close_attached_renewals(principal, admission, now)?;
            }
        }
        Ok(())
    }

    /// Release at `now`, inside this command and before it decides, what
    /// the readers' `AccountState::as_of` view already shows released:
    /// expired unstarted admissions' probes, then expired continuation
    /// offers. Every command that claims a probe or uses a continuation
    /// calls this first. A command without a working state (a projection)
    /// releases nothing here; it writes nothing when nothing expired.
    pub(crate) fn release_expired(&mut self, now: i64) -> RouteStateResult<()> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::release_expired");
        let Some(state) = self.state.as_deref() else {
            return Ok(());
        };
        let probes = !state.expired_probe_admissions(now).is_empty();
        let offers = state.admissions.has_expired_offers(now);
        let retire_rate_limits = state.blocks.has_expired_rate_limit(now);
        if probes {
            self.release_expired_admission_probes(now)?;
        }
        self.expire_renewal_owners(self.now_ms)?;
        if offers {
            self.release_expired_continuations(now)?;
        }
        if retire_rate_limits {
            self.sql.sync_fence_rechecks(now)?;
        }
        Ok(())
    }

    pub(crate) fn pull_back_future_times(
        &mut self,
        now_ms: i64,
    ) -> RouteStateResult<Option<striatum_store::FutureTimes>> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::pull_back_future_times");
        self.sql.pull_back_future_times(now_ms)
    }

    pub(crate) fn tick(&mut self, now_ms: i64) -> RouteStateResult<()> {
        #[cfg(test)]
        let _writer_entry = striatum_store::writer_entry_trace::enter("account_command::tick");
        // A cheap check that the block state still matches SQL; a mismatch
        // reloads the state and runs the tick again.
        self.sql.reconcile_block_state()?;
        self.release_expired_admission_probes(now_ms)?;
        self.expire_renewal_owners(now_ms)?;
        self.release_expired_continuations(now_ms)?;
        if let Some(state) = self.state.as_deref_mut() {
            state.inflight.expire_lapsed(now_ms);
        }
        self.sql.sync_fence_rechecks(now_ms)
    }

    pub(crate) fn lapse_runner_grants(
        &mut self,
        now: i64,
    ) -> RouteStateResult<Vec<crate::routing_v1::budget::LapsedGrant>> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::lapse_runner_grants");
        let Some(state) = self.admission_state() else {
            return Ok(Vec::new());
        };
        let unused = state.expired_runner_grants(now);
        let mut returns = Vec::new();
        for row in unused {
            if self.mark_admission_released(&row.principal, &row.admission_id, now)? {
                if let Some(hold) =
                    crate::routing_v1::budget::placed_hold(&row.request_mode, &row.reply_json)
                {
                    returns.push(crate::routing_v1::budget::LapsedGrant {
                        key: (row.principal, row.admission_id),
                        hold,
                    });
                }
            }
        }
        Ok(returns)
    }
    #[cfg(test)]
    pub(crate) fn prune_account_admissions(
        &mut self,
        before: i64,
        limit: usize,
        now_ms: i64,
    ) -> RouteStateResult<usize> {
        let deleted = self
            .sql
            .prune_account_admissions_returning(before, limit, now_ms)?;
        self.apply_pruned_admissions(deleted)
    }

    pub(crate) fn delete_account_admissions(
        &mut self,
        before: i64,
        keys: &[i64],
        now_ms: i64,
    ) -> RouteStateResult<usize> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::delete_account_admissions");
        let deleted = self
            .sql
            .delete_account_admissions_returning(before, keys, now_ms)?;
        self.apply_pruned_admissions(deleted)
    }

    fn apply_pruned_admissions(
        &mut self,
        deleted: Vec<striatum_store::PrunedAdmission>,
    ) -> RouteStateResult<usize> {
        if self.state.is_some() && !deleted.is_empty() {
            let closing: std::collections::HashSet<_> = deleted
                .iter()
                .map(|row| (row.principal.as_str(), row.admission_id.as_str()))
                .collect();
            for row in &deleted {
                self.retain_move_hold(&row.principal, &row.admission_id, |p, id| {
                    closing.contains(&(p, id))
                })?;
            }
        }
        for row in &deleted {
            self.close_attached_renewals(&row.principal, &row.admission_id, self.now_ms)?;
        }
        let mut pruned_runs = BTreeSet::new();
        if let Some(state) = self.state.as_deref_mut() {
            for row in &deleted {
                state.inflight.remove(
                    &row.provider,
                    &row.account_id,
                    &(row.principal.as_str().into(), row.admission_id.clone()),
                    self.now_ms,
                );
                if let Some(run) = state
                    .admissions
                    .open_admission(&row.principal, &row.admission_id)
                    .filter(|open| open.row.state == "started")
                    .and_then(|open| open.row.run_id.as_ref())
                {
                    pruned_runs.insert((row.principal.as_str(), run.clone()));
                }
            }
            state
                .run_evidence
                .prune_admissions(&mut state.dormant_run_evidence, &deleted);
        }
        let sql = self.sql;
        if let Some(state) = self.admissions() {
            for (conversation, (global, current)) in state.prune_admissions(&deleted) {
                let hash = conversation.1.to_string();
                let latest = if global {
                    MAINTENANCE_READS.fetch_add(1, Ordering::Relaxed);
                    sql.latest_admission_for_conversation(
                        &conversation.0,
                        &hash,
                        &conversation.2,
                        None,
                    )?
                } else {
                    None
                };
                if current {
                    let affinity = state
                        .affinity(&conversation.0, &hash, &conversation.2)
                        .expect("a current-pin entry has an affinity");
                    let pin = (affinity.pin_id.as_str(), affinity.pin_generation);
                    let on_pin = match latest.as_ref() {
                        Some(row) if (row.pin_id.as_str(), row.pin_generation) == pin => {
                            Some(row.clone())
                        }
                        None if global => None,
                        _ => {
                            MAINTENANCE_READS.fetch_add(1, Ordering::Relaxed);
                            sql.latest_admission_for_conversation(
                                &conversation.0,
                                &hash,
                                &conversation.2,
                                Some(pin),
                            )?
                        }
                    };
                    state.set_latest(conversation.clone(), on_pin, true);
                }
                if global {
                    state.set_latest(conversation, latest, false);
                }
            }
            state.pending.clear();
        }
        if let Some(state) = self.state.as_deref_mut() {
            for (principal, run) in pruned_runs {
                if !state.admissions.run_has_started(principal, &run) {
                    state
                        .run_evidence
                        .close_run(&mut state.dormant_run_evidence, principal, &run);
                }
            }
        }
        Ok(deleted.len())
    }

    pub(crate) fn prune_account_affinities(
        &mut self,
        keys: &[striatum_store::AffinityRetentionKey],
        before: i64,
        lease_before: i64,
    ) -> RouteStateResult<AffinityRetentionBatch> {
        #[cfg(test)]
        let _writer_entry =
            striatum_store::writer_entry_trace::enter("account_command::prune_account_affinities");
        let (batch, deleted) =
            self.sql
                .delete_account_affinities_returning(keys, before, lease_before)?;
        if let Some(state) = self.admissions() {
            let deleted: Vec<_> = deleted
                .into_iter()
                .map(|(p, h, v)| (p.into(), h.into(), v.into()))
                .collect();
            state.prune_affinities(&deleted);
            state.pending.clear();
        }
        Ok(batch)
    }

    pub(crate) fn delete_account_continuations(
        &mut self,
        before: i64,
        keys: &[i64],
    ) -> RouteStateResult<usize> {
        #[cfg(test)]
        let _writer_entry = striatum_store::writer_entry_trace::enter(
            "account_command::delete_account_continuations",
        );
        let deleted = self
            .sql
            .delete_account_continuations_returning(before, keys)?;
        self.apply_pruned_continuations(deleted)
    }

    pub(crate) fn prune_account_observations(
        &mut self,
        before: i64,
        limit: usize,
    ) -> RouteStateResult<usize> {
        #[cfg(test)]
        let _writer_entry = striatum_store::writer_entry_trace::enter(
            "account_command::prune_account_observations",
        );
        let deleted = self
            .sql
            .prune_account_observations_returning(before, limit)?;
        if let Some(state) = self.state.as_deref_mut() {
            for id in &deleted {
                state.run_evidence.remove_observation(id);
                state.dormant_run_evidence.remove_observation(id);
            }
        }
        Ok(deleted.len())
    }

    /// The unkeyed reference form of continuation retention, applied to the
    /// module's state the same way as the keyed production path.
    #[cfg(test)]
    pub(crate) fn prune_account_continuations(
        &mut self,
        before: i64,
        limit: usize,
    ) -> RouteStateResult<usize> {
        let deleted = self
            .sql
            .prune_account_continuations_returning(before, limit)?;
        self.apply_pruned_continuations(deleted)
    }

    fn apply_pruned_continuations(
        &mut self,
        deleted: Vec<striatum_store::PrunedContinuation>,
    ) -> RouteStateResult<usize> {
        let sql = self.sql;
        let last_replays = if let Some(state) = self.state.as_deref_mut() {
            state.inflight.prune_continuations(&deleted);
            state
                .run_evidence
                .prune_continuations_with_dormant(&mut state.dormant_run_evidence, &deleted);
            Arc::make_mut(&mut state.approval_replays).prune(&deleted)
        } else {
            Vec::new()
        };
        self.prune_card_replays(last_replays)?;
        if let Some(state) = self.admissions() {
            for original in state.prune_continuations(&deleted) {
                MAINTENANCE_READS.fetch_add(1, Ordering::Relaxed);
                let latest = sql.latest_used_continuation_row(&original.0, &original.1)?;
                state.set_latest_used(&original, latest);
            }
            state.pending.clear();
        }
        Ok(deleted.len())
    }
}

impl Drop for AccountCommand<'_> {
    fn drop(&mut self) {
        if let Some(state) = self.state.as_deref_mut() {
            state.admissions.settle();
            for (provider, account) in self.visited_accounts.get_mut().iter() {
                state.inflight.touch(provider, account, self.now_ms);
            }
        }
    }
}

/// Make sure the state is loaded and published. If an earlier load failed and
/// nothing has been published yet, load again: a failed load must leave the
/// module serving (and retrying), not exiting into a restart loop.
pub(crate) fn initialize(store: &SqliteRouteStateStore) -> RouteStateResult<()> {
    let Some(bridge) = store.account_state_bridge() else {
        return store.install_account_state_bridge(Arc::new(StateOwner::default()));
    };
    // Counted before reading: a reader that waited on a retry another
    // caller started shares that retry's answer instead of loading again.
    let arrived = store.account_state_retry_count();
    match bridge.snapshot() {
        Ok(_) => Ok(()),
        // The first load is still running: answer that. A retry would
        // queue a second load behind it and wait for both without a bound.
        Err(error) if error.kind == StoreErrorKind::Loading => Err(error),
        Err(_) => {
            store.retry_account_state_load_after(arrived)?;
            bridge.snapshot().map(|_| ())
        }
    }
}

#[cfg(test)]
pub(crate) fn initialize_at(store: &SqliteRouteStateStore, now_ms: i64) -> RouteStateResult<()> {
    initialize_counted_at(store, now_ms).map(|_| ())
}

#[cfg(test)]
pub(crate) fn initialize_counted_at(
    store: &SqliteRouteStateStore,
    now_ms: i64,
) -> RouteStateResult<Arc<std::sync::atomic::AtomicU64>> {
    // The loader runs on the writer thread, where a test's thread-local clock
    // is not installed. Pin its clock before starting that thread's load.
    let loads = Arc::new(std::sync::atomic::AtomicU64::new(0));
    store.install_account_state_bridge(Arc::new(StateOwner {
        load_now_ms: Some(now_ms),
        loads: loads.clone(),
        ..StateOwner::default()
    }))?;
    Ok(loads)
}

#[cfg(test)]
pub(crate) fn report_inflight_expiry_cost_for_test(
    store: &SqliteRouteStateStore,
    now: i64,
    iterations: usize,
) {
    snapshot(store)
        .unwrap()
        .inflight
        .report_expiry_cost(now, iterations);
}

/// The published block and admission state must equal a fresh load of the
/// store's rows; `step` names the point a failing test reached.
#[cfg(test)]
pub(crate) fn assert_published_equals_fresh_load(store: &SqliteRouteStateStore, step: &str) {
    let published = snapshot(store).unwrap();
    let loaded = store.account_transaction(AccountState::load).unwrap();
    assert_eq!(loaded.blocks, published.blocks, "{step}: block state");
    assert_eq!(
        loaded.admissions, published.admissions,
        "{step}: admission state"
    );
}

/// After a request mix: the published admission state must equal a fresh
/// load of the rows that mix wrote. Prints its index sizes, the cost of a
/// writer fork of it, and the load time.
#[cfg(test)]
pub(crate) fn report_admission_state(store: &SqliteRouteStateStore) {
    let published = snapshot(store).unwrap();
    let loaded = store.account_transaction(AccountState::load).unwrap();
    assert_eq!(
        loaded.admissions, published.admissions,
        "the request mix left the admission state unequal to a fresh load"
    );
    assert_eq!(
        loaded.blocks, published.blocks,
        "the request mix left the block state unequal to a fresh load"
    );
    assert_eq!(
        store.block_writes_outside_command(),
        0,
        "the request mix wrote block tables outside an account command: {:?}",
        store.block_tables_written_outside_command()
    );
    // The route-state snapshot answers from the state as from SQL, for
    // requests an hour either side of now against clocks evaluated at each of
    // those times.
    let wall = crate::now_ms() as i64;
    let times = [wall - 3_600_000, wall, wall + 3_600_000];
    for now in times {
        for recheck in times {
            let sql = store
                .build_snapshot_at_for_test(now as f64, recheck)
                .unwrap();
            assert_eq!(
                published
                    .blocks
                    .route_state_snapshot(now as f64, recheck)
                    .unwrap(),
                sql,
                "route-state snapshot at {now} with clocks at {recheck}"
            );
        }
    }
    let state = &published.admissions;
    let demand_entries: usize = state.demand.iter().map(|(_, rows)| rows.len()).sum();
    let start = std::time::Instant::now();
    for _ in 0..10_000 {
        std::hint::black_box(published.fork());
    }
    let fork_ns = start.elapsed().as_nanos() / 10_000;
    let start = std::time::Instant::now();
    for _ in 0..10 {
        std::hint::black_box(store.account_transaction(AccountState::load).unwrap());
    }
    println!(
        "account_state admissions: open={} demand_accounts={} demand_entries={demand_entries} \
         latest={} affinity={} pin_started={} started_pins={} offers={} chains={} \
         fork_ns/op={fork_ns} load_us/op={} keyed_exception_reads={} maintenance_reads={}",
        state.open.len(),
        state.demand.len(),
        state.latest.len(),
        state.affinity.len(),
        state.pin_started.len(),
        state.started_by_pin.len(),
        state.offers.len(),
        state.chains.len(),
        start.elapsed().as_micros() / 10,
        striatum_store::keyed_exception_reads(),
        maintenance_reads(),
    );
    println!(
        "account_state blocks: {} block_read_backs={} block_writes_outside_command={}",
        published
            .blocks
            .table_sizes()
            .iter()
            .map(|(table, rows)| format!("{table}={rows}"))
            .collect::<Vec<_>>()
            .join(" "),
        striatum_store::block_read_backs(),
        store.block_writes_outside_command(),
    );
}

#[cfg(test)]
mod admission_tests;
#[cfg(all(test, feature = "heap-measure"))]
mod compact_cpu_tests;
#[cfg(test)]
mod run_evidence_tests;
#[cfg(test)]
pub(crate) use admission_tests::pinned_admission_for_route;
#[cfg(test)]
mod inflight_tests;
#[cfg(all(test, feature = "heap-measure"))]
mod memory_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod waiters_tests;
