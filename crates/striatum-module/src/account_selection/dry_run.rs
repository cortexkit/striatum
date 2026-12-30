//! Sweep-private account evidence. The published snapshot supplies the initial
//! state; repairs change only this copy and survive the preview's later
//! evaluations at other demand levels (IQ, the request's reasoning-demand
//! score) and the eligibility checks for later panel seats.

use super::*;
use crate::account_state::{AccountState, Published};
use crate::storage_answers::StoreFailure;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use striatum_store::DryRunRepair;

pub(crate) struct Sweep {
    pub(crate) initial: Arc<AccountState>,
    /// Shared until a repair changes it, so that evaluations which left it as
    /// it was can be recognised by the pointer.
    state: Mutex<Arc<AccountState>>,
    /// Account answers that the tasks evaluated on this copy share.
    pub(super) shared: Option<Arc<shared_answers::SharedAnswers>>,
    /// Set once this copy holds limits that nobody reported.
    assumed: AtomicBool,
    /// Pin trials can observe a block but cannot take its recovery probe.
    pub(super) holds_due_probes: bool,
    #[cfg(test)]
    pub(super) oracle: Option<Arc<SqliteRouteStateStore>>,
}

impl Sweep {
    pub(crate) fn capture(store: &SqliteRouteStateStore) -> RouteStateResult<Self> {
        let sweep = Self::capture_preview(store)?;
        #[cfg(test)]
        if std::env::var_os("STRIATUM_SWEEP_SQL_ORACLE").is_some() {
            return Ok(Self {
                oracle: Some(Arc::new(
                    store.private_account_copy_for_test(crate::account_selection::now_ms())?,
                )),
                ..sweep
            });
        }
        Ok(sweep)
    }

    pub(super) fn capture_preview(store: &SqliteRouteStateStore) -> RouteStateResult<Self> {
        let initial = crate::account_state::snapshot(store)?;
        Ok(Self {
            state: Mutex::new(Arc::clone(&initial)),
            shared: None,
            initial,
            assumed: AtomicBool::new(false),
            holds_due_probes: false,
            #[cfg(test)]
            oracle: None,
        })
    }

    pub(crate) fn capture_for_pin_trials(
        store: &SqliteRouteStateStore,
        now: i64,
        quota: Arc<AccountQuotaState>,
        credentials: &crate::SharedBrocaCredentials,
    ) -> RouteStateResult<Self> {
        let mut initial = crate::account_state::captured_snapshot(store)?;
        #[cfg(test)]
        crate::routing_v1::pin_search_trace::count(
            crate::routing_v1::pin_search_trace::Event::Sweep,
        );
        if initial.blocks.has_future_times(now) {
            Arc::make_mut(&mut initial)
                .blocks
                .pull_back_future_times(now)?;
        }
        let initial = initial.as_of(now);
        Ok(Self {
            state: Mutex::new(initial.clone()),
            initial,
            shared: None,
            assumed: AtomicBool::new(false),
            holds_due_probes: true,
            #[cfg(test)]
            oracle: None,
        }
        .sharing_answers_at(now, quota, credentials))
    }

    /// Let the tasks evaluated on this copy and its forks share the account
    /// answers they have in common. All of them then see one moment: the quota
    /// readings and the clock of the first.
    pub(crate) fn sharing_answers(mut self) -> Self {
        self.shared = Some(Default::default());
        self
    }

    /// Each page request gets its own memoized answers, but both sides of the
    /// comparison judge the accounts at the instant the page was captured.
    pub(crate) fn sharing_answers_at(
        mut self,
        now: i64,
        quota: Arc<AccountQuotaState>,
        credentials: &crate::SharedBrocaCredentials,
    ) -> Self {
        // The page evaluates against a private credential view. Its probe
        // reservations belong to the live view that supplied the snapshot.
        let probes = probe_reservations::held(&Arc::downgrade(credentials), now);
        self.shared = Some(Arc::new(shared_answers::SharedAnswers::captured(
            now, quota, probes,
        )));
        self
    }

    pub(crate) fn fork_with_fresh_answers(&self) -> Self {
        let mut copy = self.fork();
        copy.shared = self.shared.as_ref().map(|shared| Arc::new(shared.fresh()));
        copy
    }

    /// Whether evaluations on this copy see one moment and share their answers.
    pub(crate) fn shares_answers(&self) -> bool {
        #[cfg(test)]
        if self.oracle.is_some() {
            return false;
        }
        self.shared.is_some()
    }

    pub(crate) fn time(&self, fallback: i64) -> i64 {
        self.shared
            .as_ref()
            .map_or(fallback, |shared| shared.now_ms(fallback))
    }

    /// Another private copy at this copy's present state.
    pub(crate) fn fork(&self) -> Self {
        Self {
            initial: self.initial.clone(),
            state: Mutex::new(self.state.lock().unwrap().clone()),
            shared: self.shared.clone(),
            assumed: AtomicBool::new(self.assumes_limits()),
            holds_due_probes: self.holds_due_probes,
            #[cfg(test)]
            oracle: self.oracle.clone(),
        }
    }

    /// Whether this copy differs from the published state on purpose, so that
    /// every check has to read it instead.
    pub(crate) fn assumes_limits(&self) -> bool {
        self.assumed.load(Ordering::Relaxed)
    }

    /// This copy's present state.
    pub(crate) fn state(&self) -> Arc<AccountState> {
        Arc::clone(&self.state.lock().unwrap())
    }

    /// Replace this copy's state by one that an equal copy reached.
    pub(crate) fn adopt(&self, state: Arc<AccountState>) {
        *self.state.lock().unwrap() = state;
    }

    fn change<T>(&self, change: impl FnOnce(&mut striatum_store::BlockState) -> T) -> T {
        change(&mut Arc::make_mut(&mut self.state.lock().unwrap()).blocks)
    }

    /// Block every account that could serve one of `providers` now, with the
    /// record a confirmed usage limit leaves. An account that is already blocked
    /// keeps its own record and reset, so a provider that is really out of
    /// quota is judged as it is. The assumed limits name no reset, because
    /// nothing reported one.
    pub(crate) fn exhaust(
        &self,
        store: &SqliteRouteStateStore,
        credentials: &crate::broca_credentials::SharedBrocaCredentials,
        config: &Arc<crate::config_overrides::LiveConfig>,
        catalog: &striatum_store::CatalogFactsSnapshot,
        providers: &BTreeSet<String>,
    ) -> Result<(), StoreFailure> {
        self.assumed.store(true, Ordering::Relaxed);
        // On a shared clock, so the limits aren't in the future of later readers.
        let now = crate::account_selection::now_ms();
        let now = self
            .shared
            .as_ref()
            .map_or(now, |shared| shared.now_ms(now));
        let context = ClassContext::read_for_sweep(
            store,
            credentials,
            config.clone(),
            crate::ACCOUNT_QUOTA.get(),
            catalog,
            now,
            Some(self),
        )?;
        let mut accounts = BTreeSet::new();
        for fact in context.facts() {
            if !providers.contains(&fact.provider_id) {
                continue;
            }
            for priced in [false, true] {
                accounts.extend(
                    context
                        .select_eligible_accounts(&fact.provider_id, &fact.model_id, priced)
                        .into_iter()
                        .map(|account| (fact.provider_id.clone(), account)),
                );
            }
        }
        for (provider, account_id) in accounts {
            let fence = Fence {
                account_id: account_id.clone(),
                pool: None,
                recovery_set: Vec::new(),
                observed_at_ms: now,
                reset: ResetTime::Missing,
                retry_hint_ms: None,
                source: striatum_core::accounts::ConfirmationSource::BrocaAccountLimit,
            };
            let evidence = striatum_store::AccountFenceRow {
                fence_id: serde_json::json!(["assumed-exhaustion", provider, account_id])
                    .to_string(),
                provider,
                account_id,
                scope_json: "null".into(),
                fence_json: serde_json::to_string(&fence)?,
                source: "assumed".into(),
                observed_at: now,
                principal: "routing".into(),
                admission_id: None,
                observation_id: None,
                created_at: now,
                cleared_at: None,
                cleared_reason: None,
            };
            self.repair(
                DryRunRepair::InsertFence(striatum_store::AccountPoolFenceRow {
                    evidence,
                    pool_key: None,
                    recovery_set: Vec::new(),
                }),
                now,
            )?;
        }
        Ok(())
    }

    pub(crate) fn published(&self) -> Published<'_> {
        #[cfg(test)]
        if let Some(oracle) = &self.oracle {
            return Published::Sql(oracle);
        }
        Published::State {
            state: self.state(),
            now_ms: self.time(crate::account_selection::now_ms()),
        }
    }

    /// The route-state snapshot this sweep judges every evaluation against:
    /// the captured route rows with their measurements (pressure, latency,
    /// success, last error) as captured, and this copy's block overlay. A
    /// route-state write committed during the sweep changes neither, so
    /// every demand level (IQ) and every panel seat of one preview is judged
    /// against one state.
    pub(crate) fn route_snapshot(
        &self,
        now: f64,
    ) -> RouteStateResult<striatum_core::model_router::ModelRouteStateSnapshot> {
        // Probe clocks are evaluated at the wall clock, as the live
        // route-state snapshot evaluates them.
        self.state
            .lock()
            .unwrap()
            .blocks
            .route_state_snapshot(now, self.time(crate::account_selection::now_ms()))
    }

    /// Release this copy's expired admission probes and continuation offers
    /// at `now`, exactly as a live reader's view (`AccountState::as_of`) and
    /// the writer's commands release them: probe clocks reopened one
    /// generation on as of the admission's deadline, offers stamped at
    /// theirs.
    pub(super) fn expire(&self, now: i64) {
        let mut state = self.state.lock().unwrap();
        *state = Arc::clone(&state).as_of(now);
    }

    pub(super) fn listing(
        &self,
        credentials: &crate::broca_credentials::SharedBrocaCredentials,
        now: i64,
    ) -> Result<Vec<striatum_core::route_state_store::CredentialEntitlementFence>, StoreFailure>
    {
        let credentials = credentials.lock()?.snapshot();
        self.listing_snapshot(&credentials, now)
    }

    pub(super) fn listing_snapshot(
        &self,
        credentials: &crate::broca_credentials::BrocaCredentials,
        now: i64,
    ) -> Result<Vec<striatum_core::route_state_store::CredentialEntitlementFence>, StoreFailure>
    {
        use crate::broca_credentials::ListingLookup;
        let mut state = self.state.lock().unwrap();
        let state = Arc::make_mut(&mut state);
        let mut live = Vec::new();
        let mut changes = Vec::new();
        for mut fence in state.blocks.entitlement_fences() {
            let signed_out = fence.code == striatum_core::route_state_store::SIGNED_OUT_FENCE_CODE;
            let lookup = if signed_out {
                credentials.signed_out_fingerprint(&fence.credential_id)
            } else {
                credentials.refusal_fingerprint(&fence.credential_id)
            };
            let current = match lookup {
                ListingLookup::Unknown => {
                    live.push(fence);
                    continue;
                }
                ListingLookup::Absent => None,
                ListingLookup::Listed(fp) => Some(fp),
            };
            let inactive = signed_out
                && credentials
                    .listed_credentials()
                    .iter()
                    .any(|row| row.id == fence.credential_id && row.state != "active");
            let keep = inactive
                || match (&fence.listing_fingerprint, &current) {
                    (Some(old), Some(new)) => {
                        old == new || crate::credential_fences::is_earlier_fingerprint(old, new)
                    }
                    (None, Some(_)) => true,
                    _ => false,
                };
            if !keep {
                let prefix = crate::credential_fences::quota_hold_prefix(&fence);
                for hold in state.blocks.active_pool_fences(&fence.provider_id)? {
                    if hold.evidence.fence_id.starts_with(&prefix) {
                        state.blocks.dry_run_repair(
                            DryRunRepair::ClearFence(
                                hold.evidence.fence_id,
                                "vault_listing_changed".into(),
                            ),
                            now,
                        )?;
                    }
                }
            }
            changes.push((
                fence.provider_id.clone(),
                fence.credential_id.clone(),
                keep.then(|| current.clone()).flatten(),
            ));
            if keep {
                fence.listing_fingerprint = current;
                live.push(fence);
            }
        }
        let listings = credentials.listing_version().map(|_| {
            credentials
                .listed_credentials()
                .iter()
                .filter_map(|row| match credentials.listing_fingerprint(&row.id) {
                    ListingLookup::Listed(fp) => Some((row.id.clone(), fp)),
                    _ => None,
                })
                .collect::<Vec<_>>()
        });
        if listings.is_some() {
            let repairs = crate::credential_fences::pool_billing_listing_repairs(
                state.blocks.pool_billing_walls(),
                |credential| credentials.pool_billing_fingerprint(credential),
            );
            for (wall, adopt) in repairs {
                state
                    .blocks
                    .dry_run_pool_billing_listing(&wall, adopt.as_deref());
            }
        }
        state.blocks.dry_run_listing(listings.as_deref(), &changes);
        Ok(live)
    }

    pub(super) fn clear_size(&self, fact: &striatum_store::AccountSizeRefusal) {
        self.change(|blocks| blocks.dry_run_clear_size(fact));
    }
    pub(super) fn clear_routes(&self, provider: &str, credential: &str, at: i64) {
        self.change(|blocks| blocks.dry_run_clear_routes(provider, credential, at));
    }
    pub(super) fn clear_route(&self, provider: &str, credential: &str, model: &str, at: i64) {
        self.change(|blocks| {
            blocks.dry_run_clear_route("account_route", provider, credential, model, at)
        });
    }
    pub(super) fn clear_contradicted_route(
        &self,
        provider: &str,
        credential: &str,
        model: &str,
        at: i64,
    ) {
        self.change(|blocks| {
            blocks.dry_run_clear_route("non_quota_route", provider, credential, model, at)
        });
    }
    pub(super) fn reconcile_route(&self, fence: &striatum_store::AccountRouteFence, until: i64) {
        self.change(|blocks| blocks.dry_run_reconcile_route(fence, until));
    }
}

pub(super) fn published<'a>(
    store: &'a SqliteRouteStateStore,
    sweep: Option<&'a Sweep>,
    now_ms: i64,
) -> RouteStateResult<Published<'a>> {
    match sweep {
        Some(sweep) => Ok(sweep.published()),
        None => crate::account_state::published(store, now_ms),
    }
}

impl BlockReads for Sweep {
    fn fence_rechecks(&self) -> RouteStateResult<Vec<striatum_store::FenceRecheck>> {
        self.published().fence_rechecks()
    }
    fn active_fences(
        &self,
        provider: &str,
    ) -> RouteStateResult<Vec<striatum_store::AccountFenceRow>> {
        self.published().active_fences(provider)
    }
    fn active_pool_fences(
        &self,
        provider: &str,
    ) -> RouteStateResult<Vec<striatum_store::AccountPoolFenceRow>> {
        self.published().active_pool_fences(provider)
    }
    fn route_fence_latest_reports(&self) -> RouteStateResult<BTreeMap<String, i64>> {
        self.published().route_fence_latest_reports()
    }
    fn report_route_fences(
        &self,
        now: i64,
    ) -> RouteStateResult<Vec<striatum_store::AccountRouteFence>> {
        self.published().report_route_fences(now)
    }
    fn credential_quota_classification(
        &self,
        provider: &str,
        credential: &str,
        quota: bool,
    ) -> RouteStateResult<(bool, bool)> {
        self.published()
            .credential_quota_classification(provider, credential, quota)
    }
    fn admission_exclusions(
        &self,
        principal: &str,
        admission: &str,
    ) -> RouteStateResult<Vec<striatum_store::AccountExclusionRow>> {
        self.published().admission_exclusions(principal, admission)
    }
    fn writer(&self) -> Option<&AccountCommand<'_>> {
        None
    }
    fn repair(&self, repair: DryRunRepair, now: i64) -> RouteStateResult<bool> {
        self.change(|blocks| blocks.dry_run_repair(repair, now))
    }
}

#[cfg(test)]
type Hook = Box<dyn FnMut(&Sweep, bool, usize) + Send>;
#[cfg(test)]
static HOOKS: Mutex<Vec<(std::path::PathBuf, Hook)>> = Mutex::new(Vec::new());

#[cfg(test)]
pub(crate) struct HookGuard(std::path::PathBuf);
#[cfg(test)]
impl Drop for HookGuard {
    fn drop(&mut self) {
        HOOKS.lock().unwrap().retain(|(path, _)| *path != self.0);
    }
}

impl Sweep {
    #[cfg(test)]
    pub(crate) fn hook(
        path: &std::path::Path,
        hook: impl FnMut(&Sweep, bool, usize) + Send + 'static,
    ) -> HookGuard {
        HOOKS
            .lock()
            .unwrap()
            .push((path.to_owned(), Box::new(hook)));
        HookGuard(path.to_owned())
    }

    /// Whether a test changes state between the evaluations of its sweeps.
    #[cfg(test)]
    pub(crate) fn hooked(path: &std::path::Path) -> bool {
        HOOKS.lock().unwrap().iter().any(|(key, _)| key == path)
    }

    pub(crate) fn after_evaluation(&self, path: &std::path::Path, panel: bool, point: usize) {
        #[cfg(test)]
        {
            let mut hooks = HOOKS.lock().unwrap();
            if let Some((_, hook)) = hooks.iter_mut().find(|(key, _)| key == path) {
                hook(self, panel, point);
            }
        }
        #[cfg(not(test))]
        let _ = (path, panel, point);
    }
}
