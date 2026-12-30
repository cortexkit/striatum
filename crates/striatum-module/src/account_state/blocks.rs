//! Request-path reads of the block tables.
//!
//! A writer command answers them from its working state, which holds every
//! earlier change of its batch; the rows the command itself has written so
//! far are read back by rowid and laid over a copy first, so a command reads
//! its own writes. A request outside the writer answers them from the
//! published state and sends a command only when the answer shows work to do.
//! A private SQL projection holds no state, and a store opened without the
//! block schema holds none either: both read SQL.
//!
//! [`BlockReads`] lets one helper serve the writer, the published state and a
//! preview's private copy. `AccountCommand` and [`Published`] also carry each
//! read as an inherent method, so a caller needn't import the trait.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use striatum_core::model_router::ModelRouteStateSnapshot;
use striatum_core::route_state_store::{
    CredentialEntitlementFence, RouteStateResult, RouteStateStoreError,
};
use striatum_store::{
    AccountEligibilityFact, AccountExclusionRow, AccountFenceRow, AccountPoolFenceRow,
    AccountRouteFence, AccountSizeRefusal, AccountTx, BlockState, FenceRecheck,
    SqliteRouteStateStore,
};

use super::{AccountCommand, AccountState};

/// The time `SqliteRouteStateStore::fence_rechecks` evaluates expiry at: the
/// store's clock when the read runs (the wall clock, or a replayed request's
/// recorded time in test builds), not the request's clock.
fn wall_now() -> i64 {
    striatum_store::store_now_ms()
}

/// The block reads a helper may make, answered by whoever holds the rows.
pub(crate) trait BlockReads {
    fn fence_rechecks(&self) -> RouteStateResult<Vec<FenceRecheck>>;
    fn active_fences(&self, provider: &str) -> RouteStateResult<Vec<AccountFenceRow>>;
    fn active_pool_fences(&self, provider: &str) -> RouteStateResult<Vec<AccountPoolFenceRow>>;
    fn route_fence_latest_reports(&self) -> RouteStateResult<BTreeMap<String, i64>>;
    /// The quota route fences.
    fn report_route_fences(&self, now: i64) -> RouteStateResult<Vec<AccountRouteFence>>;
    fn credential_quota_classification(
        &self,
        provider: &str,
        credential: &str,
        proposed: bool,
    ) -> RouteStateResult<(bool, bool)>;
    fn admission_exclusions(
        &self,
        principal: &str,
        admission_id: &str,
    ) -> RouteStateResult<Vec<AccountExclusionRow>>;
    /// The command, for a helper that writes what it decided. `None` outside
    /// the writer.
    fn writer(&self) -> Option<&AccountCommand<'_>>;

    fn repair(&self, repair: striatum_store::DryRunRepair, now: i64) -> RouteStateResult<bool> {
        let command = self
            .writer()
            .ok_or_else(|| RouteStateStoreError::other("block write outside an account command"))?;
        crate::account_writer::apply_block_repair(command, repair, now)
    }
}

/// Implements [`BlockReads`] by calling the type's method of the same name.
macro_rules! block_reads_by {
    ($type:ty, |$this:ident| $writer:expr) => {
        impl BlockReads for $type {
            fn fence_rechecks(&self) -> RouteStateResult<Vec<FenceRecheck>> {
                <$type>::fence_rechecks(self)
            }
            fn active_fences(&self, provider: &str) -> RouteStateResult<Vec<AccountFenceRow>> {
                <$type>::active_fences(self, provider)
            }
            fn active_pool_fences(
                &self,
                provider: &str,
            ) -> RouteStateResult<Vec<AccountPoolFenceRow>> {
                <$type>::active_pool_fences(self, provider)
            }
            fn route_fence_latest_reports(&self) -> RouteStateResult<BTreeMap<String, i64>> {
                <$type>::route_fence_latest_reports(self)
            }
            fn report_route_fences(&self, now: i64) -> RouteStateResult<Vec<AccountRouteFence>> {
                <$type>::report_route_fences(self, now)
            }
            fn credential_quota_classification(
                &self,
                provider: &str,
                credential: &str,
                proposed: bool,
            ) -> RouteStateResult<(bool, bool)> {
                <$type>::credential_quota_classification(self, provider, credential, proposed)
            }
            fn admission_exclusions(
                &self,
                principal: &str,
                admission_id: &str,
            ) -> RouteStateResult<Vec<AccountExclusionRow>> {
                <$type>::admission_exclusions(self, principal, admission_id)
            }
            fn writer(&self) -> Option<&AccountCommand<'_>> {
                let $this = self;
                $writer
            }
        }
    };
}

block_reads_by!(AccountCommand<'_>, |command| Some(command));
block_reads_by!(Published<'_>, |published| {
    let _ = published;
    None
});

/// Answer from the block state when there is one, else from SQL.
macro_rules! read {
    ($blocks:expr, $sql:expr, |$state:ident| $memory:expr) => {
        match $blocks {
            Some($state) => Ok($memory),
            None => $sql,
        }
    };
}

impl AccountCommand<'_> {
    /// The working state's block tables with this command's own writes so
    /// far laid over a copy, or `None` to read SQL.
    pub(crate) fn working_blocks(&self) -> RouteStateResult<Option<Cow<'_, BlockState>>> {
        // The writer gives the command's transaction the same block tables,
        // with the command's own writes kept laid over them between reads.
        if let Some(blocks) = self.sql.working_blocks()? {
            return Ok(Some(blocks));
        }
        let Some(state) = self.state.as_deref() else {
            return Ok(None);
        };
        if !state.blocks.enabled() {
            return Ok(None);
        }
        let pending = self.sql.pending_block_rows()?;
        if pending.is_empty() {
            return Ok(Some(Cow::Borrowed(&state.blocks)));
        }
        let mut blocks = state.blocks.clone();
        blocks.apply(&pending);
        Ok(Some(Cow::Owned(blocks)))
    }

    pub(crate) fn model_is_retired(&self, provider: &str, model: &str) -> RouteStateResult<bool> {
        Ok(self
            .working_blocks()?
            .is_some_and(|blocks| blocks.model_is_retired(provider, model)))
    }

    pub(crate) fn model_retirement_receipt(
        &self,
        principal: &str,
        event_id: &str,
    ) -> RouteStateResult<Option<striatum_store::ModelRetirementReceipt>> {
        Ok(self.working_blocks()?.and_then(|blocks| {
            blocks
                .model_retirement_receipt(principal, event_id)
                .cloned()
        }))
    }

    pub(crate) fn fence_rechecks(&self) -> RouteStateResult<Vec<FenceRecheck>> {
        match self.working_blocks()? {
            Some(blocks) => blocks.fence_rechecks(wall_now()),
            None => self.sql.fence_rechecks(),
        }
    }

    pub(crate) fn admission_fence_rechecks(
        &self,
        provider: &str,
    ) -> RouteStateResult<Vec<FenceRecheck>> {
        match self.working_blocks()? {
            Some(blocks) => {
                let project = || blocks.admission_fence_rechecks(provider, wall_now());
                #[cfg(test)]
                let project = || striatum_store::count_recheck_rows(project);
                project()
            }
            None => Ok(self
                .sql
                .fence_rechecks()?
                .into_iter()
                .filter(|origin| origin.provider.is_empty() || origin.provider == provider)
                .collect()),
        }
    }

    pub(crate) fn active_fences(&self, provider: &str) -> RouteStateResult<Vec<AccountFenceRow>> {
        read!(
            self.working_blocks()?,
            self.sql.active_fences(provider),
            |blocks| blocks.active_fences(provider)
        )
    }

    pub(crate) fn active_pool_fences(
        &self,
        provider: &str,
    ) -> RouteStateResult<Vec<AccountPoolFenceRow>> {
        match self.working_blocks()? {
            Some(blocks) => blocks.active_pool_fences(provider),
            None => self.sql.active_pool_fences(provider),
        }
    }

    pub(crate) fn active_fence_providers(&self) -> RouteStateResult<Vec<String>> {
        read!(
            self.working_blocks()?,
            self.sql.active_fence_providers(),
            |blocks| blocks.active_fence_providers()
        )
    }

    pub(crate) fn route_fence_latest_reports(&self) -> RouteStateResult<BTreeMap<String, i64>> {
        read!(
            self.working_blocks()?,
            self.sql.route_fence_latest_reports(),
            |blocks| blocks.route_fence_latest_reports()
        )
    }

    pub(crate) fn report_route_fences(&self, now: i64) -> RouteStateResult<Vec<AccountRouteFence>> {
        read!(
            self.working_blocks()?,
            self.sql.report_route_fences(now),
            |blocks| blocks.route_fences("quota")
        )
    }

    pub(crate) fn report_credential_refusals(
        &self,
    ) -> RouteStateResult<Vec<CredentialEntitlementFence>> {
        read!(
            self.working_blocks()?,
            self.sql.report_credential_refusals(),
            |blocks| blocks.entitlement_fences()
        )
    }

    pub(crate) fn credential_entitlement_fence(
        &self,
        provider: &str,
        credential: &str,
    ) -> RouteStateResult<Option<CredentialEntitlementFence>> {
        read!(
            self.working_blocks()?,
            self.sql.credential_entitlement_fence(provider, credential),
            |blocks| blocks.entitlement_fence(provider, credential)
        )
    }

    pub(crate) fn credential_quota_classification(
        &self,
        provider: &str,
        credential: &str,
        proposed: bool,
    ) -> RouteStateResult<(bool, bool)> {
        read!(
            self.working_blocks()?,
            self.sql
                .credential_quota_classification(provider, credential, proposed),
            |blocks| blocks.credential_quota_classification(provider, credential, proposed)
        )
    }

    pub(crate) fn admission_exclusions(
        &self,
        principal: &str,
        admission_id: &str,
    ) -> RouteStateResult<Vec<AccountExclusionRow>> {
        read!(
            self.working_blocks()?,
            self.sql.admission_exclusions(principal, admission_id),
            |blocks| blocks.admission_exclusions(principal, admission_id)
        )
    }

    pub(crate) fn exclusion_count(
        &self,
        principal: &str,
        credential_id: &str,
    ) -> RouteStateResult<i64> {
        read!(
            self.working_blocks()?,
            self.sql.exclusion_count(principal, credential_id),
            |blocks| blocks.exclusion_count(principal, credential_id)
        )
    }

    /// The owners of every probe authorization.
    pub(crate) fn probe_authorization_owners(&self) -> RouteStateResult<Vec<String>> {
        read!(
            self.working_blocks()?,
            self.sql.probe_authorization_owners(),
            |blocks| blocks.authorization_owners()
        )
    }
}

/// The block tables as a request outside the writer sees them: the
/// published state, shared with every other reader, or SQL where there is no
/// state.
pub(crate) enum Published<'s> {
    State {
        state: Arc<AccountState>,
        now_ms: i64,
    },
    Sql(&'s SqliteRouteStateStore),
}

/// The published block tables of `store`. `now_ms` is the request's own time,
/// so its expired rate-limit pauses disappear before selection reserves a
/// probe; the writer command retires those same generations at that time.
pub(crate) fn published(
    store: &SqliteRouteStateStore,
    now_ms: i64,
) -> RouteStateResult<Published<'_>> {
    if store.is_private_account_copy() {
        return Ok(Published::Sql(store));
    }
    // Expired probes and offers read as released: the next command
    // releases them before it decides (`AccountCommand::release_expired`).
    let state = super::published_at(store, now_ms)?;
    Ok(if state.blocks.enabled() {
        Published::State { state, now_ms }
    } else {
        Published::Sql(store)
    })
}

impl Published<'_> {
    pub(crate) fn billing_exclusions_for_admission(
        &self,
        principal: &str,
        admission: &str,
    ) -> BTreeSet<String> {
        let Self::State { state, .. } = self else {
            return BTreeSet::new();
        };
        state
            .admissions
            .open_admission(principal, admission)
            .and_then(|open| open.row.run_id.as_deref())
            .map_or_else(BTreeSet::new, |run| {
                state.run_evidence.billing_exclusions(principal, run)
            })
    }

    /// The published block state, or `None` where SQL answers.
    pub(crate) fn block_state(&self) -> Option<&BlockState> {
        self.blocks()
    }

    /// The login that the conversation's run in progress uses. `hash` turns the
    /// salt into the conversation's stored name. A preview's own copy of the
    /// tables has no runs.
    pub(crate) fn running_login(
        &self,
        principal: &str,
        provider: &str,
        hash: impl FnOnce(&str) -> String,
    ) -> Option<String> {
        let Self::State { state, now_ms } = self else {
            return None;
        };
        state.running_login(principal, provider, *now_ms, hash)
    }

    /// The published pin for roster preparation. The writer must read its own
    /// affinity again before using this pin to authorize a grant.
    pub(crate) fn conversation_affinity(
        &self,
        principal: &str,
        provider: &str,
        hash: impl FnOnce(&str) -> String,
    ) -> Option<striatum_store::AccountAffinityRow> {
        let Self::State { state, .. } = self else {
            return None;
        };
        let conversation = hash(state.selection_salt.as_deref()?);
        state
            .admissions
            .affinity(principal, &conversation, provider)
            .map(super::compact_rows::expand_affinity)
    }

    /// The pin that a renewal names, with its run if that still runs. `None`
    /// when the conversation is on another pin, or in a preview's own copy.
    pub(crate) fn run_on_pin(
        &self,
        principal: &str,
        provider: &str,
        pin: (&str, u64),
        hash: impl FnOnce(&str) -> String,
    ) -> Option<super::PinnedRun> {
        let Self::State { state, now_ms } = self else {
            return None;
        };
        let conversation = hash(state.selection_salt.as_deref()?);
        state.run_on_pin(principal, provider, &conversation, pin, *now_ms)
    }

    pub(crate) fn live_admission_on_older_pin(
        &self,
        current: &striatum_store::AccountAffinityRow,
        pin: (&str, u64),
    ) -> Option<striatum_store::AccountAdmissionRow> {
        let Self::State { state, now_ms } = self else {
            return None;
        };
        state
            .admissions
            .live_admission_on_older_pin(current, pin, *now_ms)
    }

    /// The login that a fork of this admission follows, before the writer reads
    /// it again and decides: see [`AccountCommand::fork_parent`]. A closed
    /// parent isn't in memory and takes the same keyed lookups as there.
    pub(crate) fn fork_login(
        &self,
        store: &SqliteRouteStateStore,
        principal: &str,
        admission_id: &str,
        provider: &str,
    ) -> RouteStateResult<Option<String>> {
        if let Self::State { state, .. } = self {
            let admissions = &state.admissions;
            let current = admissions.latest_used_reservation(principal, admission_id);
            let login = admissions
                .open_admission(principal, admission_id)
                .and_then(|parent| match current {
                    Some(moved_to) => admissions.open_admission(principal, &moved_to),
                    None => Some(parent),
                });
            if let Some(open) = login {
                return Ok(Some(open.row.credential_id.to_string()));
            }
        }
        store.account_read(|tx| {
            let parent =
                AccountCommand::new(tx, None).fork_parent(principal, admission_id, provider);
            Ok(parent?.map(|parent| parent.credential_id))
        })
    }

    /// The login of the run in progress that was admitted with this decision of
    /// `route.select`. A continuation may have moved the run since.
    pub(crate) fn login_of_live_decision(&self, decision_id: &str) -> Option<String> {
        let Self::State { state, now_ms } = self else {
            return None;
        };
        state.login_of_live_decision(decision_id, *now_ms)
    }

    pub(crate) fn overlay_model_retirements(&self, facts: &mut [striatum_core::ModelFact]) {
        if let Some(blocks) = self.blocks() {
            blocks.overlay_model_retirements(facts);
        }
    }

    fn blocks(&self) -> Option<&BlockState> {
        match self {
            Self::State { state, .. } => Some(&state.blocks),
            Self::Sql(_) => None,
        }
    }

    fn sql<T>(
        &self,
        read: impl FnOnce(&AccountTx<'_>) -> RouteStateResult<T>,
    ) -> RouteStateResult<T> {
        match self {
            Self::Sql(store) => store.account_read(read),
            Self::State { .. } => unreachable!("the state answers"),
        }
    }

    fn store(&self) -> &SqliteRouteStateStore {
        match self {
            Self::Sql(store) => store,
            Self::State { .. } => unreachable!("the state answers"),
        }
    }

    pub(crate) fn fence_rechecks(&self) -> RouteStateResult<Vec<FenceRecheck>> {
        match self {
            Self::State { state, now_ms } => state.blocks.fence_rechecks(*now_ms),
            Self::Sql(store) => store.fence_rechecks(),
        }
    }

    pub(crate) fn probe_authorizations_for_origins(
        &self,
        origins: &[FenceRecheck],
    ) -> RouteStateResult<Vec<striatum_store::ProbeAuthorization>> {
        read!(
            self.blocks(),
            self.sql(|tx| tx.probe_authorizations_for_origins(origins)),
            |blocks| blocks.probe_authorizations_for_origins(origins)
        )
    }

    /// The route-state snapshot at `now`. Its probe clocks are evaluated at
    /// the wall clock, as the store's SQL `build_snapshot` evaluates them.
    pub(crate) fn route_state_snapshot(
        &self,
        now: f64,
    ) -> RouteStateResult<ModelRouteStateSnapshot> {
        match self.blocks() {
            Some(blocks) => blocks.route_state_snapshot(now, wall_now()),
            None => striatum_core::RouteStateStore::build_snapshot(self.store(), now),
        }
    }

    pub(crate) fn active_fences(&self, provider: &str) -> RouteStateResult<Vec<AccountFenceRow>> {
        read!(
            self.blocks(),
            self.sql(|tx| tx.active_fences(provider)),
            |blocks| blocks.active_fences(provider)
        )
    }

    pub(crate) fn active_pool_fences(
        &self,
        provider: &str,
    ) -> RouteStateResult<Vec<AccountPoolFenceRow>> {
        match self.blocks() {
            Some(blocks) => blocks.active_pool_fences(provider),
            None => self.sql(|tx| tx.active_pool_fences(provider)),
        }
    }

    pub(crate) fn route_fence_latest_reports(&self) -> RouteStateResult<BTreeMap<String, i64>> {
        read!(
            self.blocks(),
            self.store().account_route_fence_latest_reports(),
            |blocks| blocks.route_fence_latest_reports()
        )
    }

    pub(crate) fn report_route_fences(&self, now: i64) -> RouteStateResult<Vec<AccountRouteFence>> {
        read!(
            self.blocks(),
            self.store().account_route_fences(now),
            |blocks| blocks.route_fences("quota")
        )
    }

    pub(crate) fn report_credential_refusals(
        &self,
    ) -> RouteStateResult<Vec<CredentialEntitlementFence>> {
        read!(
            self.blocks(),
            self.store().credential_entitlement_fences(),
            |blocks| blocks.entitlement_fences()
        )
    }

    pub(crate) fn pool_billing_walls(
        &self,
    ) -> RouteStateResult<Vec<striatum_store::PoolBillingWall>> {
        read!(self.blocks(), self.store().pool_billing_walls(), |blocks| {
            blocks.pool_billing_walls()
        })
    }

    pub(crate) fn credential_quota_classification(
        &self,
        provider: &str,
        credential: &str,
        proposed: bool,
    ) -> RouteStateResult<(bool, bool)> {
        read!(
            self.blocks(),
            self.sql(|tx| tx.credential_quota_classification(provider, credential, proposed)),
            |blocks| blocks.credential_quota_classification(provider, credential, proposed)
        )
    }

    pub(crate) fn admission_exclusions(
        &self,
        principal: &str,
        admission_id: &str,
    ) -> RouteStateResult<Vec<AccountExclusionRow>> {
        read!(
            self.blocks(),
            self.sql(|tx| tx.admission_exclusions(principal, admission_id)),
            |blocks| blocks.admission_exclusions(principal, admission_id)
        )
    }

    pub(crate) fn account_eligibility(&self) -> RouteStateResult<Vec<AccountEligibilityFact>> {
        read!(
            self.blocks(),
            self.store().account_eligibility(),
            |blocks| blocks.eligibility()
        )
    }

    pub(crate) fn account_size_refusals(
        &self,
        now: i64,
    ) -> RouteStateResult<Vec<AccountSizeRefusal>> {
        read!(
            self.blocks(),
            self.store().account_size_refusals(now),
            |blocks| blocks.size_refusals()
        )
    }

    pub(crate) fn account_route_fences(
        &self,
        now: i64,
    ) -> RouteStateResult<Vec<AccountRouteFence>> {
        self.report_route_fences(now)
    }

    pub(crate) fn transient_account_route_fences(
        &self,
        now: i64,
    ) -> RouteStateResult<Vec<AccountRouteFence>> {
        read!(
            self.blocks(),
            self.store().transient_account_route_fences(now),
            |blocks| blocks.route_fences("transient")
        )
    }
}
