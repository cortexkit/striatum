//! Owned account work submitted to the store's single group-commit engine.
//! Preparing a roster stays on the caller; commands only use transaction data
//! and the immutable inputs captured when the request was prepared.

use crate::account_state::AccountCommand;
use striatum_core::route_state_store::RouteStateResult;
use striatum_store::{AccountCommandKind, AccountTx, SqliteRouteStateStore};

pub(crate) fn repair<T: Send + 'static>(
    store: &SqliteRouteStateStore,
    command: impl FnMut(&mut AccountCommand<'_>) -> RouteStateResult<T> + Send + 'static,
) -> RouteStateResult<T> {
    #[cfg(test)]
    let _writer_entry = striatum_store::writer_entry_trace::enter("module_adapter::repair");
    execute(store, AccountCommandKind::Repair, command)
}

#[cfg(test)]
pub(crate) fn tick(store: &SqliteRouteStateStore, now_ms: i64) -> RouteStateResult<()> {
    tick_with_lapsed_grants(store, now_ms).map(|_| ())
}

pub(crate) fn tick_with_lapsed_grants(
    store: &SqliteRouteStateStore,
    now_ms: i64,
) -> RouteStateResult<Vec<crate::routing_v1::budget::LapsedGrant>> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::tick_with_lapsed_grants");
    // Reading the state at `now_ms` sets blocks from a clock that ran ahead
    // right. It can't be a step of the command below, which decides on the
    // state as it was when the command began.
    if !store.is_private_account_copy() {
        crate::account_state::published_at(store, now_ms)?;
    }
    execute(store, AccountCommandKind::Tick, move |tx| {
        tx.tick(now_ms)?;
        tx.lapse_runner_grants(now_ms)
    })
}

/// Set right what was stored while the clock ran ahead. Reading the account
/// state does this for blocks; the times that only order reports are in no
/// memory, so it also runs at every start and when the clock was set back.
pub(crate) fn pull_back_future_times(
    store: &SqliteRouteStateStore,
    now_ms: i64,
) -> RouteStateResult<()> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::pull_back_future_times");
    let found = repair(store, move |tx| tx.pull_back_future_times(now_ms))?;
    if let Some(found) = found {
        tracing::warn!(
            rows = found.rows,
            ahead_s = found.ahead_ms / 1_000,
            "stored times lay ahead of the clock and were set to now"
        );
    }
    Ok(())
}

/// The pool keys that a wall or a cooldown holds back, each as its provider and
/// credential.
pub(crate) fn held_pool_keys(
    store: &SqliteRouteStateStore,
    now_ms: i64,
    require_reconciled: bool,
    captured: Option<crate::account_state::Published<'_>>,
) -> RouteStateResult<BTreeSet<(String, String)>> {
    if let Some(captured) = captured {
        // A sweep must read its own overlay, not reconcile the live clocks.
        return Ok(captured
            .fence_rechecks()?
            .iter()
            .filter_map(|clock| clock.held_pool_key(now_ms))
            .collect());
    }
    #[cfg(test)]
    let _writer_entry = striatum_store::writer_entry_trace::enter("module_adapter::held_pool_keys");
    let published = crate::account_state::published(store, now_ms)?;
    let state = published.block_state();
    // A spending preview may only use the published holds, not reconcile them.
    if require_reconciled && state.is_none_or(|state| state.needs_sync()) {
        return Err(striatum_core::RouteStateStoreError::other(
            "account pool clocks need reconciliation",
        ));
    }
    store.held_pool_keys(now_ms, state)
}

pub(crate) fn prune_unserved_unpicked_facts(
    store: &SqliteRouteStateStore,
) -> RouteStateResult<Vec<String>> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::prune_unserved_unpicked_facts");
    store.prune_unserved_unpicked_facts()
}

/// `command` may run more than once: if a command in its batch finds the
/// in-memory state disagreeing with SQL, the writer rolls the batch back,
/// reloads the state and runs every command again. A command must therefore
/// compute only from its captured inputs, the transaction and the state.
pub(crate) fn execute<T: Send + 'static>(
    store: &SqliteRouteStateStore,
    kind: AccountCommandKind,
    command: impl FnMut(&mut AccountCommand<'_>) -> RouteStateResult<T> + Send + 'static,
) -> RouteStateResult<T> {
    #[cfg(test)]
    let _writer_entry = striatum_store::writer_entry_trace::enter("module_adapter::execute");
    execute_with_error(store, kind, command)
}

pub(crate) fn execute_with_error<T: Send + 'static, E: striatum_store::AccountCommandError>(
    store: &SqliteRouteStateStore,
    kind: AccountCommandKind,
    mut command: impl FnMut(&mut AccountCommand<'_>) -> Result<T, E> + Send + 'static,
) -> Result<T, E> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::execute_with_error");
    if !store.is_private_account_copy() {
        crate::account_state::initialize(store)?;
    }
    #[cfg(test)]
    let inputs = crate::TestThreadState::capture();
    if store.is_private_account_copy() {
        return store.account_command_with_error(kind, move |tx| {
            #[cfg(test)]
            let _inputs = inputs.clone().install();
            command(&mut AccountCommand::new(tx, None))
        });
    }
    let last_stage = Arc::new(Mutex::new(None));
    let writer_stage = Arc::clone(&last_stage);
    let result = store
        .enqueue_account_state_command_with_error(
            kind,
            move |tx: &AccountTx<'_>, state: Option<&mut (dyn AccountWorkingState + 'static)>| {
                #[cfg(test)]
                let _inputs = inputs.clone().install();
                let (result, stage) = crate::account_refusal_log::with_last_stage(|| {
                    command(&mut AccountCommand::new(tx, state))
                });
                // A command that runs again replaces the stage of its first run.
                *writer_stage.lock().unwrap_or_else(PoisonError::into_inner) = stage;
                result
            },
        )?
        .wait();
    // The refusal log reads the calling thread's trace, so continue it with
    // the check the writer thread reached.
    if let Some(stage) = *last_stage.lock().unwrap_or_else(PoisonError::into_inner) {
        crate::account_refusal_log::checking(stage);
    }
    result
}

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::{Arc, Mutex, PoisonError};
use striatum_core::route_state_store::*;
use striatum_core::RouteStateStore;
use striatum_store::*;

pub(crate) fn clear_route_cooldowns(
    store: &SqliteRouteStateStore,
    requested: &str,
) -> RouteStateResult<Option<ClearedRouteCooldowns>> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::clear_route_cooldowns");
    store.clear_route_cooldowns(requested)
}
pub(crate) fn apply_fusiform_catalog_snapshot_for_providers(
    store: &SqliteRouteStateStore,
    facts: &[FusiformFactUpdate],
    cursor: FusiformCatalogCursor,
    mapped_providers: &HashSet<String>,
    retained: &HashSet<(String, String)>,
) -> RouteStateResult<()> {
    #[cfg(test)]
    let _writer_entry = striatum_store::writer_entry_trace::enter(
        "module_adapter::apply_fusiform_catalog_snapshot_for_providers",
    );
    store.apply_fusiform_catalog_snapshot_for_providers(facts, cursor, mapped_providers, retained)
}

pub(crate) fn set_fusiform_catalog_withdrawn(
    store: &SqliteRouteStateStore,
    withdrawn: bool,
) -> RouteStateResult<()> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::set_fusiform_catalog_withdrawn");
    store.set_fusiform_catalog_withdrawn(withdrawn)
}

pub(crate) fn observe_unscored_reachable_models(
    store: &SqliteRouteStateStore,
    models: &[&str],
    now_ms: i64,
) -> RouteStateResult<()> {
    #[cfg(test)]
    let _writer_entry = striatum_store::writer_entry_trace::enter(
        "module_adapter::observe_unscored_reachable_models",
    );
    store.observe_unscored_reachable_models(models, now_ms)
}

pub(crate) fn put_account_vault_roster(
    store: &SqliteRouteStateStore,
    roster: &PersistedVaultRoster,
) -> RouteStateResult<()> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::put_account_vault_roster");
    store.put_account_vault_roster(roster)
}

pub(crate) fn record_credential_entitlement_fence(
    store: &SqliteRouteStateStore,
    refusal: &striatum_core::route_state_store::CredentialRefusal,
    listing_fingerprint: Option<&str>,
    observed_at_ms: i64,
) -> RouteStateResult<()> {
    #[cfg(test)]
    let _writer_entry = striatum_store::writer_entry_trace::enter(
        "module_adapter::record_credential_entitlement_fence",
    );
    store.record_credential_entitlement_fence(refusal, listing_fingerprint, observed_at_ms)
}

pub(crate) fn clear_blocks_for_login(
    store: &SqliteRouteStateStore,
    credential_id: &str,
    accounts: &[(String, String)],
    now_ms: i64,
) -> RouteStateResult<Vec<ClearedBlock>> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::clear_blocks_for_login");
    store.clear_blocks_for_login(credential_id, accounts, now_ms)
}

pub(crate) fn record_provider_cooldown(
    store: &SqliteRouteStateStore,
    provider_key: &str,
    route_key: &str,
    capacity_key: &str,
    update: &RouteStateUpdate,
) -> RouteStateResult<()> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::record_provider_cooldown");
    store.record_provider_cooldown(provider_key, route_key, capacity_key, update)
}

pub(crate) fn update_route_state(
    store: &SqliteRouteStateStore,
    route_key: &str,
    capacity_key: &str,
    update: &RouteStateUpdate,
) -> RouteStateResult<()> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::update_route_state");
    store.update_route_state(route_key, capacity_key, update)
}

pub(crate) fn clear_account_size_refusal(
    store: &SqliteRouteStateStore,
    provider: &str,
    credential: &str,
    model: &str,
    size_class: u32,
    observed_at: i64,
) -> RouteStateResult<()> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::clear_account_size_refusal");
    store.clear_account_size_refusal(provider, credential, model, size_class, observed_at)
}

pub(crate) fn record_account_route_fence(
    store: &SqliteRouteStateStore,
    fence: &AccountRouteFence,
) -> RouteStateResult<()> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::record_account_route_fence");
    store.record_account_route_fence(fence)
}

pub(crate) fn record_transient_account_route_fence(
    store: &SqliteRouteStateStore,
    fence: &AccountRouteFence,
) -> RouteStateResult<()> {
    #[cfg(test)]
    let _writer_entry = striatum_store::writer_entry_trace::enter(
        "module_adapter::record_transient_account_route_fence",
    );
    store.record_transient_account_route_fence(fence)
}

pub(crate) fn record_billing_account_route_fence(
    store: &SqliteRouteStateStore,
    fence: &AccountRouteFence,
) -> RouteStateResult<()> {
    #[cfg(test)]
    let _writer_entry = striatum_store::writer_entry_trace::enter(
        "module_adapter::record_billing_account_route_fence",
    );
    store.record_billing_account_route_fence(fence)
}

pub(crate) fn reconcile_account_route_fence(
    store: &SqliteRouteStateStore,
    fence: &AccountRouteFence,
    until_ms: i64,
    last_reported_at: i64,
) -> RouteStateResult<()> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::reconcile_account_route_fence");
    store.reconcile_account_route_fence(fence, until_ms, last_reported_at)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn pool_acquire_for_route(
    store: &SqliteRouteStateStore,
    request: &PoolAcquire<'_>,
    providers: &[&str],
    model: &str,
    recovered: &[striatum_store::RecoveredOrigin],
    accounts: &BTreeMap<String, String>,
    route: Option<striatum_core::RouteId<&str>>,
    cost: Option<striatum_store::CostRestriction>,
) -> RouteStateResult<PoolAcquireOutcome> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::pool_acquire_for_route");
    // A module command, so expired probes are released before the lease is
    // decided, as the readers' view already shows them.
    let provider = request.provider.to_owned();
    let session = request.session_id.to_owned();
    let keys = request.keys.to_vec();
    let (now_ms, lease_ms, affinity_idle_ms) =
        (request.now_ms, request.lease_ms, request.affinity_idle_ms);
    let providers: Vec<String> = providers.iter().map(|p| (*p).to_owned()).collect();
    let model = model.to_owned();
    let recovered = recovered.to_vec();
    let accounts = accounts.clone();
    let route = route.map(|route| route.to_owned_id());
    execute(store, AccountCommandKind::Maintenance, move |tx| {
        if cost.is_none() {
            tx.release_expired(now_ms)?;
        }
        let providers: Vec<&str> = providers.iter().map(String::as_str).collect();
        tx.pool_acquire_for_route_with_cost(
            &PoolAcquire {
                provider: &provider,
                session_id: &session,
                keys: &keys,
                now_ms,
                lease_ms,
                affinity_idle_ms,
            },
            &providers,
            &model,
            &recovered,
            &accounts,
            route.as_ref().map(striatum_core::RouteId::as_view),
            cost,
        )
    })
}

pub(crate) fn v1_record_selection(
    store: &SqliteRouteStateStore,
    selection: &SelectionWrite<'_>,
) -> RouteStateResult<()> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::v1_record_selection");
    store.v1_record_selection(selection)
}

pub(crate) fn prune_account_admissions(
    store: &SqliteRouteStateStore,
    before: i64,
    limit: usize,
    now_ms: i64,
) -> RouteStateResult<usize> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::prune_account_admissions");
    let keys = store.plan_account_admissions(before, limit, now_ms)?;
    if keys.is_empty() {
        return Ok(0);
    }
    // Planning stays off the writer; keyed rechecks and state updates are atomic.
    execute(store, AccountCommandKind::Maintenance, move |tx| {
        tx.delete_account_admissions(before, &keys, now_ms)
    })
}

pub(crate) fn prune_spending_holds(
    store: &SqliteRouteStateStore,
    table: striatum_store::SpendingRetention,
    now_ms: i64,
    limit: usize,
) -> RouteStateResult<usize> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::prune_spending_holds");
    let keys = store.plan_spending_retention(table, now_ms, limit)?;
    if keys.is_empty() {
        return Ok(0);
    }
    execute(store, AccountCommandKind::Maintenance, move |tx| {
        tx.prune_spending_holds(table, now_ms, &keys)
    })
}

pub(crate) fn prune_account_pins(
    store: &SqliteRouteStateStore,
    before: i64,
    limit: usize,
) -> RouteStateResult<usize> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::prune_account_pins");
    let keys = store.plan_account_pins(before, limit)?;
    if keys.is_empty() {
        return Ok(0);
    }
    execute(store, AccountCommandKind::HistoryMaintenance, move |tx| {
        tx.delete_account_pins(before, &keys)
    })
}

pub(crate) fn prune_key_searches(
    store: &SqliteRouteStateStore,
    before: i64,
    limit: usize,
) -> RouteStateResult<usize> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::prune_key_searches");
    execute(store, AccountCommandKind::Maintenance, move |tx| {
        tx.prune_key_searches(before, limit)
    })
}

pub(crate) fn prune_account_affinities(
    store: &SqliteRouteStateStore,
    keys: Vec<AffinityRetentionKey>,
    before: i64,
    lease_before: i64,
) -> RouteStateResult<AffinityRetentionBatch> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::prune_account_affinities");
    // Pruning is a writer command so the admission state drops the same rows.
    execute(store, AccountCommandKind::HistoryMaintenance, move |tx| {
        tx.prune_account_affinities(&keys, before, lease_before)
    })
}

pub(crate) fn prune_account_observations(
    store: &SqliteRouteStateStore,
    received_before: i64,
    limit: usize,
) -> RouteStateResult<usize> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::prune_account_observations");
    execute(store, AccountCommandKind::Maintenance, move |tx| {
        tx.prune_account_observations(received_before, limit)
    })
}

pub(crate) fn prune_observation_events(
    store: &SqliteRouteStateStore,
    received_before: i64,
    limit: usize,
) -> RouteStateResult<usize> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::prune_observation_events");
    store.prune_observation_events(received_before, limit)
}

pub(crate) fn prune_pool_key_history(
    store: &SqliteRouteStateStore,
    before: i64,
    limit: usize,
) -> RouteStateResult<usize> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::prune_pool_key_history");
    store.prune_pool_key_history(before, limit)
}

pub(crate) fn prune_v1_decisions(
    store: &SqliteRouteStateStore,
    before: i64,
    limit: usize,
) -> RouteStateResult<V1DecisionRetentionBatch> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::prune_v1_decisions");
    store.prune_v1_decisions(before, limit)
}

pub(crate) fn prune_v1_admissions(
    store: &SqliteRouteStateStore,
    before: i64,
    limit: usize,
) -> RouteStateResult<usize> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::prune_v1_admissions");
    store.prune_v1_admissions(before, limit)
}

pub(crate) fn prune_v1_affinities(
    store: &SqliteRouteStateStore,
    before: i64,
    limit: usize,
) -> RouteStateResult<usize> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::prune_v1_affinities");
    store.prune_v1_affinities(before, limit)
}

pub(crate) fn prune_account_continuations(
    store: &SqliteRouteStateStore,
    before: i64,
    limit: usize,
) -> RouteStateResult<usize> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::prune_account_continuations");
    let keys = store.plan_account_continuations(before, limit)?;
    if keys.is_empty() {
        return Ok(0);
    }
    // Planning stays off the writer. Deleting is a writer command that
    // rechecks each planned row, so the admission state drops the same rows.
    execute(store, AccountCommandKind::Maintenance, move |tx| {
        tx.delete_account_continuations(before, &keys)
    })
}

pub(crate) fn prune_retired_fence_origins(
    store: &SqliteRouteStateStore,
    before: i64,
    limit: usize,
) -> RouteStateResult<usize> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::prune_retired_fence_origins");
    store.prune_retired_fence_origins(before, limit)
}

/// Apply the shared repair decision in the live writer command.
pub(crate) fn apply_block_repair(
    tx: &AccountCommand<'_>,
    repair: DryRunRepair,
    now: i64,
) -> RouteStateResult<bool> {
    #[cfg(test)]
    let _writer_entry =
        striatum_store::writer_entry_trace::enter("module_adapter::apply_block_repair");
    match repair {
        DryRunRepair::ClearFence(id, reason) => {
            tx.clear_fence(&id, now, &reason)?;
        }
        DryRunRepair::ClearHeld(row, reason) => {
            tx.clear_held_fence(&row, now, &reason)?;
        }
        DryRunRepair::ClearCredential(provider, credential) => {
            tx.clear_credential_entitlement_fence(&provider, &credential)?;
        }
        DryRunRepair::Classify(provider, credential, quota) => {
            return tx.classify_credential_quota(&provider, &credential, quota)
        }
        DryRunRepair::InsertFence(fence) => {
            tx.insert_pool_fence(&fence)?;
        }
    }
    Ok(false)
}
