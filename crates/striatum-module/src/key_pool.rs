//! The key pool of API-key providers with no catalog rows of their own
//! (`anthropic-platform`).
//!
//! `route.select` leases a key here for a runner that doesn't admit API keys
//! itself: such a runner refuses a send whose answer names no credential. The
//! lease sticks to the session's prompt-cache workspace. Nothing renews or ends
//! it; it counts as a run in flight until [`LEASE_MS`] has passed, which only
//! moves other sessions to a less busy key and never blocks one. A runner that
//! admits API keys gets the pool's name alone and asks `route.account_for`.
//!
//! A pool with no admissible key refuses `explicit_provider_pool_exhausted`
//! naming every key's reason. There is no fallback to the subscription logins.

use std::collections::BTreeMap;
use striatum_core::key_pool::{PoolBlockedKey, EXPLICIT_PROVIDER_POOL_EXHAUSTED};

use serde_json::{json, Value};
use striatum_core::runner::RunnerModel;
use striatum_store::{PoolAcquire, PoolAcquireOutcome, SqliteRouteStateStore};
use subc_protocol::ErrorBody;

use crate::broca_credentials::{SharedBrocaCredentials, EXPLICIT_PROVIDER_CREDENTIAL_UNRESOLVED};
use crate::storage_answers::StoreFailure;

/// A provider that is not a key-pool provider asked for a key.
pub const NOT_A_POOL_PROVIDER: &str = "not_a_pool_provider";

/// How long a lease counts as a run in flight. The run may be longer or
/// shorter: the count only spreads new sessions across the keys.
pub const LEASE_MS: i64 = 10 * 60_000;
/// How long an idle session keeps its workspace (the account-selection affinity
/// uses the same seven days).
pub const AFFINITY_IDLE_MS: i64 = 7 * 24 * 60 * 60_000;

/// A typed refusal: the error frame's code, message and detail.
#[derive(Debug, Clone, PartialEq)]
pub struct PoolRefusal {
    pub code: String,
    pub message: String,
    pub detail: Option<Value>,
}

pub(crate) fn refusal(code: &str, message: String) -> PoolRefusal {
    PoolRefusal {
        code: code.into(),
        message,
        detail: None,
    }
}

fn store_refusal(failure: StoreFailure) -> PoolRefusal {
    let ErrorBody {
        code,
        message,
        detail,
    } = failure.body();
    PoolRefusal {
        code,
        message,
        detail,
    }
}

/// Whether `provider` is a key-pool provider: one with no catalog rows of its
/// own that borrows a catalog provider's rows through its credentials' `serves`
/// vendor (`catalog_targets`, from
/// [`crate::broca_credentials::BrocaCredentials::catalog_targets`]). Broca does
/// not know such a name; it is reached only as one of the vault keys mapped to
/// it, pinned on every send. Whether automatic selection may choose it is a
/// separate question, answered by `model_routing.exclude`.
pub fn is_pool_provider(catalog_targets: &BTreeMap<String, String>, provider: &str) -> bool {
    striatum_core::score_alias::alias_target(catalog_targets, provider).is_some()
}

/// One granted key and the launch target that pins it.
#[derive(Debug, Clone, PartialEq)]
pub struct PoolGrant {
    pub lease_id: String,
    pub credential_id: String,
    pub workspace: String,
    pub valid_until_ms: i64,
    pub runner: RunnerModel,
}

pub struct PoolCtx<'a> {
    pub config: Option<&'a crate::config_overrides::LiveConfig>,
    pub store: &'a SqliteRouteStateStore,
    pub credentials: &'a SharedBrocaCredentials,
    /// Each provider with no catalog rows that resolved to a catalog provider.
    pub catalog_targets: &'a BTreeMap<String, String>,
    pub now_ms: i64,
}

fn exhausted(provider: &str, blocked: &[PoolBlockedKey]) -> PoolRefusal {
    let keys = blocked
        .iter()
        .map(|block| match block.reset_at_ms {
            Some(at) => format!(
                "{} {} until {}",
                block.credential_id,
                block.reason,
                crate::account_selection::rfc3339(at)
            ),
            None => format!("{} {}", block.credential_id, block.reason),
        })
        .collect::<Vec<_>>();
    let earliest = blocked.iter().filter_map(|block| block.reset_at_ms).min();
    PoolRefusal {
        code: EXPLICIT_PROVIDER_POOL_EXHAUSTED.into(),
        message: format!(
            "no admissible key for {provider}: {}; the subscription logins are never used instead",
            keys.join("; ")
        ),
        detail: Some(json!({
            "provider": provider,
            "keys": blocked,
            "earliestResetAtMs": earliest,
        })),
    }
}

/// Lease a key of `provider` for the next run of `session` and build the launch
/// target that pins it.
#[cfg(test)]
pub fn acquire(
    ctx: &PoolCtx<'_>,
    provider: &str,
    model: &str,
    variant: Option<&str>,
    session: &str,
) -> Result<PoolGrant, PoolRefusal> {
    acquire_with_class(ctx, provider, model, variant, session, None, None, None)
}

fn retain_pool_keys(
    provider: &str,
    target: &str,
    keys: &mut Vec<striatum_core::key_pool::PoolKey>,
    allowed: Option<&std::collections::HashSet<String>>,
) -> Result<(), PoolRefusal> {
    // A key that serves another provider than the one the provider borrows
    // rows from would price and route on one provider and send on another.
    if let Some(stray) = keys.iter().find(|key| {
        striatum_core::runner::RunnerAuthPin::from_credential_id(&key.credential_id)
            .is_none_or(|(served, _)| served != target)
    }) {
        return Err(refusal(
            EXPLICIT_PROVIDER_CREDENTIAL_UNRESOLVED,
            format!(
                "provider {provider} maps to credential {}, which is not a method:{target}[:account] id; the provider borrows its rows from {target}",
                stray.credential_id
            ),
        ));
    }
    if let Some(allowed) = allowed {
        // The store reuses leases and affinity only among the keys it is given.
        keys.retain(|key| allowed.contains(&key.credential_id));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn filter_pool_keys(
    provider: &str,
    target: &str,
    model: &str,
    route: Option<striatum_core::RouteId<&str>>,
    now_ms: i64,
    keys: Vec<striatum_core::key_pool::PoolKey>,
    fences: &[striatum_core::route_state_store::CredentialEntitlementFence],
    clocks: &[striatum_store::FenceRecheck],
    classes: Option<&crate::account_selection::ClassContext>,
    accounts: &std::collections::BTreeMap<String, String>,
) -> (
    Vec<striatum_core::key_pool::PoolKey>,
    Vec<PoolBlockedKey>,
    Vec<striatum_store::RecoveredOrigin>,
) {
    let mut recovered = Vec::new();
    let (refused, keys): (Vec<_>, Vec<_>) = keys.into_iter().partition(|key| {
        if let Some(classes) = classes {
            let account = accounts
                .get(&key.credential_id)
                .map_or(key.workspace.as_str(), String::as_str);
            if !classes.pool_fences_allow(
                &[provider, target],
                model,
                account,
                &key.credential_id,
                route,
            ) {
                return true;
            }
            recovered.extend(classes.recovered_pool_origins(
                provider,
                model,
                account,
                &key.credential_id,
                route,
            ));
            recovered.extend(classes.recovered_pool_origins(
                target,
                model,
                account,
                &key.credential_id,
                route,
            ));
            return false;
        }
        fences.iter().any(|fence| {
            fence.provider_id == provider
                && fence.credential_id == key.credential_id
                && clocks.iter().any(|clock| {
                    clock.kind == "credential"
                        && clock.provider == provider
                        && clock.credential_id.as_deref() == Some(&key.credential_id)
                        && clock.due_at() > now_ms
                })
        })
    });
    let refused: Vec<PoolBlockedKey> = refused
        .into_iter()
        .map(|key| PoolBlockedKey {
            reason: crate::credential_fences::rejection_reason(
                fences,
                fences
                    .iter()
                    .find(|fence| {
                        fence.credential_id == key.credential_id
                            && (fence.provider_id == provider || fence.provider_id == target)
                    })
                    .map_or(provider, |fence| fence.provider_id.as_str()),
                std::slice::from_ref(&key.credential_id),
            )
            .into(),
            reset_at_ms: classes
                .as_ref()
                .and_then(|classes| {
                    classes.pool_recheck_hint(
                        &[provider, target],
                        model,
                        accounts
                            .get(&key.credential_id)
                            .map_or(key.workspace.as_str(), String::as_str),
                        &key.credential_id,
                    )
                })
                .or_else(|| {
                    clocks
                        .iter()
                        .filter(|clock| {
                            [provider, target].contains(&clock.provider.as_str())
                                && clock.applies(
                                    &clock.provider,
                                    &key.workspace,
                                    &key.credential_id,
                                    model,
                                )
                        })
                        .map(|clock| clock.due_at())
                        .filter(|at| *at > now_ms)
                        .max()
                }),
            credential_id: key.credential_id,
        })
        .collect();
    (keys, refused, recovered)
}

/// A fresh session can use only keys the lease path would admit without
/// claiming a recheck. Keep the due block's reason, not a fictional deadline.
#[allow(clippy::too_many_arguments)]
pub(crate) fn pick_captured_key(
    provider: &str,
    target: &str,
    model: &str,
    route: striatum_core::RouteId<&str>,
    now: i64,
    listed: Result<Vec<striatum_core::key_pool::PoolKey>, PoolRefusal>,
    allowed: &std::collections::HashSet<String>,
    view: &striatum_store::PoolKeyView,
    classes: Option<&crate::account_selection::ClassContext>,
    accounts: &std::collections::BTreeMap<String, String>,
) -> Result<striatum_core::key_pool::PoolPick, PoolRefusal> {
    use striatum_core::key_pool::{
        key_block, pick_pool_key, POOL_KEY_BILLING_EXHAUSTED, POOL_KEY_RATE_LIMITED,
    };
    let mut keys = listed?;
    retain_pool_keys(provider, target, &mut keys, Some(allowed))?;
    let fences = classes.map_or(&[] as &[_], |classes| classes.refusals.as_slice());
    let (keys, refused, recovered) = filter_pool_keys(
        provider,
        target,
        model,
        Some(route),
        now,
        keys,
        fences,
        &view.rechecks,
        classes,
        accounts,
    );
    let mut considered = Vec::new();
    let mut due = std::collections::BTreeMap::new();
    let mut states = std::collections::BTreeMap::new();
    for mut key in keys {
        let account = accounts
            .get(&key.credential_id)
            .map_or(key.workspace.as_str(), String::as_str);
        let origins: Vec<_> = view
            .rechecks
            .iter()
            .filter(|origin| {
                let named = origin
                    .credential_id
                    .as_deref()
                    .filter(|id| {
                        (origin.quota
                            || matches!(
                                origin.kind.as_str(),
                                "account_route" | "non_quota_route" | "transient_route"
                            ))
                            && accounts.get(*id).is_some_and(|id| id == account)
                    })
                    .unwrap_or(&key.credential_id);
                origin.applies_to_probe_route(Some(route))
                    && origin.applies(&origin.provider, account, named, model)
                    && origin.principal.is_none()
                    && origin.size_class.is_none()
                    && !recovered.iter().any(|(kind, id, evidence)| {
                        *kind == origin.kind
                            && *id == origin.origin_key
                            && *evidence == origin.evidence
                    })
            })
            .collect();
        let mut state = view
            .states
            .get(&key.credential_id)
            .cloned()
            .unwrap_or_default();
        let quota_at = striatum_store::FenceRecheck::quota_group_at(origins.iter().copied(), None);
        for origin in &origins {
            let field = if origin.kind == "pool_rate" {
                &mut state.cooldown_until_ms
            } else {
                &mut state.walled_until_ms
            };
            *field = Some(field.unwrap_or(0).max(if origin.quota {
                quota_at
            } else {
                origin.due_at()
            }));
        }
        if key_block(&key, &state, now).is_none() && !origins.is_empty() {
            let rate = origins.iter().all(|origin| origin.kind == "pool_rate");
            let block = PoolBlockedKey {
                credential_id: key.credential_id.clone(),
                reason: (if rate {
                    POOL_KEY_RATE_LIMITED
                } else {
                    POOL_KEY_BILLING_EXHAUSTED
                })
                .into(),
                reset_at_ms: origins
                    .iter()
                    .filter_map(|origin| origin.reset_check_at)
                    .filter(|at| *at > now)
                    .max(),
            };
            due.insert(key.credential_id.clone(), block);
            // Keep the key's contribution to its workspace's load even when
            // the picker cannot select it. Return its real evidence below.
            key.vault_state = "probe_required".into();
        }
        states.insert(key.credential_id.clone(), state);
        considered.push(key);
    }
    pick_pool_key(&considered, &states, None, now).map_err(|mut blocked| {
        for block in &mut blocked {
            if let Some(evidence) = due.remove(&block.credential_id) {
                *block = evidence;
            }
        }
        blocked.extend(refused);
        exhausted(provider, &blocked)
    })
}

/// Lease only among the keys in the class that priced this selection, if it
/// picked a class.
#[allow(clippy::too_many_arguments)]
pub(crate) fn acquire_with_class(
    ctx: &PoolCtx<'_>,
    provider: &str,
    model: &str,
    variant: Option<&str>,
    session: &str,
    allowed_credentials: Option<&std::collections::HashSet<String>>,
    route: Option<striatum_core::RouteId<&str>>,
    cost: Option<striatum_store::CostRestriction>,
) -> Result<PoolGrant, PoolRefusal> {
    #[cfg(test)]
    crate::routing_v1::pin_search_trace::count(
        crate::routing_v1::pin_search_trace::Event::PoolLease,
    );
    let keys = {
        let credentials = ctx.credentials.lock().map_err(|_| {
            refusal(
                EXPLICIT_PROVIDER_CREDENTIAL_UNRESOLVED,
                format!(
                    "no vault credential resolves provider {provider}: credential cache poisoned"
                ),
            )
        })?;
        credentials
            .pool_keys(provider, ctx.now_ms.max(0) as u64)
            .map(|mut keys| {
                if cost.is_some() {
                    // A relisting can change the charge basis after preflight.
                    keys.retain(|key| {
                        allowed_credentials.is_some_and(|ids| ids.contains(&key.credential_id))
                            && credentials.listed_credentials().iter().any(|row| {
                                row.id == key.credential_id
                                    && crate::plan_coverage::key_plan_covered(row)
                            })
                    });
                }
                keys
            })
            .map_err(|(code, message)| refusal(&code, message))
    };
    let Some(target) =
        striatum_core::score_alias::alias_target(ctx.catalog_targets, provider).map(str::to_string)
    else {
        // Pool membership comes from the vault listing. When the listing is
        // unread, stale or maps no key to the provider, that is the refusal:
        // the provider may well resolve once the listing says so.
        keys?;
        return Err(refusal(
            NOT_A_POOL_PROVIDER,
            format!(
                "{provider} is not a key-pool provider: it has catalog rows of its own, or its credentials' serves vendors name no single catalog provider"
            ),
        ));
    };
    let mut keys = keys?;
    retain_pool_keys(provider, &target, &mut keys, allowed_credentials)?;
    // A key the provider refused permanently (no entitlement, or no balance) is
    // fenced until its vault listing changes: only the pool's other keys are leased.
    let fences = crate::credential_fences::live(ctx.store, ctx.credentials)
        .map_err(|error| store_refusal(StoreFailure::from(error).within("key pool")))?;
    let clocks = crate::account_state::published(ctx.store, ctx.now_ms)
        .and_then(|blocks| blocks.fence_rechecks())
        .map_err(|error| store_refusal(error.into()))?;
    let classes = ctx
        .config
        .map(|config| {
            crate::account_selection::ClassContext::load(
                ctx.store,
                ctx.credentials,
                std::sync::Arc::new(config.clone()),
                crate::ACCOUNT_QUOTA.get(),
                ctx.now_ms,
            )
        })
        .transpose()
        .map_err(store_refusal)?;
    let accounts = classes
        .as_ref()
        .map(|classes| classes.probe_accounts())
        .unwrap_or_default();
    let (keys, refused, recovered) = if cost.is_some() {
        // The writer checks standing blocks for a covered lease without probing.
        (keys, Vec::new(), Vec::new())
    } else {
        filter_pool_keys(
            provider,
            &target,
            model,
            route,
            ctx.now_ms,
            keys,
            &fences,
            &clocks,
            classes.as_ref(),
            &accounts,
        )
    };
    if keys.is_empty() && !refused.is_empty() {
        return Err(exhausted(provider, &refused));
    }
    let outcome = crate::account_writer::pool_acquire_for_route(
        ctx.store,
        &PoolAcquire {
            provider,
            session_id: session,
            keys: &keys,
            now_ms: ctx.now_ms,
            lease_ms: LEASE_MS,
            affinity_idle_ms: AFFINITY_IDLE_MS,
        },
        &[provider, &target],
        model,
        &recovered,
        &accounts,
        route,
        cost,
    )
    .map_err(|error| store_refusal(StoreFailure::from(error).within("key pool")))?;
    let lease = match outcome {
        PoolAcquireOutcome::Leased(lease) => lease,
        PoolAcquireOutcome::Exhausted(mut blocked) => {
            blocked.extend(refused);
            return Err(exhausted(provider, &blocked));
        }
    };
    if let (Some(from), Some(reason)) = (&lease.moved_from, &lease.move_reason) {
        eprintln!(
            "[striatum] key pool {provider}: session {session} moved from workspace {from} to {} ({reason})",
            lease.workspace
        );
    }
    let runner = RunnerModel::pinned(&lease.credential_id, model, variant)
        .expect("pool keys were checked to parse as credential ids");
    Ok(PoolGrant {
        lease_id: lease.lease_id,
        credential_id: lease.credential_id,
        workspace: lease.workspace,
        valid_until_ms: lease.valid_until_ms,
        runner,
    })
}
