//! A negative check for automatic inbox delivery. A false result does not
//! select an account or establish that a runner will be able to send.

use super::{quota_retry_hint, Caller, Deps};
use crate::account_selection::{ClassContext, Ctx, Sweep};
use cortexkit_role_routing::errors::{Refusal, RefusalCode};
use cortexkit_role_routing::pool_block::{parse_pool_block_request, PoolBlockAnswer};
use serde_json::{value::RawValue, Value};
use std::num::NonZeroU64;

#[derive(serde::Deserialize)]
struct Envelope<'a> {
    method: String,
    #[serde(borrow)]
    params: &'a RawValue,
}

fn authorize(caller: &Caller) -> Result<(), Refusal> {
    if caller.principal == "reserved:prefrontal"
        && caller.scope.is_none()
        && caller.scope_authority.is_none()
        && caller.current_binding_matches(true)
    {
        Ok(())
    } else {
        Err(Refusal::new(
            RefusalCode::AccountNotAuthorized,
            "Only Agent Coordination can check for a pool-wide block.",
        ))
    }
}

fn unavailable(error: impl std::fmt::Display) -> Refusal {
    let mut refusal = super::store_refusal(error);
    if refusal.code.as_str() == "store_error" {
        refusal.message = "The pool check could not read routing state.".into();
    }
    refusal
}

pub(super) fn read(body: &[u8], caller: &Caller, deps: &Deps<'_>) -> Result<Value, Refusal> {
    authorize(caller)?;
    let envelope: Envelope<'_> = serde_json::from_slice(body)
        .map_err(|_| Refusal::invalid_request("params", "Expected one pool check."))?;
    if envelope.method != cortexkit_role_routing::ops::ROUTE_POOL_BLOCK {
        return Err(Refusal::invalid_request("method", "Expected a pool check."));
    }
    let input = parse_pool_block_request(envelope.params.get().as_bytes())?;
    let config = crate::config_overrides::live_config(deps.routing_config_path);
    let flags = config.account_flags();
    let policy = config.allocator_policy(&input.provider.trim().to_ascii_lowercase());
    // Admission may repair stale evidence. Keep those repairs on the same
    // private snapshot used for previews, never on a live account writer.
    let now_ms = super::now_ms() as i64;
    let sweep = Sweep::capture(deps.store).map_err(unavailable)?;
    let catalog = deps
        .store
        .get_facts_with_generation()
        .map_err(unavailable)?;
    let accounts = crate::ACCOUNT_QUOTA.get();
    let classes = ClassContext::read_for_sweep(
        deps.store,
        deps.broca_credentials,
        config,
        accounts,
        catalog.facts.clone(),
        &catalog,
        now_ms,
        Some(&sweep),
    )
    .map_err(unavailable)?;
    let ctx = Ctx {
        store: deps.store,
        accounts,
        flags,
        policy: &policy,
        now_ms,
        classes: Some(classes),
    };
    let until =
        crate::account_selection::pool_block::blocked_until(&ctx, &input.provider, &input.model);
    authorize(caller)?;
    let now = super::now_ms();
    let retry = until
        .and_then(|ms| u64::try_from(ms).ok())
        .and_then(|ms| quota_retry_hint(Some(ms), now))
        .filter(|ms| *ms > now)
        .and_then(|ms| NonZeroU64::new((ms - now).div_ceil(1000)));
    let answer = match retry {
        Some(seconds) => PoolBlockAnswer::blocked(Some(seconds)),
        None => PoolBlockAnswer::no_proof(),
    };
    serde_json::to_value(answer).map_err(unavailable)
}
