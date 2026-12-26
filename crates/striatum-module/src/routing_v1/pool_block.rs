//! A negative check before handing off a message. A false result does not
//! select an account or establish that a runner will be able to send.

use super::{quota_retry_hint, Caller, Deps};
use crate::account_selection::{ClassContext, Ctx, Sweep};
use crate::storage_answers::StoreFailure;
use cortexkit_role_routing::errors::{Refusal, RefusalCode};
use cortexkit_role_routing::pool_block::{
    parse_pool_block_request, PoolBlockAnswer, PoolBlockReset,
};
use serde_json::{value::RawValue, Value};
use std::num::NonZeroU64;

#[derive(serde::Deserialize)]
struct Envelope<'a> {
    method: String,
    #[serde(borrow)]
    params: &'a RawValue,
}

#[derive(PartialEq, Eq)]
enum Reader {
    Coordination,
    Runner,
}

fn authorize(caller: &Caller, deps: &Deps<'_>) -> Result<Reader, Refusal> {
    if caller.scope.is_none()
        && caller.scope_authority.is_none()
        && caller.own
        && caller.binding_is_current()
    {
        if caller.principal == "reserved:prefrontal" {
            return Ok(Reader::Coordination);
        }
        // Settings and a remembered declaration can keep account reporting
        // open through a restart. Neither proves a runner is enrolled now.
        if caller.attested_module().is_some_and(|module| {
            deps.broca_credentials
                .lock()
                .is_ok_and(|credentials| credentials.catalog_enrolled_runners.contains_key(module))
        }) {
            return Ok(Reader::Runner);
        }
    }
    Err(Refusal::new(
        RefusalCode::AccountNotAuthorized,
        "Only Agent Coordination or a verified model runner can check for a pool-wide block.",
    ))
}

fn unavailable(error: impl Into<StoreFailure>) -> Refusal {
    let mut refusal = super::store_refusal(error);
    if refusal.code.as_str() == "store_error" {
        refusal.message = "The pool check could not read routing state.".into();
    }
    refusal
}

pub(super) fn read(body: &[u8], caller: &Caller, deps: &Deps<'_>) -> Result<Value, Refusal> {
    authorize(caller, deps)?;
    let envelope: Envelope<'_> = serde_json::from_slice(body)
        .map_err(|_| Refusal::invalid_request("params", "Expected one pool check."))?;
    if envelope.method != cortexkit_role_routing::ops::ROUTE_POOL_BLOCK {
        return Err(Refusal::invalid_request("method", "Expected a pool check."));
    }
    let input = parse_pool_block_request(envelope.params.get().as_bytes())?;
    let config = super::operator_config(deps);
    let flags = config.account_flags();
    let policy = config.allocator_policy(&input.provider.trim().to_ascii_lowercase());
    // Admission may repair stale evidence. Keep those repairs on the same
    // private snapshot used for previews, never on a live account writer.
    let now_ms = super::now_ms() as i64;
    let sweep = Sweep::capture(deps.store).map_err(unavailable)?;
    let catalog = deps.store.get_selection_catalog().map_err(unavailable)?;
    let accounts = crate::ACCOUNT_QUOTA.get();
    let classes = ClassContext::read_for_sweep(
        deps.store,
        deps.broca_credentials,
        config,
        accounts,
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
    let proof = crate::account_selection::pool_block::proof(&ctx, &input.provider, &input.model);
    let reader = authorize(caller, deps)?;
    let now = super::now_ms();
    let retry = proof
        .and_then(|block| u64::try_from(block.recheck_at).ok())
        .and_then(|ms| quota_retry_hint(Some(ms), now))
        .filter(|ms| *ms > now)
        .and_then(|ms| NonZeroU64::new((ms - now).div_ceil(1000)));
    // Agent Coordination's strict reader rejects any extra member. Only a
    // runner needs the provider's time for the message shown to the person.
    let answer = match (reader, retry, proof) {
        (Reader::Runner, Some(_), Some(block)) => {
            let window = serde_json::to_value(block.window).map_err(unavailable)?;
            match (window.as_str(), u64::try_from(block.resets_at)) {
                (Some(name), Ok(at)) if at > now => {
                    PoolBlockAnswer::blocked_until(PoolBlockReset::new(name, at), retry)
                }
                _ => PoolBlockAnswer::blocked(retry),
            }
        }
        (_, Some(_), _) => PoolBlockAnswer::blocked(retry),
        _ => PoolBlockAnswer::no_proof(),
    };
    serde_json::to_value(answer).map_err(unavailable)
}
