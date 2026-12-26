//! Negative-only proof from the published vault and quota evidence.

use super::{
    block_recovery, normalize, roster, ClassContext, Ctx, Fence, GeneralWindow, ResetTime,
};
use crate::account_quota::{self, AccountEntry, RosterPoll, VaultRoster};
use crate::broca_credentials::{credential_serves_fact, AuthCatalog};
use cortexkit_claustrum_client::ListedCredential;
use striatum_core::accounts::{decision::AgeBand, quota_now::age_band, PoolKey};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Block {
    pub recheck_at: i64,
    pub resets_at: i64,
    pub window: GeneralWindow,
}

impl Block {
    /// Recheck as soon as any evidence expires. On one login both limits
    /// have to clear; across logins a single usable path is enough.
    fn combine(self, other: Self, pick: fn(Reset, Reset) -> Reset) -> Self {
        let (resets_at, window) = pick(self.reset(), other.reset());
        Self {
            recheck_at: self.recheck_at.min(other.recheck_at),
            resets_at,
            window,
        }
    }

    fn reset(self) -> Reset {
        (self.resets_at, self.window)
    }
}

type Reset = (i64, GeneralWindow);

/// A next check time only when every serving credential has a binding general
/// quota wall. An inconclusive read says nothing about whether work can run.
pub(crate) fn proof(ctx: &Ctx<'_>, provider: &str, model: &str) -> Option<Block> {
    let classes = ctx.classes.as_ref()?;
    let now = ctx.now_ms.max(classes.now_ms);
    let provider = normalize(provider);
    let provider = provider.as_str();
    let model = classes.catalog_spelling(provider, model);
    let facts: Vec<_> = classes
        .facts()
        .filter(|fact| fact.provider_id == provider && fact.model_id == model)
        .collect();
    if facts.is_empty()
        || classes.media_route
        || classes.quota_without_source().is_some()
        || classes.credentials.runner_serves.values().any(|serves| {
            // A keyless placement on this provider is enough to abstain. No
            // request-selected runner or harness can narrow the proof.
            serves.keyless_providers(now).any(|p| p == provider)
        })
    {
        return None;
    }

    let quota = &classes.quota;
    let vault = quota.roster.as_ref()?;
    let listing = quota.binding_listing.as_ref()?;
    let (view, listed_at) = classes.credentials.listing_version()?;
    let now_unsigned = u64::try_from(now).ok()?;
    if vault.view != view
        || listing.view != view
        || !listing.undecodable_credentials.is_empty()
        || !matches!(quota.roster_poll, RosterPoll::Listed { .. })
        || !(0..account_quota::ROSTER_MAX_AGE_MS).contains(&now.saturating_sub(vault.fetched_at_ms))
        || listed_at > now_unsigned
        || !classes.credentials.listing_is_fresh(now_unsigned)
    {
        return None;
    }

    // Selection and runners resolve legacy `serves` against different
    // catalogs. Include both sets before any class, tier, or runner filter.
    let runner_catalog: AuthCatalog = classes.facts().collect();
    let mut earliest = None::<Block>;
    for row in classes.credentials.listed_credentials() {
        if facts.iter().any(|fact| {
            [&classes.catalog.auth, &runner_catalog]
                .iter()
                .any(|catalog| credential_serves_fact(row, fact, catalog, &classes.credentials))
        }) {
            let deadline = credential_deadline(classes, vault, provider, model, row, now)?;
            earliest =
                Some(earliest.map_or(deadline, |prior| prior.combine(deadline, std::cmp::min)));
        }
    }
    earliest
}

fn credential_deadline(
    classes: &ClassContext,
    vault: &VaultRoster,
    provider: &str,
    model: &str,
    row: &ListedCredential,
    now: i64,
) -> Option<Block> {
    if row.credential_type != "oauth"
        || row
            .auth_method
            .as_deref()
            .is_none_or(striatum_core::billing::is_api_metered_auth_method)
    {
        return None;
    }
    // The published join already carries seat keys, not workspace IDs. Require
    // an unambiguous active vault identity and a reading for that same key.
    let account = classes.joined_account_id(&row.id)?;
    if row.account_id.as_deref().is_some_and(|id| id != account) {
        return None;
    }
    let quota = &classes.quota;
    let mut readings =
        quota.readings.readings.iter().filter(|(_, reading)| {
            reading.account_id == account && reading.tombstoned_at_ms.is_none()
        });
    let (key, reading) = readings.next()?;
    let identity = account_quota::identity_for_reading(vault, reading)?;
    let verdict = quota.stable_verdict(key, reading);
    if readings.next().is_some()
        || reading.routing_provider() != Some(provider)
        || verdict.tombstoned
        || verdict.binding_conflict
        || row.refresh_adapter.as_deref() != Some(&identity.refresh_adapter)
        || !identity.active_credential_ids.contains(&row.id)
        || quota.vault_credential_serves(identity, &row.id, provider) == Some(false)
    {
        return None;
    }

    let entry: AccountEntry = serde_json::from_value(reading.entry.clone()).ok()?;
    let observed = striatum_core::quota_extract::parse_rfc3339_ms(entry.fetched_at.as_deref()?)?;
    let policy = classes.config.allocator_policy_ref(provider);
    let usage = entry.usage.as_ref()?;
    if entry.has_error()
        || entry.stale.is_some()
        || observed > now
        || !matches!(
            age_band(Some(observed), now, policy),
            Ok((AgeBand::Full, _, _))
        )
        || block_recovery::route_is_pooled(Some(usage), provider, model)
        || entry.has_unmetered_pools()
        || entry.spend.iter().any(potential_paid_pool)
        || usage
            .extra_rate_windows
            .iter()
            .flatten()
            .any(|extra| extra.window.is_some() && extra.id.as_deref().is_none_or(str::is_empty))
    {
        return None;
    }
    let quota_reading = roster::quota_reading_from_entry(&entry, account, None, &[])?;
    if quota_reading.error_class.is_some() {
        return None;
    }

    let origins: Vec<_> = classes
        .rechecks
        .iter()
        .filter(|origin| classes.origin_applies(origin, provider, account, &row.id, model))
        .collect();
    if origins
        .iter()
        .any(|origin| classes.origin_due(origin, account, model))
    {
        return None;
    }

    classes
        .fences
        .get(provider)?
        .iter()
        .filter_map(|fence| {
            if fence.account_id != account
                || fence.observed_at_ms > observed
                || !origins.iter().any(|origin| {
                    origin.kind == "account"
                        && origin.quota
                        && origin.provider == provider
                        && origin.evidence_at == fence.observed_at_ms
                        && classes.origin_has_binding_reading(origin, account)
                })
                || block_recovery::block_cleared(fence, Some(&quota_reading), now, policy).is_some()
            {
                return None;
            }
            let windows = quota_reading.general_windows.as_deref()?;
            [
                (GeneralWindow::FiveHour, "five_hour"),
                (GeneralWindow::SevenDay, "weekly"),
            ]
            .into_iter()
            .find_map(|(period, kind)| {
                if fence.pool.as_ref() != Some(&PoolKey::general(period)) {
                    return None;
                }
                let mut matching = windows
                    .iter()
                    .filter(|w| w.window_minutes == period.window_minutes());
                let window = matching.next()?;
                let reset = window.resets_at.at_ms()?;
                if matching.next().is_some()
                    || window.used_percent != 100.0
                    || window.window_kind.as_deref().is_some_and(|value| value != kind)
                    // A wall from before this window does not confirm that the
                    // newly full window has actually refused a send.
                    || fence.observed_at_ms < reset.saturating_sub(i64::from(period.window_minutes()) * 60_000)
                {
                    return None;
                }
                Some(Block {
                    recheck_at: deadline(fence, reset, now)?,
                    resets_at: reset,
                    window: period,
                })
            })
        })
        .reduce(|prior, next| prior.combine(next, std::cmp::max))
}

fn deadline(fence: &Fence, reading_reset: i64, now: i64) -> Option<i64> {
    let reset = match fence.reset {
        ResetTime::At(at) => at.min(reading_reset),
        ResetTime::Missing => reading_reset,
        ResetTime::Unparsable => return None,
    };
    (reset > now).then_some(reset)
}

fn potential_paid_pool(pool: &serde_json::Value) -> bool {
    // The policy switch permits paid draws; it does not supply a balance.
    // An explicitly closed or empty pool cannot serve, but an open pool with
    // an unstated balance is not proof that paid service is unavailable.
    (matches!(pool["id"].as_str(), Some("credits" | "extra_usage"))
        || pool["funding"] == "purchased")
        && pool["spendable"].as_bool() != Some(false)
        && pool["remaining"]["minor"]
            .as_i64()
            .is_none_or(|minor| minor > 0)
}

#[cfg(test)]
#[path = "pool_block_tests.rs"]
mod tests;
