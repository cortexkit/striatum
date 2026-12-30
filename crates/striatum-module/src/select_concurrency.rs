//! Read-only select capacity. Selection deliberately never touches waiters.

use striatum_core::concurrency_availability::{AccountConcurrency, ConcurrencyAvailability};
use striatum_core::model_router::{NoRouteError, RouteFailureReason};

#[derive(Default)]
pub(crate) struct CapacityViews {
    exempt: ConcurrencyAvailability,
    // Both attempts share one map until a full route has an eligible account
    // inside the reserve. Without a reserve there is no second map to build.
    respecting: Option<ConcurrencyAvailability>,
}

impl CapacityViews {
    pub(crate) fn has_limits_in_effect(&self) -> bool {
        !self.exempt.full_routes.is_empty() || !self.for_attempt(true).full_routes.is_empty()
    }

    pub(crate) fn for_attempt(&self, respects_keep_free: bool) -> &ConcurrencyAvailability {
        if respects_keep_free {
            self.respecting.as_ref().unwrap_or(&self.exempt)
        } else {
            &self.exempt
        }
    }
}

pub(crate) fn pin_capacity(
    pin: &str,
    facts: &[striatum_core::ModelFact],
) -> Option<striatum_core::CapacityId> {
    crate::work_model_pin::parse_pin(pin, facts).map_or_else(
        || striatum_core::CapacityId::from_legacy_key(pin).map(|id| id.to_owned_id()),
        |route| {
            Some(striatum_core::CapacityId::from_parts(
                route.provider,
                route.model,
            ))
        },
    )
}

pub(crate) fn considered(
    fact: &striatum_core::ModelFact,
    available: &striatum_core::RouteSet,
    pin: Option<Option<&striatum_core::CapacityId>>,
) -> bool {
    let route = fact.route_id();
    if let Some(pin) = pin {
        return pin.is_some_and(|pin| pin.as_view() == *route.capacity());
    }
    available.contains(route)
}

/// An operator preview supplies its captured account-state snapshot. Live
/// requests load account state lazily only when a considered route has a cap
/// and at least one eligible account.
#[allow(clippy::too_many_arguments)]
pub(crate) fn capture_views_with_snapshot(
    store: &striatum_store::SqliteRouteStateStore,
    classes: Option<&crate::account_selection::ClassContext>,
    facts: &[striatum_core::ModelFact],
    priced: bool,
    now: i64,
    snapshot: Option<&crate::account_state::AccountState>,
    consider: impl Fn(&striatum_core::ModelFact) -> bool,
    account_source: impl FnMut(&striatum_core::ModelFact) -> Option<Vec<(String, bool)>>,
) -> striatum_core::RouteStateResult<CapacityViews> {
    let mut account_source = account_source;
    let mut availability = CapacityViews::default();
    let Some(classes) = classes else {
        return Ok(availability);
    };
    let caps = classes
        .credentials
        .concurrency_caps
        .resolved_for_settings(classes.config.concurrency_caps());
    if !caps.any_caps() {
        return Ok(availability);
    }
    let mut state = None;
    let mut checked = std::collections::HashSet::new();
    'capacity: for fact in facts {
        let provider = &fact.provider_id;
        if !caps.provider_can_cap(provider) || !consider(fact) {
            continue;
        }
        let model = fact.model_id.as_str();
        if !caps.model_can_cap(provider, model) {
            continue;
        }
        let capacity = *fact.route_id().capacity();
        if !checked.insert(capacity) {
            continue;
        }
        // An explicitly empty pool means this request has no eligible account,
        // not that unrestricted accounts can supply room.
        let accounts = account_source(fact).unwrap_or_else(|| {
            classes.select_accounts_by_kept_share(provider, model, priced, true)
        });
        if accounts.is_empty() {
            continue;
        }
        let state = if let Some(snapshot) = snapshot {
            snapshot
        } else {
            if state.is_none() {
                state = Some(crate::account_state::snapshot(store)?);
            }
            state.as_deref().unwrap()
        };
        let mut full = Vec::new();
        let mut room_inside_reserve = false;
        let mut has_reserve = false;
        for (account, kept) in accounts {
            has_reserve |= kept;
            let blocked = caps.cap(provider, &account, model).limit.and_then(|cap| {
                let count = state
                    .inflight
                    .count_for_model(&caps, provider, &account, model, now);
                ((count as u64) >= cap).then_some((count, cap))
            });
            let Some((count, cap)) = blocked else {
                if !kept {
                    // This account has room no matter which attempt uses it.
                    continue 'capacity;
                }
                room_inside_reserve = true;
                continue;
            };
            let ceiling = now.saturating_add(30_000);
            let reset = state
                .inflight
                .next_free_at(&caps, provider, &account, model, cap, now)
                .unwrap_or(ceiling)
                .min(ceiling);
            full.push((
                AccountConcurrency {
                    account_id: account,
                    count,
                    cap,
                    reset_at_ms: reset,
                },
                kept,
            ));
        }
        if has_reserve {
            let busy: Vec<_> = full
                .iter()
                .filter(|(_, kept)| !kept)
                .map(|(row, _)| row.clone())
                .collect();
            if !room_inside_reserve || !busy.is_empty() {
                let respecting = availability
                    .respecting
                    .get_or_insert_with(|| availability.exempt.clone());
                // If no accounts can serve outside the reserve, let the quota
                // scorer report the reserve instead of a concurrency wait.
                if !busy.is_empty() {
                    respecting.full_routes.insert(capacity.to_owned_id(), busy);
                }
            }
        } else if let Some(respecting) = &mut availability.respecting {
            respecting.full_routes.insert(
                capacity.to_owned_id(),
                full.iter().map(|(row, _)| row.clone()).collect(),
            );
        }
        if !room_inside_reserve {
            availability.exempt.full_routes.insert(
                capacity.to_owned_id(),
                full.into_iter().map(|(row, _)| row).collect(),
            );
        }
    }
    Ok(availability)
}

pub(crate) fn head(config: &crate::config_overrides::LiveConfig, consumer: &str) -> bool {
    crate::routing_v1::consumers::effective(config)
        .defaults_for(consumer)
        .priority
        .unwrap_or_default()
        == cortexkit_role_routing::declarations::ConsumerPriority::Interactive
}

pub(crate) fn record(
    surface: &str,
    consumer: &str,
    config: &crate::config_overrides::LiveConfig,
    error: &NoRouteError,
) {
    #[cfg(test)]
    crate::routing_v1::pin_search_trace::count(
        crate::routing_v1::pin_search_trace::Event::ConcurrencyRecord,
    );
    if error.reason != RouteFailureReason::ConcurrencyFull || head(config, consumer) {
        return;
    }
    let class = crate::routing_v1::consumers::effective(config)
        .defaults_for(consumer)
        .priority
        .unwrap_or_default();
    let routes: Vec<_> = error
        .rejected
        .iter()
        .filter(|r| r.reason == "concurrency_full")
        .map(|route| {
            let counts: serde_json::Value = route
                .detail
                .as_deref()
                .and_then(|detail| serde_json::from_str(detail).ok())
                .unwrap_or_default();
            serde_json::json!({"route":route.route_id.legacy_route_key(),"accounts":counts})
        })
        .collect();
    let detail =
        serde_json::json!({"surface":surface,"consumer":consumer,"class":class,"routes":routes});
    let event = if config.concurrency_caps().enforcement_enabled {
        "refused"
    } else {
        "would refuse"
    };
    crate::info_operator(format!("routing select concurrency {event} {detail}"));
}
