//! Project page rows from a base pin result and exact effort and tier trials.

#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the private search engine projects rows after paging"
    )
)]

use cortexkit_role_routing::{
    errors::{Refusal, RefusalCode},
    service_tier::ServiceTier,
};
use serde_json::{Map, Value};
use striatum_core::{billing::RouteBilling, CapacityId, RouteId};

use super::{
    select::pin_trials::{BlockedPin, UsablePin},
    source_inventory::{Candidate, SourceInventory},
};

#[cfg(test)]
#[path = "row_details_tests.rs"]
mod tests;

#[derive(Debug)]
pub(super) struct Row {
    pub id: CapacityId,
    pub display_name: Option<String>,
    pub disposition: Disposition,
}

#[derive(Debug)]
pub(super) enum Disposition {
    Usable {
        billing: RouteBilling,
        variants: Vec<String>,
        default_variant: Option<String>,
        service_tiers: Vec<ServiceTier>,
    },
    Blocked {
        billing: Option<RouteBilling>,
        cause: Cause,
    },
}

#[derive(Debug)]
pub(super) struct Cause {
    pub code: RefusalCode,
    pub detail: Map<String, Value>,
}

/// The base result is already needed to order candidates. Reuse it rather than
/// selecting again when the candidate makes the page.
pub(super) fn project(
    inventory: &mut SourceInventory<'_>,
    candidate: &Candidate,
    base: Result<UsablePin, BlockedPin>,
) -> Result<Row, Refusal> {
    let id = candidate.id.as_view();
    let disposition = match base {
        Ok(base) => {
            let efforts = inventory
                .effort_candidates(id)
                .into_iter()
                .map(str::to_owned)
                .collect();
            usable_details(id, base, efforts, |pin, tier| inventory.trial(pin, tier))?
        }
        Err(blocked) => Disposition::Blocked {
            billing: blocked.billing,
            cause: Cause {
                code: blocked.refusal.code,
                detail: blocked.refusal.detail,
            },
        },
    };
    Ok(Row {
        id: candidate.id.clone(),
        display_name: candidate.display_name.clone(),
        disposition,
    })
}

fn usable_details(
    id: CapacityId<&str>,
    base: UsablePin,
    efforts: Vec<String>,
    mut trial: impl FnMut(
        RouteId<&str>,
        Option<ServiceTier>,
    ) -> Result<Result<UsablePin, BlockedPin>, Refusal>,
) -> Result<Disposition, Refusal> {
    let mut variants = Vec::new();
    for effort in efforts {
        let pin = RouteId::with_capacity(id, Some(effort.as_str()));
        if trial(pin, None)?.is_ok_and(|choice| choice.route.variant() == Some(effort.as_str())) {
            variants.push(effort);
        }
    }
    let default_variant = base
        .route
        .variant()
        .filter(|effort| variants.iter().any(|listed| listed == effort))
        .map(str::to_owned);

    let mut service_tiers = Vec::new();
    'tiers: for &tier in ServiceTier::ALL {
        // A pin can succeed with an account hold, but a tier counts only if
        // it can serve the base pin and every listed effort now.
        for effort in
            std::iter::once(None).chain(variants.iter().map(|effort| Some(effort.as_str())))
        {
            let pin = RouteId::with_capacity(id, effort);
            let delivers = trial(pin, Some(tier))?.is_ok_and(|choice| {
                choice.tier == Some(tier)
                    && !choice.account_held
                    && effort.is_none_or(|effort| choice.route.variant() == Some(effort))
            });
            if !delivers {
                continue 'tiers;
            }
        }
        service_tiers.push(tier);
    }
    service_tiers.sort_unstable_by_key(ServiceTier::as_str);
    Ok(Disposition::Usable {
        billing: base.billing,
        variants,
        default_variant,
        service_tiers,
    })
}
