//! The last days' recorded demands, read on the blocking pool. A delayed
//! warmup fills the same store cache that an early page can fill on demand.

use super::*;
use striatum_store::{RecordedDemand, RECORDED_DEMAND_DAYS};

const WARMUP_DELAY: std::time::Duration = std::time::Duration::from_secs(60);

pub(crate) async fn warm_recorded_demands_after_delay(store: crate::SharedStore) {
    tokio::time::sleep(WARMUP_DELAY).await;
    let warming = Arc::clone(&store);
    let read = crate::stage_timing::spawn_job_blocking(move || {
        warming.warm_recorded_demands(crate::now_ms() as i64)
    })
    .await;
    if store.recorded_demand_reads_stopped() {
        return;
    }
    match read {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::warn!(%error, "could not warm recorded request counts"),
        Err(error) => tracing::warn!(%error, "warming recorded request counts stopped"),
    }
}

pub(super) struct Jobs {
    /// How many days are counted: never more than routing keeps.
    pub days: u32,
    demands: Vec<RecordedDemand>,
}

/// `None` when the counts can't be read; the page then shows none.
#[cfg(test)]
pub(super) async fn read(deps: &Deps<'_>) -> Option<Jobs> {
    read_at(deps, super::super::now_ms()).await
}

pub(super) async fn read_at(deps: &Deps<'_>, now: u64) -> Option<Jobs> {
    let store = Arc::clone(deps.store);
    let kept = crate::retention::retention_windows(deps.operator_config_path);
    let days = u32::try_from(kept.model_route_decisions_days)
        .unwrap_or(u32::MAX)
        .min(RECORDED_DEMAND_DAYS);
    let read =
        crate::stage_timing::spawn_job_blocking(move || store.recorded_demands(now as i64, days))
            .await;
    if deps.store.recorded_demand_reads_stopped() {
        return None;
    }
    match read {
        Ok(Ok(demands)) => Some(Jobs { days, demands }),
        Ok(Err(error)) => {
            tracing::warn!(%error, "the settings page can't count recorded requests");
            None
        }
        Err(error) => {
            tracing::warn!(%error, "counting recorded requests for the settings page stopped");
            None
        }
    }
}

/// How often a task asked for one difficulty.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Demand {
    pub iq: u8,
    pub eq: u8,
    pub requests: u64,
}

impl Jobs {
    /// The demands of one of the listed `tasks`. A request for a name that isn't
    /// listed ran under the nearest listed task above it, so it counts there.
    pub(super) fn of(&self, task: &tasks::Task, tasks: &[tasks::Task]) -> Vec<Demand> {
        let mut found: BTreeMap<(u8, u8), u64> = BTreeMap::new();
        for demand in &self.demands {
            if tasks::nearest(tasks, &demand.consumer).is_some_and(|near| near.id == task.id) {
                *found.entry((demand.iq, demand.eq)).or_default() += demand.requests;
            }
        }
        found
            .into_iter()
            .map(|((iq, eq), requests)| Demand { iq, eq, requests })
            .collect()
    }
}

/// The EQ in the middle of all requests; the lower one of an even count.
pub(super) fn median_eq(demands: &[Demand]) -> Option<u8> {
    let mut by_eq: Vec<(u8, u64)> = demands.iter().map(|d| (d.eq, d.requests)).collect();
    by_eq.sort_unstable();
    let total: u64 = by_eq.iter().map(|(_, requests)| requests).sum();
    let mut before = 0;
    by_eq.into_iter().find_map(|(eq, requests)| {
        before += requests;
        (before * 2 >= total && total > 0).then_some(eq)
    })
}
