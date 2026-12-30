use super::{
    choice_digest, estimate, normalized_tier, pays_for_use, ModelFact, PlaneCatalog, Proposal,
    RouteTimeWindows, VerdictRequest,
};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

#[derive(Clone, Debug)]
pub(super) struct Check {
    limit: Limit,
    pub(super) paid_credits: Arc<AtomicBool>,
}

#[derive(Clone, Debug)]
enum Limit {
    Extension(Option<u64>),
    Step(Option<u64>),
    Run {
        nanos: u64,
        unit_rates: Option<estimate::TokenRates>,
    },
}

pub(super) struct Live<'a> {
    pub(super) route: (&'a str, &'a str, Option<&'a str>),
    pub(super) method: Option<&'a str>,
    pub(super) tier: Option<&'a str>,
    pub(super) input_tokens: u64,
    pub(super) select_task_usd: Option<f64>,
}

impl Check {
    pub(super) fn extension(nanos: Option<u64>) -> Self {
        Self {
            limit: Limit::Extension(nanos),
            paid_credits: Arc::default(),
        }
    }

    pub(super) fn priced(proposal: &Proposal, asked: &VerdictRequest) -> Self {
        let nanos = asked.est_cost_nanos;
        let limit = if asked.est_covers.is_some() {
            // A whole-run question uses a task total saved by route.select.
            // That total doesn't change when the catalog raises its rates.
            Limit::Run {
                nanos,
                unit_rates: proposal.standard_token_rates(),
            }
        } else {
            Limit::Step(Some(nanos))
        };
        Self {
            limit,
            paid_credits: Arc::default(),
        }
    }

    /// For a question asked while no price was known. It covers only work
    /// that still has no known price and the same payer.
    pub(super) fn unpriced() -> Self {
        Self {
            limit: Limit::Step(None),
            paid_credits: Arc::default(),
        }
    }

    pub(super) fn is_extension(&self) -> bool {
        matches!(self.limit, Limit::Extension(_))
    }

    pub(super) fn covers<'a>(
        &self,
        proposal: &Proposal,
        live: Live<'_>,
        subscription_covers: impl FnOnce() -> bool,
        price_inputs: impl FnOnce() -> (
            Option<ModelFact>,
            RouteTimeWindows,
            Option<&'a PlaneCatalog>,
        ),
    ) -> bool {
        let (provider, model, requested_model) = live.route;
        let route = choice_digest::RouteTerms::new(provider, model, requested_model, live.method);
        let paid_credits = self.paid_credits.load(Ordering::Relaxed);
        if route != proposal.route
            || paid_credits != proposal.uses_paid_credits
            || !pays_for_use(live.method, paid_credits, subscription_covers)
        {
            return false;
        }

        let (mut fact, time_windows, catalog) = price_inputs();
        if let (Some(tier), Some(fact), Some(catalog)) = (live.tier, &mut fact, catalog) {
            estimate::attach_mode_rates(fact, catalog, tier);
        }
        if normalized_tier(live.tier) == "standard"
            && fact.as_ref().is_some_and(estimate::is_explicitly_free)
        {
            // Free is within a quoted amount. It's still a newly known price
            // for an unpriced question and is not an extension of paid work.
            return matches!(self.limit, Limit::Step(Some(_)) | Limit::Run { .. });
        }
        let repriced = Proposal {
            fact,
            time_windows,
            input_tokens: live.input_tokens,
            select_task_usd: live.select_task_usd,
            chosen_tier: live.tier.map(str::to_owned),
            route,
            ..proposal.clone()
        };
        let now = crate::now_ms();
        match self.limit {
            Limit::Run { nanos, unit_rates } => {
                repriced
                    .whole_run_estimate(now)
                    .and_then(|estimate| estimate.nanos)
                    .is_some_and(|price| price <= nanos)
                    && match (repriced.standard_token_rates(), unit_rates) {
                        (Some(live), Some(asked)) => {
                            live.input <= asked.input && live.output <= asked.output
                        }
                        (None, None) => true,
                        _ => false,
                    }
            }
            Limit::Step(nanos) | Limit::Extension(nanos) => step_is_covered(&repriced, now, nanos),
        }
    }
}

fn step_is_covered(live: &Proposal, now: u64, asked: Option<u64>) -> bool {
    let profiles = crate::task_profile_refresh::cache().published_snapshot();
    live.step_estimate(now, profiles.as_deref(), || {})
        .is_ok_and(|estimate| match (estimate.nanos, asked) {
            (Some(live), Some(asked)) => live <= asked,
            (None, None) => true,
            _ => false,
        })
}
