use super::{
    choice_digest, estimate, normalized_tier, pays_for_use, EstCovers, PriceInputs, Proposal,
    VerdictRequest,
};

#[derive(Clone, Debug)]
pub(super) struct Check {
    limit: Limit,
    asked_output: Option<f64>,
}

#[derive(Clone, Debug)]
enum Limit {
    Extension(Option<u64>),
    Step(Option<u64>),
    Run {
        nanos: u64,
        unit_rates: Option<estimate::TokenRates>,
        normalize_tier: bool,
    },
    SearchStep(Option<u64>),
}

pub(super) struct Live<'a> {
    pub(super) route: (&'a str, &'a str, Option<&'a str>),
    pub(super) method: Option<&'a str>,
    pub(super) tier: Option<&'a str>,
    pub(super) input_tokens: u64,
    pub(super) select_task_usd: Option<f64>,
    pub(super) paid_credits: bool,
}

impl Check {
    pub(super) fn extension(nanos: Option<u64>, asked_output: Option<f64>) -> Self {
        Self {
            limit: Limit::Extension(nanos),
            asked_output,
        }
    }

    pub(super) fn priced(
        proposal: &Proposal,
        asked: &VerdictRequest,
        asked_output: Option<f64>,
    ) -> Self {
        let nanos = asked.est_cost_nanos;
        let limit = if asked.est_covers.is_some() {
            // A whole-run question uses a task total saved by route.select.
            // That total doesn't change when the catalog raises its rates.
            Limit::Run {
                nanos,
                unit_rates: proposal.standard_token_rates(),
                normalize_tier: false,
            }
        } else {
            Limit::Step(Some(nanos))
        };
        Self {
            limit,
            asked_output,
        }
    }

    /// For a question asked while no price was known. It covers only work
    /// that still has no known price and the same payer.
    pub(super) fn unpriced() -> Self {
        Self {
            limit: Limit::Step(None),
            asked_output: None,
        }
    }

    pub(super) fn search(
        asked: &VerdictRequest,
        omitted: bool,
        asked_rate_bits: Option<[u64; 2]>,
        asked_output: Option<f64>,
    ) -> Self {
        let limit = if asked.est_covers == Some(EstCovers::Run) {
            Limit::Run {
                nanos: asked.est_cost_nanos,
                unit_rates: asked_rate_bits.map(|[input, output]| estimate::TokenRates {
                    input: f64::from_bits(input),
                    output: f64::from_bits(output),
                    cache_read: None,
                }),
                // The search allocator makes the default tier explicit on
                // commit, even if the original proposal omitted it.
                normalize_tier: true,
            }
        } else {
            Limit::SearchStep((!omitted).then_some(asked.est_cost_nanos))
        };
        Self {
            limit,
            asked_output,
        }
    }

    pub(super) fn normalizes_tier(&self) -> bool {
        matches!(
            self.limit,
            Limit::Extension(_)
                | Limit::SearchStep(_)
                | Limit::Run {
                    normalize_tier: true,
                    ..
                }
        )
    }

    pub(super) fn covers<'a>(
        &self,
        proposal: &Proposal,
        live: Live<'_>,
        subscription_covers: impl FnOnce() -> bool,
        price_inputs: impl FnOnce(Option<u64>) -> PriceInputs<'a>,
    ) -> bool {
        let (provider, model, requested_model) = live.route;
        let route = choice_digest::RouteTerms::new(provider, model, requested_model, live.method);
        if route != proposal.route
            || live.paid_credits != proposal.uses_paid_credits
            || !pays_for_use(live.method, live.paid_credits, subscription_covers)
        {
            return false;
        }

        // Re-read the rates for the paid request's instant; the verdict's wait
        // must not move that request into another pricing window.
        let credit_at_ms = proposal.credit_step.map(|step| step.at_ms);
        let PriceInputs {
            mut fact,
            time_windows,
            catalog,
            credit_rates,
            first_step,
        } = price_inputs(credit_at_ms);
        if let (None, Some(tier), Some(fact), Some(catalog)) =
            (credit_at_ms, live.tier, &mut fact, catalog)
        {
            estimate::attach_mode_rates(fact, catalog, tier);
        }
        if credit_at_ms.is_none()
            && normalized_tier(live.tier) == "standard"
            && fact.as_ref().is_some_and(estimate::is_explicitly_free)
        {
            // Free is within a quoted amount. It's still a newly known price
            // for an unpriced question and is not an extension of paid work.
            return matches!(
                self.limit,
                Limit::Step(Some(_)) | Limit::Run { .. } | Limit::SearchStep(Some(_))
            );
        }
        let repriced = Proposal {
            fact: fact.map(std::sync::Arc::new),
            time_windows,
            input_tokens: live.input_tokens,
            first_step,
            select_task_usd: live.select_task_usd,
            chosen_tier: live.tier.map(str::to_owned),
            route,
            credit_step: credit_at_ms.map(|at_ms| estimate::CreditStep {
                at_ms,
                rates: credit_rates,
            }),
            ..proposal.clone()
        };
        let now = crate::now_ms();
        match self.limit {
            Limit::Run {
                nanos, unit_rates, ..
            } => {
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
            Limit::Step(nanos) | Limit::Extension(nanos) => {
                step_is_covered(&repriced, now, nanos, self.asked_output)
            }
            Limit::SearchStep(nanos) => {
                let profiles = crate::task_profile_refresh::cache().published_snapshot();
                repriced
                    .step_quote_with_output(now, profiles.as_deref(), self.asked_output, || {})
                    .is_ok_and(|quote| match (quote.estimate.nanos, nanos) {
                        (Some(live), Some(asked)) => live <= asked,
                        (None, None) => true,
                        (None, Some(asked)) => asked == estimate::UNPRICED_MINIMUM_NANOS,
                        _ => false,
                    })
            }
        }
    }
}

fn step_is_covered(
    live: &Proposal,
    now: u64,
    asked: Option<u64>,
    asked_output: Option<f64>,
) -> bool {
    let profiles = crate::task_profile_refresh::cache().published_snapshot();
    live.step_quote_with_output(now, profiles.as_deref(), asked_output, || {})
        .is_ok_and(|quote| match (quote.estimate.nanos, asked) {
            (Some(live), Some(asked)) => live <= asked,
            (None, None) => true,
            _ => false,
        })
}
