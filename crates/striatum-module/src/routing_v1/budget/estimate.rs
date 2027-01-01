use cortexkit_role_budget::{EstCovers, VerdictRequest};
use striatum_core::package_ceiling::{
    BROCA_UNKNOWN_OUTPUT_FALLBACK_TOKENS, PACKAGE_OUTPUT_RESERVE_TOKENS,
};
use striatum_core::price_rates::{plane_rate, resolve_price_rates, PriceBilling, PriceRateRequest};
use striatum_core::ModelFact;

use super::{estimate, transport, Budget, Caller, Estimate, Proposal, QuestionTerms};
use crate::fusiform_catalog::PlaneCatalog;
use crate::task_profile_refresh::ProfileSnapshot;

const MAX_NANOS: u64 = (1 << 53) - 1;

pub(super) fn is_explicitly_free(fact: &ModelFact) -> bool {
    let Some(plane) = &fact.billing_plane else {
        return false;
    };
    // Missing prices are not evidence of free usage, and zero input and output
    // prices alone do not rule out charges for other dimensions, such as caching.
    plane.rate("rate.input") == Some(0.0)
        && plane.rate("rate.output") == Some(0.0)
        && plane.rates.keys().all(|key| plane.rate(key) == Some(0.0))
        && fact.input_rate.is_none_or(|rate| rate == 0.0)
        && fact.cost_per_m_tok_out.is_none_or(|rate| rate == 0.0)
}

pub(super) fn attach_mode_rates(fact: &mut ModelFact, catalog: &PlaneCatalog, tier: &str) {
    let Some(plane) = fact.billing_plane.as_mut().filter(|_| tier != "standard") else {
        return;
    };
    let key = format!("{}/{}", plane.provider_id, fact.model_id);
    catalog.attach_mode_rates(plane, &key, tier);
}

fn nanos(dollars: f64) -> u64 {
    (dollars * 1_000_000_000.0)
        .ceil()
        .clamp(1.0, MAX_NANOS as f64) as u64
}

/// The rule of an estimate that is [`UNPRICED_MINIMUM_NANOS`].
pub(super) const UNPRICED_MINIMUM_RULE: &str = "unpriced_minimum";
pub(super) const FALLBACK_CATALOG_RATE_RULE: &str = "fallback_catalog_rate";

/// The amount named to a Spending Tracker that refuses a request without one,
/// when no price is known.
pub(super) const UNPRICED_MINIMUM_NANOS: u64 = 1;

#[derive(Clone, Copy, Debug)]
pub(super) struct TokenRates {
    pub(super) input: f64,
    pub(super) output: f64,
    pub(super) cache_read: Option<f64>,
}

#[derive(Clone, Copy)]
pub(super) struct Quote {
    pub(super) estimate: Estimate,
    pub(super) chosen: Option<TokenRates>,
    pub(super) reserved: Option<TokenRates>,
    pub(super) task_usd: Option<f64>,
}

struct StandardRates {
    rates: Option<TokenRates>,
    fallback: bool,
    warn: bool,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct CreditStep {
    pub(super) at_ms: u64,
    pub(super) rates: Option<(f64, f64, Option<f64>)>,
}

impl Proposal {
    fn step_cost(&self, rates: TokenRates, output: f64) -> f64 {
        // Charge all input at the input rate when no separate cache-read rate is needed.
        if let (Some(cached @ 1..), Some(cache_read)) = (
            self.first_step
                .as_ref()
                .and_then(|step| step.expected_cache_read_tokens),
            rates.cache_read,
        ) {
            rates.input * (self.input_tokens - cached) as f64
                + cache_read * cached as f64
                + rates.output * output
        } else {
            rates.input * self.input_tokens as f64 + rates.output * output
        }
    }

    fn price_multiplier(&self, now_ms: u64) -> f64 {
        self.time_windows
            .multiplier_at(i64::try_from(now_ms).unwrap_or(i64::MAX))
            .unwrap_or(1.0)
    }

    /// The selection quotes a task, not the next model call's token counts.
    pub(super) fn whole_run_estimate(&self, now_ms: u64) -> Option<Estimate> {
        if self.credit_step.is_some()
            || !matches!(self.chosen_tier.as_deref(), None | Some("standard"))
        {
            return None;
        }
        Some(Estimate {
            rule: "linked_select_price",
            nanos: Some(nanos(self.select_task_usd? * self.price_multiplier(now_ms))),
            output_tokens: None,
        })
    }

    pub(super) fn whole_run_quote(&self, now_ms: u64) -> Option<Quote> {
        let estimate = self.whole_run_estimate(now_ms)?;
        let rates = self.standard_token_rates();
        Some(Quote {
            estimate,
            chosen: rates,
            reserved: rates,
            task_usd: self.select_task_usd,
        })
    }

    pub(super) fn standard_token_rates(&self) -> Option<TokenRates> {
        self.standard_rates().rates
    }

    /// Estimate the next step from its prompt and the catalog. Name no amount
    /// when no price is known at all.
    ///
    /// `now_ms` is the admission instant. A provider that charges a multiple
    /// of its base rates during peak hours is held at that multiple: the
    /// catalog rates are base prices.
    #[cfg(test)]
    pub(super) fn step_estimate(
        &self,
        now_ms: u64,
        profiles: Option<&ProfileSnapshot>,
        warn_unpriced_rates: impl FnOnce(),
    ) -> Result<Estimate, &str> {
        self.step_quote(now_ms, profiles, warn_unpriced_rates)
            .map(|quote| quote.estimate)
    }

    /// `profiles` holds the usual output of each model, or `None` while the
    /// usage history isn't loaded. The model's output limit then sets the price.
    pub(super) fn step_quote(
        &self,
        now_ms: u64,
        profiles: Option<&ProfileSnapshot>,
        warn_unpriced_rates: impl FnOnce(),
    ) -> Result<Quote, &str> {
        self.step_quote_with_output(now_ms, profiles, None, warn_unpriced_rates)
    }

    pub(super) fn step_quote_with_output(
        &self,
        now_ms: u64,
        profiles: Option<&ProfileSnapshot>,
        asked_output: Option<f64>,
        warn_unpriced_rates: impl FnOnce(),
    ) -> Result<Quote, &str> {
        let fact = self.fact.as_deref();
        let (output, output_rule) = asked_output.map_or_else(
            || output_reserve(fact, profiles),
            |output| (output, "catalog_rate_with_quoted_output"),
        );
        if let Some(step) = self.credit_step {
            let rates = step.rates.map(|(input, output, cache_read)| TokenRates {
                input,
                output,
                cache_read,
            });
            if rates.is_none() {
                warn_unpriced_rates();
            }
            return Ok(Quote {
                estimate: Estimate {
                    rule: if rates.is_some() {
                        "credit_list_rate"
                    } else {
                        "unpriced"
                    },
                    nanos: rates.map(|rates| {
                        let cost = self.step_cost(rates, output);
                        nanos(cost * self.price_multiplier(step.at_ms) / 1_000_000.0)
                    }),
                    output_tokens: Some(output),
                },
                chosen: rates,
                reserved: rates,
                task_usd: None,
            });
        }
        let multiplier = self.price_multiplier(now_ms);
        let tier = self
            .chosen_tier
            .as_deref()
            .filter(|tier| *tier != "standard");
        let published = |tier| {
            let fact = fact.filter(|fact| fact.billing_plane.is_some())?;
            resolve_price_rates(
                fact,
                PriceBilling::default(),
                PriceRateRequest {
                    service_tier: Some(tier),
                    input_tokens: Some(self.input_tokens),
                    ..Default::default()
                },
            )
            .map(|rates| TokenRates {
                input: rates.input,
                output: rates.output,
                cache_read: rates.cache_read,
            })
        };
        // Flex and Spot need their own quote, but reserve Standard until the
        // provider confirms the level served. A linked task price may already
        // include the discount, so base tiered holds on catalog rates.
        let tier_rates = match tier {
            Some(tier) => {
                let chosen = published(tier).ok_or(tier)?;
                let reserved = if matches!(tier, "flex" | "spot") {
                    published("standard").ok_or("standard")?
                } else {
                    chosen
                };
                Some((chosen, reserved))
            }
            None => None,
        };
        let (chosen, reserved, rule) = if let Some((chosen, reserved)) = tier_rates {
            (Some(chosen), Some(reserved), output_rule)
        } else {
            let standard = self.standard_rates();
            if standard.warn {
                warn_unpriced_rates();
            }
            let rule = match (standard.rates, standard.fallback) {
                (Some(_), true) => FALLBACK_CATALOG_RATE_RULE,
                (Some(_), false) => output_rule,
                (None, _) => "unpriced",
            };
            (standard.rates, standard.rates, rule)
        };
        Ok(Quote {
            estimate: Estimate {
                rule,
                nanos: reserved.map(|rates| {
                    let cost = self.step_cost(rates, output);
                    nanos(cost * multiplier / 1_000_000.0)
                }),
                output_tokens: Some(output),
            },
            chosen,
            reserved,
            task_usd: None,
        })
    }

    fn standard_rates(&self) -> StandardRates {
        let fact = self.fact.as_deref();
        let plane = fact.and_then(|fact| fact.billing_plane.as_ref());
        let rate = |key: &str| plane_rate(plane?, key, None, self.input_tokens as f64);
        let legacy = |get: fn(&ModelFact) -> Option<f64>| {
            plane
                .is_none()
                .then(|| get(fact?))
                .flatten()
                .filter(|rate| rate.is_finite() && *rate >= 0.0)
        };
        let input_rate = rate("rate.input").or_else(|| legacy(|fact| fact.input_rate));
        let output_rate = rate("rate.output").or_else(|| legacy(|fact| fact.cost_per_m_tok_out));
        let cache_read = rate("rate.cache_read")
            .or_else(|| plane.is_none().then(|| fact?.cache_read_rate).flatten());
        if let (Some(input), Some(output)) = (input_rate, output_rate) {
            return StandardRates {
                rates: Some(TokenRates {
                    input,
                    output,
                    cache_read,
                }),
                fallback: false,
                warn: false,
            };
        }
        let highest_rate = plane
            .into_iter()
            .flat_map(|plane| plane.rates.keys().filter_map(|key| plane.rate(key)))
            .chain(fact.into_iter().flat_map(|fact| {
                [fact.input_rate, fact.cost_per_m_tok_out]
                    .into_iter()
                    .flatten()
            }))
            .filter(|rate| rate.is_finite() && *rate > 0.0)
            .reduce(f64::max);
        StandardRates {
            rates: highest_rate.map(|fallback| TokenRates {
                input: input_rate.unwrap_or(fallback),
                output: output_rate.unwrap_or(fallback),
                cache_read,
            }),
            fallback: true,
            warn: input_rate.is_none() && output_rate.is_none(),
        }
    }
}

fn output_reserve(
    fact: Option<&ModelFact>,
    profiles: Option<&ProfileSnapshot>,
) -> (f64, &'static str) {
    if let Some(output) = fact.and_then(|fact| profiles?.typical_output(fact)) {
        return (output, "catalog_rate_with_task_profile");
    }
    let maximum = fact.and_then(|fact| {
        fact.max_output_tokens.filter(|maximum| {
            *maximum != 0
                && !fact
                    .context_window
                    .is_some_and(|window| *maximum >= window as u64)
        })
    });
    let reserve = maximum
        .unwrap_or(BROCA_UNKNOWN_OUTPUT_FALLBACK_TOKENS)
        .min(PACKAGE_OUTPUT_RESERVE_TOKENS);
    (reserve as f64, "catalog_rate_with_output_reserve")
}

impl Budget {
    pub(super) fn step_quote<'a>(
        &self,
        proposal: &'a Proposal,
        now_ms: u64,
        profiles: Option<&ProfileSnapshot>,
        asked_output: Option<f64>,
    ) -> Result<Quote, &'a str> {
        proposal.step_quote_with_output(now_ms, profiles, asked_output, || {
            let route = proposal.fact.as_ref().map_or_else(
                || ("unknown".into(), "unknown".into()),
                |fact| (fact.provider_id.clone(), fact.model_id.clone()),
            );
            if self.0.lock().unwrap().unpriced.insert(route.clone()) {
                crate::warn_operator(format!(
                    "[striatum] WARN: budget estimate has unpriced rates for {}/{}",
                    route.0, route.1
                ));
            }
        })
    }
}

impl Proposal {
    pub(super) fn asked_first_step(
        &self,
        request: &VerdictRequest,
        estimate: Estimate,
    ) -> Option<u64> {
        self.first_step.as_ref()?;
        (request.strict_placement == Some(true)
            && request.est_covers.is_none()
            && request.hold_id.is_none()
            && estimate.rule != estimate::UNPRICED_MINIMUM_RULE
            && estimate.rule != estimate::FALLBACK_CATALOG_RATE_RULE
            && estimate.nanos == Some(request.est_cost_nanos))
        .then_some(request.est_cost_nanos)
    }
}

impl Proposal {
    /// Quote the live proposal if the earlier strict question covers it.
    /// Compare amounts in the earlier question's form: for a step or a whole
    /// run, or absent when no price was known.
    pub(super) fn covered_quote(
        &self,
        card: &QuestionTerms,
        agent_id: Option<&str>,
        project_id: Option<&str>,
        now: u64,
        choice_form: Option<bool>,
        whole_run: Option<estimate::Quote>,
        profiles: Option<&ProfileSnapshot>,
        caller: &Caller,
    ) -> Result<Option<estimate::Quote>, &str> {
        if self.paid_extra != card.proposal.paid_extra {
            return Ok(None);
        }
        let covers_run = whole_run.is_some();
        let quote = match whole_run {
            Some(quote) => quote,
            None => {
                self.step_quote_with_output(now, profiles, card.estimate.output_tokens, || {})?
            }
        };
        let nanos = quote.estimate.nanos;
        // A tracker that needs an amount was sent the minimum in place of an
        // unknown price. A price that is still unknown is compared the same way.
        let named_minimum = !card.unpriced
            && card.request.est_cost_nanos == estimate::UNPRICED_MINIMUM_NANOS
            && (card.estimate.rule == estimate::UNPRICED_MINIMUM_RULE
                || card.estimate.nanos.is_none());
        let mut request = VerdictRequest::new(
            &card.request.request_id,
            card.request.kind,
            nanos.unwrap_or(estimate::UNPRICED_MINIMUM_NANOS),
        )
        .with_strict_placement();
        if covers_run {
            request = request.with_est_covers(EstCovers::Run);
        } else if card.request.run.is_some() {
            request.run = self.placement_run(caller);
        }
        request.credential_id = Some(self.credential_id.clone());
        request.agent_id = agent_id.map(str::to_owned);
        request.project_id = project_id.map(str::to_owned);
        Ok(transport::as_sent(
            &request,
            choice_form.unwrap_or(nanos.is_none() && !named_minimum),
        )
        .strict_placement_is_covered_by(Some(&transport::as_sent(&card.request, card.unpriced)))
        .then_some(quote))
    }
}
