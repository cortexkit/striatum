//! Compare paid terms, not authorization. The digest is never persisted.

use cortexkit_role_routing::errors::SpendingChoice;
use sha2::{Digest, Sha256};

use super::estimate::{Quote, TokenRates};
use super::moves::{frame, frame_optional, normalized_tier};
use super::Proposal;

#[derive(Clone, PartialEq, Eq)]
pub(super) struct RouteTerms {
    pub(super) provider: String,
    pub(super) model: String,
    requested_model: String,
    pub(super) method: Option<String>,
}

impl RouteTerms {
    pub(super) fn new(
        provider: &str,
        model: &str,
        requested_model: Option<&str>,
        method: Option<&str>,
    ) -> Self {
        Self {
            provider: provider.into(),
            model: model.into(),
            requested_model: requested_model.unwrap_or(model).into(),
            method: method.map(str::to_owned),
        }
    }
}

impl std::fmt::Debug for RouteTerms {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("RouteTerms").finish_non_exhaustive()
    }
}

#[derive(Clone, Copy)]
pub(super) struct Identity<'a> {
    pub(super) principal: &'a str,
    pub(super) admission: &'a str,
    pub(super) operation: Operation<'a>,
}

#[derive(Clone, Copy)]
pub(super) enum Operation<'a> {
    Admit { fork_of: Option<&'a str> },
    Renew { pin: (&'a str, u64) },
    Reassign { pin: (&'a str, u64) },
    Continue { run: &'a str, selection: &'a str },
}

#[derive(Clone, Copy)]
pub(super) enum AmountForm {
    Omitted,
    StandIn,
    Quoted,
}

#[derive(Clone, Copy)]
pub(super) struct Scope<'a> {
    pub(super) agent: Option<&'a str>,
    pub(super) project: Option<&'a str>,
}

#[derive(Clone)]
pub(super) struct PriceWindow {
    multiplier: Option<f64>,
    active: Vec<String>,
}

impl PriceWindow {
    pub(super) fn at(proposal: &Proposal, at_ms: u64) -> Self {
        let (multiplier, active) = proposal
            .time_windows
            .effective_windows_at(i64::try_from(at_ms).unwrap_or(i64::MAX));
        Self {
            multiplier,
            active: active.into_iter().map(str::to_owned).collect(),
        }
    }
}

pub(super) fn choice(
    identity: Identity<'_>,
    scope: Scope<'_>,
    proposal: &Proposal,
    quote: Quote,
    form: AmountForm,
    window: &PriceWindow,
    placement_run: bool,
) -> SpendingChoice {
    let mut hash = Sha256::new();
    text(&mut hash, "striatum/spending-choice/v1");
    text(&mut hash, identity.principal);
    text(&mut hash, identity.admission);
    match identity.operation {
        Operation::Admit { fork_of } => {
            text(&mut hash, "admit");
            optional_text(&mut hash, fork_of);
        }
        Operation::Renew { pin } | Operation::Reassign { pin } => {
            text(
                &mut hash,
                if matches!(identity.operation, Operation::Renew { .. }) {
                    "renew"
                } else {
                    "reassign"
                },
            );
            text(&mut hash, pin.0);
            number(&mut hash, pin.1);
        }
        Operation::Continue { run, selection } => {
            text(&mut hash, "continue");
            text(&mut hash, run);
            text(&mut hash, selection);
        }
    }
    optional_text(&mut hash, proposal.run_id());
    optional_text(&mut hash, proposal.select_id.as_deref());
    optional_text(&mut hash, scope.agent);
    optional_text(&mut hash, scope.project);

    for field in [
        &proposal.account_id,
        &proposal.credential_id,
        &proposal.route.provider,
        &proposal.route.model,
        &proposal.route.requested_model,
    ] {
        text(&mut hash, field);
    }
    text(&mut hash, normalized_tier(proposal.chosen_tier.as_deref()));
    optional_text(&mut hash, proposal.route.method.as_deref());
    for flag in [
        proposal.requires_verdict,
        proposal.on_credit,
        proposal.uses_paid_credits,
    ] {
        frame(&mut hash, &[u8::from(flag)]);
    }
    // Keep previous non-extra choices comparable. An extra is a distinct
    // source of payment even if the Tracker sees the same numerical amount.
    if proposal.paid_extra {
        text(&mut hash, "plan-extra");
    }
    number(&mut hash, proposal.input_tokens);
    if let Some(step) = &proposal.first_step {
        text(&mut hash, "first-step");
        optional_number(&mut hash, step.expected_cache_read_tokens);
        optional_text(&mut hash, step.run_id.as_deref());
        if step.run_id.is_some() {
            frame(&mut hash, &[u8::from(placement_run)]);
        }
        if quote.task_usd.is_none()
            && step
                .expected_cache_read_tokens
                .is_some_and(|tokens| tokens > 0)
        {
            for rates in [quote.chosen, quote.reserved] {
                optional_number(
                    &mut hash,
                    rates.and_then(|rates| rates.cache_read).map(float_bits),
                );
            }
        }
    }

    text(
        &mut hash,
        if quote.task_usd.is_some() {
            "whole-run"
        } else {
            "step"
        },
    );
    optional_number(&mut hash, quote.estimate.nanos);
    text(
        &mut hash,
        match form {
            AmountForm::Omitted => "omitted",
            AmountForm::StandIn => "stand-in",
            AmountForm::Quoted => "quoted",
        },
    );
    token_rates(&mut hash, quote.chosen);
    token_rates(&mut hash, quote.reserved);
    optional_number(&mut hash, quote.estimate.output_tokens.map(float_bits));
    optional_number(&mut hash, quote.task_usd.map(float_bits));

    optional_number(&mut hash, window.multiplier.map(float_bits));
    number(&mut hash, window.active.len() as u64);
    for window in &window.active {
        text(&mut hash, window);
    }

    SpendingChoice::new(format!("v1:{:x}", hash.finalize()))
        .expect("a hex digest is a valid choice")
}

fn text(hash: &mut Sha256, value: &str) {
    frame(hash, value.as_bytes());
}

fn optional_text(hash: &mut Sha256, value: Option<&str>) {
    frame_optional(hash, value.map(str::as_bytes));
}

fn number(hash: &mut Sha256, value: u64) {
    frame(hash, &value.to_le_bytes());
}

fn optional_number(hash: &mut Sha256, value: Option<u64>) {
    frame_optional(
        hash,
        value
            .map(u64::to_le_bytes)
            .as_ref()
            .map(|bytes| bytes.as_slice()),
    );
}

fn float_bits(value: f64) -> u64 {
    // Both signs of zero price the same work at the same rate.
    if value == 0.0 {
        0
    } else {
        value.to_bits()
    }
}

fn token_rates(hash: &mut Sha256, rates: Option<TokenRates>) {
    optional_number(hash, rates.map(|rates| float_bits(rates.input)));
    optional_number(hash, rates.map(|rates| float_bits(rates.output)));
}

#[cfg(test)]
#[path = "choice_digest_tests.rs"]
mod tests;
