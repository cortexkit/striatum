use super::*;
use class_context::AllowanceBlocks;
use striatum_core::accounts::{
    allowance::AllowanceState, decide_without_extra_cost, AllocationContext, CostRefusal,
};
use striatum_core::ModelFact;

#[derive(Default)]
pub(super) struct Logins(BTreeMap<String, (String, AllowanceState)>);

impl Logins {
    pub(super) fn new(
        classes: Option<&ClassContext>,
        fact: Option<&ModelFact>,
        priced_per_token: bool,
        pool: Option<&str>,
        inputs: &AllocationContext,
        standing: AllowanceBlocks<'_>,
    ) -> Self {
        classes
            .zip(fact)
            .map_or_else(Self::default, |(classes, fact)| {
                Self(
                    classes
                        .nothing_extra_allocation_class(fact, priced_per_token)
                        .rows
                        .into_iter()
                        .map(|row| {
                            let allowance = classes
                                .nothing_extra_allowance_with(row, fact, pool, inputs, &standing);
                            (
                                row.id.clone(),
                                (classes.account_id(row).to_owned(), allowance),
                            )
                        })
                        .collect(),
                )
            })
    }

    pub(super) fn decide(
        &self,
        request: &AccountRequest,
        state: &AllocatorState,
        now: i64,
        inputs: &AllocationContext,
    ) -> Result<Decision, CostRefusal> {
        decide_without_extra_cost(request, state, now, inputs, |account, credential| {
            self.0
                .get(credential)
                .and_then(|(bound, allowance)| (bound == account).then_some(*allowance))
        })
    }
}

pub(super) fn admission_refusal(refusal: CostRefusal, now: i64) -> OpReply {
    if let CostRefusal::Allowance {
        reset_at_ms: Some(at),
    } = refusal
    {
        OpReply::typed(
            "account_pool_exhausted",
            "no covered login has allowance now",
            json!({
                "code": "account_pool_exhausted",
                "retry_after_s": (at.saturating_sub(now).max(0) as u64).div_ceil(1_000),
                "reset_at_ms": at,
                "decision_id": null,
                "exclusions": [],
            }),
        )
    } else {
        unservable_refusal(
            cortexkit_role_routing::errors::AccountUnservableReason::NoneWithoutExtraCost,
            Vec::new(),
            Vec::new(),
        )
    }
}

pub(super) fn select_refusal(refusal: CostRefusal) -> PreflightRefusal {
    let (code, message, reset_at_ms) = match refusal {
        CostRefusal::NoCoverage => (
            "none_without_extra_cost",
            "no login is covered by a plan",
            None,
        ),
        CostRefusal::Allowance { reset_at_ms } => (
            "quota_exhausted",
            "no covered login has allowance now",
            reset_at_ms,
        ),
    };
    PreflightRefusal {
        code: code.into(),
        message: message.into(),
        reset_at_ms,
    }
}
