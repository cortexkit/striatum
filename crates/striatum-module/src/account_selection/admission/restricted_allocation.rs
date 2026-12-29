use super::*;
use class_context::{AllowanceBlocks, LoginAllowance};
use striatum_core::accounts::{
    allowance::AllowanceState, decide_without_extra_cost, decide_without_extra_cost_with_timing,
    AllocationContext, AllowedAccountClass, CostRefusal, CoveredDecision,
};
use striatum_core::ModelFact;

/// A metered login with no sign-in condition cannot hide a condition on every
/// covered login the runner offered.
pub(super) fn covered_offers(
    classes: &ClassContext,
    provider: &str,
    model: &str,
    class: AllowedAccountClass,
    roster: &RosterBuild,
    offered: impl Fn(&str, &str) -> bool,
) -> BTreeSet<String> {
    let Some(fact) = classes.fact_for(provider, model) else {
        return BTreeSet::new();
    };
    let coverage = classes
        .nothing_extra_allocation_class(fact, class == AllowedAccountClass::PricedPerTokenOnly);
    let ids: BTreeSet<_> = coverage
        .rows
        .into_iter()
        .map(|row| row.id.as_str())
        .collect();
    let mut covered = BTreeSet::new();
    for view in roster.roster.iter().flat_map(|roster| &roster.accounts) {
        covered.extend(view.credentials.iter().filter_map(|record| {
            let id = &record.credential_id;
            (ids.contains(id.as_str()) && offered(&view.account_id, id)).then(|| id.clone())
        }));
    }
    covered
}

#[derive(Default)]
pub(super) struct Logins(BTreeMap<String, (String, LoginAllowance)>);

pub(super) struct EligibleLogin {
    pub credential: String,
    pub account: String,
    pub kept: bool,
}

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
    ) -> Result<CoveredDecision, CostRefusal> {
        decide_without_extra_cost_with_timing(request, state, now, inputs, |account, credential| {
            self.0
                .get(credential)
                .and_then(|(bound, allowance)| (bound == account).then_some(allowance.state))
        })
    }

    /// An exact, read-only placement check keeps a pause separate from a
    /// reserve, a hard filter or a grant that would use paid credits.
    pub(super) fn transient_retries<'a>(
        &'a self,
        request: &'a AccountRequest,
        state: &'a AllocatorState,
        now: i64,
        inputs: &'a AllocationContext,
    ) -> impl Iterator<Item = (&'a str, &'a str, i64)> + 'a {
        self.0
            .iter()
            .filter_map(move |(id, (account_id, allowance))| {
                let retry_at = allowance.transient_retry_at_ms?;
                let mut exact = state.clone();
                let roster = exact.roster.as_mut()?;
                roster
                    .accounts
                    .retain(|view| view.account_id == *account_id);
                let account = roster.accounts.first_mut()?;
                account.credentials.retain(|row| row.credential_id == *id);
                let decision =
                    decide_without_extra_cost(request, &exact, now, inputs, |account, login| {
                        (account == account_id && login == id).then_some(AllowanceState::Eligible)
                    })
                    .ok()?;
                let grant = decision.admission()?;
                (grant.credential_id == *id).then_some((account_id.as_str(), id.as_str(), retry_at))
            })
    }

    pub(super) fn admissible_logins(
        &self,
        request: &AccountRequest,
        state: &AllocatorState,
        now: i64,
        inputs: &AllocationContext,
        keep_free_percent: f64,
    ) -> Vec<EligibleLogin> {
        self.0
            .iter()
            .filter(|(_, (_, allowance))| allowance.state == AllowanceState::Eligible)
            .filter_map(|(id, (account_id, _))| {
                let mut exact = state.clone();
                let roster = exact.roster.as_mut()?;
                roster
                    .accounts
                    .retain(|view| view.account_id == *account_id);
                let account = roster.accounts.first_mut()?;
                account.credentials.retain(|row| row.credential_id == *id);
                let decision = self.decide(request, &exact, now, inputs).ok()?.decision;
                let grant = decision.admission()?;
                if grant.credential_id != *id {
                    return None;
                }
                let kept = if keep_free_percent > 0.0 {
                    let mut placement = inputs.clone();
                    placement.at_limit.clear();
                    striatum_core::accounts::decide::probe_cold_account_kept_share(
                        request,
                        &exact,
                        now,
                        &placement,
                        keep_free_percent,
                    )?
                } else {
                    false
                };
                Some(EligibleLogin {
                    credential: id.clone(),
                    account: grant.account_id.clone(),
                    kept,
                })
            })
            .collect()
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
        returns_soon: false,
    }
}
