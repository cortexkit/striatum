use super::*;
use class_context::{AllowanceBlocks, LoginAllowance, TransientPause};
use striatum_core::accounts::{
    allowance::AllowanceState, decide_without_extra_cost, decide_without_extra_cost_with_timing,
    AffinityNote, AffinityOutcome, AllocationContext, AllowedAccountClass, CostRefusal,
    CoveredDecision, Hold, HoldBasis,
};
use striatum_core::ModelFact;

/// A current Vault row can confirm the runner offered a paid key even when
/// that key is signed out and absent from the allocation roster.
pub(in crate::account_selection) fn only_metered_offers(
    classes: &ClassContext,
    provider: &str,
    params: &AccountForParams,
    in_scope: impl Fn(&str) -> bool,
) -> bool {
    params.cost_restriction.is_some()
        && params.offered().is_some_and(|offer| {
            !offer.accounts.is_empty()
                && offer.accounts.iter().all(|candidate| {
                    in_scope(&candidate.credential_id)
                        && classes.credentials.listed_credentials().iter().any(|row| {
                            if row.id != candidate.credential_id
                                || classes.account_id(row) != candidate.account_id
                                || !row
                                    .auth_method
                                    .as_deref()
                                    .is_some_and(striatum_core::billing::is_api_metered_auth_method)
                                || crate::plan_coverage::key_plan_covered(row)
                            {
                                return false;
                            }
                            row.provider_ids.iter().any(|id| id == provider)
                                || crate::broca_credentials::credential_providers(
                                    row,
                                    &classes.catalog.auth,
                                )
                                .iter()
                                .any(|id| id == provider)
                        })
                })
        })
}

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
    pub account: String,
    pub kept: bool,
}

struct PausedLogin<'a> {
    account: &'a str,
    credential: &'a str,
    pause: TransientPause,
    without_pause: Decision,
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
                        .filter(|row| {
                            // Uncovered rows may explain a refusal, but a
                            // project-nonpayable decision cannot spend through
                            // an unknown login.
                            !inputs.project_nonpayable
                                || !crate::routing_v1::budget::pays_for_use(
                                    row.auth_method.as_deref(),
                                    false,
                                    || true,
                                )
                        })
                        .map(|row| {
                            let mut allowance = classes
                                .nothing_extra_allowance_with(row, fact, pool, inputs, &standing);
                            if allowance.state == AllowanceState::Unknown
                                && !classes.quota_module_absent
                            {
                                allowance.state = AllowanceState::AwaitingReading {
                                    retry_at_ms: classes.now_ms.saturating_add(3_000),
                                };
                            }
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
        let place = |allow_probe: bool| {
            decide_without_extra_cost_with_timing(
                request,
                state,
                now,
                inputs,
                |account, credential| {
                    self.0.get(credential).and_then(|(bound, allowance)| {
                        (bound == account).then_some(if !allow_probe && allowance.needs_probe {
                            AllowanceState::Blocked { reset_at_ms: None }
                        } else {
                            allowance.state
                        })
                    })
                },
            )
        };
        if self.0.values().any(|(_, allowance)| {
            allowance.needs_probe && allowance.state == AllowanceState::Eligible
        }) {
            if let Ok(room) = place(false) {
                if room.decision.admission().is_some() {
                    return Ok(room);
                }
            }
        }
        place(true)
    }

    pub(super) fn needs_probe(&self, credential: &str) -> bool {
        self.0
            .get(credential)
            .is_some_and(|(_, allowance)| allowance.needs_probe)
    }

    /// An exact, read-only placement check keeps a pause separate from a
    /// reserve, a hard filter or a grant that would use paid credits.
    fn transient_retries<'a>(
        &'a self,
        request: &'a AccountRequest,
        state: &'a AllocatorState,
        now: i64,
        inputs: &'a AllocationContext,
    ) -> impl Iterator<Item = PausedLogin<'a>> + 'a {
        self.0
            .iter()
            .filter_map(move |(id, (account_id, allowance))| {
                let pause = allowance.transient_pause?;
                let mut exact = state.clone();
                let roster = exact.roster.as_mut()?;
                roster
                    .accounts
                    .retain(|view| view.account_id == *account_id);
                let account = roster.accounts.first_mut()?;
                account.credentials.retain(|row| row.credential_id == *id);
                let mut unpaused = inputs.clone();
                unpaused.route_fenced.remove(account_id);
                unpaused.pinned_backoff_until_ms = None;
                let decision =
                    decide_without_extra_cost(request, &exact, now, &unpaused, |account, login| {
                        (account == account_id && login == id).then_some(AllowanceState::Eligible)
                    })
                    .ok()?;
                let grant = decision.admission()?;
                (grant.credential_id == *id).then_some(PausedLogin {
                    account: account_id,
                    credential: id,
                    pause,
                    without_pause: decision,
                })
            })
    }

    pub(super) fn transient_retry_at(
        &self,
        request: &AccountRequest,
        state: &AllocatorState,
        now: i64,
        inputs: &AllocationContext,
    ) -> Option<i64> {
        self.transient_retries(request, state, now, inputs)
            .map(|login| login.pause.retry_at_ms)
            .min()
    }

    pub(super) fn transient_hold(
        &self,
        request: &AccountRequest,
        state: &AllocatorState,
        now: i64,
        inputs: &AllocationContext,
    ) -> Option<Decision> {
        let pin = state.affinity.as_ref()?;
        let paused = self.transient_retries(request, state, now, inputs).find(|login| {
            login.account == pin.account_id
                && login.credential == pin.credential_id
                && (login.pause.scoped || short_backoff(login.pause.retry_at_ms, now))
                && login.without_pause.admission().is_some_and(|grant| {
                    matches!(&grant.affinity, AffinityOutcome::Retained { pin_id, .. } if pin_id == &pin.pin_id)
                })
        })?;
        let mut decision = paused.without_pause;
        let wait = (paused.pause.retry_at_ms.saturating_sub(now) as u64).div_ceil(1_000);
        decision.explanation.affinity = AffinityNote::Held {
            account_id: pin.account_id.clone(),
        };
        decision.outcome = Outcome::Hold(Hold {
            account_id: pin.account_id.clone(),
            credential_id: pin.credential_id.clone(),
            pin_id: pin.pin_id.clone(),
            pin_generation: pin.pin_generation,
            reset_at_ms: paused.pause.retry_at_ms,
            base_retry_after_s: wait,
            retry_after_s: wait,
            basis: if paused.pause.scoped {
                HoldBasis::ConfirmedFence
            } else {
                HoldBasis::TransientBackoff
            },
        });
        Some(decision)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn transient_refusal(
        &self,
        request: &AccountRequest,
        params: &AccountForParams,
        state: &AllocatorState,
        now: i64,
        inputs: &AllocationContext,
        provider_reset: Option<i64>,
    ) -> Option<OpReply> {
        let mut fenced = BTreeMap::<String, i64>::new();
        for login in self.transient_retries(request, state, now, inputs) {
            let retry = login.pause.retry_at_ms;
            if provider_reset.is_none_or(|at| retry < at) {
                fenced
                    .entry(login.account.into())
                    .and_modify(|at| *at = (*at).min(retry))
                    .or_insert(retry);
            }
        }
        let mut roster = state.roster.clone()?;
        // The ordinary renderer must see only logins that would serve within
        // the plan if their backoff ended.
        roster
            .accounts
            .retain(|view| fenced.contains_key(&view.account_id));
        route_fence_refusal(
            &RosterBuild {
                roster: Some(roster),
                context: Value::Null,
            },
            &fenced,
            params,
            now,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn wait_refusal(
        &self,
        request: &AccountRequest,
        params: &AccountForParams,
        state: &AllocatorState,
        now: i64,
        inputs: &AllocationContext,
        refusal: CostRefusal,
        lost: &BTreeMap<String, i64>,
    ) -> OpReply {
        let next = match refusal {
            CostRefusal::Allowance { reset_at_ms } => reset_at_ms,
            CostRefusal::AwaitingReading { retry_at_ms } => Some(retry_at_ms),
            CostRefusal::NoCoverage => None,
        };
        let lost_at = lost
            .values()
            .copied()
            .min()
            .filter(|at| next.is_none_or(|next| *at < next));
        self.transient_refusal(request, params, state, now, inputs, lost_at.or(next))
            .or_else(|| lost_at.map(|at| lost_probe_refusal(at, now, Value::Null, json!([]))))
            .unwrap_or_else(|| admission_refusal(refusal, now))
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
                    account: grant.account_id.clone(),
                    kept,
                })
            })
            .collect()
    }
}

pub(in crate::account_selection) fn admission_refusal(refusal: CostRefusal, now: i64) -> OpReply {
    if let CostRefusal::AwaitingReading { retry_at_ms } = refusal {
        OpReply::typed(
            "account_selection_unavailable",
            "Routing needs a current usage reading to confirm that the plan pays for this request.",
            json!({
                "code": "account_selection_unavailable",
                "retry_after_s": (retry_at_ms.saturating_sub(now).max(0) as u64).div_ceil(1_000),
                "decision_id": null,
                "exclusions": [],
            }),
        )
    } else if let CostRefusal::Allowance {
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
        CostRefusal::AwaitingReading { retry_at_ms } => (
            "usage_reading_pending",
            "Routing needs a current usage reading to confirm that the plan pays for this request.",
            Some(retry_at_ms),
        ),
    };
    PreflightRefusal {
        code: code.into(),
        message: message.into(),
        reset_at_ms,
        transient_retry_at_ms: None,
        returns_soon: false,
    }
}
