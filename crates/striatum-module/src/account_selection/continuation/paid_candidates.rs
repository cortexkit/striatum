use super::{AccountCommand, AccountForParams, Inputs, RosterBuild, RouteStateResult};
use crate::account_selection::class_context::ContinuationBalance;
use crate::account_selection::ClassContext;
use cortexkit_claustrum_client::ListedCredential;
use cortexkit_role_routing::service_tier::ServiceTier;
use std::collections::{BTreeMap, BTreeSet};
use striatum_core::accounts::{
    decide_with_context, input_size_class, AccountRequest, AllocationContext, AllocatorState,
    CreditExpiry, Decision, Roster,
};
use striatum_core::{billing, ModelFact};

#[derive(Clone, Default)]
pub(in crate::account_selection) struct PaidCandidates {
    allowed: BTreeSet<String>,
    funded: BTreeSet<String>,
    expiries: BTreeMap<String, CreditExpiry>,
}

impl PaidCandidates {
    pub(super) fn for_command(
        tx: &AccountCommand<'_>,
        inputs: &Inputs,
        classes: &ClassContext,
        built: &RosterBuild,
        excluded: BTreeSet<String>,
    ) -> RouteStateResult<Self> {
        let Some((roster, fact)) = built.roster.as_ref().zip(inputs.route_fact(classes)) else {
            return Ok(Self::default());
        };
        let mut candidates = Self::for_roster(inputs, classes, roster, &excluded);
        candidates.exclude_current_fences(tx, &fact.provider_id)?;
        Ok(candidates)
    }

    pub(in crate::account_selection) fn for_roster(
        inputs: &Inputs,
        classes: &ClassContext,
        roster: &Roster,
        excluded: &BTreeSet<String>,
    ) -> Self {
        let Some(fact) = inputs.route_fact(classes) else {
            return Self::default();
        };
        Self::collect(classes, fact, roster, excluded, |row| {
            inputs.known_pay_per_use(classes, &row.id) && inputs.compatible(classes, &row.id, false)
        })
    }

    fn collect(
        classes: &ClassContext,
        fact: &ModelFact,
        roster: &Roster,
        excluded: &BTreeSet<String>,
        accepts: impl Fn(&ListedCredential) -> bool,
    ) -> Self {
        let mut candidates = Self::default();
        let listed: BTreeMap<_, _> = classes
            .credentials
            .listed_credentials()
            .iter()
            .map(|row| (row.id.as_str(), row))
            .collect();
        let blocked: BTreeSet<_> = classes
            .refusals
            .iter()
            .filter(|fence| fence.provider_id == fact.provider_id)
            .map(|fence| fence.credential_id.as_str())
            .chain(
                classes
                    .rechecks
                    .iter()
                    .filter(|origin| {
                        origin.provider == fact.provider_id && origin.kind == "pool_billing"
                    })
                    .filter_map(|origin| origin.credential_id.as_deref()),
            )
            .collect();
        for id in roster
            .accounts
            .iter()
            .filter(|account| account.routing_provider == fact.provider_id)
            .flat_map(|account| account.credentials.iter().map(|row| &row.credential_id))
        {
            if excluded.contains(id) || blocked.contains(id.as_str()) {
                continue;
            }
            let Some(row) = listed.get(id.as_str()).filter(|row| accepts(row)) else {
                continue;
            };
            match classes.continuation_balance(row, fact, &roster.view_digest) {
                ContinuationBalance::Empty => continue,
                ContinuationBalance::Missing => {}
                ContinuationBalance::Funded(expiry) => {
                    candidates.funded.insert(id.clone());
                    if let Some(expiry) = expiry {
                        candidates.expiries.insert(id.clone(), expiry);
                    }
                }
            }
            candidates.allowed.insert(id.clone());
        }
        candidates
    }

    pub(in crate::account_selection) fn allows(&self, credential: &str) -> bool {
        self.allowed.contains(credential)
    }

    pub(in crate::account_selection) fn restrict(&mut self, keep: impl Fn(&str) -> bool) {
        self.allowed.retain(|id| keep(id));
        self.funded.retain(|id| keep(id));
        self.expiries.retain(|id, _| keep(id));
    }

    pub(in crate::account_selection) fn exclude_current_fences(
        &mut self,
        tx: &AccountCommand<'_>,
        provider: &str,
    ) -> RouteStateResult<()> {
        // A prepared roster can predate a refusal by another command in the
        // same batch. The writer has the current credential fences.
        let mut excluded: BTreeSet<_> = tx
            .admission_fence_rechecks(provider)?
            .into_iter()
            .filter(|origin| origin.kind == "pool_billing")
            .filter_map(|origin| origin.credential_id)
            .collect();
        for id in &self.allowed {
            if tx.credential_entitlement_fence(provider, id)?.is_some() {
                excluded.insert(id.clone());
            }
        }
        self.restrict(|id| !excluded.contains(id));
        Ok(())
    }

    pub(in crate::account_selection) fn retain(&self, built: &mut RosterBuild) {
        if let Some(roster) = &mut built.roster {
            retain_credentials(roster, |id| self.allows(id));
        }
    }

    pub(in crate::account_selection) fn expiries(&self) -> &BTreeMap<String, CreditExpiry> {
        &self.expiries
    }

    pub(in crate::account_selection) fn decide(
        &self,
        request: &AccountRequest,
        state: &AllocatorState,
        now: i64,
        inputs: &AllocationContext,
    ) -> Decision {
        let normal = || decide_with_context(request, state, now, inputs);
        let Some(roster) = &state.roster else {
            return normal();
        };
        if request.requested_account.is_some()
            || state.operator_override.is_some()
            || inputs.fork_parent.is_some()
            || inputs.renewal
            || inputs.renewal_without_run
        {
            return normal();
        }
        let mut funded = false;
        let mut missing = false;
        for id in roster
            .accounts
            .iter()
            .flat_map(|account| &account.credentials)
        {
            if self.funded.contains(&id.credential_id) {
                funded = true;
            } else {
                missing = true;
            }
        }
        if !funded || !missing {
            return normal();
        }
        // The same pure allocator tests actual eligibility on the funded keys.
        // A preference imported at admission or a stale conversational affinity
        // is not a restriction on which paid replacement may serve the run.
        // A later allocation attempt builds the subset again from whichever
        // credentials remain after the capacity and recovery checks.
        let mut trial = state.clone();
        if let Some(roster) = &mut trial.roster {
            retain_credentials(roster, |id| self.funded.contains(id));
        }
        let chosen = decide_with_context(request, &trial, now, inputs);
        if chosen
            .admission()
            .is_some_and(|admission| self.funded.contains(&admission.credential_id))
        {
            chosen
        } else {
            normal()
        }
    }
}

#[allow(dead_code)]
pub(in crate::account_selection) struct SearchCandidates {
    pub(in crate::account_selection) paid: PaidCandidates,
    proof: BTreeSet<String>,
    unknown_kind: bool,
}

#[allow(dead_code)]
impl SearchCandidates {
    /// Use the already-bound request (including its payer, project, fixed tier,
    /// and resolved candidate pairs) and its prepared paid roster. On the first
    /// pass the proposed or source key must be positively identified, even if
    /// it is no longer active. After a search has begun, pass `None`: replacing
    /// settings can remove the first key without invalidating the search.
    /// For a linked request, the candidate pairs must satisfy both the new
    /// request and the running admission's restrictions.
    pub(in crate::account_selection) fn prepare(
        params: &AccountForParams,
        classes: &ClassContext,
        built: &RosterBuild,
        first_key: Option<&str>,
        excluded: &BTreeSet<String>,
    ) -> Option<Self> {
        if params.may_not_pay() || params.media.is_some() {
            return None;
        }
        let provider = crate::account_selection::normalize(&params.provider);
        let model = classes.catalog_spelling(&provider, &params.model);
        let fact = classes.fact_for(&provider, model)?;
        let rows = classes.credentials.listed_credentials();
        let route = fact.route_id().capacity().legacy_capacity_key();
        let paid_methods: BTreeSet<_> = rows
            .iter()
            .filter_map(|row| row.auth_method.as_deref())
            .filter(|method| billing::is_api_metered_auth_method(method))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .filter(|method| {
                let mut priced = fact.clone();
                classes
                    .credentials
                    .price_for_method(&mut priced, method, classes.config.pricing());
                !billing::plan_pays(priced.billing_plane.as_ref(), false)
            })
            .collect();
        let known_paid = |row: &ListedCredential| {
            row.auth_method.as_deref().is_some_and(|method| {
                paid_methods.contains(method)
                    && row.credential_type != "oauth"
                    && !crate::plan_coverage::row_plan_covered(
                        &classes.config.compiled_routing_policy().subscription,
                        &route,
                        row,
                        classes.catalog.targets.contains_key(&provider),
                    )
            })
        };
        let matches_model = |row: &ListedCredential, method| {
            crate::broca_credentials::credential_matches_fact(
                row,
                fact,
                &classes.catalog.auth,
                method,
            )
        };
        if let Some(first_key) = first_key {
            let first = rows
                .iter()
                .find(|row| row.id == first_key && known_paid(row))?;
            if !matches_model(first, first.auth_method.as_deref()) {
                return None;
            }
        }
        let tier = params.service_tier_chosen.unwrap_or(ServiceTier::Standard);
        let bound = params
            .decision
            .if_read()
            .and_then(|decision| decision.facts().service_tier.as_ref());
        if bound.is_some_and(|bound| bound.tier != tier.as_str()) {
            return None;
        }
        let registry = (!tier.is_standard()).then(|| classes.runner_registry());
        let runner_name = params
            .decision
            .binding()
            .map_or(params.caller.runner.as_str(), |binding| {
                &binding.runner_module
            });
        let size = input_size_class(
            params
                .request_input_tokens
                .unwrap_or_else(|| params.initial_input_bytes.div_ceil(4)),
        );
        let mut proof = BTreeSet::new();
        let mut unknown_kind = false;
        for row in rows {
            let id = row.id.as_str();
            let account = classes.account_id(row);
            let outside_pin = params.requested_account.as_ref().is_some_and(|pin| {
                if params.search_source().is_some() {
                    pin.account_id
                        .as_deref()
                        .is_some_and(|asked| asked != account)
                        || pin
                            .credential_id
                            .as_deref()
                            .is_some_and(|asked| asked != id)
                } else {
                    Some(id) != first_key
                }
            });
            if outside_pin
                || !params.offers_pair(account, id)
                || bound.is_some_and(|bound| {
                    (!tier.is_standard() || !bound.logins.is_empty())
                        && !bound.logins.contains(&row.id)
                })
                || !classes.size_allows(&provider, model, account, id, size)
            {
                continue;
            }
            // With no method, the listing cannot prove the login is a key or
            // rule it out for this route merely because the model names methods.
            if row
                .auth_method
                .as_deref()
                .is_none_or(|method| method.is_empty() || method == "unknown")
            {
                unknown_kind |= row.credential_type != "oauth"
                    && ["apikey", "gateway"]
                        .into_iter()
                        .any(|method| matches_model(row, Some(method)))
                    && classes.view(row, fact).model_reach.reaches(model);
            } else if known_paid(row)
                && matches_model(row, row.auth_method.as_deref())
                && classes.view(row, fact).model_reach.reaches(model)
                && (tier.is_standard()
                    || registry
                        .as_ref()
                        .and_then(|registry| registry.get(runner_name))
                        .is_some_and(|runner| {
                            crate::service_tiers::level_charge(
                                &classes.credentials,
                                fact,
                                row,
                                false,
                                tier.as_str(),
                                false,
                                classes.now_ms.max(0) as u64,
                            )
                            .is_ok()
                                && crate::service_tiers::runner_supports(
                                    &classes.credentials,
                                    runner,
                                    fact,
                                    row,
                                    tier.as_str(),
                                )
                        }))
            {
                proof.insert(row.id.clone());
            }
        }
        let paid = built
            .roster
            .as_ref()
            .filter(|_| params.may_search_spending_keys() || params.search_source().is_some())
            .map_or_else(PaidCandidates::default, |roster| {
                PaidCandidates::collect(classes, fact, roster, excluded, |row| {
                    row.state == "active" && proof.contains(&row.id)
                })
            });
        Some(Self {
            paid,
            proof,
            unknown_kind,
        })
    }

    /// Proof for an own limit or a search with no unlisted candidate. A wider
    /// refusal never uses this proof, even if an earlier answer covered its key.
    pub(in crate::account_selection) fn exhausted(
        &self,
        limited_keys: &[String],
        own_limits: &BTreeMap<String, u64>,
        now_ms: u64,
    ) -> bool {
        !self.unknown_kind
            && !self.proof.is_empty()
            && self.proof.iter().all(|id| {
                limited_keys.contains(id) || own_limits.get(id).is_some_and(|reset| *reset > now_ms)
            })
    }
}

fn retain_credentials(roster: &mut Roster, mut keep: impl FnMut(&str) -> bool) {
    for account in &mut roster.accounts {
        account.credentials.retain(|row| keep(&row.credential_id));
    }
    roster
        .accounts
        .retain(|account| !account.credentials.is_empty());
}

#[cfg(test)]
#[path = "paid_candidates_tests.rs"]
mod tests;
