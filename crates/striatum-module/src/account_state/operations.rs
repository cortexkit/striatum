//! The operations of a command that run on SQL alone.
//!
//! [`AccountCommand`] keeps its transaction private, because a write to the
//! admission, affinity or continuation tables must reach the working state as
//! well: its own methods do both. What is listed here needs no such step. A
//! store operation that is missing here can't be called from a command, so
//! before adding one, make sure that the working state doesn't hold its tables,
//! or that the writer copies the changed rows into it.

use std::collections::BTreeMap;

use striatum_core::accounts::PoolKey;
use striatum_core::route_state_store::{
    CredentialEntitlementFence, CredentialRefusal, RouteStateResult,
};
use striatum_core::CapacityId;
use striatum_store::{
    AccountAdmissionRow, AccountDecisionRecord, AccountEligibilityFact, AccountExclusionRow,
    AccountFenceRow, AccountHoldRow, AccountObservationRow, AccountPoolFenceRow, AccountRouteFence,
    ContradictedLimit, DecisionFacts, FenceRecheck, ModelRetirement, ModelRetirementReceipt,
    PoolAcquire, PoolAcquireOutcome, PoolBillingWall, PoolWallKind, PreparedProbeClaim,
    QuotaSuccessScope, RecoveredOrigin, V1AdmissionWrite, V1Recorded,
};

use super::AccountCommand;

/// Give the command a method that calls the one of the same name on its
/// transaction.
macro_rules! through_sql {
    ($($(#[$attribute:meta])* fn $name:ident($($arg:ident: $type:ty),* $(,)?) -> $answer:ty;)*) => {
        #[allow(clippy::too_many_arguments)]
        impl AccountCommand<'_> {
            $(
                $(#[$attribute])*
                pub(crate) fn $name(&self, $($arg: $type),*) -> $answer {
                    self.sql.$name($($arg),*)
                }
            )*
        }
    };
}

// Decisions, holds, observations and replayed answers that need no update to
// the in-memory account state.
through_sql! {
    fn insert_hold(row: &AccountHoldRow) -> RouteStateResult<()>;
    fn insert_decision(row: &AccountDecisionRecord) -> RouteStateResult<()>;
    fn record_account_service_tier(
        decision_id: &str,
        requested: Option<&str>,
        chosen: &str,
    ) -> RouteStateResult<()>;
    fn bind_model_account(
        decision: &str,
        provider: &str,
        model: &str,
        account: &str,
        credential: &str,
    ) -> RouteStateResult<()>;
    fn link_continued_decision(
        previous: &str,
        decision: &str,
        now: i64,
        until: i64,
        facts: &DecisionFacts,
    ) -> RouteStateResult<()>;
    fn bind_continued_account_decision(decision: &str, admission: &str) -> RouteStateResult<()>;
    fn decision_context(decision_id: &str) -> RouteStateResult<Option<String>>;
    fn size_admission_for_model_decision(
        decision: &str,
        provider: &str,
        credential: &str,
        model: &str,
    ) -> RouteStateResult<Option<(u32, i64)>>;
    fn v1_record_admission(
        principal: &str,
        admission_id: &str,
        recorded: &V1Recorded,
        now_ms: i64,
    ) -> RouteStateResult<V1AdmissionWrite>;
    fn observation_by_event(
        principal: &str,
        runner: &str,
        event_id: &str,
    ) -> RouteStateResult<Option<AccountObservationRow>>;
    fn observation_by_principal_event(
        principal: &str,
        event_id: &str,
    ) -> RouteStateResult<Option<AccountObservationRow>>;
    fn admission_reported_failure(principal: &str, admission_id: &str) -> RouteStateResult<bool>;
}

// Blocks and their evidence. The writer copies every block row that a command
// changes into the working state before the command ends.
through_sql! {
    fn check_decision_inputs(providers: &[&str]) -> RouteStateResult<()>;
    fn check_admission_exclusions(principal: &str, admission_id: &str) -> RouteStateResult<()>;
    fn clear_fence(fence_id: &str, at: i64, reason: &str) -> RouteStateResult<bool>;
    fn clear_held_fence(row: &AccountFenceRow, at: i64, reason: &str) -> RouteStateResult<()>;
    fn set_fence_recovery_set(fence_id: &str, recovery_set: &[PoolKey]) -> RouteStateResult<()>;
    fn insert_pool_fence(fence: &AccountPoolFenceRow) -> RouteStateResult<()>;
    fn insert_exclusion_with_recheck(
        row: &AccountExclusionRow,
        after_ms: i64,
    ) -> RouteStateResult<bool>;
    fn clear_account_route_fence_before(
        kind: &str,
        provider: &str,
        credential: &str,
        model: &str,
        reading_at: i64,
    ) -> RouteStateResult<usize>;
    fn clear_account_route_fences_before(
        provider: &str,
        credential: &str,
        reading_at: i64,
    ) -> RouteStateResult<usize>;
    fn record_non_quota_route_fence(
        fence: &AccountRouteFence,
        contradicted: Option<&ContradictedLimit>,
    ) -> RouteStateResult<()>;
    fn record_model_retirement(
        principal: &str,
        event_id: &str,
        receipt: &ModelRetirementReceipt,
        report: Option<&ModelRetirement>,
    ) -> RouteStateResult<bool>;
    fn record_eligibility(fact: &AccountEligibilityFact) -> RouteStateResult<()>;
    fn reconcile_account_eligibility(listings: &[(String, String)]) -> RouteStateResult<()>;
    fn record_credential_refusal(
        refusal: &CredentialRefusal,
        fingerprint: Option<&str>,
        console_credit_micros_at_refusal: Option<i64>,
        now: i64,
    ) -> RouteStateResult<()>;
    fn classify_credential_quota(
        provider: &str,
        credential: &str,
        quota: bool,
    ) -> RouteStateResult<bool>;
    fn clear_credential_entitlement_fence(provider: &str, credential: &str) -> RouteStateResult<()>;
    fn clear_credential_entitlement_fences(
        credential_id: &str,
        fingerprint: Option<&str>,
    ) -> RouteStateResult<usize>;
    fn clear_held_entitlement_fence(fence: &CredentialEntitlementFence) -> RouteStateResult<()>;
    fn update_signed_out_fingerprint(
        fence: &CredentialEntitlementFence,
        fingerprint: &str,
    ) -> RouteStateResult<()>;
    fn adopt_credential_entitlement_fingerprint(
        credential_id: &str,
        fingerprint: &str,
    ) -> RouteStateResult<()>;
    fn update_credential_fingerprint(
        fence: &CredentialEntitlementFence,
        fingerprint: &str,
    ) -> RouteStateResult<()>;
    fn pool_wall(
        provider: &str,
        credential_id: &str,
        kind: PoolWallKind,
        until_ms: i64,
        reason: &str,
        now_ms: i64,
        fingerprint: Option<&str>,
    ) -> RouteStateResult<()>;
    fn pool_acquire_for_route_with_cost(
        request: &PoolAcquire<'_>,
        providers: &[&str],
        model: &str,
        recovered: &[RecoveredOrigin],
        accounts: &BTreeMap<String, String>,
        route: Option<striatum_core::RouteId<&str>>,
        cost: Option<striatum_store::CostRestriction>,
    ) -> RouteStateResult<PoolAcquireOutcome>;
    fn repair_pool_billing_listing(
        wall: &PoolBillingWall,
        adopt: Option<&str>,
        now: i64,
    ) -> RouteStateResult<()>;
}

// Probes: the one test of a block that a request may carry, and what its end
// says about the block. These are block rows, too.
through_sql! {
    fn bind_decision_probe(
        origins: &[FenceRecheck],
        from: &str,
        decision: &str,
        account: &str,
        credential: &str,
        now: i64,
    ) -> RouteStateResult<bool>;
    fn prepare_admission_probe_claim(
        origins: &[FenceRecheck],
        now: i64,
        owner: Option<&str>,
    ) -> RouteStateResult<Option<PreparedProbeClaim>>;
    fn apply_admission_probe_claim(
        claim: PreparedProbeClaim,
        now: i64,
        owner: Option<&str>,
        admission: &str,
    ) -> RouteStateResult<()>;
    #[cfg(test)]
    fn grant_fence_rechecks(
        origins: &[FenceRecheck],
        now: i64,
        owner: Option<&str>,
    ) -> RouteStateResult<bool>;
    fn heal_admission_success(
        admission: &AccountAdmissionRow,
        size: Option<u32>,
        decision: Option<&str>,
        scope: Option<&QuotaSuccessScope>,
        now: i64,
    ) -> RouteStateResult<Vec<FenceRecheck>>;
    fn heal_authorized_probe(
        owner: &str,
        provider: &str,
        model: &str,
        now: i64,
    ) -> RouteStateResult<()>;
    fn record_first_routing_completion(
        decision: &str,
        error: Option<&str>,
        at: i64,
    ) -> RouteStateResult<bool>;
    fn heal_report_selected_route(
        route_key: Option<String>,
        selected_provider: Option<String>,
        selected_model: Option<String>,
        serving: CapacityId<&str>,
        account: &str,
        credential: &str,
        size: Option<u32>,
        admitted_at: i64,
        now: i64,
        decision: &str,
    ) -> RouteStateResult<()>;
    fn heal_serving_fences_in_scope(
        provider: &str,
        account: &str,
        credential: &str,
        model: &str,
        size: Option<u32>,
        admitted_at: i64,
        now: i64,
        scope: Option<&QuotaSuccessScope>,
    ) -> RouteStateResult<()>;
    fn probe_authorization_names_credential(
        owner: &str,
        credential: &str,
        model: &str,
    ) -> RouteStateResult<bool>;
    fn release_inconclusive_probe(
        owner: &str,
        provider: &str,
        model: &str,
        now: i64,
    ) -> RouteStateResult<()>;
    fn release_unanswered_admission_probes(
        admission: &AccountAdmissionRow,
        now: i64,
    ) -> RouteStateResult<()>;
    fn retire_probe_authorizations(owner: &str) -> RouteStateResult<()>;
    fn release_unused_decision_probe(owner: &str, now: i64) -> RouteStateResult<()>;
    fn v1_replace_panel_with_probe(id: &str, state_json: &str, previous: &str, now: i64) -> RouteStateResult<()>;
}
