//! An operator override cannot put a model on an account whose pool for that
//! model is billed per request and unmetered. Usage Limits' sample reply is
//! replayed through the quota consumer and routing's roster join; the
//! override itself is the allocator's own path, which `route.account_for`
//! does not drive.

use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use striatum_core::accounts::{
    decide, AccountRef, AdmitReason, AllocatorPolicy, AllocatorState, ExclusionReason, ModelReach,
    OperatorOverride, OverrideNote, Refusal, RefusalCode,
};

use crate::account_quota::{apply_provider_reply, apply_roster_listing, AccountQuotaState};

const SAMPLE: &str =
    include_str!("../../fixtures/insula-unmetered-pools-v1/usage-get-unmetered.json");
/// One minute after the sample's `fetchedAt` (2026-12-19T16:00:00Z).
const NOW: i64 = 1_797_696_000_000 + 60_000;
const MEMBER: &str = "antigravity:google:example";
const MEMBER_ACCOUNT: &str = "member@example.com";
const PERSONAL: &str = "antigravity:google:personal";
const PERSONAL_ACCOUNT: &str = "personal@example.com";

/// The vault's two Antigravity sign-ins with the sample applied over them.
fn sampled_state() -> AccountQuotaState {
    let row = |id: &str, account: &str| ListedCredential {
        id: id.into(),
        account_id: Some(account.into()),
        state: "active".into(),
        categories: vec!["llm-provider".into()],
        credential_type: "oauth".into(),
        provider_ids: vec!["google".into()],
        refresh_adapter: Some("antigravity".into()),
        record_version: 1,
        operations: vec!["list".into()],
        ..Default::default()
    };
    let mut state = AccountQuotaState::default();
    apply_roster_listing(
        &mut state,
        &ScopedCredentialListing {
            view: "unmetered-sample".into(),
            credentials: vec![row(MEMBER, MEMBER_ACCOUNT), row(PERSONAL, PERSONAL_ACCOUNT)],
            ..Default::default()
        },
        NOW,
    );
    apply_provider_reply(&mut state, "antigravity", SAMPLE.as_bytes(), NOW).unwrap();
    state
}

fn override_to_member(model: &str) -> striatum_core::accounts::Decision {
    let policy = AllocatorPolicy::default();
    let mut roster = super::roster::allocator_roster_for_model(
        &sampled_state(),
        "google",
        Some(model),
        NOW,
        &policy.model_pools,
    )
    .roster;
    assert_eq!(roster.as_ref().map(|roster| roster.accounts.len()), Some(2));
    // This roster is built without the catalog of models each sign-in serves.
    // Let both serve every model, so only the unmetered pool can refuse one.
    for account in roster.iter_mut().flat_map(|roster| &mut roster.accounts) {
        account.model_reach = ModelReach::All;
    }
    decide(
        &super::admission::synthetic_request("google", model, "override".into()),
        &AllocatorState {
            roster,
            affinity: None,
            fences: Vec::new(),
            principal_exclusions: Vec::new(),
            admissions: Vec::new(),
            operator_override: Some(OperatorOverride {
                target: AccountRef::AccountId(MEMBER_ACCOUNT.into()),
            }),
            policy,
        },
        NOW,
    )
}

#[test]
fn an_operator_override_cannot_spend_a_pay_as_you_go_unmetered_pool() {
    let decision = override_to_member("antigravity-claude-sonnet-5-5");
    assert_eq!(
        decision.refusal(),
        Some(&Refusal {
            code: RefusalCode::AccountSelectionUnsupported,
            retryable: false,
            retry_after_s: None,
        }),
        "{decision:?}"
    );
    assert_eq!(
        decision.explanation.operator_override,
        Some(OverrideNote::Rejected {
            reasons: vec![ExclusionReason::UnmeteredPayAsYouGo { pool: "3p".into() }],
            not_in_roster: false,
        })
    );

    // The plan-covered Gemini pool stays open to the override, as unknown quota.
    let decision = override_to_member("antigravity-gemini-4-neon");
    let admission = decision.admission().expect("admitted");
    assert_eq!(admission.account_id, MEMBER_ACCOUNT);
    assert_eq!(admission.reason, AdmitReason::OperatorOverrideUnknownQuota);
}
