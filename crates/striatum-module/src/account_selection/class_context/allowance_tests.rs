use std::sync::{Arc, Mutex};

use cortexkit_claustrum_client::ScopedCredentialListing;
use serde_json::json;
use striatum_core::accounts::{ConfirmationSource, Fence, ResetTime};
use striatum_core::quota_extract::ModelPool;
use striatum_core::{FactSource, RouteStateStore};
use striatum_store::SqliteRouteStateStore;

use super::super::{account_quota, rfc3339, ReadingIndex, ReadingRecord};
use super::*;

const NOW: i64 = 1_800_000_000_000;
const PROVIDER: &str = "fixture-provider";
const MODEL: &str = "fixture-model";
const ACCOUNT: &str = "fixture-account";

fn listing_row(id: &str) -> ListedCredential {
    ListedCredential {
        id: id.into(),
        account_id: Some(ACCOUNT.into()),
        credential_type: "oauth".into(),
        auth_method: Some("oauth".into()),
        categories: vec!["llm-provider".into()],
        provider_ids: vec![PROVIDER.into()],
        state: "active".into(),
        ..Default::default()
    }
}

fn classes(credential_ref: Option<&str>) -> (ClassContext, ModelFact, ListedCredential) {
    let fact = crate::tests::fact(PROVIDER, MODEL);
    let row = listing_row("fixture-login");
    let scratch = cortexkit_test_support::ScratchDir::new("allowance");
    let store = SqliteRouteStateStore::open(&striatum_store::dev_descriptor(
        "allowance",
        scratch.path().join("routing.db").to_string_lossy(),
    ))
    .unwrap();
    store.upsert_fact(&fact, FactSource::Override).unwrap();
    let path = scratch.path().join("routing.jsonc");
    crate::test_config::write(&path, "{}").unwrap();
    let mut credentials = crate::broca_credentials::BrocaCredentials::default();
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "allowance".into(),
            credentials: vec![row.clone(), listing_row("fixture-sibling")],
            ..Default::default()
        },
        NOW as u64,
    );
    let mut context = ClassContext::load(
        &store,
        &Arc::new(Mutex::new(credentials)),
        crate::config_overrides::live_config(&path),
        None,
        NOW,
    )
    .unwrap();
    assert_eq!(context.account_id(&row), ACCOUNT);
    let entry = json!({
        "provider": PROVIDER, "apiProvider": PROVIDER, "account": ACCOUNT,
        "credentialRef": credential_ref, "fetchedAt": rfc3339(NOW),
        "usage": {"primary": {"usedPercent": 10.0, "windowMinutes": 300}}
    });
    context.indexes.readings = std::sync::OnceLock::from(Arc::new(ReadingIndex {
        accounts: [(
            ACCOUNT.into(),
            vec![ReadingRecord {
                decoded: Some(serde_json::from_value(entry.clone()).unwrap()),
                fetched: Some(NOW),
                reading: account_quota::StoredReading {
                    provider: PROVIDER.into(),
                    account_id: ACCOUNT.into(),
                    entry,
                    received_at_ms: NOW,
                    tombstoned_at_ms: None,
                },
            }],
        )]
        .into(),
        ..Default::default()
    }));
    (context, fact, row)
}

#[test]
fn a_sibling_reading_cannot_prove_this_logins_headroom() {
    let allocation = AllocationContext::default();
    for (owner, expected) in [
        (Some("fixture-sibling"), AllowanceState::Unknown),
        (Some("fixture-login"), AllowanceState::Eligible),
        (None, AllowanceState::Eligible),
    ] {
        let (context, fact, row) = classes(owner);
        assert_eq!(
            context.nothing_extra_allowance(&row, &fact, None, &allocation),
            expected
        );
    }
}

#[test]
fn a_due_credential_block_survives_a_newer_reading_but_a_quota_fence_does_not() {
    let (mut context, fact, row) = classes(Some("fixture-login"));
    let allocation = AllocationContext::default();
    context.replace_fences(
        [(
            PROVIDER.into(),
            vec![Fence {
                account_id: ACCOUNT.into(),
                pool: None,
                recovery_set: vec![],
                observed_at_ms: NOW - 2,
                reset: ResetTime::At(NOW + 60_000),
                retry_hint_ms: None,
                source: ConfirmationSource::BrocaAccountLimit,
            }],
        )]
        .into(),
    );
    assert_eq!(
        context.nothing_extra_allowance(&row, &fact, None, &allocation),
        AllowanceState::Eligible
    );
    context.replace_rechecks(vec![striatum_store::FenceRecheck {
        evidence: "fixture refusal".into(),
        kind: "credential".into(),
        origin_key: row.id.clone(),
        provider: PROVIDER.into(),
        account_id: None,
        credential_id: Some(row.id.clone()),
        console_credit_micros_at_refusal: None,
        model: None,
        size_class: None,
        principal: None,
        admission_id: None,
        evidence_at: NOW - 2,
        quota: false,
        classified: true,
        next_recheck_at: NOW - 1,
        reset_check_at: None,
        last_claimed_at: None,
        claim_owner: None,
        early_billing_probe: false,
        cleared_models: Vec::new(),
    }]);
    assert!(context.probe_eligible(PROVIDER, MODEL, &row.id));
    assert_eq!(
        context.nothing_extra_allowance(&row, &fact, None, &allocation),
        AllowanceState::Blocked { reset_at_ms: None }
    );
    context.replace_rechecks(Vec::new());
    assert_eq!(
        context.nothing_extra_allowance(&row, &fact, None, &allocation),
        AllowanceState::Eligible
    );
}

#[test]
fn unreadable_spend_pool_cannot_be_proven_off_by_another_pool() {
    let balance = json!({"id":"credits","remaining":{"minor":0,"exponent":0,"unit":"credit"}});
    let mut entry = json!({"fetchedAt":rfc3339(NOW),"spend":[balance]});
    assert!(!allowance_credit(ACCOUNT, Some(&entry)).credits[ACCOUNT].spendable);
    entry["spend"]
        .as_array_mut()
        .unwrap()
        .push(json!({"id":"extra_usage"}));
    assert!(!allowance_credit(ACCOUNT, Some(&entry))
        .credits
        .contains_key(ACCOUNT));
}

#[test]
fn pooled_completeness_uses_applicable_family_and_declared_optional_windows() {
    let model = "fixture-provider/antigravity-gemini-fixture";
    let pools = [ModelPool {
        model_prefix: "antigravity-gemini-fixture".into(),
        pool: "gemini-argon".into(),
    }];
    let window = |id| json!({"id":id,"window":{"usedPercent":10.0}});
    let complete = |usage| {
        let usage = serde_json::from_value(usage).unwrap();
        quota_extract::account_pool_windows_complete(&usage, model, &pools)
    };
    assert!(!complete(
        json!({"extraRateWindows":[window("gemini-5h"),window("3p-weekly")]})
    ));
    let mut usage = json!({"extraRateWindows":[window("gemini-5h"),window("gemini-weekly")]});
    assert!(complete(usage.clone()));
    usage["extraRateWindows"]
        .as_array_mut()
        .unwrap()
        .push(json!({"id":"gemini-argon-wtu-weekly"}));
    assert!(!complete(usage.clone()));
    usage["extraRateWindows"][2] = window("gemini-argon-wtu-weekly");
    assert!(complete(usage));
}

#[test]
fn an_included_unmetered_pool_needs_no_window_but_cannot_cover_a_different_pool() {
    let capacity = "fixture-provider/antigravity-gemini-fixture";
    let complete = |pool| {
        let usage =
            serde_json::from_value(json!({"unmeteredPools":[{"id":pool,"charge":"included"}]}))
                .unwrap();
        quota_extract::account_pool_windows_complete(&usage, capacity, &[])
    };
    assert!(complete("gemini"));
    assert!(!complete("3p"));
    let usage = serde_json::from_value(json!({})).unwrap();
    assert!(quota_extract::account_pool_windows_complete(
        &usage,
        MODEL,
        &[]
    ));
}
