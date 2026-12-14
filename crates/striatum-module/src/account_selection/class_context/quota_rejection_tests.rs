use super::*;
use crate::account_quota::{
    apply_and_persist_listing, stable_readings::measure_rejections, AccountQuotaState,
    StoredReading,
};
use crate::broca_credentials::{BrocaCredentials, SharedBrocaCredentials};
use crate::quota_events::admission_test_ingest::{
    claude, AdmissionIngest, A, B, CRED_A, CRED_B, NOW,
};
use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use std::sync::{Arc, Mutex};
use striatum_core::quota::LAST_GOOD_MAX_AGE_MS;
use striatum_core::RouteStateStore;

struct Fixture {
    _scratch: cortexkit_test_support::ScratchDir,
    store: crate::SharedStore,
    config: Arc<crate::config_overrides::LiveConfig>,
    quota: account_quota::SharedAccountQuota,
    credentials: SharedBrocaCredentials,
    ingest: AdmissionIngest,
    listing: ScopedCredentialListing,
    persisted_view: Option<String>,
    fact: striatum_core::ModelFact,
}

impl Fixture {
    fn new() -> Self {
        let scratch = cortexkit_test_support::ScratchDir::new("stable-quota-rejection");
        let store = Arc::new(
            SqliteRouteStateStore::open(&striatum_store::dev_descriptor(
                "stable-quota-rejection",
                scratch.path().join("routing.db").to_string_lossy(),
            ))
            .unwrap(),
        );
        let fact = crate::tests::fact("anthropic", "claude-opus-5-5");
        store
            .upsert_fact(&fact, striatum_core::FactSource::Override)
            .unwrap();
        let path = scratch.path().join("routing.jsonc");
        crate::test_config::write(&path, "{}").unwrap();
        let config = crate::config_overrides::live_config(&path);
        let credentials = Arc::new(Mutex::new(BrocaCredentials::api_test_credentials(&[
            fact.clone()
        ])));
        let quota = account_quota::SharedAccountQuota::default();
        let ingest = AdmissionIngest::new(store.clone(), quota.clone());
        let listing = ScopedCredentialListing {
            view: "original-vault-view".into(),
            credentials: [(A, CRED_A), (B, CRED_B)]
                .into_iter()
                .map(|(account, id)| ListedCredential {
                    id: id.into(),
                    account_id: Some(account.into()),
                    refresh_adapter: Some("claude".into()),
                    provider_ids: vec!["anthropic".into()],
                    credential_type: "oauth".into(),
                    auth_method: Some("oauth".into()),
                    categories: vec!["llm-provider".into()],
                    state: "active".into(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        let mut fixture = Self {
            _scratch: scratch,
            store,
            config,
            quota,
            credentials,
            ingest,
            listing,
            persisted_view: None,
            fact,
        };
        fixture.publish_listing(NOW);
        fixture
            .ingest
            .commit_inventory(NOW, &[claude(A, NOW), claude(B, NOW)]);
        fixture
    }

    fn publish_listing(&mut self, at: i64) {
        apply_and_persist_listing(
            &self.store,
            &self.quota,
            &self.listing,
            at,
            &mut self.persisted_view,
        )
        .unwrap();
        self.credentials
            .lock()
            .unwrap()
            .apply_listing(&self.listing, at as u64);
    }

    fn context(&self, at: i64) -> ClassContext {
        ClassContext::load(
            &self.store,
            &self.credentials,
            self.config.clone(),
            Some(&self.quota),
            at,
        )
        .unwrap()
    }

    fn check_quota(&self, at: i64, present: bool) {
        let context = self.context(at);
        let login = context
            .credentials
            .listed_credentials()
            .iter()
            .find(|row| row.id == CRED_A)
            .unwrap();
        assert_eq!(context.view(login, &self.fact).quota.is_some(), present);
        let built = allocator_roster(&context.quota, &self.fact.provider_id, at);
        let view = built
            .roster
            .unwrap()
            .accounts
            .into_iter()
            .find(|account| account.account_id == A)
            .unwrap();
        assert_eq!(view.quota.is_some(), present);
    }
}

#[test]
fn unchanged_tombstone_is_classified_once_across_selection_calls() {
    let mut fixture = Fixture::new();
    let omitted = NOW + 1000;
    let counts = measure_rejections(A, || {
        fixture
            .ingest
            .commit_inventory(omitted, &[claude(B, omitted)]);
        for i in 0..16 {
            let at = omitted + i + 1;
            fixture.ingest.commit_inventory(at, &[claude(B, at)]);
            fixture.check_quota(at, false);
        }
        fixture.publish_listing(omitted + 17);
        fixture.check_quota(omitted + 17, false);
    });
    assert_eq!(
        counts.tombstone_warnings, 1,
        "tombstone warning attempts for one omission"
    );
    assert_eq!(
        counts.classified, 1,
        "classification on the tombstone change only"
    );

    let fresh = omitted + 18;
    let counts = measure_rejections(A, || {
        let sample = claude(A, fresh);
        fixture
            .ingest
            .commit_inventory(fresh, &[sample.clone(), claude(B, fresh)]);
        fixture.check_quota(fresh, true);
        fixture
            .ingest
            .commit_inventory(fresh + 1, &[sample, claude(B, fresh + 1)]);
        fixture.check_quota(fresh + 1, true);
    });
    assert_eq!(
        counts.classified, 1,
        "new producer reading, not its later receipt"
    );
    assert_eq!(counts.tombstone_warnings, 0);

    fixture.listing.view = "changed-binding".into();
    fixture.listing.credentials[0].account_id = Some("different-account".into());
    let counts = measure_rejections(A, || fixture.publish_listing(fresh + 2));
    assert_eq!(counts.classified, 1, "vault changed this reading's binding");
    let quota = fixture.quota.lock().unwrap();
    let key = ("claude".into(), A.into());
    assert!(
        quota
            .stable_verdict(&key, &quota.readings.readings[&key])
            .binding_conflict
    );
}

fn conflict_warnings_for_bare_reading(tombstoned_at_ms: Option<i64>, bare_age_ms: i64) -> usize {
    let now_ms = NOW + 1;
    let qualified = format!("{A}:{B}");
    let mut state = AccountQuotaState::default();
    for (account, tombstone, received_at_ms) in [
        (A, tombstoned_at_ms, now_ms - bare_age_ms),
        (qualified.as_str(), None, NOW),
    ] {
        let mut entry = claude(account, received_at_ms);
        entry["credentialRef"] = json!(CRED_A);
        state.readings.readings.insert(
            ("claude".into(), account.into()),
            StoredReading {
                provider: "claude".into(),
                account_id: account.into(),
                entry,
                received_at_ms,
                tombstoned_at_ms: tombstone,
            },
        );
    }
    account_quota::apply_roster_listing(
        &mut state,
        &ScopedCredentialListing {
            view: "qualified-account".into(),
            credentials: vec![ListedCredential {
                id: CRED_A.into(),
                account_id: Some(qualified.clone()),
                refresh_adapter: Some("claude".into()),
                provider_ids: vec!["anthropic".into()],
                credential_type: "oauth".into(),
                state: "active".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
        now_ms,
    );

    let published = measure_rejections(A, || {
        state.publish_stable_readings(None, None, true, now_ms);
    });
    let key = ("claude".into(), A.into());
    let verdict = state.stable_verdict(&key, &state.readings.readings[&key]);
    assert!(verdict.binding_conflict);
    assert_eq!(verdict.tombstoned, tombstoned_at_ms.is_some());

    let roster = measure_rejections(A, || {
        let built = allocator_roster(&state, "anthropic", now_ms);
        let roster = built.roster.unwrap();
        let [account] = roster.accounts.as_slice() else {
            panic!("expected one vault account in the roster");
        };
        assert_eq!(account.account_id, qualified);
        assert!(account.quota.is_some());
    });
    assert_eq!(
        roster.conflict_warnings, 0,
        "roster must not repeat warnings"
    );
    published.conflict_warnings
}

#[test]
fn tombstoned_bare_reading_does_not_warn_about_binding_conflict() {
    assert_eq!(conflict_warnings_for_bare_reading(Some(NOW + 1), 1), 0);
}

#[test]
fn live_bare_reading_warns_once_about_binding_conflict() {
    assert_eq!(conflict_warnings_for_bare_reading(None, 1), 1);
}

#[test]
fn expired_bare_reading_does_not_warn_about_binding_conflict() {
    assert_eq!(
        conflict_warnings_for_bare_reading(None, LAST_GOOD_MAX_AGE_MS + 1),
        0
    );
}

#[test]
fn bare_reading_just_inside_cutoff_warns_once_about_binding_conflict() {
    assert_eq!(
        conflict_warnings_for_bare_reading(None, LAST_GOOD_MAX_AGE_MS - 1),
        1
    );
}
