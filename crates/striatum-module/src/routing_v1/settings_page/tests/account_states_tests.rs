//! One account in each state that the page can report.

use cortexkit_claustrum_client::{
    ListedCredential, ListedCredentialCondition, ScopedCredentialListing,
};
use striatum_core::route_state_store::CredentialRefusal;
use striatum_store::AccountRouteFence;

use super::draft_effects_tests::NOW;
use super::live_page_tests::{fact, ready_catalog};
use super::*;

pub(super) const PLAN: &str = "example-ai";
const MODEL: &str = "nova";

/// A computer with six sign-ins of one plan. Its clock stands at [`NOW`].
pub(super) fn computer() -> Arc<Harness> {
    let now = NOW as i64;
    let harness = Harness::new("settings-account-states");
    harness.edit_config(|config| {
        config["runners"] = json!([{"module": "example-runner", "via_vault": true}]);
        config["providers"][PLAN]["subscription"] = json!(true);
    });
    let mut model = fact(PLAN, MODEL, 1.0);
    model.auth_methods = Some(vec!["oauth".into()]);
    harness.install_facts(std::slice::from_ref(&model));
    ready_catalog(&harness, &[model]);

    let login = |name: &str| format!("oauth:{PLAN}:{name}");
    let accounts = [
        ("open", Some(40.0), None),
        ("spent", Some(100.0), None),
        ("signed-out", None, Some("needs_reauth")),
        ("no-credit", None, None),
        ("refused", None, None),
        ("paused", None, None),
    ];
    let listing = ScopedCredentialListing {
        view: "example-account-states".into(),
        credentials: accounts
            .iter()
            .map(|(name, _, condition)| ListedCredential {
                id: login(name),
                account_id: Some(format!("example-{name}")),
                email: Some(format!("{name}@example.com")),
                state: "active".into(),
                categories: vec!["llm-provider".into()],
                provider_ids: vec![PLAN.into()],
                serves: vec![PLAN.into()],
                refresh_adapter: Some(PLAN.into()),
                credential_type: "oauth".into(),
                auth_method: Some("oauth".into()),
                condition: condition.map(|reason: &str| ListedCredentialCondition {
                    reason: reason.into(),
                    since_ms: NOW,
                }),
                ..Default::default()
            })
            .collect(),
        grant_tuples: crate::broca_credentials::every_permission(),
        ..Default::default()
    };
    harness
        .credentials()
        .lock()
        .unwrap()
        .apply_listing(&listing, NOW);

    let store = harness.store();
    for (name, code) in [
        ("no-credit", "billing_exhausted"),
        ("refused", "credential_unentitled"),
    ] {
        store
            .record_credential_entitlement_fence(
                &CredentialRefusal {
                    provider_id: PLAN.into(),
                    credential_id: login(name),
                    code: code.into(),
                },
                None,
                now - 1_000,
            )
            .unwrap();
    }
    store
        .record_transient_account_route_fence(&AccountRouteFence {
            provider: PLAN.into(),
            credential_id: login("paused"),
            model: MODEL.into(),
            until_ms: now + 600_000,
            decision_id: "example-decision".into(),
            recorded_at: now - 1_000,
        })
        .unwrap();

    let mut state = crate::account_quota::AccountQuotaState::default();
    crate::account_quota::apply_roster_listing(&mut state, &listing, now);
    let entries: Vec<_> = accounts
        .iter()
        .filter_map(|(name, used, _)| {
            Some(json!({"provider": "codex", "apiProvider": PLAN,
                "account": format!("example-{name}"), "source": "vault",
                "fetchedAt": crate::account_selection::rfc3339(now - 30_000),
                "usage": {"secondary": {"usedPercent": (*used)?, "windowMinutes": 10_080,
                    "resetsAt": crate::account_selection::rfc3339(now + 86_400_000)}}}))
        })
        .collect();
    crate::account_quota::apply_provider_reply(
        &mut state,
        "codex",
        &serde_json::to_vec(&json!({"result": entries, "completeProviders": ["codex"]})).unwrap(),
        now,
    )
    .unwrap();
    *crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap() = state;
    harness
}

#[tokio::test]
async fn an_account_that_cannot_be_used_says_why() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = computer();
    hold(&harness);
    let shown = page(&harness).await;
    let accounts = find(&shown["plans"], PLAN)["accounts"].as_array().unwrap();
    for (name, state, reason) in [
        ("open", "ready", None),
        ("spent", "out_of_quota", None),
        ("signed-out", "needs_reauth", None),
        ("no-credit", "unavailable", Some("no_credit")),
        ("refused", "unavailable", Some("refused")),
        ("paused", "unavailable", Some("paused")),
    ] {
        let account = accounts
            .iter()
            .find(|row| row["account_id"] == format!("example-{name}"))
            .unwrap_or_else(|| panic!("{name} not in {accounts:?}"));
        assert_eq!(account["state"], state, "{account}");
        assert_eq!(
            account.get("reason").and_then(Value::as_str),
            reason,
            "{account}"
        );
    }
}

/// The page shows the plans that routing sees and says which keys it doesn't.
#[tokio::test]
async fn the_page_names_the_groups_of_keys_that_routing_may_not_list() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = computer();
    hold(&harness);
    let shown = page(&harness).await;
    assert!(shown.get("keys_withheld").is_none(), "{shown}");

    let shared = harness.credentials();
    let credentials = shared.lock().unwrap().listed_credentials().to_vec();
    let mut grant_tuples = crate::broca_credentials::every_permission();
    grant_tuples.retain(|grant| grant.selector == "llm-provider");
    shared.lock().unwrap().apply_listing(
        &ScopedCredentialListing {
            view: "example-two-withheld".into(),
            credentials,
            grant_tuples,
            ..Default::default()
        },
        NOW,
    );
    let shown = page(&harness).await;
    assert_eq!(
        shown["keys_withheld"],
        json!(["llm-gateway", "media-provider"])
    );
}

/// Its reading still shows room, but the provider refused its only model for a
/// spending limit, so no job gets it until the next test.
#[tokio::test]
async fn an_account_behind_a_reported_limit_is_out_of_quota() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = computer();
    harness
        .store()
        .record_billing_account_route_fence(&AccountRouteFence {
            provider: PLAN.into(),
            credential_id: format!("oauth:{PLAN}:open"),
            model: MODEL.into(),
            until_ms: NOW as i64 + 120_000,
            decision_id: "example-decision".into(),
            recorded_at: NOW as i64,
        })
        .unwrap();
    hold(&harness);
    let state = |shown: Value| {
        let accounts = find(&shown["plans"], PLAN)["accounts"].clone();
        let open = accounts
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["account_id"] == "example-open");
        open.unwrap()["state"].clone()
    };
    assert_eq!(state(page(&harness).await), "out_of_quota");
    let _due = crate::InjectedClock::set(NOW + 120_000);
    assert_eq!(state(page(&harness).await), "ready");
}
