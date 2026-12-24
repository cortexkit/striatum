//! Bought credits come after included quota at every service level.

use super::*;

/// How much of the week two sign-ins on the same plan have used, and whether
/// they hold credits.
async fn fixture(accounts: [(f64, bool); 2]) -> Arc<Harness> {
    let (harness, mut credentials) = setup(&["pro_200", "pro_200"], true, true);
    let listing = ScopedCredentialListing {
        view: "tier-accounts-with-usage".into(),
        credentials: credentials
            .listed_credentials()
            .iter()
            .cloned()
            .map(|mut row| {
                row.refresh_adapter = Some("codex".into());
                row
            })
            .collect(),
        ..Default::default()
    };
    credentials.apply_listing(&listing, NOW);
    harness.set_credentials(credentials);
    let at = |ms: u64| crate::account_selection::rfc3339(ms as i64);
    let entries: Vec<Value> = accounts
        .iter()
        .enumerate()
        .map(|(index, (used, credits))| {
            let mut entry = json!({
                "provider":"codex", "apiProvider":"openai", "account":format!("account-{index}"),
                "credentialRef":format!("oauth:{index}"), "source":"vault", "fetchedAt":at(NOW),
                "usage":{
                    "primary":{"usedPercent":5.0, "windowMinutes":300,
                        "resetsAt":at(NOW + 3_600_000)},
                    "secondary":{"usedPercent":used, "windowMinutes":10080,
                        "resetsAt":at(NOW + 86_400_000)}
                }
            });
            if *credits {
                entry["spend"] = json!([{"id":"credits", "label":"Credits", "funding":"purchased",
                    "basis":"reported", "spendable":true,
                    "remaining":{"minor":5000, "exponent":2, "unit":"USD"}}]);
            }
            entry
        })
        .collect();
    let mut state = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
    crate::account_quota::apply_roster_listing(&mut state, &listing, NOW as i64);
    crate::account_quota::apply_provider_reply(
        &mut state,
        "codex",
        &serde_json::to_vec(&json!({"result":entries, "completeProviders":["codex"]})).unwrap(),
        NOW as i64,
    )
    .unwrap();
    drop(state);
    harness
}

/// The account and reason a run at this level is admitted with, once through a
/// decision of `route.select` and once without one.
async fn admitted(harness: &Arc<Harness>, tier: &str) -> [(String, String); 2] {
    let caller = harness.bind(reserved("tier-owner"), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let selected = caller.call("route.select", &select_sol(tier)).await;
    assert_eq!(selected.0, FrameType::Response, "{}", selected.1);
    assert_eq!(
        selected.1["result"]["service_tier_chosen"], tier,
        "{}",
        selected.1
    );
    let mut bound = account_request("bound", None);
    bound["decision_id"] = selected.1["result"]["decision_id"].clone();
    let mut answers = Vec::new();
    for request in [bound, account_request("unbound", Some(tier))] {
        let reply = runner.call("route.account_for", &request).await;
        assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
        let text = |value: &Value| value.as_str().unwrap().to_owned();
        answers.push((
            text(&reply.1["result"]["account"]["credential_id"]),
            text(&reply.1["result"]["reason"]["code"]),
        ));
    }
    answers.try_into().unwrap()
}

#[tokio::test]
async fn a_level_uses_included_quota_before_credits_with_a_lower_multiple() {
    let _clock = crate::InjectedClock::set(NOW);
    // Fast takes 2.5 times the quota, but only 2 times the credits.
    for used in [100.0, 99.5] {
        let harness = fixture([(used, true), (10.0, false)]).await;
        for (credential, reason) in admitted(&harness, "fast").await {
            assert_eq!(
                (credential.as_str(), reason.as_str()),
                ("oauth:1", "cold_scored"),
                "{used}"
            );
        }
    }
}

#[tokio::test]
async fn a_level_draws_credits_once_no_account_has_quota_left() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture([(100.0, true), (100.0, false)]).await;
    for (credential, reason) in admitted(&harness, "fast").await {
        assert_eq!(
            (credential.as_str(), reason.as_str()),
            ("oauth:0", "paid_credits")
        );
    }
}
