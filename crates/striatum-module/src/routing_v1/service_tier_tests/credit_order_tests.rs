//! Bought credits come after included quota at every service level.

use super::*;
use crate::routing_v1::conformance_tests::Route;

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
    crate::account_quota::apply_roster_listing(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        &listing,
        NOW as i64,
    );
    publish(accounts);
    harness
}

fn publish(accounts: [(f64, bool); 2]) {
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
    crate::account_quota::apply_provider_reply(
        &mut state,
        "codex",
        &serde_json::to_vec(&json!({"result":entries, "completeProviders":["codex"]})).unwrap(),
        NOW as i64,
    )
    .unwrap();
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

/// The account that serves one request of the conversation, with or without a
/// decision of `route.select`.
async fn serve(owner: &Route, runner: &Route, id: &str, selects: bool) -> String {
    let mut request = account_request(id, Some("fast"));
    request["conversation_key"] = json!("chat");
    if selects {
        let mut select = select_sol("fast");
        select["affinity"] = json!("chat");
        let (ty, selected) = owner.call("route.select", &select).await;
        assert_eq!(ty, FrameType::Response, "{id}: {selected}");
        assert_eq!(selected["result"]["service_tier_chosen"], "fast");
        request.as_object_mut().unwrap().remove("service_tier");
        request["decision_id"] = selected["result"]["decision_id"].clone();
    }
    let (ty, served) = runner.call("route.account_for", &request).await;
    assert_eq!(ty, FrameType::Response, "{id}: {served}");
    served["result"]["account"]["credential_id"]
        .as_str()
        .unwrap()
        .to_owned()
}

async fn report(runner: &Route, kind: &str, id: &str) {
    let event =
        json!({"kind":kind,"event_id":format!("{kind}-{id}"),"admission_id":id,"run_id":id});
    let (ty, answer) = runner.call("route.account_observe", &event).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
}

/// Moving costs the conversation its cache once, credit costs money at every
/// step. So it leaves credit, but not while a run is in progress.
#[tokio::test]
async fn a_conversation_at_a_level_leaves_credit_at_its_next_run() {
    let _clock = crate::InjectedClock::set(NOW);
    for selects in [true, false] {
        let harness = fixture([(100.0, true), (100.0, false)]).await;
        let owner = harness.bind(reserved("tier-owner"), None).await;
        let runner = harness.bind(reserved(RUNNER), None).await;
        let first = serve(&owner, &runner, "first-run", selects).await;
        assert_eq!(first, "oauth:0", "{selects}");
        report(&runner, "admission_started", "first-run").await;
        publish([(100.0, true), (10.0, false)]);
        let same = serve(&owner, &runner, "same-run", false).await;
        assert_eq!(same, "oauth:0", "{selects}: a run stays where it is");
        report(&runner, "admission_started", "same-run").await;
        for id in ["first-run", "same-run"] {
            report(&runner, "run_finished", id).await;
        }
        let next = serve(&owner, &runner, "next-run", selects).await;
        assert_eq!(next, "oauth:1", "{selects}");
    }
}

/// Without a plan that has room, a conversation on credit stays where its cache
/// is, although another account could pay as well.
#[tokio::test]
async fn a_conversation_at_a_level_stays_on_its_credit_account() {
    let _clock = crate::InjectedClock::set(NOW);
    for first_on in [0, 1] {
        let mut readings = [(100.0, false), (100.0, false)];
        readings[first_on].1 = true;
        let harness = fixture(readings).await;
        let owner = harness.bind(reserved("tier-owner"), None).await;
        let runner = harness.bind(reserved(RUNNER), None).await;
        let own = format!("oauth:{first_on}");
        assert_eq!(serve(&owner, &runner, "first-run", true).await, own);
        report(&runner, "admission_started", "first-run").await;
        report(&runner, "run_finished", "first-run").await;
        publish([(100.0, true), (100.0, true)]);
        assert_eq!(serve(&owner, &runner, "next-run", true).await, own);
    }
}

/// A selection doesn't end the run that is in progress, so it doesn't cost the
/// conversation its cache either.
#[tokio::test]
async fn a_selection_during_a_run_stays_on_its_login() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture([(100.0, true), (100.0, false)]).await;
    let owner = harness.bind(reserved("tier-owner"), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let runs = ["first", "second", "third"];
    for id in runs {
        assert_eq!(serve(&owner, &runner, id, true).await, "oauth:0", "{id}");
        report(&runner, "admission_started", id).await;
        publish([(100.0, true), (10.0, false)]);
    }
    for id in runs {
        report(&runner, "run_finished", id).await;
    }
    assert_eq!(serve(&owner, &runner, "next", true).await, "oauth:1");
}
