//! Bought credits come after included quota at every service level.

use super::*;
use crate::routing_v1::conformance_tests::Route;

#[path = "restricted_tiers_tests.rs"]
mod restricted_tiers_tests;

/// How much of the week two sign-ins on the same plan have used, and whether
/// they hold credits.
pub(in crate::routing_v1) async fn fixture(accounts: [(f64, bool); 2]) -> Arc<Harness> {
    fixture_on("pro_200", accounts).await
}

/// Like [`fixture`], but the first sign-in is on the plan `first_plan`.
async fn fixture_on(first_plan: &str, accounts: [(f64, bool); 2]) -> Arc<Harness> {
    let (harness, credentials) = setup(&[first_plan, "pro_200"], true, true);
    install_quota_roster(&harness, credentials);
    publish(accounts);
    harness
}

fn install_quota_roster(harness: &Harness, mut credentials: BrocaCredentials) {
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
}

fn publish(accounts: [(f64, bool); 2]) {
    publish_with_saved_reset(accounts, false);
}

fn publish_with_saved_reset(accounts: [(f64, bool); 2], saved_reset: bool) {
    publish_readings(accounts.map(Some), saved_reset);
}

fn publish_readings(accounts: [Option<(f64, bool)>; 2], saved_reset: bool) {
    let at = |ms: u64| crate::account_selection::rfc3339(ms as i64);
    let entries: Vec<Value> = accounts
        .iter()
        .enumerate()
        .filter_map(|(index, reading)| {
            let (used, credits) = (*reading)?;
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
            if saved_reset {
                entry["savedResets"] = json!({"availableCount":1});
            }
            if credits {
                entry["spend"] = json!([{"id":"credits", "label":"Credits", "funding":"purchased",
                    "basis":"reported", "spendable":true,
                    "remaining":{"minor":5000, "exponent":2, "unit":"USD"}}]);
            }
            Some(entry)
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

#[tokio::test]
async fn a_bound_fast_conversation_uses_its_new_local_login_on_the_next_idle_turn() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut credentials) = setup(&["pro_200", "pro_200"], true, true);
    let mut rows = credentials.listed_credentials().to_vec();
    for row in &mut rows {
        row.refresh_adapter = Some("codex".into());
    }
    let mut shared = rows.remove(0);
    shared.shared_copy = Some(true);
    let mut local = shared.clone();
    local.id = "oauth:local".into();
    local.shared_copy = Some(false);
    let mut unpriced = local.clone();
    unpriced.id = "oauth:unpriced-local".into();
    unpriced.plan_tier = None;
    let other_account = rows.remove(0);

    let owner = harness.bind(reserved("tier-owner"), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let mut select = select_sol("fast");
    select["affinity"] = json!("chat");
    let mut decisions = Vec::new();
    for (id, view, credentials_in_view, expected) in [
        ("first", "shared-only", vec![shared.clone()], &shared.id),
        (
            "second",
            "local-added",
            vec![shared.clone(), local.clone(), unpriced, other_account],
            &local.id,
        ),
    ] {
        let listing = ScopedCredentialListing {
            view: view.into(),
            credentials: credentials_in_view,
            ..Default::default()
        };
        assert!(credentials.apply_listing(&listing, NOW));
        harness.set_credentials(credentials.clone());
        crate::account_quota::apply_roster_listing(
            &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
            &listing,
            NOW as i64,
        );
        publish([(10.0, false), (1.0, false)]);

        let (ty, selected) = owner.call("route.select", &select).await;
        assert_eq!(ty, FrameType::Response, "{id}: {selected}");
        assert_eq!(selected["result"]["service_tier_chosen"], "fast");
        let decision = selected["result"]["decision_id"].as_str().unwrap();
        let mut request = account_request(id, None);
        request["conversation_key"] = json!("chat");
        request["decision_id"] = json!(decision);
        let (ty, served) = runner.call("route.account_for", &request).await;
        assert_eq!(ty, FrameType::Response, "{id}: {served}");
        assert_eq!(served["result"]["service_tier_chosen"], "fast");
        assert_eq!(served["result"]["account"]["account_id"], "account-0");
        assert_eq!(
            served["result"]["account"]["credential_id"],
            json!(expected),
            "{id}: {served}"
        );
        report(&runner, "admission_started", id).await;
        report(&runner, "run_finished", id).await;
        decisions.push(decision.to_owned());
    }

    let store = harness.store();
    assert_eq!(
        store.decision_service_tier(&decisions[0]).unwrap(),
        Some(("fast".into(), vec![shared.id.clone()]))
    );
    let (tier, mut logins) = store.decision_service_tier(&decisions[1]).unwrap().unwrap();
    logins.sort_unstable();
    assert_eq!(tier, "fast");
    assert_eq!(logins, [shared.id, local.id]);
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

/// Start a conversation on the first sign-in, which only has credit left, and
/// let the other one have room afterwards.
async fn parent_on_credit(first_plan: &str, credit_after: bool) -> (Arc<Harness>, Route) {
    let harness = fixture_on(first_plan, [(100.0, true), (100.0, false)]).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let parent = account_request("parent", Some("standard"));
    let (ty, parent) = runner.call("route.account_for", &parent).await;
    assert_eq!(ty, FrameType::Response, "{parent}");
    assert_eq!(parent["result"]["account"]["credential_id"], "oauth:0");
    report(&runner, "admission_started", "parent").await;
    publish([(100.0, credit_after), (10.0, false)]);
    (harness, runner)
}

async fn fork(runner: &Route, tier: Option<&str>) -> (FrameType, Value) {
    let mut request = account_request("fork", tier);
    request["fork_of"] = json!({"admission_id":"parent"});
    request["head_turn"] = json!(true);
    runner.call("route.account_for", &request).await
}

/// A fork reuses its parent's cache, so another account with room is no
/// alternative. It gets the fastest level that the parent's login can serve.
#[tokio::test]
async fn a_fork_at_a_level_runs_on_its_parents_login() {
    let _clock = crate::InjectedClock::set(NOW);
    for (first_plan, credit, level) in [
        ("pro_200", true, "fast"),
        // This plan has no known price for the level.
        ("unknown", true, "standard"),
        // As without a level: the provider decides whether the login serves.
        ("pro_200", false, "standard"),
    ] {
        for finished in [false, true] {
            let (_harness, runner) = parent_on_credit(first_plan, credit).await;
            if finished {
                report(&runner, "run_finished", "parent").await;
            }
            let case = format!("{first_plan} {credit} {finished}");
            let (ty, answer) = fork(&runner, Some("fast")).await;
            assert_eq!(ty, FrameType::Response, "{case}: {answer}");
            let served = &answer["result"];
            assert_eq!(served["account"]["credential_id"], "oauth:0", "{case}");
            assert_eq!(served["service_tier_chosen"], level, "{case}: {served}");
        }
    }
}

/// When the provider refused the parent's account, the fork waits for it.
#[tokio::test]
async fn a_fork_at_a_level_waits_for_its_parents_blocked_account() {
    let _clock = crate::InjectedClock::set(NOW);
    for tier in [None, Some("fast")] {
        let (_harness, runner) = parent_on_credit("pro_200", false).await;
        let limit = json!({"kind":"account_limit_exhausted","event_id":"limit",
            "admission_id":"parent","limit_window":"seven_day",
            "resets_at_ms":NOW + 86_400_000,"resets_at_source":"header"});
        let (ty, answer) = runner.call("route.account_observe", &limit).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        let (ty, held) = fork(&runner, tier).await;
        assert_eq!(ty, FrameType::Error, "{tier:?}: {held}");
        assert_eq!(held["code"], "account_hold", "{tier:?}: {held}");
        assert_eq!(
            held["detail"]["reason"], "fork_parent_account_unavailable",
            "{tier:?}"
        );
    }
}

/// A continuation moved the run to another login. That one counts from then on,
/// not the one that the run was selected with, although it has room again.
#[tokio::test]
async fn a_moved_run_is_followed_to_its_new_login() {
    let clock = crate::InjectedClock::set(NOW);
    let harness = fixture([(10.0, false), (50.0, false)]).await;
    let owner = harness.bind(reserved("tier-owner"), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let mut select = select_sol("fast");
    select["affinity"] = json!("chat");
    let (ty, selected) = owner.call("route.select", &select).await;
    assert_eq!(ty, FrameType::Response, "{selected}");
    let decision = &selected["result"]["decision_id"];
    let mut first = account_request("first", None);
    first["conversation_key"] = json!("chat");
    first["decision_id"] = decision.clone();
    let (ty, served) = runner.call("route.account_for", &first).await;
    assert_eq!(ty, FrameType::Response, "{served}");
    assert_eq!(served["result"]["account"]["credential_id"], "oauth:0");
    report(&runner, "admission_started", "first").await;
    let (ty, offer) = runner
        .call(
            "route.account_for",
            &json!({"mode":"continue","run_id":"first","admission_id":"first",
                "conversation_key":"chat","previous_decision_id":decision,"selection_id":"move",
                "exhausted":{"credential_id":"oauth:0","account":"account-0",
                    "limit_window":"five_hour","observed_at_ms":NOW,"resets_at_ms":NOW + 60_000}}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{offer}");
    assert_eq!(offer["result"]["credential_id"], "oauth:1", "{offer}");
    let moved = json!({"kind":"admission_started","event_id":"moved","admission_id":"first",
        "run_id":"first","served_account_id":"account-1","credential_id":"oauth:1"});
    let (ty, answer) = runner.call("route.account_observe", &moved).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    drop(clock);
    let _after_the_reset = crate::InjectedClock::set(NOW + 61_000);
    publish([(10.0, false), (100.0, true)]);

    let mut request = account_request("fork", Some("fast"));
    request["fork_of"] = json!({"admission_id":"first"});
    request["head_turn"] = json!(true);
    let (ty, forked) = runner.call("route.account_for", &request).await;
    assert_eq!(ty, FrameType::Response, "{forked}");
    assert_eq!(forked["result"]["account"]["credential_id"], "oauth:1");
    assert_eq!(forked["result"]["service_tier_chosen"], "fast", "{forked}");
    assert_eq!(serve(&owner, &runner, "second", true).await, "oauth:1");
    for id in ["first", "second"] {
        report(&runner, "admission_started", id).await;
        report(&runner, "run_finished", id).await;
    }
    assert_eq!(serve(&owner, &runner, "next", true).await, "oauth:0");
}
