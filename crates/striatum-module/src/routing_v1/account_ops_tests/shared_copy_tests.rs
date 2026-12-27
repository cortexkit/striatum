use super::fork_tests::{fixture, MODEL, PARENT};
use super::*;
use cortexkit_claustrum_client::ScopedCredentialListing;

const LOCAL: &str = "oauth:anthropic:zz-local";

fn listing(credentials: &crate::BrocaCredentials) -> ScopedCredentialListing {
    let first = credentials
        .listed_credentials()
        .iter()
        .find(|row| row.id == PARENT)
        .unwrap()
        .clone();
    let mut local = first.clone();
    local.id = LOCAL.into();
    local.shared_copy = Some(false);
    ScopedCredentialListing {
        view: "before-sharing".into(),
        credentials: vec![first, local],
        ..Default::default()
    }
}

fn turn(id: &str, chat: &str) -> Value {
    json!({"provider":"anthropic", "model":MODEL, "conversation_key":chat,
        "admission_id":id})
}

fn with_only(mut body: Value, credential: &str) -> Value {
    body["candidates"] = json!({"view_digest":"one-login", "accounts":[{
        "account_id":PARENT, "credential_id":credential
    }]});
    body
}

#[tokio::test]
async fn shared_copy_update_keeps_a_live_login_but_rebinds_the_next_idle_turn() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut credentials) = fixture();
    let mut rows = listing(&credentials);
    assert!(credentials.apply_listing(&rows, NOW));
    harness.set_credentials(credentials.clone());
    let runner = harness.bind(reserved("class-runner"), None).await;
    let first = turn("first", "chat");
    let initial_reply = runner.call("route.account_for", &first).await;
    let initial = response(&initial_reply);
    assert_eq!(initial["account"]["credential_id"], PARENT);
    response(
        &runner
            .call(
                "route.account_observe",
                &json!({"admission_id":"first",
        "event_id":"start", "kind":"admission_started", "run_id":"first-run"}),
            )
            .await,
    );

    // Apart from its digest, only the shared_copy value changed in the listing.
    rows.credentials[0].shared_copy = Some(true);
    rows.view = "after-sharing".into();
    assert!(credentials.apply_listing(&rows, NOW));
    harness.set_credentials(credentials);

    let replayed = runner.call("route.account_for", &first).await;
    assert_eq!(response(&replayed)["account"], initial["account"]);
    assert_eq!(response(&replayed)["pin"]["id"], initial["pin"]["id"]);

    let mut renew = turn("renew", "chat");
    renew["mode"] = json!("renew");
    renew["expected_pin"] = json!({"id":initial["pin"]["id"],
        "generation":initial["pin"]["generation"]});
    let renewed = runner.call("route.account_for", &renew).await;
    assert_eq!(response(&renewed)["account"], initial["account"]);
    assert_eq!(response(&renewed)["pin"]["id"], initial["pin"]["id"]);

    let mut fork = turn("fork", "forked-chat");
    fork["fork_of"] = json!({"admission_id":"first"});
    fork["head_turn"] = json!(true);
    let forked = runner.call("route.account_for", &fork).await;
    assert_eq!(response(&forked)["account"], initial["account"]);

    let restricted = runner
        .call(
            "route.account_for",
            &with_only(turn("restricted", "other"), PARENT),
        )
        .await;
    assert_eq!(response(&restricted)["account"], initial["account"]);

    response(
        &runner
            .call(
                "route.account_observe",
                &json!({"admission_id":"first",
        "event_id":"finish", "kind":"run_finished"}),
            )
            .await,
    );
    let next = runner
        .call("route.account_for", &turn("next", "chat"))
        .await;
    let next = response(&next);
    assert_eq!(next["account"]["account_id"], PARENT);
    assert_eq!(next["account"]["credential_id"], LOCAL);
    assert_ne!(next["pin"]["id"], initial["pin"]["id"]);
    assert_eq!(next["pin"]["generation"], 2);
    assert_eq!(
        next["reason"]["quota_fetched_at_ms"],
        initial["reason"]["quota_fetched_at_ms"]
    );
    assert_eq!(next["reason"]["quota_fetched_at_ms"], NOW);
}

#[tokio::test]
async fn fixed_order_changes_the_login_not_the_account_on_the_next_turn() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut credentials) = fixture();
    let other = "oauth:anthropic:alice";
    harness.edit_config(|config| {
        config["accounts"] = json!({"strategy":"ordered", "order":[other, PARENT]});
    });
    let mut rows = listing(&credentials);
    rows.credentials[0].shared_copy = Some(true);
    rows.credentials.push(
        credentials
            .listed_credentials()
            .iter()
            .find(|row| row.id == other)
            .unwrap()
            .clone(),
    );
    credentials.apply_listing(&rows, NOW);
    harness.set_credentials(credentials);
    let runner = harness.bind(reserved("class-runner"), None).await;
    let first = runner
        .call(
            "route.account_for",
            &with_only(turn("first", "chat"), PARENT),
        )
        .await;
    assert_eq!(response(&first)["account"]["credential_id"], PARENT);
    for (event, kind) in [("start", "admission_started"), ("end", "run_finished")] {
        response(
            &runner
                .call(
                    "route.account_observe",
                    &json!({"admission_id":"first", "event_id":event, "kind":kind, "run_id":"first-run"}),
                )
                .await,
        );
    }

    // Both accounts are available now. Only a new chat should use the first
    // account in the list, even when the existing chat needs a new login.
    let fresh = runner
        .call("route.account_for", &turn("new", "new-chat"))
        .await;
    assert_eq!(response(&fresh)["account"]["account_id"], other);
    let next = runner
        .call("route.account_for", &turn("second", "chat"))
        .await;
    let answer = response(&next);
    assert_eq!(answer["account"]["account_id"], PARENT);
    assert_eq!(answer["account"]["credential_id"], LOCAL);
    assert_eq!(answer["pin"]["generation"], 2);
}

#[tokio::test]
async fn shared_copy_and_local_login_use_one_accounts_quota_and_concurrency() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, mut credentials) = fixture();
    harness.edit_config(|config| {
        config["concurrency"] =
            json!({"enforcement_enabled":true,"providers":{"anthropic":{"limit":1}}});
    });
    let mut rows = listing(&credentials);
    rows.credentials[0].shared_copy = Some(true);
    rows.credentials.extend(
        credentials
            .listed_credentials()
            .iter()
            .filter(|row| row.id != PARENT)
            .cloned(),
    );
    credentials.apply_listing(&rows, NOW);
    harness.set_credentials(credentials);
    let runner = harness.bind(reserved("class-runner"), None).await;
    let old = runner
        .call(
            "route.account_for",
            &with_only(turn("old", "sticky"), PARENT),
        )
        .await;
    assert_eq!(response(&old)["account"]["credential_id"], PARENT);
    response(
        &runner
            .call(
                "route.account_observe",
                &json!({"admission_id":"old",
        "event_id":"start", "kind":"admission_started", "run_id":"old-run"}),
            )
            .await,
    );
    response(
        &runner
            .call(
                "route.account_observe",
                &json!({"admission_id":"old",
        "event_id":"finish", "kind":"run_finished"}),
            )
            .await,
    );

    let mut both = with_only(turn("first", "chat-a"), PARENT);
    both["candidates"]["accounts"]
        .as_array_mut()
        .unwrap()
        .push(json!({"account_id":PARENT,"credential_id":LOCAL}));
    let first = runner.call("route.account_for", &both).await;
    let first = response(&first);
    assert_eq!(first["account"]["account_id"], PARENT);
    assert_eq!(first["account"]["credential_id"], LOCAL);
    assert_eq!(first["reason"]["quota_fetched_at_ms"], NOW);

    let second = runner
        .call(
            "route.account_for",
            &with_only(turn("second", "chat-b"), PARENT),
        )
        .await;
    assert_eq!(second.0, FrameType::Error, "{}", second.1);
    assert_eq!(second.1["detail"]["reason"], "concurrency_full");

    let sticky = runner
        .call("route.account_for", &turn("sticky", "sticky"))
        .await;
    assert_eq!(sticky.0, FrameType::Error, "{}", sticky.1);
    assert_eq!(sticky.1["detail"]["reason"], "concurrency_full");
}
