//! A provider can have a plan's sign-in and an API key. Used-up plans don't
//! close it while the key can do the work and may.

use super::*;

const PLAN: &str = "oauth:codex:a";
const KEY: &str = "apikey:openai:k";
const CONSUMER: &str = "prefrontal.sidekick.map";

async fn plan_and_key(configure: impl FnOnce(&mut Value)) -> Fixture {
    let harness = accounts_with_models(&[LOGINS[0], ("key-account", KEY)], &MODELS);
    harness.edit_config(|config| {
        config["providers"]["openai"]["pin_only"] = json!(false);
        configure(config);
    });
    let owner = harness.bind(reserved("prefrontal"), None).await;
    let runner = harness.bind(reserved("broca"), None).await;
    Fixture {
        harness,
        owner,
        runner,
    }
}

fn with_fallback(config: &mut Value) {
    config["providers"]["openai"]["accounts"] = json!({"metered_fallback":true});
}

fn per_token(config: &mut Value) {
    config["consumers"][CONSUMER]["pay_per_token"] = json!(true);
}

/// The login that serves a selection's own account request, or the refused
/// selection's detail.
async fn select_and_serve(fixture: &Fixture, id: &str) -> Result<String, Value> {
    let (ty, selected) = fixture.owner.call("route.select", &select()).await;
    if ty != FrameType::Response {
        return Err(selected["detail"].clone());
    }
    let mut request = request(id);
    request["decision_id"] = selected["result"]["decision_id"].clone();
    request["model"] = selected["result"]["route"]["model"].clone();
    let (ty, served) = fixture.runner.call("route.account_for", &request).await;
    assert_eq!(ty, FrameType::Response, "{id}: {served}");
    Ok(served["result"]["account"]["credential_id"]
        .as_str()
        .unwrap()
        .to_owned())
}

/// Plans first, then bought credit, then the key that the person allowed.
#[tokio::test]
async fn an_allowed_key_serves_once_plans_and_credit_cannot() {
    let _clock = crate::InjectedClock::set(NOW);
    let fixture = plan_and_key(with_fallback).await;
    for (week, credit, expected) in [
        (40.0, false, PLAN),
        (100.0, true, PLAN),
        (100.0, false, KEY),
    ] {
        let mut reading = used(week);
        reading.credit = credit;
        let _pools = publish(
            &fixture.harness,
            &[Some(entry(LOGINS[0].0, &reading))],
            true,
        );
        let id = format!("{week} {credit}");
        let served = select_and_serve(&fixture, &id).await;
        assert_eq!(served.as_deref(), Ok(expected), "{id}");
    }
}

#[tokio::test]
async fn a_consumer_that_pays_per_token_ignores_used_up_plans() {
    let _clock = crate::InjectedClock::set(NOW);
    let fixture = plan_and_key(per_token).await;
    for week in [40.0, 100.0] {
        let _pools = publish(
            &fixture.harness,
            &[Some(entry(LOGINS[0].0, &used(week)))],
            true,
        );
        let served = select_and_serve(&fixture, &format!("per-token {week}")).await;
        assert_eq!(served.as_deref(), Ok(KEY), "{week}");
    }
}

/// Without the permission the key stays unused, and the answer names the
/// plan's own reset.
#[tokio::test]
async fn a_key_that_nobody_allowed_leaves_the_provider_closed_until_the_reset() {
    let _clock = crate::InjectedClock::set(NOW);
    let fixture = plan_and_key(|_| ()).await;
    let _pools = publish(
        &fixture.harness,
        &[Some(entry(LOGINS[0].0, &used(100.0)))],
        true,
    );
    let refused = select_and_serve(&fixture, "not allowed").await.unwrap_err();
    assert_eq!(refused["reset_at_ms"], NOW + 4 * DAY as u64, "{refused}");
    assert!(fixture.account("unselected").await.is_err());
}

/// The allocator doesn't know a key's balance. An empty one still closes the
/// route, whichever way the reading names the key.
#[tokio::test]
async fn an_empty_key_still_closes_the_route() {
    let _clock = crate::InjectedClock::set(NOW);
    let fixture = plan_and_key(with_fallback).await;
    for named in [
        json!({"credentialRef":KEY}),
        json!({"account":"key-account"}),
        json!({}),
    ] {
        let mut empty = json!({"provider":"codex-api","apiProvider":"openai","source":"apikey",
            "fetchedAt":crate::account_selection::rfc3339(NOW as i64),
            "spend":[{"id":"granted","label":"Granted balance","funding":"granted",
                "basis":"reported","remaining":{"minor":0,"exponent":2,"unit":"USD"}}]});
        for (name, value) in named.as_object().unwrap() {
            empty[name] = value.clone();
        }
        let _pools = publish(
            &fixture.harness,
            &[Some(entry(LOGINS[0].0, &used(100.0))), Some(empty)],
            true,
        );
        let refused = select_and_serve(&fixture, "empty").await;
        assert!(refused.is_err(), "{named}: {refused:?}");
    }
}
