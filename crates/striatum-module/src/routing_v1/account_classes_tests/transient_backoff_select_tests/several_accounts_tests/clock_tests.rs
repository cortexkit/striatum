//! A computer's clock can run ahead for a while and be set right later. What
//! was stored in between must not hold up work until the clock gets there
//! again.

use super::*;

const HOUR: u64 = 3_600_000;
const AHEAD: u64 = NOW + 20 * HOUR;

async fn one(login: (&str, &str)) -> Fixture {
    let harness = accounts_with_models(&[login], &MODELS);
    harness.edit_config(|config| config["providers"]["openai"]["pin_only"] = json!(false));
    let owner = harness.bind(reserved("prefrontal"), None).await;
    let runner = harness.bind(reserved("broca"), None).await;
    Fixture {
        harness,
        owner,
        runner,
    }
}

async fn observe(fixture: &Fixture, report: Value) {
    let (ty, answer) = fixture.runner.call("route.account_observe", &report).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
}

fn pause(id: &str, now: u64) -> Value {
    json!({"kind":"transient_backoff","event_id":format!("pause-{id}"),"admission_id":id,
        "retry_at_ms":now + 30_000})
}

fn used_up(id: &str, now: u64) -> Value {
    json!({"kind":"account_limit_exhausted","event_id":format!("limit-{id}"),"admission_id":id,
        "limit_window":"five_hour","resets_at_ms":now + HOUR})
}

/// The only account was refused while the clock was ahead. After the
/// correction it is tried again at once, whether a plan or an API key.
#[tokio::test]
async fn a_block_from_a_clock_that_ran_ahead_is_due_after_the_correction() {
    for login in [LOGINS[0], ("key-account", "apikey:openai:k")] {
        for report in [pause, used_up] {
            for asks_first in ["route.select", "route.account_for"] {
                let _clock = crate::InjectedClock::set(NOW);
                let fixture = one(login).await;
                {
                    let _ahead = crate::InjectedClock::set(AHEAD);
                    assert!(fixture.account("ahead").await.is_ok());
                    observe(&fixture, report("ahead", AHEAD)).await;
                    assert!(fixture.account("held").await.is_err());
                }
                let case = format!("{login:?} {} {asks_first}", report("x", 0)["kind"]);
                let mut request = request("corrected");
                if asks_first == "route.select" {
                    let (ty, selected) = fixture.owner.call("route.select", &select()).await;
                    assert_eq!(ty, FrameType::Response, "{case}: {selected}");
                    // The selection keeps the account's test for its own request.
                    request["decision_id"] = selected["result"]["decision_id"].clone();
                    request["model"] = selected["result"]["route"]["model"].clone();
                }
                let (ty, served) = fixture.runner.call("route.account_for", &request).await;
                assert_eq!(ty, FrameType::Response, "{case}: {served}");
            }
        }
    }
}

/// The account's limit was set back, and a reading says so. Its time is before
/// the time that the wrong clock gave the block, but it is the newer one.
#[tokio::test]
async fn a_reading_heals_a_block_from_a_clock_that_ran_ahead() {
    let _clock = crate::InjectedClock::set(NOW);
    let fixture = one(LOGINS[0]).await;
    {
        let _ahead = crate::InjectedClock::set(AHEAD);
        assert!(fixture.account("ahead").await.is_ok());
        observe(&fixture, used_up("ahead", AHEAD)).await;
    }
    crate::account_writer::tick(fixture.harness.store(), NOW as i64).unwrap();
    let later = NOW + 10 * MINUTE as u64;
    let _later = crate::InjectedClock::set(later);
    let mut reading = entry(LOGINS[0].0, &used(5.0));
    reading["fetchedAt"] = json!(crate::account_selection::rfc3339(later as i64));
    let _pools = publish(&fixture.harness, &[Some(reading)], true);
    // A block that is only due lets one request through as a test.
    for id in ["first", "second", "third"] {
        assert_eq!(
            fixture.account(id).await.as_deref(),
            Ok("account-a"),
            "{id}"
        );
    }
}

/// A run that was lost while the clock was ahead doesn't keep its slot for
/// hours. A run in progress keeps it when the clock was only set back.
#[tokio::test]
async fn only_a_lease_that_can_be_right_takes_a_slot() {
    for started in [false, true] {
        let _clock = crate::InjectedClock::set(NOW);
        let fixture = one(LOGINS[0]).await;
        fixture.harness.edit_config(|config| {
            config["concurrency"] = json!({"enforcement_enabled":true,
                "providers":{"openai":{"limit":1}}});
        });
        let run = async |id: &str, at: u64| {
            let _at = crate::InjectedClock::set(at);
            let account = fixture.account(id).await;
            if started && account.is_ok() {
                let report = json!({"kind":"admission_started","event_id":format!("start-{id}"),
                    "admission_id":id,"run_id":id});
                observe(&fixture, report).await;
            }
            account
        };
        assert!(run("lost", AHEAD).await.is_ok());
        assert!(run("beside", AHEAD + 1_000).await.is_err());
        assert!(run("corrected", NOW).await.is_ok(), "started={started}");
        assert!(run("beside-again", NOW + 1_000).await.is_err());
        // The clock is set back by two hours, and right again shortly after.
        let back = NOW - 2 * HOUR;
        assert!(run("back", back).await.is_ok(), "started={started}");
        assert!(run("right-again", NOW + 2_000).await.is_err());
    }
}
