//! Which of several accounts a model selection and an account request use,
//! depending on what their quota readings say. Both must always agree: a model
//! chosen for an account that is then refused stops the work.

use super::tests::select;
use super::*;
use crate::routing_v1::conformance_tests::Route;

const MINUTE: i64 = 60_000;
const DAY: i64 = 24 * 60 * MINUTE;
const LOGINS: [(&str, &str); 2] = [
    ("account-a", "oauth:codex:a"),
    ("account-b", "oauth:codex:b"),
];

/// What Usage Limits last said about one account.
#[derive(Clone, Debug)]
struct Reading {
    age_ms: i64,
    /// Percent used and time to the reset, for the five-hour and weekly window.
    five_hours: (f64, i64),
    week: (f64, i64),
    /// Bought credit that the provider can charge.
    credit: bool,
}

fn used(week: f64) -> Reading {
    Reading {
        age_ms: MINUTE,
        five_hours: (10.0, 4 * 60 * MINUTE),
        week: (week, 4 * DAY),
        credit: false,
    }
}

fn entry(account: &str, reading: &Reading) -> Value {
    let stamp = |ms: i64| crate::account_selection::rfc3339(NOW as i64 + ms);
    let window = |(used, reset): (f64, i64), minutes: i64| json!({"usedPercent":used,"windowMinutes":minutes,"resetsAt":stamp(reset)});
    let mut entry = json!({
        "provider":"codex","apiProvider":"openai","account":account,"source":"vault",
        "fetchedAt":stamp(-reading.age_ms),
        "usage":{
            "primary":window(reading.five_hours, 300),
            "secondary":window(reading.week, 10_080)
        }
    });
    if reading.credit {
        entry["spend"] = json!([{"id":"credits","spendable":true,
            "remaining":{"minor":5_000,"exponent":2,"unit":"usd"}}]);
    }
    entry
}

struct Fixture {
    harness: Arc<Harness>,
    owner: Route,
    runner: Route,
}

async fn accounts(readings: &[Option<Value>]) -> Fixture {
    let harness = accounts_with_models(&LOGINS[..readings.len()], &MODELS);
    let owner = harness.bind(reserved("prefrontal"), None).await;
    let runner = harness.bind(reserved("broca"), None).await;
    publish(&harness, readings, true);
    Fixture {
        harness,
        owner,
        runner,
    }
}

/// Both the allocator and the model selection's own quota view get the poll.
fn publish(harness: &Harness, readings: &[Option<Value>], module_present: bool) {
    let entries: Vec<_> = readings.iter().flatten().cloned().collect();
    harness.set_quota_cache_for_test(crate::QuotaCache {
        windows: entries
            .iter()
            .filter_map(|entry| serde_json::from_value(entry.clone()).ok())
            .collect(),
        refreshed_at_ms: NOW,
        available: true,
        source: crate::quota_cache::QuotaSource::for_test(Some(module_present)),
        ..Default::default()
    });
    let body = json!({"result":entries,"completeProviders":["codex"]});
    crate::account_quota::apply_usage_reply(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        &serde_json::to_vec(&body).unwrap(),
        NOW as i64,
    )
    .unwrap();
}

fn request(id: &str) -> Value {
    json!({"provider":"openai","model":MODELS[0],"admission_id":id,"conversation_key":id})
}

impl Fixture {
    /// The account a new conversation gets, or the refusal's code.
    async fn account(&self, id: &str) -> Result<String, String> {
        let (ty, answer) = self.runner.call("route.account_for", &request(id)).await;
        if ty == FrameType::Response {
            Ok(answer["result"]["account"]["account_id"]
                .as_str()
                .unwrap()
                .to_owned())
        } else {
            Err(answer["code"].as_str().unwrap().to_owned())
        }
    }

    async fn selects(&self) -> bool {
        self.owner.call("route.select", &select()).await.0 == FrameType::Response
    }
}

/// `soft_quota_remaining_percent` is a preference. When no account leaves that
/// much, the one with the most room serves, before any bought credit.
#[tokio::test]
async fn work_goes_on_when_every_account_is_below_the_preferred_share() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut paid = used(90.0);
    paid.credit = true;
    let fixture = accounts(&[
        Some(entry(LOGINS[0].0, &paid)),
        Some(entry(LOGINS[1].0, &used(84.0))),
    ])
    .await;
    fixture.harness.edit_config(|config| {
        config["providers"]["openai"]["accounts"] = json!({"soft_quota_remaining_percent":20});
    });
    assert!(fixture.selects().await);
    assert_eq!(
        fixture.account("below-both").await.as_deref(),
        Ok("account-b")
    );
    publish(
        &fixture.harness,
        &[
            Some(entry(LOGINS[0].0, &used(70.0))),
            Some(entry(LOGINS[1].0, &used(84.0))),
        ],
        true,
    );
    assert_eq!(
        fixture.account("above-one").await.as_deref(),
        Ok("account-a")
    );
}
