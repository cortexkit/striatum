//! Which of several accounts a model selection and an account request use,
//! depending on what their quota readings say. Both must always agree: a model
//! chosen for an account that is then refused stops the work.

mod clock_tests;
mod kept_share_tests;
mod paid_key_tests;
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

async fn accounts(count: usize) -> Fixture {
    let harness = accounts_with_models(&LOGINS[..count], &MODELS);
    let owner = harness.bind(reserved("prefrontal"), None).await;
    let runner = harness.bind(reserved("broca"), None).await;
    Fixture {
        harness,
        owner,
        runner,
    }
}

/// The allocator, the model selection's own quota view and the plan's budget
/// all get the poll, as they do from Usage Limits. The budget lasts as long as
/// the returned guard.
fn publish(
    harness: &Harness,
    readings: &[Option<Value>],
    module_present: bool,
) -> impl Drop + use<> {
    let entries: Vec<_> = readings.iter().flatten().cloned().collect();
    harness.set_quota_cache_for_test(crate::QuotaCache {
        windows: entries
            .iter()
            .filter_map(|entry| serde_json::from_value(entry.clone()).ok())
            .collect(),
        // Without the module the last poll is long ago.
        refreshed_at_ms: if module_present {
            NOW
        } else {
            NOW - DAY as u64
        },
        available: true,
        source: crate::quota_cache::QuotaSource::for_test(Some(module_present)),
        ..Default::default()
    });
    // From an empty state: a reading older than the stored one is dropped.
    let mut live = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
    let mut state = crate::account_quota::AccountQuotaState {
        source: Arc::clone(&live.source),
        ..Default::default()
    };
    let body = json!({"result":entries,"completeProviders":["codex"]});
    crate::account_quota::apply_usage_reply(
        &mut state,
        &serde_json::to_vec(&body).unwrap(),
        NOW as i64,
    )
    .unwrap();
    let pools = crate::subscription_economics::test_account_pools(&state, &Value::Null, NOW as i64);
    *live = state;
    crate::subscription_economics::test_pools(pools)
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
    let fixture = accounts(2).await;
    let below = publish(
        &fixture.harness,
        &[
            Some(entry(LOGINS[0].0, &paid)),
            Some(entry(LOGINS[1].0, &used(84.0))),
        ],
        true,
    );
    fixture.harness.edit_config(|config| {
        config["providers"]["openai"]["accounts"] = json!({"soft_quota_remaining_percent":20});
    });
    assert!(fixture.selects().await);
    assert_eq!(
        fixture.account("below-both").await.as_deref(),
        Ok("account-b")
    );
    drop(below);
    let _above = publish(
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

#[derive(Clone, Copy, Debug, PartialEq)]
enum Known {
    /// Read a minute ago, with room or used up.
    Room,
    UsedUp,
    /// Read hours ago. The used-up week still has days to go.
    OldRoom,
    OldUsedUp,
    /// The week was used up, but its reset has passed since.
    OldReopened,
    /// Usage Limits can't read the plan.
    Unreadable,
    /// The sign-in has to be repaired by a person.
    SignInRefused,
    Missing,
}

impl Known {
    const ALL: [Self; 8] = [
        Self::Room,
        Self::UsedUp,
        Self::OldRoom,
        Self::OldUsedUp,
        Self::OldReopened,
        Self::Unreadable,
        Self::SignInRefused,
        Self::Missing,
    ];

    fn entry(self, account: &str) -> Option<Value> {
        let old = |week| Reading {
            age_ms: 6 * 60 * MINUTE,
            five_hours: (40.0, -60 * MINUTE),
            week,
            credit: false,
        };
        let failed = |class: &str| {
            json!({"provider":"codex","apiProvider":"openai","account":account,"source":"vault",
                "errorClass":class,"error":"no usage"})
        };
        Some(match self {
            Self::Room => entry(account, &used(40.0)),
            Self::UsedUp => entry(account, &used(100.0)),
            Self::OldRoom => entry(account, &old((40.0, 4 * DAY))),
            Self::OldUsedUp => entry(account, &old((100.0, 4 * DAY))),
            Self::OldReopened => entry(account, &old((100.0, -MINUTE))),
            Self::Unreadable => failed("decode_failed"),
            Self::SignInRefused => failed("credential_unusable"),
            Self::Missing => return None,
        })
    }

    /// When the account gets new work: smaller comes first, `None` never.
    /// Without Usage Limits nothing refreshes an old reading, so it counts as
    /// no reading at all.
    fn turn(self, module_present: bool) -> Option<u8> {
        match self {
            Self::Room => Some(0),
            Self::Missing => Some(1),
            Self::OldRoom | Self::OldUsedUp | Self::OldReopened if !module_present => Some(1),
            Self::OldRoom | Self::OldReopened | Self::Unreadable => Some(2),
            Self::UsedUp | Self::OldUsedUp | Self::SignInRefused => None,
        }
    }
}

/// A model selection must say yes exactly when an account request will, for
/// everything that can be known or unknown about the accounts.
#[tokio::test]
async fn selections_and_account_requests_agree_for_every_reading() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut wrong = Vec::new();
    let mut check = |case: String, known: &[Known], present, selected, got: Result<String, _>| {
        let turns: Vec<_> = known.iter().map(|known| known.turn(present)).collect();
        let first = turns.iter().flatten().min();
        let expected: Vec<_> = LOGINS
            .iter()
            .zip(&turns)
            .filter(|(_, turn)| first.is_some() && turn.as_ref() == first)
            .map(|((account, _), _)| *account)
            .collect();
        let right = match &got {
            Ok(account) => expected.contains(&account.as_str()),
            Err(_) => expected.is_empty(),
        };
        if !right || selected != got.is_ok() {
            wrong.push(format!(
                "{case}: expected {expected:?}, account_for {got:?}, selected {selected}"
            ));
        }
    };
    for present in [true, false] {
        let one = accounts(1).await;
        for known in Known::ALL {
            let _pools = publish(&one.harness, &[known.entry(LOGINS[0].0)], present);
            let case = format!("module={present} {known:?}");
            let selected = one.selects().await;
            let got = one.account(&case).await;
            check(case, &[known], present, selected, got);
        }
        let two = accounts(2).await;
        for a in Known::ALL {
            for b in Known::ALL {
                let readings = [a.entry(LOGINS[0].0), b.entry(LOGINS[1].0)];
                let _pools = publish(&two.harness, &readings, present);
                let case = format!("module={present} {a:?}+{b:?}");
                let selected = two.selects().await;
                let got = two.account(&case).await;
                check(case, &[a, b], present, selected, got);
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// `keep_free_percent` can't be kept where nothing says how much is left, so
/// workers stay away from such an account, as `docs/module/striatum.md` says.
#[tokio::test]
async fn a_share_kept_free_closes_unmeasured_accounts_to_workers() {
    let _clock = crate::InjectedClock::set(NOW);
    let fixture = accounts(1).await;
    fixture.harness.edit_config(|config| {
        config["providers"]["openai"]["keep_free_percent"] = json!(20);
    });
    for (known, serves) in [
        (Known::Room, true),
        (Known::OldRoom, false),
        (Known::Unreadable, false),
        (Known::Missing, false),
    ] {
        let _pools = publish(&fixture.harness, &[known.entry(LOGINS[0].0)], true);
        assert_eq!(fixture.selects().await, serves, "{known:?}");
    }
}

/// Plans come first: credit pays only when no plan can do the job. An account
/// that is paused for a moment can, so the caller waits for it.
#[tokio::test]
async fn a_short_pause_is_waited_for_instead_of_paying_credit() {
    let _clock = crate::InjectedClock::set(NOW);
    let fixture = accounts(2).await;
    let mut paid = used(100.0);
    paid.credit = true;
    let _pools = publish(
        &fixture.harness,
        &[
            Some(entry(LOGINS[0].0, &paid)),
            Some(entry(LOGINS[1].0, &used(10.0))),
        ],
        true,
    );
    assert_eq!(fixture.account("before").await.as_deref(), Ok("account-b"));
    let pause_end = NOW + 4 * 60_000;
    let observed = fixture
        .runner
        .call(
            "route.account_observe",
            &json!({"kind":"transient_backoff","event_id":"overloaded","admission_id":"before",
                "retry_at_ms":pause_end}),
        )
        .await;
    assert_eq!(observed.0, FrameType::Response, "{}", observed.1);
    let (ty, waits) = fixture
        .runner
        .call("route.account_for", &request("during"))
        .await;
    assert_eq!(ty, FrameType::Error, "{waits}");
    assert_eq!(waits["code"], "account_pool_exhausted", "{waits}");
    assert_eq!(waits["detail"]["reset_at_ms"], pause_end, "{waits}");
    let (ty, refused) = fixture.owner.call("route.select", &select()).await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    assert_eq!(refused["detail"]["reset_at_ms"], pause_end, "{refused}");

    let _later = crate::InjectedClock::set(pause_end + 1);
    assert_eq!(fixture.account("after").await.as_deref(), Ok("account-b"));
}

/// Runs in progress decide, and among equals the account that rested longest.
/// How much an account ever did plays no part.
#[tokio::test]
async fn round_robin_counts_runs_in_progress() {
    let _clock = crate::InjectedClock::set(NOW);
    let fixture = accounts(2).await;
    fixture.harness.edit_config(|config| {
        config["providers"]["openai"]["accounts"] = json!({"strategy":"round_robin"});
    });
    let observe = |kind: &'static str, id: &'static str| {
        let runner = &fixture.runner;
        async move {
            let (ty, answer) = runner
                .call(
                    "route.account_observe",
                    &json!({"kind":kind,"event_id":format!("{kind}-{id}"),
                        "admission_id":id,"run_id":id}),
                )
                .await;
            assert_eq!(ty, FrameType::Response, "{answer}");
        }
    };
    // (run, account it must get, whether it ends at once)
    for (step, (id, expected, ends)) in [
        ("first", "account-a", true),
        ("second", "account-b", true),
        ("third", "account-a", true),
        ("fourth", "account-b", false),
        ("fifth", "account-a", true),
        ("sixth", "account-a", true),
        ("seventh", "account-a", false),
        ("eighth", "account-b", false),
    ]
    .into_iter()
    .enumerate()
    {
        let _at = crate::InjectedClock::set(NOW + step as u64 * 1_000);
        assert_eq!(fixture.account(id).await.as_deref(), Ok(expected), "{id}");
        observe("admission_started", id).await;
        if ends {
            observe("run_finished", id).await;
        }
    }
}

/// Work that was stored while the clock ran ahead must not make its account
/// look like the one used last until the clock gets there.
#[tokio::test]
async fn round_robin_ignores_work_dated_after_a_corrected_clock() {
    let _clock = crate::InjectedClock::set(NOW);
    let fixture = accounts(2).await;
    fixture.harness.edit_config(|config| {
        config["providers"]["openai"]["accounts"] = json!({"strategy":"round_robin"});
    });
    let run = async |id: &str, at: u64| {
        let _at = crate::InjectedClock::set(at);
        let account = fixture.account(id).await.unwrap();
        for kind in ["admission_started", "run_finished"] {
            let (ty, answer) = fixture
                .runner
                .call(
                    "route.account_observe",
                    &json!({"kind":kind,"event_id":format!("{kind}-{id}"),
                        "admission_id":id,"run_id":id}),
                )
                .await;
            assert_eq!(ty, FrameType::Response, "{answer}");
        }
        account
    };
    assert_eq!(run("ahead", NOW + DAY as u64 / 2).await, "account-a");
    let mut served = Vec::new();
    for step in 0..4 {
        served.push(run(&format!("corrected-{step}"), NOW + step * 1_000).await);
    }
    assert_eq!(served, ["account-a", "account-b", "account-a", "account-b"]);
}

/// A refusal names the window that blocks. The five-hour window here has room
/// and resets first, which helps nobody.
#[tokio::test]
async fn a_refusal_names_the_reset_of_the_window_that_blocks() {
    let _clock = crate::InjectedClock::set(NOW);
    let fixture = accounts(1).await;
    let mut reading = used(100.0);
    reading.five_hours = (20.0, 5 * MINUTE);
    let _pools = publish(
        &fixture.harness,
        &[Some(entry(LOGINS[0].0, &reading))],
        true,
    );
    let (ty, refused) = fixture
        .runner
        .call("route.account_for", &request("blocked"))
        .await;
    assert_eq!(ty, FrameType::Error, "{refused}");
    // An answer never sends its caller away for longer than fifteen minutes.
    assert_eq!(refused["detail"]["retry_after_s"], 900, "{refused}");
    assert_eq!(refused["detail"]["reset_at_ms"], NOW + 900_000, "{refused}");
    let (_, refused) = fixture.owner.call("route.select", &select()).await;
    let reset = &refused["detail"]["reset_at_ms"];
    assert_eq!(*reset, NOW + 4 * DAY as u64, "{refused}");
}

/// The provider itself refused the account. After the reset it named, one
/// request finds out whether it serves again, and the others look again
/// shortly: a time in the past would tell them nothing.
#[tokio::test]
async fn an_account_that_is_tested_after_its_reset_names_when_to_look_again() {
    let _clock = crate::InjectedClock::set(NOW);
    let fixture = accounts(1).await;
    assert!(fixture.account("refused").await.is_ok());
    let limit = json!({"kind":"account_limit_exhausted","event_id":"limit",
        "admission_id":"refused","limit_window":"five_hour",
        "resets_at_ms":NOW + 60_000,"resets_at_source":"header"});
    let (ty, answer) = fixture.runner.call("route.account_observe", &limit).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let after = NOW + 61_000;
    let _after = crate::InjectedClock::set(after);
    assert!(fixture.account("test").await.is_ok());
    let (ty, beside) = fixture
        .runner
        .call("route.account_for", &request("beside"))
        .await;
    assert_eq!(ty, FrameType::Error, "{beside}");
    assert_eq!(beside["code"], "account_pool_exhausted", "{beside}");
    assert_eq!(beside["detail"]["reset_at_ms"], after + 60_000, "{beside}");
    assert_eq!(beside["detail"]["retry_after_s"], 60, "{beside}");
}
