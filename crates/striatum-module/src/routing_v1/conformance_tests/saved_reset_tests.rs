//! A request waits for a saved reset instead of ending: `route.select`,
//! `route.account_for` in its modes and in the middle of a run, through the
//! real handlers.

use super::*;
use crate::saved_resets::Asked;

mod billing_replacement_tests;
mod cost_tests;
mod forbidden_tests;
mod limit_tests;
mod paid_quota_class_tests;
mod run_tests;
mod samples_tests;
mod select_tests;

const NOW: u64 = 1_798_000_000_000;
const MINUTE: u64 = 60_000;
const HOUR: u64 = 60 * MINUTE;
const RESET: u64 = NOW + 30 * HOUR;
const PROVIDER: &str = "anthropic";
const MODEL: &str = "claude-haiku-5-5";
const FIRST: &str = "first";
const SECOND: &str = "second";
/// An account of the other provider that gives saved resets.
const THIRD: &str = "third";
const OTHER_PROVIDER: &str = "openai";
const OTHER_MODEL: &str = "gpt-5-9-mini";

/// The provider in Usage Limits' name and in routing's, and its model.
fn home(account: &str) -> (&'static str, &'static str, &'static str) {
    if account == THIRD {
        ("codex", OTHER_PROVIDER, OTHER_MODEL)
    } else {
        ("claude", PROVIDER, MODEL)
    }
}

fn credential(account: &str) -> String {
    format!("oauth:{}:{account}", home(account).1)
}

/// One reading of an account; `saved` is its number of saved resets.
#[derive(Clone)]
struct Reading {
    account: &'static str,
    at: u64,
    week: Value,
    five_hours: Value,
    model_week: Option<Value>,
    saved: u32,
    spend: Value,
    error: Option<&'static str>,
}

impl Reading {
    fn new(account: &'static str, at: u64, week: f64) -> Self {
        Self {
            account,
            at,
            week: json!({"usedPercent":week}),
            five_hours: json!({"usedPercent":10.0}),
            model_week: None,
            saved: 1,
            spend: json!([]),
            error: None,
        }
    }

    fn entry(&self) -> Value {
        let window = |used: &Value, minutes: u64, reset: u64| {
            let mut window = used.clone();
            window["windowMinutes"] = json!(minutes);
            window["resetsAt"] = json!(account_selection::rfc3339(reset as i64));
            window
        };
        let mut entry = json!({
            "provider":home(self.account).0, "apiProvider":home(self.account).1,
            "account":self.account,
            "credentialRef":credential(self.account), "source":"vault",
            "fetchedAt":account_selection::rfc3339(self.at as i64),
            "savedResets":{"availableCount":self.saved}, "spend":self.spend,
            "usage":{
                "primary":window(&self.five_hours, 300, self.at + 4 * HOUR),
                "secondary":window(&self.week, 10_080, RESET),
            }
        });
        if let Some(used) = &self.model_week {
            entry["usage"]["extraRateWindows"] =
                json!([{"id":"haiku", "window":window(used, 10_080, RESET)}]);
        }
        if let Some(class) = self.error {
            entry["errorClass"] = json!(class);
            entry["error"] = json!("unreadable");
            entry["usage"] = Value::Null;
        }
        entry
    }
}

struct Rig {
    harness: Arc<Harness>,
    _subject: KitSubject,
    runner: Route,
    owner: Route,
    questions: tokio::sync::mpsc::UnboundedReceiver<Asked>,
    accounts: Vec<&'static str>,
}

impl Rig {
    /// Accounts with 20 % of the week used, on a provider whose saved resets
    /// are used when work would stop.
    async fn new(accounts: &[&'static str]) -> Self {
        Self::with_models(accounts, |_| ()).await
    }

    /// The same beside other models. The provider of [`THIRD`] has its own.
    async fn with_models(accounts: &[&'static str], change: impl FnOnce(&mut Catalog)) -> Self {
        Self::with_catalog(accounts, change, |_| ()).await
    }

    async fn with_catalog(
        accounts: &[&'static str],
        change: impl FnOnce(&mut Catalog),
        accounts_changed: impl FnOnce(&mut Catalog),
    ) -> Self {
        let subject = KitSubject {
            observe_blocks: Mutex::new(false),
            media: Mutex::new(Default::default()),
            harness: Mutex::new(Harness::new("saved-reset")),
        };
        let mut catalog = fixture::continue_catalog();
        catalog
            .models
            .retain(|model| model.route_key() == fixture::HOLD_FIRST);
        catalog.models[0].provider = PROVIDER.into();
        catalog.models[0].model = MODEL.into();
        catalog
            .runners
            .retain(|runner| runner.module == fixture::RUNNER_ONE);
        catalog.runners[0].module = "broca".into();
        if accounts.contains(&THIRD) {
            let mut other = catalog.models[0].clone();
            other.provider = OTHER_PROVIDER.into();
            other.model = OTHER_MODEL.into();
            other.family = Some("gpt".into());
            catalog.models.push(other);
        }
        change(&mut catalog);
        catalog.runners[0].route_keys = catalog
            .models
            .iter()
            .map(|model| model.route_key())
            .collect();
        let template = catalog
            .accounts
            .iter()
            .find(|account| account.account_id == "account-1")
            .unwrap()
            .clone();
        catalog.accounts = accounts
            .iter()
            .map(|account| {
                let mut row = template.clone();
                row.provider = home(account).1.into();
                row.serves = vec![home(account).1.into()];
                row.account_id = (*account).into();
                row.credential_id = credential(account);
                row
            })
            .collect();
        accounts_changed(&mut catalog);
        subject
            .configure_consumers(&fixture::consumers())
            .await
            .unwrap();
        let harness = subject.harness();
        install_catalog_with(&harness, &catalog, Harness::install_facts, false);
        let (runner, owner) = (
            harness.bind(reserved("broca"), None).await,
            harness.bind(reserved(fixture::CONSUMER), None).await,
        );
        let questions = resets().asker().unwrap();
        let rig = Self {
            harness,
            _subject: subject,
            runner,
            owner,
            questions,
            accounts: accounts.to_vec(),
        };
        rig.switch("when_work_stops");
        for account in accounts {
            rig.read(Reading::new(account, NOW - 60_000, 20.0));
        }
        rig
    }

    fn switch(&self, value: &str) {
        resets().observe_usage(&json!({"savedResetUse":{"claude":value, "codex":value}}));
    }

    fn read(&self, reading: Reading) {
        account_quota::apply_provider_reply(
            &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
            home(reading.account).0,
            &serde_json::to_vec(&json!({"result":[reading.entry()]})).unwrap(),
            reading.at as i64,
        )
        .unwrap();
    }

    fn request(&self, id: &str) -> Value {
        json!({"provider":PROVIDER, "model":MODEL, "admission_id":id, "conversation_key":id,
            "candidates":{"view_digest":"runner-vault", "accounts":self.accounts.iter()
                .map(|account| json!({"account_id":account,"credential_id":credential(account)}))
                .collect::<Vec<_>>()}})
    }

    fn request_on(&self, account: &str, id: &str) -> Value {
        let mut request = self.request(id);
        request["provider"] = json!(home(account).1);
        request["model"] = json!(home(account).2);
        request
    }

    async fn ask(&self, request: &Value) -> (FrameType, Value) {
        self.runner.call("route.account_for", request).await
    }

    async fn ask_id(&self, id: &str) -> (FrameType, Value) {
        self.ask(&self.request(id)).await
    }

    async fn observe(&self, body: Value) {
        let reply = self.runner.call("route.account_observe", &body).await;
        assert_eq!(reply.0, FrameType::Response, "{reply:?}");
        assert_eq!(reply.1["result"]["observation"]["bound"], true, "{reply:?}");
    }

    async fn start(&self, admission: &str) {
        self.observe(
            json!({"event_id":format!("{admission}-started"), "kind":"admission_started",
            "admission_id":admission, "run_id":admission}),
        )
        .await;
    }

    async fn refuse(&self, admission: &str, account: &str, window: &str) {
        self.observe(json!({"event_id":format!("{admission}-refused"),
            "kind":"account_limit_exhausted", "admission_id":admission, "run_id":admission,
            "served_account_id":account, "credential_id":credential(account),
            "limit_window":window, "observed_at_ms":crate::now_ms(),
            "resets_at_ms":RESET, "resets_at_source":"body"}))
            .await;
    }

    /// The provider refuses a request on `account` for `window`.
    async fn use_up(&self, account: &'static str, window: &str) {
        let id = format!("used-up-{account}-{window}");
        let mut request = self.request_on(account, &id);
        request["candidates"] = json!({"view_digest":id,
            "accounts":[{"account_id":account,"credential_id":credential(account)}]});
        given(&self.ask(&request).await, account);
        self.start(&id).await;
        self.refuse(&id, account, window).await;
    }

    /// The same with a reading that shows the limit already.
    async fn use_up_as_read(&self, account: &'static str) {
        let id = format!("used-up-{account}");
        let mut request = self.request_on(account, &id);
        request["candidates"] = json!({"view_digest":id,
            "accounts":[{"account_id":account,"credential_id":credential(account)}]});
        given(&self.ask(&request).await, account);
        self.start(&id).await;
        self.read(Reading::new(account, NOW - 1_000, 100.0));
        self.refuse(&id, account, "seven_day").await;
    }

    /// Every account is refused for its week, and its reading shows it.
    async fn use_up_all(&self) {
        for account in self.accounts.clone() {
            self.use_up_as_read(account).await;
        }
    }

    fn question(&mut self) -> Asked {
        self.questions.try_recv().expect("a question")
    }

    fn no_question(&mut self) {
        let asked = self.questions.try_recv();
        assert!(asked.is_err(), "{asked:?}");
    }

    fn answer(&self, asked: &Asked, result: Value) {
        resets().answer_for_test(asked, &json!({"result":result}), crate::now_ms() as i64);
    }
}

fn resets() -> Arc<crate::saved_resets::SavedResets> {
    Arc::clone(
        &crate::ACCOUNT_QUOTA
            .get()
            .unwrap()
            .lock()
            .unwrap()
            .saved_resets,
    )
}

fn given(reply: &(FrameType, Value), account: &str) {
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    assert!(reply.1["result"].get("pool_reset").is_none(), "{reply:?}");
    assert_eq!(
        reply.1["result"]["account"]["account_id"], account,
        "{reply:?}"
    );
}

/// The wait in the form of a full place, five seconds from now.
fn waits(reply: &(FrameType, Value)) {
    assert_eq!(reply.0, FrameType::Error, "{reply:?}");
    assert_eq!(reply.1["code"], "no_route", "{reply:?}");
    let legacy = crate::causes::common::tests::paired(
        "account-saved-reset",
        reply.1.clone(),
        json!([{"code":"reset_in_progress","group":"wait"}]),
        false,
    );
    assert_eq!(
        legacy["detail"],
        json!({"reason":"concurrency_full", "reset_at_ms":crate::now_ms() + 5_000,
            "waiting_for":"saved_reset"}),
        "{reply:?}"
    );
}

fn refused(reply: &(FrameType, Value)) {
    assert_eq!(reply.0, FrameType::Error, "{reply:?}");
    assert!(
        matches!(
            reply.1["code"].as_str(),
            Some("account_pool_exhausted" | "account_pool_reserve_limited" | "account_hold")
        ),
        "{reply:?}"
    );
    assert!(reply.1["detail"].get("waiting_for").is_none(), "{reply:?}");
}

const USED: fn() -> Value = || json!({"outcome":"used","provider":"claude"});
const NONE: fn(&str) -> Value = |reason| json!({"outcome":"none","reason":reason});

#[tokio::test]
async fn a_start_waits_for_the_reset_and_gets_the_account() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::new(&[FIRST, SECOND]).await;
    rig.use_up_all().await;

    waits(&rig.ask_id("work").await);
    let asked = rig.question();
    assert_eq!(asked.question.provider, "claude");
    assert_eq!(
        asked.question.credential_refs,
        [credential(FIRST), credential(SECOND)]
    );
    assert!(asked.question.model_window_ids.is_empty());
    rig.answer(&asked, USED());
    let _later = crate::InjectedClock::set(NOW + 5_000);
    // The answer opens nothing, only the reading does.
    waits(&rig.ask_id("work").await);
    rig.no_question();
    let _reset = crate::InjectedClock::set(NOW + 10_000);
    rig.read(Reading::new(SECOND, NOW + 9_000, 0.0));
    given(&rig.ask_id("work").await, SECOND);
    rig.no_question();
}

#[tokio::test]
async fn a_wait_changes_nothing_but_the_question() {
    let _clock = crate::InjectedClock::set(NOW);
    let rig = Rig::new(&[FIRST]).await;
    rig.use_up_all().await;
    let conn = rusqlite::Connection::open(rig.harness.store_path()).unwrap();
    let rows = |table: &str| -> i64 {
        conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
            row.get(0)
        })
        .unwrap()
    };
    let before = ["account_admission", "block", "account_affinity"].map(rows);
    waits(&rig.ask_id("work").await);
    assert_eq!(
        before,
        ["account_admission", "block", "account_affinity"].map(rows)
    );
    let state =
        crate::account_state::published_at(rig.harness.store(), crate::now_ms() as i64).unwrap();
    assert_eq!(state.waiters.live(NOW as i64).count(), 0, "no waiter");
}

#[tokio::test]
async fn key_search_probe_does_not_attempt_a_saved_reset() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::new(&[FIRST]).await;
    rig.use_up_all().await;
    let body = rig.request_on(FIRST, "probe-empty");
    let refusal = rig.runner.key_search_probe(&body).unwrap_err();
    assert!(matches!(
        refusal.code.as_str(),
        "account_pool_exhausted" | "account_pool_reserve_limited" | "account_hold"
    ));
    rig.no_question();

    waits(&rig.ask(&body).await);
    assert_eq!(rig.question().question.credential_refs, [credential(FIRST)]);
}

#[tokio::test]
async fn after_none_the_refusal_comes_back_and_the_provider_rests() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::new(&[FIRST]).await;
    rig.use_up_all().await;
    rig.switch("by_hand");
    let ordinary = rig.ask_id("work").await;
    refused(&ordinary);
    rig.switch("when_work_stops");
    waits(&rig.ask_id("work").await);
    let asked = rig.question();
    rig.answer(
        &asked,
        json!({"outcome":"none","reason":"comes_back_soon","retry_after_ms":5_400_000}),
    );
    // Exactly the refusal of somebody who doesn't have resets used.
    let after = rig.ask_id("work").await;
    let without_id = |reply: &(FrameType, Value)| {
        let mut reply = reply.1.clone();
        reply["detail"]
            .as_object_mut()
            .unwrap()
            .remove("decision_id");
        reply
    };
    assert_eq!(without_id(&after), without_id(&ordinary));
    let _later = crate::InjectedClock::set(NOW + 5_400_000 - 1);
    rig.read(Reading::new(FIRST, NOW + 5_399_000, 100.0));
    refused(&rig.ask_id("work").await);
    rig.no_question();
}

#[tokio::test]
async fn sixty_seconds_without_a_reading_end_the_wait() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::new(&[FIRST]).await;
    rig.use_up_all().await;
    waits(&rig.ask_id("work").await);
    let asked = rig.question();
    rig.answer(&asked, USED());
    let _last = crate::InjectedClock::set(NOW + 59_999);
    waits(&rig.ask_id("work").await);
    let _over = crate::InjectedClock::set(NOW + 60_000);
    refused(&rig.ask_id("work").await);
    rig.no_question();
}

#[tokio::test]
async fn a_broken_connection_keeps_the_wait_and_sends_the_question_again() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::new(&[FIRST]).await;
    rig.use_up_all().await;
    waits(&rig.ask_id("work").await);
    let asked = rig.question();
    resets().lost_for_test(&asked, NOW as i64);
    waits(&rig.ask_id("work").await);
    rig.no_question();
    let _later = crate::InjectedClock::set(NOW + 5_000);
    waits(&rig.ask_id("work").await);
    rig.question();
    let _over = crate::InjectedClock::set(NOW + 60_000);
    refused(&rig.ask_id("work").await);
}

#[tokio::test]
async fn many_requests_send_one_question() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::new(&[FIRST, SECOND]).await;
    rig.use_up_all().await;
    for index in 0..12 {
        waits(&rig.ask_id(&format!("work-{index}")).await);
    }
    rig.question();
    rig.no_question();
}

#[tokio::test]
async fn switched_off_counts_until_the_next_usage_answer() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::new(&[FIRST]).await;
    rig.use_up_all().await;
    waits(&rig.ask_id("work").await);
    let asked = rig.question();
    rig.answer(&asked, NONE("switched_off"));
    assert!(!resets().used_when_work_stops("claude"));
    refused(&rig.ask_id("work").await);
    let _later = crate::InjectedClock::set(NOW + 6 * MINUTE);
    refused(&rig.ask_id("work").await);
    rig.no_question();
    rig.switch("when_work_stops");
    waits(&rig.ask_id("work").await);
    rig.question();
}

/// A runner repeats the question with the accounts that it has now.
#[tokio::test]
async fn a_repeated_question_counts_with_its_newest_accounts() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::new(&[FIRST, SECOND]).await;
    rig.use_up_all().await;
    let mut request = rig.request("work");
    request["candidates"] = json!({"view_digest":"old", "accounts":[
        {"account_id":FIRST,"credential_id":credential(FIRST)}]});
    waits(&rig.ask(&request).await);
    let asked = rig.question();
    assert_eq!(asked.question.credential_refs, [credential(FIRST)]);
    rig.answer(&asked, USED());
    let _reset = crate::InjectedClock::set(NOW + 10_000);
    rig.read(Reading::new(SECOND, NOW + 9_000, 0.0));
    // The account that opened isn't in the old list, only in the new one.
    waits(&rig.ask(&request).await);
    request["candidates"] = json!({"view_digest":"new", "accounts":[
        {"account_id":SECOND,"credential_id":credential(SECOND)}]});
    given(&rig.ask(&request).await, SECOND);
}

/// Work whose account is used up may ask to move, and waits for the reset like
/// a new request. A renewal only extends what already runs there, so it neither
/// waits nor spends a reset.
#[tokio::test]
async fn a_move_waits_for_the_reset_and_a_renewal_does_not() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::new(&[FIRST]).await;
    let turn = rig.ask_id("turn").await;
    given(&turn, FIRST);
    rig.start("turn").await;
    rig.read(Reading::new(FIRST, NOW - 1_000, 100.0));
    rig.refuse("turn", FIRST, "seven_day").await;
    let under_pin = |id: &str, mode: &str| {
        let pin = &turn.1["result"]["pin"];
        let mut request = rig.request("turn");
        request["admission_id"] = json!(id);
        request["mode"] = json!(mode);
        request["expected_pin"] = json!({"id":pin["id"],"generation":pin["generation"]});
        request
    };
    let (renewal, move_) = (under_pin("renewal", "renew"), under_pin("move", "reassign"));

    given(&rig.ask(&renewal).await, FIRST);
    rig.no_question();

    waits(&rig.ask(&move_).await);
    let asked = rig.question();
    rig.answer(&asked, USED());
    let _reset = crate::InjectedClock::set(NOW + 10_000);
    rig.read(Reading::new(FIRST, NOW + 9_000, 0.0));
    given(&rig.ask(&move_).await, FIRST);
}

/// The older request shape, which names its runner in the body.
#[tokio::test]
async fn the_older_surface_answers_the_same() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::new(&[FIRST]).await;
    rig.use_up_all().await;
    let mut request = rig.request("work");
    request["caller"] = json!({"runner":"broca"});
    let reply = rig.ask(&request).await;
    assert_eq!(reply.0, FrameType::Error, "{reply:?}");
    assert_eq!(reply.1["code"], "no_route", "{reply:?}");
    for (member, value) in [
        ("reason", json!("concurrency_full")),
        ("waiting_for", json!("saved_reset")),
        ("reset_at_ms", json!(NOW + 5_000)),
    ] {
        assert_eq!(reply.1["detail"][member], value, "{reply:?}");
    }
    let asked = rig.question();
    rig.answer(&asked, USED());
    let _reset = crate::InjectedClock::set(NOW + 10_000);
    rig.read(Reading::new(FIRST, NOW + 9_000, 99.4));
    let work = rig.ask(&request).await;
    // Its last percent opens here, too, but not against the refusal.
    assert_eq!(work.1["detail"]["waiting_for"], "saved_reset", "{work:?}");
    rig.read(Reading::new(FIRST, NOW + 9_500, 0.0));
    given(&rig.ask(&request).await, FIRST);

    let last_percent = Rig::new(&[FIRST]).await;
    last_percent.read(Reading::new(FIRST, NOW + 9_000, 99.4));
    given(&last_percent.ask(&request).await, FIRST);
}

#[tokio::test]
async fn no_preview_asks_or_shows_the_wait() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::new(&[FIRST]).await;
    rig.use_up_all().await;
    install_head_snapshot(&rig.harness);
    crate::routing_v1::settings_simulate_tests::save(&rig.harness).await;
    let operator = rig.harness.bind(json!({"kind":"direct"}), None).await;
    for (method, params) in [
        (
            "route.what_if",
            json!({"consumer":fixture::SUMMARY,"iqs":[50]}),
        ),
        ("route.head_choices", json!({"runner_module":"broca"})),
        ("route.settings_page", json!({})),
    ] {
        let mut answered = false;
        let mut replies = Vec::new();
        for route in [&operator, &rig.owner] {
            let reply = route.call(method, &params).await;
            answered |= reply.0 == FrameType::Response;
            assert!(!reply.1.to_string().contains("saved_reset"), "{reply:?}");
            replies.push(reply);
        }
        assert!(answered, "{method} was refused: {replies:?}");
    }
    rig.no_question();
}
