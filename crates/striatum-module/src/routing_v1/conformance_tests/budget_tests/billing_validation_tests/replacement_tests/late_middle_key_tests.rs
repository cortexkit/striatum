use super::super::run_continuity_tests::sweep;
use super::*;
use rusqlite::OptionalExtension;

const MOVED: u64 = NOW + 1_000;
const TOPPED_UP: u64 = NOW + 2_000;
const DAY: u64 = 86_400_000;
const PRUNED: u64 = NOW + 40 * DAY;
const SIBLING: &str = "fixture-started-sibling";

fn chain_catalog(keys: &[&str]) -> Catalog {
    let mut roster = catalog(keys);
    // A report for B must not match A's account even after A's chain closes.
    for row in &mut roster.accounts {
        if row.credential_id == B {
            row.account_id = B.into();
        }
    }
    roster
}

struct Chain {
    original: Value,
    middle: Value,
    last: Value,
    middle_exit: Value,
}

impl Chain {
    async fn offer(subject: &KitSubject, runner: &Route) -> Self {
        let original = start(subject, runner, true).await;
        subject
            .configure_catalog(&chain_catalog(&[A, B]))
            .await
            .unwrap();
        let middle = answer(ask(runner, &original).await);
        assert_eq!(middle["kind"], "offer", "{middle}");
        assert_eq!(middle["credential_id"], B, "{middle}");
        assert_eq!(middle["account"], B, "{middle}");
        let harness = subject.harness();
        start_offer(&harness, runner, &middle, "fixture-used-middle", NOW).await;

        let _clock = crate::InjectedClock::set(MOVED);
        subject
            .configure_catalog(&chain_catalog(&[A, B, C]))
            .await
            .unwrap();
        // A newer reading makes the move remember B without writing its global block.
        credit(B, MOVED, MOVED + DAY, 20);
        let middle_exit = next(&original, &middle, "fixture-replace-middle");
        let last = answer(ask(runner, &middle_exit).await);
        assert_eq!(last["kind"], "offer", "{last}");
        assert_eq!(last["credential_id"], C, "{last}");
        assert_eq!(used(&harness, &last), (None, "reserved".into()));
        assert_eq!(
            saved_question(&harness, &middle_exit).unwrap()["routing_billing"],
            json!({"credential_id":B,"block_written":false})
        );
        assert!(block(&harness, &middle_exit).is_none());

        Self {
            original,
            middle,
            last,
            middle_exit,
        }
    }

    async fn use_last(&self, harness: &Harness, runner: &Route) {
        start_offer(harness, runner, &self.last, "fixture-used-last", MOVED).await;
        let latest = harness
            .store()
            .account_read(|tx| tx.latest_used_continuation(&principal(), RUN))
            .unwrap()
            .unwrap();
        assert_eq!(latest.credential_id, C);
    }

    async fn refuse_middle(&self, runner: &Route, event: &str) -> Value {
        let result = answer(runner.call("route.account_observe", &json!({
            "kind":"credential_refused", "event_id":event, "admission_id":RUN, "run_id":RUN,
            "served_account_id":self.middle["account"], "credential_id":B,
            "provider_code":BILLING_EXHAUSTED,
        })).await);
        let observation = &result["observation"];
        assert_eq!(observation["duplicate"], false, "{result}");
        assert!(observation["id"].is_string(), "{result}");
        observation.clone()
    }

    fn assert_first_block(&self, harness: &Harness, first: &Value) {
        assert!(has_refusal(first), "{first}");
        let wall = block(harness, &self.middle_exit).unwrap();
        assert_eq!(wall.code, BILLING_EXHAUSTED);
        assert_eq!(wall.observed_at_ms, MOVED as i64);
        assert_eq!(wall.console_credit_micros_at_refusal, Some(200_000));
    }

    async fn top_up(&self, harness: &Harness, runner: &Route) {
        credit(B, TOPPED_UP, TOPPED_UP + DAY, 40);
        admit_on(runner, "fixture-admit-after-top-up", &self.middle).await;
        assert!(
            block(harness, &self.middle_exit).is_none(),
            "the top-up must clear B's block"
        );
    }
}

async fn start_offer(harness: &Harness, runner: &Route, offer: &Value, event: &str, at: u64) {
    let response = report(
        runner,
        event,
        "admission_started",
        &offer["account"],
        Some(&offer["credential_id"]),
    )
    .await;
    assert_eq!(response["observation"]["bound"], true, "{response}");
    assert_eq!(used(harness, offer), (Some(at as i64), "started".into()));
}

async fn admit_on(runner: &Route, id: &str, offer: &Value) {
    let mut body = request(id);
    body["candidates"] = json!({"view_digest":"fixture-roster","accounts":[{
        "account_id":offer["account"],"credential_id":offer["credential_id"]
    }]});
    let admitted = answer(runner.call("route.account_for", &body).await);
    assert_eq!(
        admitted["account"]["credential_id"], offer["credential_id"],
        "{admitted}"
    );
}

fn has_refusal(observation: &Value) -> bool {
    observation["effects"]
        .as_array()
        .unwrap()
        .iter()
        .any(|entry| {
            let effect: Value = serde_json::from_str(entry.as_str().unwrap()).unwrap();
            effect["effect"] == "credential_refused" && effect["credential_id"] == B
        })
}

fn assert_no_second_block(
    harness: &Harness,
    chain: &Chain,
    first: &Value,
    repeat: &Value,
    context: impl std::fmt::Debug,
) {
    assert_ne!(first["id"], repeat["id"]);
    let wall = block(harness, &chain.middle_exit);
    assert!(wall.is_none() && !has_refusal(repeat),
        "a distinct report for the same served key recreated a cleared global block: first={first}, repeat={repeat}, block={wall:?}, retention={context:?}");
}

#[tokio::test]
async fn late_middle_key_report_does_not_reblock_after_a_top_up() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, runner) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let chain = Chain::offer(&subject, &runner).await;
    let _clock = crate::InjectedClock::set(MOVED);
    chain.use_last(&harness, &runner).await;
    let first = chain
        .refuse_middle(&runner, "fixture-middle-first-report")
        .await;
    chain.assert_first_block(&harness, &first);

    let _clock = crate::InjectedClock::set(TOPPED_UP);
    chain.top_up(&harness, &runner).await;
    let repeat = chain
        .refuse_middle(&runner, "fixture-middle-second-report")
        .await;
    assert_no_second_block(&harness, &chain, &first, &repeat, ());
}

#[tokio::test]
async fn middle_key_report_bound_before_last_offer_is_used_does_not_reblock() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, runner) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let chain = Chain::offer(&subject, &runner).await;
    let _clock = crate::InjectedClock::set(MOVED);
    let first = chain
        .refuse_middle(&runner, "fixture-middle-current-report")
        .await;
    assert_eq!(first["bound"], true, "{first}");
    chain.assert_first_block(&harness, &first);
    chain.use_last(&harness, &runner).await;

    let _clock = crate::InjectedClock::set(TOPPED_UP);
    chain.top_up(&harness, &runner).await;
    let repeat = chain
        .refuse_middle(&runner, "fixture-middle-now-late-report")
        .await;
    assert_no_second_block(&harness, &chain, &first, &repeat, ());
}

fn admission_state(harness: &Harness, id: &str) -> Option<String> {
    harness
        .store()
        .account_read(|tx| tx.admission(&principal(), id))
        .unwrap()
        .map(|row| row.state)
}

fn reservation_scope(harness: &Harness, offer: &Value) -> (Option<String>, Option<String>) {
    harness.store().with_reader_for_test(|conn| conn.query_row(
        "SELECT a.state, a.model_decision_id FROM account_continue c
         LEFT JOIN account_admission a ON a.principal=c.principal AND a.admission_id=c.reservation_id
         WHERE c.principal=?1 AND c.decision_id=?2",
        rusqlite::params![principal(), offer["decision_id"].as_str().unwrap()],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )).unwrap()
}

#[tokio::test]
async fn late_middle_key_report_does_not_reblock_after_prune_and_reopen() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, runner) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let chain = Chain::offer(&subject, &runner).await;
    let _clock = crate::InjectedClock::set(MOVED);
    chain.use_last(&harness, &runner).await;
    let original_scope: Option<String> = harness
        .store()
        .with_reader_for_test(|conn| {
            conn.query_row(
        "SELECT model_decision_id FROM account_admission WHERE principal=?1 AND admission_id=?2",
        rusqlite::params![principal(), RUN],
        |row| row.get(0),
    )
        })
        .unwrap();
    assert_eq!(
        original_scope.as_deref(),
        chain.original["previous_decision_id"].as_str()
    );
    let started_scopes = (
        reservation_scope(&harness, &chain.middle),
        reservation_scope(&harness, &chain.last),
    );

    admit_on(&runner, SIBLING, &chain.last).await;
    let started = answer(runner.call("route.account_observe", &json!({
        "kind":"admission_started", "event_id":"fixture-start-sibling", "admission_id":SIBLING, "run_id":RUN,
    })).await);
    assert_eq!(started["observation"]["bound"], true, "{started}");
    let closed = report(
        &runner,
        "fixture-close-original",
        "run_finished",
        &chain.last["account"],
        None,
    )
    .await;
    assert_eq!(closed["observation"]["bound"], true, "{closed}");
    assert_eq!(admission_state(&harness, RUN).as_deref(), Some("finished"));
    assert_eq!(
        admission_state(&harness, SIBLING).as_deref(),
        Some("started")
    );
    assert_eq!(used(&harness, &chain.middle).1, "finished");
    assert_eq!(used(&harness, &chain.last).1, "finished");

    let first = chain
        .refuse_middle(&runner, "fixture-closed-middle-first-report")
        .await;
    chain.assert_first_block(&harness, &first);
    let _clock = crate::InjectedClock::set(TOPPED_UP);
    chain.top_up(&harness, &runner).await;
    sweep(&harness, PRUNED).await;

    let _clock = crate::InjectedClock::set(PRUNED);
    let reopened = spend_kit_tests::reopen_checkpoint(&harness, "reopen-middle-key");
    let (subject, runner) = setup_with_harness(reopened, true, true).await;
    let harness = subject.harness();
    harness.edit_config(|config| {
        config["providers"][fixture::SUBSCRIPTION_PROVIDER]["subscription"] = json!(false);
    });
    subject
        .configure_catalog(&chain_catalog(&[A, B, C]))
        .await
        .unwrap();
    credit(B, PRUNED, PRUNED + DAY, 60);
    assert_eq!(admission_state(&harness, RUN).as_deref(), Some("finished"));
    assert_eq!(
        admission_state(&harness, SIBLING).as_deref(),
        Some("started")
    );
    assert!(admission_state(&harness, "fixture-admit-after-top-up").is_none());
    assert_eq!(
        saved_question(&harness, &chain.middle_exit).unwrap()["routing_billing"],
        json!({"credential_id":B,"block_written":false})
    );
    assert!(block(&harness, &chain.middle_exit).is_none());
    let reopened_scopes = (
        reservation_scope(&harness, &chain.middle),
        reservation_scope(&harness, &chain.last),
    );
    let first_retained = harness
        .store()
        .with_reader_for_test(|conn| {
            conn.query_row(
                "SELECT bound FROM account_observation WHERE observation_id=?1",
                [first["id"].as_str().unwrap()],
                |row| row.get::<_, bool>(0),
            )
            .optional()
        })
        .unwrap();
    let repeat = chain
        .refuse_middle(&runner, "fixture-reopened-middle-second-report")
        .await;
    assert_no_second_block(
        &harness,
        &chain,
        &first,
        &repeat,
        (started_scopes, reopened_scopes, first_retained),
    );
}
