use super::*;
use replacement_tests::{catalog, credit};

mod inactive_gap_tests;

const START: u64 = 1_800_000_000_000;
const DAY: u64 = 86_400_000;
const LAPSED: u64 = START + 40 * DAY;
const KEY: &str = "fixture-refused-key";
const LIVE: &str = "fixture-current-key";
const SPARE: &str = "fixture-spare-key";
const FIRST: &str = "fixture-first-admission";
const KEEP: &str = "fixture-later-admission";

async fn roster(subject: &KitSubject, keys: &[&str]) {
    subject.configure_catalog(&catalog(keys)).await.unwrap();
}

async fn reopen(harness: &Harness, keys: &[&str]) -> (KitSubject, Route) {
    let copy = spend_kit_tests::reopen_checkpoint(harness, "reopen-run-continuity");
    let (subject, runner) = setup_with_harness(copy, true, true).await;
    subject.harness().edit_config(|config| {
        config["providers"][fixture::SUBSCRIPTION_PROVIDER]["subscription"] = json!(false);
    });
    roster(&subject, keys).await;
    (subject, runner)
}

async fn observation(runner: &Route, body: Value, effect: &str) {
    let reply = answer(runner.call("route.account_observe", &body).await);
    let effects = reply["observation"]["effects"].as_array().unwrap();
    assert!(
        effects.iter().any(|entry| {
            let entry: Value = serde_json::from_str(entry.as_str().unwrap()).unwrap();
            entry["effect"] == effect
        }),
        "expected {effect}: {reply}"
    );
}

async fn start(runner: &Route, admission: &str, run: &str, key: &str, pinned: bool) -> Value {
    let mut body = request(admission);
    if pinned {
        body["requested_account"] = json!({"account_id":key});
    }
    let admitted = answer(runner.call("route.account_for", &body).await);
    assert_eq!(admitted["account"]["credential_id"], key, "{admitted}");
    assert_eq!(admitted["account"]["account_id"], key, "{admitted}");
    observation(
        runner,
        json!({"kind":"admission_started", "event_id":format!("start-{admission}"),
            "admission_id":admission, "run_id":run}),
        "admission_started",
    )
    .await;
    json!({"mode":"continue", "admission_id":admission, "run_id":run, "conversation_key":admission,
    "previous_decision_id":admitted["reason"]["decision_id"],
    "selection_id":format!("move-{admission}"), "exhausted":{
        "credential_id":key, "account":key, "limit_window":BILLING_EXHAUSTED,
        "observed_at_ms":crate::now_ms(),
    }})
}

async fn finish(runner: &Route, admission: &str, run: &str) {
    observation(
        runner,
        json!({"kind":"run_finished", "event_id":format!("finish-{admission}"),
            "admission_id":admission, "run_id":run}),
        "admission_finished",
    )
    .await;
}

fn reask(question: &Value, selection: &str) -> Value {
    let mut question = question.clone();
    question["selection_id"] = json!(selection);
    question["exhausted"]["observed_at_ms"] = json!(crate::now_ms());
    question
}

fn pool_hold(reply: Value) {
    assert_eq!(
        reply,
        json!({"kind":"hold","routing_code":"account_pool_exhausted",
        "detail":"no compatible account is available"})
    );
}

fn offered(reply: &Value, key: &str) {
    assert_eq!(reply["kind"], "offer", "{reply}");
    assert_eq!(reply["credential_id"], key, "{reply}");
}

fn admission(harness: &Harness, id: &str) -> Option<striatum_store::AccountAdmissionRow> {
    harness
        .store()
        .account_read(|tx| tx.admission(&principal(), id))
        .unwrap()
}

fn signed_out_rows(harness: &Harness) -> i64 {
    harness
        .store()
        .with_reader_for_test(|conn| {
            conn.query_row(
                "SELECT count(*) FROM account_observation WHERE kind='signed_out'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap()
}

pub(super) async fn sweep(harness: &Arc<Harness>, at: u64) {
    let harness = harness.clone();
    tokio::task::spawn_blocking(move || {
        let _clock = crate::InjectedClock::set(at);
        crate::retention::run_retention_pass(
            harness.store(),
            &crate::retention::RetentionWindows::default(),
            at as i64,
            &crate::retention::PassBudget {
                pause: std::time::Duration::ZERO,
                ..Default::default()
            },
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn every_billing_answer_keeps_the_key_excluded_after_the_first_admission_closes() {
    for kind in ["offer", "hold", "refuse"] {
        let _clock = crate::InjectedClock::set(START);
        let (subject, runner) = setup_billing(true, false, true).await;
        let harness = subject.harness();
        roster(&subject, &[KEY]).await;
        let first = start(&runner, FIRST, RUN, KEY, kind == "refuse").await;
        if kind == "offer" {
            roster(&subject, &[KEY, LIVE]).await;
        }
        credit(KEY, START, START + DAY, 10);
        let committed = answer(ask(&runner, &first).await);
        assert_eq!(committed["kind"], kind, "{committed}");
        assert_eq!(
            block(&harness, &first)
                .unwrap()
                .console_credit_micros_at_refusal,
            Some(100_000)
        );
        marker(&harness, &first, true);
        if kind == "hold" {
            let repeat = reask(&first, "second-marker-for-the-same-key");
            pool_hold(answer(ask(&runner, &repeat).await));
            marker(&harness, &repeat, false);
        }

        let later = START + 1_000;
        let _clock = crate::InjectedClock::set(later);
        credit(KEY, later, later + DAY, 30);
        let mut fresh = request("fixture-new-ordinary");
        fresh["candidates"] = json!({"view_digest":"fixture-roster","accounts":[{
            "account_id":KEY,"credential_id":KEY,
        }]});
        let fresh = answer(runner.call("route.account_for", &fresh).await);
        assert_eq!(fresh["account"]["credential_id"], KEY, "{fresh}");
        assert!(admission(&harness, "fixture-new-ordinary")
            .unwrap()
            .run_id
            .is_none());
        assert!(
            block(&harness, &first).is_none(),
            "the fresh reading must clear the block"
        );

        roster(&subject, &[LIVE]).await;
        let keep = start(&runner, KEEP, RUN, LIVE, false).await;
        finish(&runner, FIRST, RUN).await;
        assert_eq!(admission(&harness, FIRST).unwrap().state, "finished");
        assert_eq!(admission(&harness, KEEP).unwrap().state, "started");

        let _clock = crate::InjectedClock::set(LAPSED);
        sweep(&harness, LAPSED).await;
        assert!(saved_question(&harness, &first).is_some(), "{kind}");
        assert!(admission(&harness, "fixture-new-ordinary").is_none());
        assert_eq!(signed_out_rows(&harness), 0);

        let (subject, runner) = reopen(&harness, &[LIVE]).await;
        let harness = subject.harness();
        let other_run = if kind == "hold" {
            Some(
                start(
                    &runner,
                    "fixture-independent-admission",
                    "fixture-independent-run",
                    LIVE,
                    false,
                )
                .await,
            )
        } else {
            None
        };
        roster(&subject, &[KEY, LIVE]).await;
        assert_eq!(exclusions(&harness), [KEY.to_owned()].into());
        assert!(block(&harness, &first).is_none());
        pool_hold(answer(
            ask(&runner, &reask(&keep, "after-old-admission-closed")).await,
        ));
        if let Some(other_run) = other_run {
            offered(&answer(ask(&runner, &other_run).await), KEY);
            finish(
                &runner,
                "fixture-independent-admission",
                "fixture-independent-run",
            )
            .await;
        }
        assert_eq!(signed_out_rows(&harness), 0);
        finish(&runner, KEEP, RUN).await;

        sweep(&harness, LAPSED + 7 * DAY - 1).await;
        assert!(saved_question(&harness, &first).is_some(), "{kind}");
        assert!(exclusions(&harness).contains(KEY));
        if kind == "hold" {
            let cutoff = (LAPSED + 1) as i64;
            assert_eq!(
                crate::account_writer::prune_account_continuations(harness.store(), cutoff, 1)
                    .unwrap(),
                1
            );
            assert!(saved_question(&harness, &first).is_some());
            let repeat = reask(&first, "second-marker-for-the-same-key");
            assert!(saved_question(&harness, &repeat).is_none());
            assert!(
                exclusions(&harness).contains(KEY),
                "pruning one row cannot remove the other row's exclusion"
            );
        }
        sweep(&harness, LAPSED + 40 * DAY).await;
        assert!(saved_question(&harness, &first).is_none());
        // The admission pass runs before the evidence pass. Once the markers
        // are gone, the next pass can remove the row that held the close time.
        sweep(&harness, LAPSED + 40 * DAY).await;
        assert!(admission(&harness, KEEP).is_none());
        assert!(exclusions(&harness).is_empty());
    }
}

#[tokio::test]
async fn lapsed_run_resumes_from_its_used_offer_after_a_full_sweep_and_reopen() {
    let _clock = crate::InjectedClock::set(START);
    let (subject, runner) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    roster(&subject, &[KEY]).await;
    let first = start(&runner, FIRST, RUN, KEY, false).await;
    roster(&subject, &[KEY, LIVE]).await;
    let offer = answer(ask(&runner, &first).await);
    offered(&offer, LIVE);
    observation(
        &runner,
        json!({"kind":"admission_started", "event_id":"use-offer-before-wait",
        "admission_id":FIRST, "run_id":RUN, "served_account_id":LIVE,"credential_id":LIVE}),
        "continuation_used",
    )
    .await;
    let reservation = harness
        .store()
        .account_read(|tx| {
            tx.continued_reservation(
                &principal(),
                FIRST,
                RUN,
                offer["decision_id"].as_str().unwrap(),
            )
        })
        .unwrap()
        .unwrap();
    let used = admission(&harness, &reservation).unwrap();
    assert_eq!(used.state, "started");
    assert!(used.lease_valid_until < LAPSED as i64);
    let mut waiting = reask(&first, "hold-before-lapsed-lease");
    waiting["previous_decision_id"] = offer["decision_id"].clone();
    waiting["exhausted"]["credential_id"] = json!(LIVE);
    waiting["exhausted"]["account"] = json!(LIVE);
    pool_hold(answer(ask(&runner, &waiting).await));
    sweep(&harness, LAPSED).await;

    let _clock = crate::InjectedClock::set(LAPSED);
    let (subject, runner) = reopen(&harness, &[KEY, LIVE, SPARE]).await;
    let harness = subject.harness();
    assert_eq!(admission(&harness, &reservation).unwrap().state, "started");
    let mut again = waiting.clone();
    again["selection_id"] = json!("resume-after-lapsed-lease");
    offered(&answer(ask(&runner, &again).await), SPARE);
    finish(&runner, FIRST, RUN).await;
    assert_eq!(admission(&harness, &reservation).unwrap().state, "finished");
    sweep(&harness, LAPSED + 40 * DAY).await;
    assert!(saved_question(&harness, &first).is_none());
    // The first refusal must outlive the later exclusion for the same key.
    assert!(saved_question(&harness, &waiting).is_some());
    assert!(saved_question(&harness, &again).is_none());
    sweep(&harness, LAPSED + 40 * DAY).await;
    assert!(saved_question(&harness, &waiting).is_none());
    assert!(exclusions(&harness).is_empty());
    sweep(&harness, LAPSED + 40 * DAY).await;
    assert!(admission(&harness, FIRST).is_none());
    assert!(admission(&harness, &reservation).is_none());
    assert!(exclusions(&harness).is_empty());
}

#[tokio::test]
async fn only_trusted_sign_in_evidence_crosses_admissions_of_the_same_principal_and_run() {
    for trusted in [true, false] {
        let _clock = crate::InjectedClock::set(START);
        let (subject, runner) = setup_billing(true, false, true).await;
        let harness = subject.harness();
        roster(&subject, &[KEY]).await;
        let mut first = start(&runner, FIRST, RUN, KEY, false).await;
        first["exhausted"]["limit_window"] = json!("signed_out");
        if trusted {
            let reply = answer(runner.call("route.account_for", &first).await);
            assert_eq!(reply["kind"], "hold", "{reply}");
            assert_eq!(block(&harness, &first).unwrap().code, "signed_out");
            assert!(!crate::account_writer::clear_blocks_for_login(
                harness.store(),
                KEY,
                &[],
                START as i64,
            )
            .unwrap()
            .is_empty());
        } else {
            let reply = answer(runner.call("route.account_observe", &json!({
                "kind":"signed_out", "event_id":"advisory-sign-in",
                "caller":{"runner":fixture::RUNNER_ONE}, "admission_id":FIRST, "run_id":RUN,
                "exhausted":first["exhausted"],
                "routing_billing":{"credential_id":KEY,"block_written":true},
            })).await);
            assert_eq!(reply["observation"]["bound"], true, "{reply}");
            assert_eq!(
                reply["observation"]["effects"][0]["effect"], "advisory",
                "{reply}"
            );
        }
        assert_eq!(signed_out_rows(&harness), 1);
        assert!(exclusions(&harness).is_empty());
        assert!(block(&harness, &first).is_none());
        roster(&subject, &[LIVE]).await;
        let keep = start(&runner, KEEP, RUN, LIVE, false).await;
        finish(&runner, FIRST, RUN).await;

        // Keep the later admission young enough to survive independently of
        // billing markers. The old sign-in observation itself is past cutoff.
        let before_sweep = LAPSED - 1_000;
        let _clock = crate::InjectedClock::set(before_sweep);
        let refreshed = answer(
            runner
                .call(
                    "route.account_observe",
                    &json!({"kind":"attempt",
            "event_id":"later-step-still-active","admission_id":KEEP,"run_id":RUN,
            "served_account_id":LIVE,"credential_id":LIVE}),
                )
                .await,
        );
        assert_eq!(refreshed["observation"]["bound"], true, "{refreshed}");
        sweep(&harness, LAPSED).await;
        assert_eq!(signed_out_rows(&harness), i64::from(trusted));

        let _clock = crate::InjectedClock::set(LAPSED);
        let (subject, runner) = reopen(&harness, &[LIVE]).await;
        let harness = subject.harness();
        assert_eq!(signed_out_rows(&harness), i64::from(trusted));
        let other = if trusted {
            let second_principal = harness.bind(reserved(fixture::RUNNER_TWO), None).await;
            let same_name = start(
                &second_principal,
                "fixture-other-principal",
                RUN,
                LIVE,
                false,
            )
            .await;
            let different_run =
                start(&runner, "fixture-different-run", "another-run", LIVE, false).await;
            Some((second_principal, same_name, different_run))
        } else {
            None
        };

        roster(&subject, &[KEY, LIVE]).await;
        let kept = answer(ask(&runner, &reask(&keep, "billing-after-sign-in-sweep")).await);
        if let Some((second_principal, same_name, different_run)) = other {
            pool_hold(kept);
            offered(&answer(ask(&second_principal, &same_name).await), KEY);
            finish(&second_principal, "fixture-other-principal", RUN).await;
            offered(&answer(ask(&runner, &different_run).await), KEY);
            finish(&runner, "fixture-different-run", "another-run").await;
        } else {
            offered(&kept, KEY);
        }
        finish(&runner, KEEP, RUN).await;
        sweep(&harness, LAPSED + 7 * DAY - 1).await;
        assert_eq!(signed_out_rows(&harness), i64::from(trusted));
        sweep(&harness, LAPSED + 40 * DAY).await;
        assert_eq!(signed_out_rows(&harness), 0);
    }
}

#[tokio::test]
async fn billing_keeps_the_request_path_sql_budget_with_or_without_a_refusal_report() {
    for earlier_report in [false, true] {
        let (subject, runner) = setup_billing(true, false, true).await;
        let harness = subject.harness();
        let question = started_billing(&runner).await;

        let reads = harness
            .store()
            .trace_admission_group_reads_for_test()
            .unwrap();
        let fresh = request("fixture-no-run-sql-budget");
        let reply = answer(runner.call("route.account_for", &fresh).await);
        assert!(reply["account"]["credential_id"].is_string(), "{reply}");
        let (ordinary, keyed) = reads.take();
        assert!(
            ordinary.is_empty() && keyed.len() <= 1,
            "fresh admission: {ordinary:?} / {keyed:?}"
        );

        if earlier_report {
            independent_refusal(&runner, &question).await;
            reads.take();
        }
        pool_hold(answer(ask(&runner, &question).await));
        let (ordinary, keyed) = reads.take();
        assert!(
            ordinary.is_empty() && keyed.len() <= 1,
            "continuation: {ordinary:?} / {keyed:?}"
        );
        marker(&harness, &question, !earlier_report);
    }
}
