use super::*;
use striatum_core::route_state_store::CredentialRefusal;

const NOW: u64 = 1_800_000_000_000;
const A2: &str = "fixture-second-admission";

fn key(question: &Value) -> &str {
    question["exhausted"]["credential_id"].as_str().unwrap()
}

fn effects(reply: &Value) -> Value {
    Value::Array(
        reply["observation"]["effects"]
            .as_array()
            .unwrap()
            .iter()
            .map(|wire| serde_json::from_str(wire.as_str().unwrap()).unwrap())
            .collect(),
    )
}

fn console_credit(question: &Value, fetched: u64, minor: i64) {
    let mut quota = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
    quota
        .credential_orgs
        .insert(key(question).into(), "fixture-console".into());
    let reading = json!({
        "result":[{
            "provider":"fixture-console", "account":"fixture-console", "source":"vault",
            "fetchedAt":account_selection::rfc3339(fetched as i64),
            "spend":[{"id":"fixture-credit", "label":"Console credit", "funding":"purchased", "basis":"reported",
                "expiresAt":account_selection::rfc3339((fetched + 600_000) as i64),
                "remaining":{"minor":minor, "exponent":2, "unit":"USD"}}],
        }],
        "completeProviders":["fixture-console"],
    });
    account_quota::apply_provider_reply(
        &mut quota,
        "fixture-console",
        &serde_json::to_vec(&reading).unwrap(),
        fetched as i64,
    )
    .unwrap();
    assert_eq!(
        account_quota::console_credit::live_total_micros(&quota, key(question), fetched as i64),
        Some(minor * 10_000)
    );
}

async fn report(
    runner: &Route,
    event: &str,
    question: &Value,
    admission: Option<&str>,
    run: Option<&str>,
    code: &str,
) -> Value {
    let mut body = json!({
        "kind":"credential_refused", "event_id":event, "credential_id":key(question),
        "provider_code":code,
    });
    if let Some(admission) = admission {
        body["admission_id"] = json!(admission);
    }
    if let Some(run) = run {
        body["run_id"] = json!(run);
    }
    let reply = answer(runner.call("route.account_observe", &body).await);
    let observed = &reply["observation"];
    assert_eq!(observed["duplicate"], false, "{reply}");
    assert!(observed["id"].is_string(), "{reply}");
    effects(&reply)
}

async fn billing_report(runner: &Route, event: &str, question: &Value) -> Value {
    report(
        runner,
        event,
        question,
        question["admission_id"].as_str(),
        None,
        BILLING_EXHAUSTED,
    )
    .await
}

async fn committed_marker(runner: &Route, harness: &Harness, question: &Value, wrote: bool) {
    let reply = answer(ask(runner, question).await);
    assert_eq!(reply["kind"], "hold", "{reply}");
    marker(harness, question, wrote);
}

fn clear(harness: &Harness, question: &Value, now: u64) {
    assert!(!crate::account_writer::clear_blocks_for_login(
        harness.store(),
        key(question),
        &[],
        now as i64
    )
    .unwrap()
    .is_empty());
    assert!(block(harness, question).is_none());
}

fn seed_block(harness: &Harness, question: &Value, observed_at: u64) {
    let credential_id = key(question).to_owned();
    let fingerprint = harness
        .credentials()
        .lock()
        .unwrap()
        .listed_credentials()
        .iter()
        .find(|row| row.id == credential_id)
        .map(crate::broca_credentials::refusal_fingerprint_of)
        .unwrap();
    crate::account_writer::repair(harness.store(), move |tx| {
        tx.record_credential_refusal(
            &CredentialRefusal {
                provider_id: fixture::SUBSCRIPTION_PROVIDER.into(),
                credential_id: credential_id.clone(),
                code: BILLING_EXHAUSTED.into(),
            },
            Some(&fingerprint),
            None,
            observed_at as i64,
        )
    })
    .unwrap();
}

async fn second_step(runner: &Route, original: &Value) -> Value {
    let admitted = answer(runner.call("route.account_for", &request(A2)).await);
    assert_eq!(
        admitted["account"]["credential_id"],
        key(original),
        "{admitted}"
    );
    let start = answer(runner.call("route.account_observe", &json!({
        "kind":"admission_started", "event_id":"fixture-second-started", "admission_id":A2, "run_id":RUN,
    })).await);
    assert_eq!(effects(&start)[0]["effect"], "admission_started", "{start}");
    json!({"mode":"continue", "admission_id":A2, "run_id":RUN, "conversation_key":A2,
        "previous_decision_id":admitted["reason"]["decision_id"], "selection_id":"fixture-second-refusal",
        "exhausted":{"credential_id":key(original), "account":admitted["account"]["account_id"],
            "limit_window":BILLING_EXHAUSTED,"observed_at_ms":crate::now_ms()}})
}

async fn reopened(harness: &Harness) -> (KitSubject, Route) {
    let reopened = spend_kit_tests::reopen_checkpoint(harness, "reopen-billing-refusal");
    let (subject, runner) = setup_with_harness(reopened, true, true).await;
    subject.harness().edit_config(|config| {
        config["providers"][fixture::SUBSCRIPTION_PROVIDER]["subscription"] = json!(false);
    });
    (subject, runner)
}

#[tokio::test]
async fn earlier_report_and_reasks_leave_both_the_block_and_its_recovery_unchanged() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, runner) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let mut question = started_billing(&runner).await;
    console_credit(&question, NOW, 20);
    independent_refusal(&runner, &question).await;
    let initial = block(&harness, &question).unwrap();
    assert_eq!(initial.console_credit_micros_at_refusal, Some(200_000));

    let reads = harness.store().trace_account_reads_for_test().unwrap();
    harness
        .store()
        .with_reader_for_test(|conn| {
            conn.query_row("SELECT count(*) FROM account_observation", [], |row| {
                row.get::<_, i64>(0)
            })
        })
        .unwrap();
    assert!(reads
        .take()
        .reader
        .iter()
        .any(|sql| sql.contains("account_observation")));
    let _later = crate::InjectedClock::set(NOW + 1_000);
    assert_eq!(answer(ask(&runner, &question).await)["kind"], "hold");
    let seen = reads.take();
    assert!(
        seen.reader
            .iter()
            .chain(&seen.writer)
            .all(|sql| !sql.contains("account_observation")),
        "{seen:#?}"
    );
    marker(&harness, &question, false);
    assert_eq!(block(&harness, &question), Some(initial.clone()));
    question["selection_id"] = json!("refusal-reask");
    committed_marker(&runner, &harness, &question, false).await;
    assert_eq!(block(&harness, &question), Some(initial));

    console_credit(&question, NOW + 1_000, 30);
    second_step(&runner, &question).await;
    assert!(block(&harness, &question).is_none());
    question["selection_id"] = json!("refusal-after-top-up");
    committed_marker(&runner, &harness, &question, false).await;
    assert!(block(&harness, &question).is_none());
}

#[tokio::test]
async fn a_newer_block_or_clearance_alone_prevents_a_continuation_block() {
    for cleared in [false, true] {
        let _clock = crate::InjectedClock::set(NOW);
        let (subject, runner) = setup_billing(true, false, true).await;
        let harness = subject.harness();
        let question = started_billing(&runner).await;
        // In the clearance case the original block is older than the refusal.
        seed_block(
            &harness,
            &question,
            if cleared { NOW - 1_000 } else { NOW + 1_000 },
        );
        let _later = crate::InjectedClock::set(NOW + 2_000);
        if cleared {
            clear(&harness, &question, NOW + 2_000);
        }
        let before = block(&harness, &question);
        assert_eq!(before.is_none(), cleared);
        committed_marker(&runner, &harness, &question, false).await;
        assert_eq!(block(&harness, &question), before);
    }
}

#[tokio::test]
async fn replacing_a_refused_key_does_not_move_its_old_block_to_the_new_key() {
    use cortexkit_claustrum_client::ScopedCredentialListing;

    // The store timestamps the listing repair on its wall clock.
    let now = crate::now_ms();
    let _clock = crate::InjectedClock::set(now);
    let (subject, runner) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let mut question = started_billing(&runner).await;
    question["exhausted"]["observed_at_ms"] = json!(now - 1_000);
    let shared = harness.credentials();
    let credentials = shared.lock().unwrap();
    let mut listing = credentials.listed_credentials().to_vec();
    let credential = listing
        .iter_mut()
        .find(|row| row.id == key(&question))
        .unwrap();
    let old_fingerprint = crate::broca_credentials::refusal_fingerprint_of(credential);
    credential.record_version += 1;
    drop(credentials);
    harness
        .store()
        .record_credential_entitlement_fence(
            &CredentialRefusal {
                provider_id: fixture::SUBSCRIPTION_PROVIDER.into(),
                credential_id: key(&question).into(),
                code: "credential_refused".into(),
            },
            Some(&old_fingerprint),
            (now - 2_000) as i64,
        )
        .unwrap();
    let before = block(&harness, &question).unwrap();

    assert!(shared.lock().unwrap().apply_listing(
        &ScopedCredentialListing {
            view: "fixture-replaced-key".into(),
            credentials: listing,
            ..Default::default()
        },
        now
    ));
    committed_marker(&runner, &harness, &question, false).await;
    assert!(block(&harness, &question).is_none_or(|block| block == before));
}

#[tokio::test]
async fn continuation_first_keeps_generic_code_for_a_key_with_quota_readings() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, runner) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let question = started_billing(&runner).await;
    committed_marker(&runner, &harness, &question, true).await;
    let first = block(&harness, &question).unwrap();
    assert_eq!(first.code, "credential_refused");
    assert_eq!(first.observed_at_ms, NOW as i64);
    assert_eq!(first.console_credit_micros_at_refusal, None);

    let _later = crate::InjectedClock::set(NOW + 1_000);
    console_credit(&question, NOW + 1_000, 30);
    assert_eq!(
        billing_report(&runner, "delayed-not-refreshing", &question).await,
        json!([])
    );
    assert_eq!(block(&harness, &question), Some(first));
}

#[tokio::test]
async fn delayed_bound_observation_after_newer_credit_matches_the_no_continuation_control() {
    for (before, after) in [(20, 40), (20, 20)] {
        let mut control = None;
        for with_continuation in [false, true] {
            let _clock = crate::InjectedClock::set(NOW);
            let (subject, runner) = setup_billing(true, false, true).await;
            let harness = subject.harness();
            let question = started_billing(&runner).await;
            console_credit(&question, NOW, before);
            let _later = crate::InjectedClock::set(NOW + 1_000);
            console_credit(&question, NOW + 1_000, after);
            if with_continuation {
                committed_marker(&runner, &harness, &question, false).await;
            }
            assert!(block(&harness, &question).is_none());
            let effect = billing_report(&runner, "first-delayed-bound", &question).await;
            assert_eq!(effect[0]["effect"], "credential_refused", "{effect}");
            let observed = block(&harness, &question).unwrap();
            assert_eq!(
                observed.console_credit_micros_at_refusal,
                Some(after * 10_000)
            );
            assert_eq!(observed.observed_at_ms, (NOW + 1_000) as i64);
            if !with_continuation {
                control = Some((effect, observed));
                continue;
            }
            assert_eq!(Some((effect, observed.clone())), control);

            let _repeat = crate::InjectedClock::set(NOW + 2_000);
            assert_eq!(
                billing_report(&runner, "second-delayed-bound", &question).await,
                json!([])
            );
            assert_eq!(block(&harness, &question), Some(observed.clone()));
            let (reopened, runner) = reopened(&harness).await;
            assert_eq!(
                billing_report(&runner, "reopened-delayed-bound", &question).await,
                json!([])
            );
            assert_eq!(block(&reopened.harness(), &question), Some(observed));
        }
    }
}

#[tokio::test]
async fn run_only_report_after_false_marker_does_not_refresh_after_pruning_and_reopen() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, runner) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let question = started_billing(&runner).await;
    let _later = crate::InjectedClock::set(NOW + 1_000);
    console_credit(&question, NOW + 1_000, 30);
    committed_marker(&runner, &harness, &question, false).await;
    assert!(block(&harness, &question).is_none());
    let first = report(
        &runner,
        "run-only-first",
        &question,
        None,
        Some(RUN),
        BILLING_EXHAUSTED,
    )
    .await;
    assert_eq!(first[0]["effect"], "credential_refused", "{first}");
    let observed = block(&harness, &question).unwrap();
    assert_eq!(observed.console_credit_micros_at_refusal, Some(300_000));

    let _repeat = crate::InjectedClock::set(NOW + 2_000);
    crate::account_writer::prune_account_observations(harness.store(), (NOW + 2_000) as i64, 128)
        .unwrap();
    let (reopened, runner) = reopened(&harness).await;
    let harness = reopened.harness();
    assert_eq!(
        report(
            &runner,
            "run-only-after-reopen",
            &question,
            None,
            Some(RUN),
            BILLING_EXHAUSTED
        )
        .await,
        json!([])
    );
    assert_eq!(block(&harness, &question), Some(observed.clone()));

    // A report naming an unrelated admission must not fall through to run-only matching.
    let effect = report(
        &runner,
        "explicit-unknown-admission",
        &question,
        Some("fixture-unknown"),
        Some(RUN),
        BILLING_EXHAUSTED,
    )
    .await;
    assert_eq!(effect[0]["effect"], "credential_refused", "{effect}");
    let fresh = block(&harness, &question).unwrap();
    assert_eq!(fresh.observed_at_ms, (NOW + 2_000) as i64);
}

#[tokio::test]
async fn continuation_first_suppresses_delayed_run_only_but_not_ordinary_reports() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, runner) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let question = started_billing(&runner).await;
    console_credit(&question, NOW, 20);
    committed_marker(&runner, &harness, &question, true).await;
    let first = block(&harness, &question).unwrap();
    assert_eq!(first.code, BILLING_EXHAUSTED);
    assert_eq!(first.console_credit_micros_at_refusal, Some(200_000));

    let _later = crate::InjectedClock::set(NOW + 1_000);
    assert_eq!(
        report(
            &runner,
            "delayed-run",
            &question,
            None,
            Some(RUN),
            BILLING_EXHAUSTED
        )
        .await,
        json!([])
    );
    assert_eq!(block(&harness, &question), Some(first));
    console_credit(&question, NOW + 1_000, 30);
    for (event, admission, run, code, stored_code, snapshot) in [
        (
            "ordinary-code",
            Some(RUN),
            Some(RUN),
            "auth_refused",
            "credential_refused",
            None,
        ),
        (
            "no-admission-or-run",
            None,
            None,
            BILLING_EXHAUSTED,
            BILLING_EXHAUSTED,
            Some(300_000),
        ),
    ] {
        let effect = report(&runner, event, &question, admission, run, code).await;
        assert_eq!(effect[0]["effect"], "credential_refused", "{effect}");
        let fresh = block(&harness, &question).unwrap();
        assert_eq!(fresh.code, stored_code);
        assert_eq!(fresh.observed_at_ms, (NOW + 1_000) as i64);
        assert_eq!(fresh.console_credit_micros_at_refusal, snapshot);
    }
}

#[tokio::test]
async fn another_admission_of_the_same_run_can_refuse_the_key_once_more() {
    for observation_first in [false, true] {
        let _clock = crate::InjectedClock::set(NOW);
        let (subject, runner) = setup_billing(true, false, true).await;
        let harness = subject.harness();
        let first = started_billing(&runner).await;
        console_credit(&first, NOW, 20);
        committed_marker(&runner, &harness, &first, true).await;

        let _top_up = crate::InjectedClock::set(NOW + 1_000);
        console_credit(&first, NOW + 1_000, 40);
        let second = second_step(&runner, &first).await;
        assert!(block(&harness, &first).is_none());
        if observation_first {
            let effect = billing_report(&runner, "second-admission-first-report", &second).await;
            assert_eq!(effect[0]["effect"], "credential_refused", "{effect}");
        }
        committed_marker(&runner, &harness, &second, !observation_first).await;
        let renewed = block(&harness, &second).unwrap();
        assert_eq!(renewed.observed_at_ms, (NOW + 1_000) as i64);
        assert_eq!(renewed.console_credit_micros_at_refusal, Some(400_000));

        let _repeat = crate::InjectedClock::set(NOW + 2_000);
        assert_eq!(
            billing_report(&runner, "second-admission-delayed-report", &second).await,
            json!([])
        );
        assert_eq!(
            billing_report(&runner, "first-admission-delayed-report", &first).await,
            json!([])
        );
        assert_eq!(block(&harness, &first), Some(renewed));
    }
}

#[tokio::test]
async fn closed_first_admission_with_a_false_marker_still_deduplicates_after_reopen() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, runner) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let first = started_billing(&runner).await;
    console_credit(&first, NOW, 20);
    independent_refusal(&runner, &first).await;
    committed_marker(&runner, &harness, &first, false).await;

    let _top_up = crate::InjectedClock::set(NOW + 1_000);
    console_credit(&first, NOW + 1_000, 40);
    second_step(&runner, &first).await;
    assert!(block(&harness, &first).is_none());
    let finished = answer(runner.call("route.account_observe", &json!({
        "kind":"run_finished", "event_id":"fixture-finish-first-step", "admission_id":RUN, "run_id":RUN,
    })).await);
    assert_eq!(
        effects(&finished)[0]["effect"],
        "admission_finished",
        "{finished}"
    );
    assert!(crate::account_writer::repair(harness.store(), |tx| tx
        .run_has_started(&principal(), RUN))
    .unwrap());

    let _restart = crate::InjectedClock::set(NOW + 2_000);
    crate::account_writer::prune_account_observations(harness.store(), (NOW + 2_000) as i64, 128)
        .unwrap();
    let (reopened, runner) = reopened(&harness).await;
    assert_eq!(
        billing_report(&runner, "closed-first-admission-delayed-report", &first).await,
        json!([])
    );
    assert!(block(&reopened.harness(), &first).is_none());
}

#[tokio::test]
async fn retention_keeps_closed_admission_before_first_delayed_billing_report() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, runner) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    let first = started_billing(&runner).await;
    let _newer_reading = crate::InjectedClock::set(NOW + 1_000);
    console_credit(&first, NOW + 1_000, 20);
    committed_marker(&runner, &harness, &first, false).await;
    second_step(&runner, &first).await;
    let finished = answer(runner.call("route.account_observe", &json!({
        "kind":"run_finished", "event_id":"fixture-finish-first-step", "admission_id":RUN, "run_id":RUN,
    })).await);
    assert_eq!(
        effects(&finished)[0]["effect"],
        "admission_finished",
        "{finished}"
    );

    let later = NOW + 86_400_000;
    let _later = crate::InjectedClock::set(later);
    crate::account_writer::prune_account_admissions(
        harness.store(),
        later as i64,
        128,
        later as i64,
    )
    .unwrap();
    assert_eq!(
        harness
            .store()
            .account_read(|tx| tx.admission(&principal(), RUN))
            .unwrap()
            .unwrap()
            .state,
        "finished"
    );
    assert_eq!(
        harness
            .store()
            .account_read(|tx| tx.admission(&principal(), A2))
            .unwrap()
            .unwrap()
            .state,
        "started"
    );
    assert!(crate::account_state::snapshot(harness.store())
        .unwrap()
        .run_evidence
        .has_billing_marker(&principal(), RUN, RUN, key(&first)));
    assert!(block(&harness, &first).is_none());

    let reported = billing_report(&runner, "first-report-after-prune", &first).await;
    assert_eq!(reported[0]["effect"], "credential_refused", "{reported}");
    let before = block(&harness, &first).unwrap();
    let _later = crate::InjectedClock::set(later + 1_000);
    let repeated = billing_report(&runner, "second-report-after-prune", &first).await;
    assert_eq!(block(&harness, &first), Some(before), "{repeated}");
    assert_eq!(repeated, json!([]));
}
