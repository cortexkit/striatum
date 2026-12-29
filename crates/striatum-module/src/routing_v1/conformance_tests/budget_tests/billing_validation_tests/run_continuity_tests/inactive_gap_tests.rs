use super::*;

fn evidence(harness: &Harness) -> Arc<crate::account_state::AccountState> {
    crate::account_state::snapshot(harness.store()).unwrap()
}

async fn observe(runner: &Route, body: Value) -> Value {
    answer(runner.call("route.account_observe", &body).await)["observation"].clone()
}

fn effect_names(observed: &Value) -> Vec<String> {
    observed["effects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|wire| {
            let entry: Value = serde_json::from_str(wire.as_str().unwrap()).unwrap();
            entry["effect"].as_str().unwrap().to_owned()
        })
        .collect()
}

async fn refusal(runner: &Route, event: &str, admission: Option<&str>, key: &str) -> Value {
    let mut body = json!({
        "kind":"credential_refused", "event_id":event, "credential_id":key,
        "run_id":RUN, "provider_code":BILLING_EXHAUSTED,
    });
    if let Some(admission) = admission {
        body["admission_id"] = json!(admission);
    }
    let observed = observe(runner, body).await;
    assert_eq!(observed["duplicate"], false, "{observed}");
    observed
}

fn billing_reports(harness: &Harness) -> (bool, bool) {
    let snapshot = evidence(harness);
    let evidence = &snapshot.run_evidence;
    (
        evidence.has_billing_refusal(&principal(), RUN, FIRST, KEY),
        evidence.has_run_only_billing_refusal(&principal(), RUN, KEY),
    )
}

fn signed_out(harness: &Harness) -> BTreeSet<String> {
    evidence(harness)
        .run_evidence
        .trusted_signed_out_exclusions(&principal(), RUN)
}

fn has_started(harness: &Harness) -> bool {
    crate::account_writer::repair(harness.store(), |tx| tx.run_has_started(&principal(), RUN))
        .unwrap()
}

async fn reserve_later(subject: &KitSubject, runner: &Route) -> Value {
    let admitted = answer(runner.call("route.account_for", &request(KEEP)).await);
    assert_eq!(admitted["account"]["credential_id"], LIVE, "{admitted}");
    assert_eq!(
        admission(&subject.harness(), KEEP).unwrap().state,
        "reserved"
    );
    question(&admitted, KEEP, LIVE)
}

#[tokio::test]
async fn billing_refusals_should_match_reopen_after_the_last_started_step_closes() {
    let _clock = crate::InjectedClock::set(START);
    let (subject, runner) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    roster(&subject, &[KEY]).await;
    let first = start(&runner, FIRST, RUN, KEY, false).await;
    let later = START + 1_000;
    let _clock = crate::InjectedClock::set(later);
    credit(KEY, later, later + DAY, 20);
    pool_hold(answer(ask(&runner, &first).await));
    marker(&harness, &first, false);
    roster(&subject, &[KEY, LIVE]).await;

    let bound = refusal(&runner, "bound-before-gap", Some(FIRST), KEY).await;
    let run_only = refusal(&runner, "run-only-before-gap", None, KEY).await;
    assert_eq!(bound["bound"], true, "{bound}");
    assert_eq!(run_only["bound"], false, "{run_only}");
    for report in [&bound, &run_only] {
        assert_eq!(effect_names(report), ["credential_refused"], "{report}");
    }
    assert_eq!(billing_reports(&harness), (true, true));
    let before = block(&harness, &first).unwrap();
    assert_eq!(before.observed_at_ms, later as i64);

    // The later reservation already exists when the earlier one finishes. Only
    // delivery of the later start is delayed, not the admission itself.
    reserve_later(&subject, &runner).await;
    finish(&runner, FIRST, RUN).await;
    assert_eq!(admission(&harness, FIRST).unwrap().state, "finished");
    assert_eq!(admission(&harness, KEEP).unwrap().state, "reserved");
    assert!(!has_started(&harness));
    assert_eq!(billing_reports(&harness), (false, false));
    announce(&runner, KEEP).await;
    assert!(has_started(&harness));
    assert_eq!(admission(&harness, KEEP).unwrap().state, "started");
    let (reopened, restarted) = reopen(&harness, &[KEY, LIVE]).await;
    for branch in [&harness, &reopened.harness()] {
        marker(branch, &first, false);
        assert_eq!(block(branch, &first), Some(before.clone()));
    }

    let _clock = crate::InjectedClock::set(later + 1_000);
    let mut outcomes = Vec::new();
    for (branch, route) in [(harness, runner), (reopened.harness(), restarted)] {
        let indexed = billing_reports(&branch);
        let bound = effect_names(&refusal(&route, "bound-after-gap", Some(FIRST), KEY).await);
        let run_only = effect_names(&refusal(&route, "run-only-after-gap", None, KEY).await);
        outcomes.push((
            indexed,
            bound,
            run_only,
            block(&branch, &first).unwrap().observed_at_ms,
        ));
    }
    assert_eq!(
        outcomes[0], outcomes[1],
        "live and reopened billing outcomes differ"
    );
}

#[tokio::test]
async fn trusted_sign_out_should_match_reopen_after_the_last_started_step_closes() {
    let _clock = crate::InjectedClock::set(START);
    let (subject, runner) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    roster(&subject, &[KEY]).await;
    let mut first = start(&runner, FIRST, RUN, KEY, false).await;
    first["exhausted"]["limit_window"] = json!("signed_out");
    let reply = answer(runner.call("route.account_for", &first).await);
    assert_eq!(reply["kind"], "hold", "{reply}");
    assert_eq!(block(&harness, &first).unwrap().code, "signed_out");
    assert_eq!(signed_out(&harness), [KEY.to_owned()].into());
    assert!(!crate::account_writer::clear_blocks_for_login(
        harness.store(),
        KEY,
        &[],
        START as i64,
    )
    .unwrap()
    .is_empty());

    roster(&subject, &[LIVE]).await;
    let keep = reserve_later(&subject, &runner).await;
    finish(&runner, FIRST, RUN).await;
    assert_eq!(admission(&harness, FIRST).unwrap().state, "finished");
    assert_eq!(admission(&harness, KEEP).unwrap().state, "reserved");
    assert!(!has_started(&harness));
    assert!(signed_out(&harness).is_empty());
    assert_eq!(signed_out_rows(&harness), 1);
    announce(&runner, KEEP).await;
    assert!(has_started(&harness));
    let (reopened, restarted) = reopen(&harness, &[KEY, LIVE]).await;
    roster(&subject, &[KEY, LIVE]).await;

    let mut outcomes = Vec::new();
    for (branch, route) in [(harness, runner), (reopened.harness(), restarted)] {
        assert!(block(&branch, &first).is_none());
        let indexed = signed_out(&branch);
        let reply = answer(ask(&route, &keep).await);
        outcomes.push((
            indexed,
            reply["kind"].clone(),
            reply["credential_id"].clone(),
        ));
    }
    assert_eq!(
        outcomes[0], outcomes[1],
        "live and reopened sign-out outcomes differ"
    );
}

fn question(admitted: &Value, id: &str, key: &str) -> Value {
    assert_eq!(admitted["account"]["credential_id"], key, "{admitted}");
    json!({"mode":"continue", "admission_id":id, "run_id":RUN, "conversation_key":id,
        "previous_decision_id":admitted["reason"]["decision_id"],
        "selection_id":"fixture-pre-start-exhaustion",
        "exhausted":{"credential_id":key,"account":key,"limit_window":BILLING_EXHAUSTED,
            "observed_at_ms":crate::now_ms()}})
}

async fn announce(runner: &Route, id: &str) {
    observation(
        runner,
        json!({"kind":"admission_started", "event_id":format!("fixture-delayed-start-{id}"),
            "admission_id":id,"run_id":RUN}),
        "admission_started",
    )
    .await;
}

#[tokio::test]
async fn bound_billing_report_before_start_should_match_reopen_after_start() {
    let _clock = crate::InjectedClock::set(START);
    let (subject, runner) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    roster(&subject, &[KEY]).await;
    let admitted = answer(runner.call("route.account_for", &request(FIRST)).await);
    let mut question = question(&admitted, FIRST, KEY);
    let reserved = admission(&harness, FIRST).unwrap();
    assert_eq!(reserved.state, "reserved");
    assert!(reserved.run_id.is_none());

    let report = refusal(&runner, "fixture-refusal-before-start", Some(FIRST), KEY).await;
    assert_eq!(report["bound"], true, "{report}");
    assert_eq!(effect_names(&report), ["credential_refused"], "{report}");
    assert_eq!(billing_reports(&harness), (false, false));
    assert_eq!(
        block(&harness, &question).unwrap().observed_at_ms,
        START as i64
    );

    let later = START + 1_000;
    let _clock = crate::InjectedClock::set(later);
    announce(&runner, FIRST).await;
    let started = admission(&harness, FIRST).unwrap();
    assert_eq!(started.state, "started");
    assert_eq!(started.run_id.as_deref(), Some(RUN));
    let (reopened, restarted) = reopen(&harness, &[KEY]).await;
    question["exhausted"]["observed_at_ms"] = json!(later);
    let mut outcomes = Vec::new();
    for (branch, route) in [(harness, runner), (reopened.harness(), restarted)] {
        let indexed = billing_reports(&branch).0;
        let reply = answer(ask(&route, &question).await);
        assert_eq!(reply["kind"], "hold", "{reply}");
        let saved = saved_question(&branch, &question).unwrap();
        outcomes.push((
            indexed,
            saved["routing_billing"]["block_written"].as_bool().unwrap(),
            block(&branch, &question).unwrap().observed_at_ms,
        ));
    }
    assert_eq!(
        outcomes[0], outcomes[1],
        "live and reopened pre-start billing outcomes differ"
    );
}

#[tokio::test]
async fn pre_start_unbound_billing_and_rejected_sign_out_do_not_become_run_evidence() {
    let _clock = crate::InjectedClock::set(START);
    let (subject, runner) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    roster(&subject, &[KEY]).await;
    let admitted = answer(runner.call("route.account_for", &request(FIRST)).await);
    let mut question = question(&admitted, FIRST, KEY);
    question["exhausted"]["limit_window"] = json!("signed_out");
    let rejected = answer(runner.call("route.account_for", &question).await);
    assert_eq!(rejected["kind"], "refuse", "{rejected}");
    assert_eq!(rejected["routing_code"], "unknown_decision", "{rejected}");
    assert_eq!(signed_out_rows(&harness), 0);
    assert!(block(&harness, &question).is_none());

    let early = refusal(&runner, "fixture-unbound-before-start", None, KEY).await;
    assert_eq!(early["bound"], false, "{early}");
    assert_eq!(effect_names(&early), ["credential_refused"], "{early}");
    let unknown = refusal(&runner, "fixture-unknown-admission", Some(KEEP), KEY).await;
    assert_eq!(unknown["bound"], false, "{unknown}");
    assert_eq!(effect_names(&unknown), ["credential_refused"], "{unknown}");
    announce(&runner, FIRST).await;
    let later = START + 1_000;
    let _clock = crate::InjectedClock::set(later);
    credit(KEY, later, later + DAY, 20);
    question["selection_id"] = json!("fixture-marker-after-unbound-report");
    question["exhausted"]["limit_window"] = json!(BILLING_EXHAUSTED);
    pool_hold(answer(ask(&runner, &question).await));
    marker(&harness, &question, false);

    roster(&subject, &[LIVE]).await;
    reserve_later(&subject, &runner).await;
    announce(&runner, KEEP).await;
    assert!(has_started(&harness));

    let (reopened, _) = reopen(&harness, &[KEY, LIVE]).await;
    for branch in [&harness, &reopened.harness()] {
        assert_eq!(billing_reports(branch), (false, false));
        assert!(!evidence(branch)
            .run_evidence
            .has_billing_refusal(&principal(), RUN, KEEP, KEY));
        assert!(signed_out(branch).is_empty());
        assert_eq!(signed_out_rows(branch), 0);
    }
}

#[tokio::test]
async fn finishing_a_moved_run_releases_its_live_reservation_chain_and_observation_evidence() {
    let _clock = crate::InjectedClock::set(START);
    let (subject, runner) = setup_billing(true, false, true).await;
    let harness = subject.harness();
    roster(&subject, &[KEY]).await;
    let mut first = start(&runner, FIRST, RUN, KEY, false).await;
    first["exhausted"]["limit_window"] = json!("signed_out");
    roster(&subject, &[KEY, LIVE]).await;
    let offer = answer(runner.call("route.account_for", &first).await);
    offered(&offer, LIVE);
    observation(
        &runner,
        json!({"kind":"admission_started", "event_id":"fixture-start-moved-step",
            "admission_id":FIRST,"run_id":RUN,"served_account_id":LIVE,"credential_id":LIVE}),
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
    assert_eq!(admission(&harness, &reservation).unwrap().state, "started");
    let original_key = (principal().into(), FIRST.to_owned());
    let reservation_key = (principal().into(), reservation.clone());

    let later = START + 1_000;
    let _clock = crate::InjectedClock::set(later);
    credit(LIVE, later, later + DAY, 20);
    let mut moved = first.clone();
    moved["selection_id"] = json!("fixture-moved-billing");
    moved["previous_decision_id"] = offer["decision_id"].clone();
    moved["exhausted"]["limit_window"] = json!(BILLING_EXHAUSTED);
    moved["exhausted"]["credential_id"] = json!(LIVE);
    moved["exhausted"]["account"] = json!(LIVE);
    pool_hold(answer(ask(&runner, &moved).await));
    marker(&harness, &moved, false);
    let report = refusal(&runner, "fixture-moved-run-only", None, LIVE).await;
    assert_eq!(effect_names(&report), ["credential_refused"], "{report}");
    {
        let before = evidence(&harness);
        assert!(before.admissions.open.contains_key(&reservation_key));
        assert!(before.admissions.chains.contains_key(&original_key));
        assert!(before
            .run_evidence
            .has_run_only_billing_refusal(&principal(), RUN, LIVE));
    }
    assert_eq!(signed_out(&harness), [KEY.to_owned()].into());

    finish(&runner, FIRST, RUN).await;
    assert_eq!(admission(&harness, FIRST).unwrap().state, "finished");
    assert_eq!(admission(&harness, &reservation).unwrap().state, "finished");
    assert!(!has_started(&harness));
    let (reopened, _) = reopen(&harness, &[KEY, LIVE]).await;
    for branch in [&harness, &reopened.harness()] {
        let after = evidence(branch);
        assert!(!after.admissions.open.contains_key(&original_key));
        assert!(!after.admissions.open.contains_key(&reservation_key));
        assert!(!after.admissions.chains.contains_key(&original_key));
        assert!(!after
            .run_evidence
            .has_run_only_billing_refusal(&principal(), RUN, LIVE));
        assert!(signed_out(branch).is_empty());
        marker(branch, &moved, false);
    }
}
