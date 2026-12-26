use super::*;

const BACKOFF_AT: u64 = 1_794_961_270_112;
const RETRY_AT: u64 = 1_794_961_290_112;
const PROBE_AT: u64 = 1_794_961_292_240;
const START_AT: u64 = 1_794_961_292_299;
const FINISH_AT: u64 = 1_794_961_295_341;
const HOUR: u64 = 3_600_000;
const KEY: &str = "apikey:google";
const FIRST: &str = "aa568941-reproduction/1";
const PROBE: &str = "83a3362e-reproduction/1";
const MODEL: &str = "gemini-4-hydrogen";

fn google() -> Arc<Harness> {
    let mut declaration = engine(MODEL, false);
    declaration["provider"] = json!("google");
    let harness = setup(vec![declaration]);
    let mut fact = crate::tests::fact("google", MODEL);
    fact.auth_methods = Some(vec!["apikey".into()]);
    let facts = [fact];
    harness.install_facts(&facts);
    super::super::account_classes_tests::catalog_fact(&harness, &facts[0]);
    let mut credential = key(KEY);
    credential.provider_ids = vec!["google".into()];
    credential.serves = vec!["google".into()];
    let mut credentials = media_credentials(vec![credential]);
    credentials.refresh_serving_methods(&Default::default(), &facts, BACKOFF_AT as i64, &[]);
    credentials.publish_billing_catalog(
        crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&facts),
    );
    credentials.publish_plan_prices(&json!({"prices":[]}));
    harness.set_credentials(credentials);
    harness
}

async fn admit(route: &Route, id: &str, decision: Option<&Value>) -> (FrameType, Value) {
    let mut params = json!({
        "caller":{"runner":"colliculus"}, "provider":"google", "model":MODEL,
        "admission_id":id, "conversation_key":id, "hold_wait_max_s":0
    });
    if let Some(decision) = decision {
        params["decision_id"] = decision.clone();
    }
    route.call("route.account_for", &params).await
}

async fn observe(route: &Route, id: &str, kind: &str, at: u64, extra: Value) -> Value {
    let mut params = json!({"admission_id":id,"caller":{"runner":"colliculus"},
        "event_id":format!("{id}/{kind}/{at}"),"kind":kind,"observed_at_ms":at});
    params
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    let (frame, reply) = route.call("route.account_observe", &params).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    let reply = &reply["result"]["observation"];
    assert_eq!(reply["bound"], true, "{reply}");
    reply.clone()
}

fn origin(harness: &Harness) -> striatum_store::FenceRecheck {
    harness
        .store()
        .fence_rechecks()
        .unwrap()
        .into_iter()
        .find(|origin| origin.kind == "non_quota_route")
        .unwrap()
}

fn admission_row(harness: &Harness, id: &str) -> striatum_store::AccountAdmissionRow {
    harness
        .store()
        .account_read(|tx| tx.admission("reserved:colliculus", id))
        .unwrap()
        .unwrap()
}

async fn backoff(route: &Route, id: &str, at: u64, retry_at: u64) {
    let reply = observe(
        route,
        id,
        "account_limit_exhausted",
        at,
        json!({"retry_at_ms":retry_at, "limit_window":"credit"}),
    )
    .await;
    assert_eq!(reply["effects"][0]["effect"], "fence", "{reply}");
}

async fn claim(route: &Route, harness: &Harness) -> striatum_store::FenceRecheck {
    let first = admit(route, FIRST, None).await;
    assert_eq!(first.0, FrameType::Response, "{}", first.1);
    assert_eq!(first.1["result"]["account"]["credential_id"], KEY);
    backoff(route, FIRST, BACKOFF_AT, RETRY_AT).await;
    let _clock = crate::InjectedClock::set(PROBE_AT);
    assert_probe(admit(route, PROBE, None).await);
    let block = origin(harness);
    assert_eq!(block.last_claimed_at, Some(PROBE_AT as i64));
    assert_eq!(block.next_recheck_at, (PROBE_AT + HOUR) as i64);
    block
}

fn assert_probe((frame, reply): (FrameType, Value)) {
    assert_eq!(frame, FrameType::Response, "{reply}");
    assert_eq!(
        reply["result"]["reason"]["code"], "credential_fence_probe",
        "{reply}"
    );
}

async fn finish(route: &Route, at: u64) -> Value {
    observe(route, PROBE, "run_finished", at, json!({})).await
}

#[tokio::test]
async fn colliculus_bare_finish_hands_back_one_recovery_slot() {
    let _clock = crate::InjectedClock::set(BACKOFF_AT);
    let harness = google();
    let route = harness.bind(reserved("colliculus"), None).await;
    let original = claim(&route, &harness).await;
    {
        let _clock = crate::InjectedClock::set(START_AT);
        observe(&route, PROBE, "admission_started", START_AT, json!({})).await;
    }
    let _clock = crate::InjectedClock::set(FINISH_AT);
    let answer = finish(&route, FINISH_AT).await;
    assert_eq!(answer["effects"][0]["effect"], "admission_finished");
    assert_eq!(answer["effects"][1]["effect"], "lease_ended");
    let row = admission_row(&harness, PROBE);
    assert_eq!(row.state, "finished");
    assert_eq!(row.run_id, None);
    assert_eq!(row.finished_at, Some(FINISH_AT as i64));
    assert_probe(admit(&route, "next-test", None).await);
    let next = origin(&harness);
    assert_eq!(next.evidence, original.evidence);
    assert_eq!(next.last_claimed_at, Some(FINISH_AT as i64));
    assert_eq!(next.next_recheck_at, (FINISH_AT + HOUR) as i64);

    let duplicate = finish(&route, FINISH_AT).await;
    assert_eq!(duplicate["duplicate"], true);
    assert_eq!(duplicate["id"], answer["id"]);
    assert_refused(admit(&route, "second-next-test", None).await);
    let after_replay = origin(&harness);
    assert_eq!(after_replay.evidence, next.evidence);
    assert_eq!(after_replay.last_claimed_at, next.last_claimed_at);
    assert_eq!(after_replay.next_recheck_at, next.next_recheck_at);
}

fn assert_refused((frame, reply): (FrameType, Value)) {
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "account_pool_exhausted", "{reply}");
}

#[tokio::test]
async fn colliculus_old_finish_leaves_newer_claim_held() {
    let _clock = crate::InjectedClock::set(BACKOFF_AT);
    let harness = google();
    let route = harness.bind(reserved("colliculus"), None).await;
    let original = claim(&route, &harness).await;
    {
        let _clock = crate::InjectedClock::set(START_AT);
        observe(
            &route,
            PROBE,
            "admission_started",
            START_AT,
            json!({"run_id":"old-run"}),
        )
        .await;
    }
    let at = PROBE_AT + HOUR;
    let _clock = crate::InjectedClock::set(at);
    assert_probe(admit(&route, "newer-test", None).await);
    let held = origin(&harness);
    assert_eq!(held.last_claimed_at, Some(at as i64));
    assert_eq!(held.evidence, original.evidence);
    finish(&route, at).await;
    assert_refused(admit(&route, "third-test", None).await);
    assert_eq!(origin(&harness).next_recheck_at, held.next_recheck_at);

    observe(&route, "newer-test", "run_finished", at, json!({})).await;
    assert_probe(admit(&route, "after-newer-finish", None).await);
}

#[tokio::test]
async fn colliculus_finish_does_not_release_newer_backoff() {
    let _clock = crate::InjectedClock::set(BACKOFF_AT);
    let harness = google();
    let route = harness.bind(reserved("colliculus"), None).await;
    let original = claim(&route, &harness).await;
    let newer_at = START_AT + 500;
    let retry_at = FINISH_AT + 20_000;
    {
        let _clock = crate::InjectedClock::set(newer_at);
        backoff(&route, PROBE, newer_at, retry_at).await;
    }
    let _clock = crate::InjectedClock::set(FINISH_AT);
    finish(&route, FINISH_AT).await;
    assert_refused(admit(&route, "too-early", None).await);
    let block = origin(&harness);
    assert_ne!(block.evidence, original.evidence);
    assert_eq!(block.evidence_at, newer_at as i64);
    assert_eq!(block.next_recheck_at, retry_at as i64);

    let _clock = crate::InjectedClock::set(retry_at);
    assert_probe(admit(&route, "new-evidence-test", None).await);
    observe(
        &route,
        "new-evidence-test",
        "run_finished",
        retry_at,
        json!({}),
    )
    .await;
    assert_probe(admit(&route, "after-new-evidence-finish", None).await);
    assert_eq!(origin(&harness).evidence, block.evidence);
}

#[tokio::test]
async fn colliculus_decision_probe_heals_on_success_report_after_finish() {
    let _clock = crate::InjectedClock::set(BACKOFF_AT);
    let harness = google();
    let route = harness.bind(reserved("colliculus"), None).await;
    let first = admit(&route, FIRST, None).await;
    assert_eq!(first.0, FrameType::Response, "{}", first.1);
    backoff(&route, FIRST, BACKOFF_AT, RETRY_AT).await;
    let decision = {
        let _clock = crate::InjectedClock::set(PROBE_AT);
        let decision = selected(&route, &request()).await["decision_id"].clone();
        assert_probe(admit(&route, PROBE, Some(&decision)).await);
        let scope = harness
            .store()
            .account_read(|tx| {
                tx.size_admission_for_model_decision(
                    decision.as_str().unwrap(),
                    "google",
                    KEY,
                    MODEL,
                )
            })
            .unwrap();
        assert_eq!(
            scope.map(|(_, committed_at)| committed_at),
            Some(PROBE_AT as i64)
        );
        decision
    };
    let held = origin(&harness);
    {
        let _clock = crate::InjectedClock::set(START_AT);
        observe(
            &route,
            PROBE,
            "admission_started",
            START_AT,
            json!({"run_id":"reported-run"}),
        )
        .await;
    }
    let _clock = crate::InjectedClock::set(FINISH_AT);
    finish(&route, FINISH_AT).await;
    assert_eq!(admission_row(&harness, PROBE).state, "finished");
    assert_refused(admit(&route, "while-waiting-for-report", None).await);
    assert_eq!(origin(&harness).next_recheck_at, held.next_recheck_at);

    let (frame, reply) = route
        .call(
            "route.report",
            &json!({
                "decision_id":decision, "outcome":"completed", "credential_id":KEY,
                "attempt_outcome":{"status":"served"}, "usage":{"run_id":"reported-run"}
            }),
        )
        .await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    assert_eq!(reply["result"]["outcome"], "completed", "{reply}");
    assert_no_backoff(&harness);
    assert_ordinary(admit(&route, "after-success-report", None).await);
}

fn assert_no_backoff(harness: &Harness) {
    assert!(harness
        .store()
        .fence_rechecks()
        .unwrap()
        .iter()
        .all(|origin| origin.kind != "non_quota_route"));
}

fn assert_ordinary((frame, reply): (FrameType, Value)) {
    assert_eq!(frame, FrameType::Response, "{reply}");
    assert_eq!(reply["result"]["account"]["credential_id"], KEY, "{reply}");
    assert_ne!(
        reply["result"]["reason"]["code"], "credential_fence_probe",
        "{reply}"
    );
}

#[tokio::test]
async fn colliculus_typed_served_attempt_heals_before_finish() {
    let _clock = crate::InjectedClock::set(BACKOFF_AT);
    let harness = google();
    let route = harness.bind(reserved("colliculus"), None).await;
    claim(&route, &harness).await;
    let _clock = crate::InjectedClock::set(FINISH_AT);
    let (frame, reply) = route
        .call(
            "route.account_observe",
            &json!({
                "kind":"attempt", "attempt_outcome":{"status":"served"}, "admission_id":PROBE,
                "served_account_id":KEY, "credential_id":KEY, "caller":{"runner":"colliculus"},
                "event_id":format!("{PROBE}/attempt/{FINISH_AT}")
            }),
        )
        .await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    assert_eq!(
        reply["result"]["observation"]["effects"][0]["effect"], "block_cleared",
        "{reply}"
    );
    finish(&route, FINISH_AT).await;
    assert_no_backoff(&harness);
    assert_ordinary(admit(&route, "after-served-attempt", None).await);
}

#[tokio::test]
async fn colliculus_started_without_run_id_is_not_an_expired_reservation() {
    let _clock = crate::InjectedClock::set(BACKOFF_AT);
    let harness = google();
    let route = harness.bind(reserved("colliculus"), None).await;
    let held = claim(&route, &harness).await;
    {
        let _clock = crate::InjectedClock::set(START_AT);
        let started = observe(&route, PROBE, "admission_started", START_AT, json!({})).await;
        assert_eq!(
            started["effects"][0]["effect"], "admission_started",
            "{started}"
        );
    }
    let row = admission_row(&harness, PROBE);
    assert_eq!(row.state, "started");
    assert_eq!(row.run_id, None);
    assert_eq!(row.started_at, Some(START_AT as i64));
    assert_eq!(row.last_observed_at, row.started_at);
    assert!(!row.started_late);

    let _clock = crate::InjectedClock::set(row.admission_valid_until as u64 + 1);
    let inflight = &crate::account_state::snapshot(harness.store())
        .unwrap()
        .inflight;
    let count = |at| {
        inflight.count(
            "google",
            KEY,
            crate::account_state::InflightScope::Account,
            at,
        )
    };
    let started_deadline = START_AT as i64 + 30 * 60_000;
    assert_eq!(count(row.admission_valid_until), 1);
    assert_eq!(count(started_deadline - 1), 1);
    assert_eq!(count(started_deadline), 0);
    assert_refused(admit(&route, "after-reservation-deadline", None).await);
    assert_eq!(admission_row(&harness, PROBE).state, "started");
    assert_eq!(origin(&harness).next_recheck_at, held.next_recheck_at);
}

#[tokio::test]
async fn colliculus_later_start_does_not_name_an_anonymously_started_run() {
    for finish_first in [false, true] {
        let _clock = crate::InjectedClock::set(BACKOFF_AT);
        let harness = google();
        let route = harness.bind(reserved("colliculus"), None).await;
        claim(&route, &harness).await;
        let first_start = if finish_first {
            let _clock = crate::InjectedClock::set(FINISH_AT);
            finish(&route, FINISH_AT).await;
            FINISH_AT + 1
        } else {
            START_AT
        };
        for (at, extra) in [
            (first_start, json!({})),
            (first_start + 1, json!({"run_id":"later-run"})),
            (first_start + 2, json!({})),
        ] {
            let _clock = crate::InjectedClock::set(at);
            observe(&route, PROBE, "admission_started", at, extra).await;
        }
        let row = admission_row(&harness, PROBE);
        assert_eq!(row.state, if finish_first { "finished" } else { "started" });
        assert_eq!(row.run_id, None);
        assert_eq!(row.started_at, Some(first_start as i64));
        assert_eq!(row.last_observed_at, row.started_at);
    }
}

/// Another job's rate limit pauses the only key while a call runs on it. The
/// call must keep its permission; a new job must wait.
#[tokio::test]
async fn a_running_call_renews_while_its_only_key_is_paused() {
    let _clock = crate::InjectedClock::set(BACKOFF_AT);
    let harness = google();
    let route = harness.bind(reserved("colliculus"), None).await;
    let (frame, call) = admit(&route, "call", None).await;
    assert_eq!(frame, FrameType::Response, "{call}");
    observe(&route, "call", "admission_started", BACKOFF_AT, json!({})).await;
    assert_eq!(admit(&route, "job", None).await.0, FrameType::Response);
    backoff(&route, "job", BACKOFF_AT, RETRY_AT).await;
    let (frame, refused) = admit(&route, "next-job", None).await;
    assert_eq!(frame, FrameType::Error, "{refused}");

    let pin = &call["result"]["pin"];
    let renewal = json!({"caller":{"runner":"colliculus"}, "provider":"google", "model":MODEL,
        "admission_id":"call/renew/1", "conversation_key":"call", "mode":"renew",
        "expected_pin":{"id":pin["id"], "generation":pin["generation"]}, "hold_wait_max_s":0});
    let (frame, renewed) = route.call("route.account_for", &renewal).await;
    assert_eq!(frame, FrameType::Response, "{renewed}");
    assert_eq!(renewed["result"]["account"], call["result"]["account"]);
    assert_eq!(renewed["result"]["pin"]["generation"], pin["generation"]);
}

const MINUTE: u64 = 60_000;

fn renewal(call: &Value, id: &str) -> Value {
    let pin = &call["result"]["pin"];
    json!({"caller":{"runner":"colliculus"}, "provider":"google", "model":MODEL,
        "admission_id":id, "conversation_key":"call", "mode":"renew",
        "expected_pin":{"id":pin["id"], "generation":pin["generation"]}, "hold_wait_max_s":0})
}

async fn assert_renewed(route: &Route, call: &Value, id: &str) {
    let (frame, renewed) = route.call("route.account_for", &renewal(call, id)).await;
    assert_eq!(frame, FrameType::Response, "{id}: {renewed}");
    assert_eq!(renewed["result"]["account"], call["result"]["account"]);
    assert_eq!(renewed["result"]["pin"]["id"], call["result"]["pin"]["id"]);
    assert_eq!(
        renewed["result"]["pin"]["generation"],
        call["result"]["pin"]["generation"]
    );
}

/// Voice and Media renews a call every minute and reports nothing in between.
/// Its newer versions don't even report the start.
#[tokio::test]
async fn a_long_call_keeps_its_key_until_it_ends() {
    for reports_start in [false, true] {
        let _clock = crate::InjectedClock::set(BACKOFF_AT);
        let harness = google();
        let route = harness.bind(reserved("colliculus"), None).await;
        let (frame, call) = admit(&route, "call", None).await;
        assert_eq!(frame, FrameType::Response, "{call}");
        if reports_start {
            observe(&route, "call", "admission_started", BACKOFF_AT, json!({})).await;
        }
        for minute in 1..=40 {
            let at = BACKOFF_AT + minute * MINUTE + 1_000;
            let _clock = crate::InjectedClock::set(at);
            if minute == 15 {
                assert_eq!(admit(&route, "job", None).await.0, FrameType::Response);
                backoff(&route, "job", at, at + HOUR).await;
            }
            assert_renewed(&route, &call, &format!("call/renew/{minute}")).await;
        }
        let row = admission_row(&harness, "call");
        assert_eq!(row.started_at.is_some(), reports_start);

        let end = BACKOFF_AT + 41 * MINUTE;
        let _clock = crate::InjectedClock::set(end);
        observe(&route, "call", "run_finished", end, json!({})).await;
        assert_refused(
            route
                .call("route.account_for", &renewal(&call, "call/renew/41"))
                .await,
        );
    }
}

/// A call without any sign of life for half an hour isn't known to run. It
/// still goes on while nothing is wrong with its key.
#[tokio::test]
async fn a_silent_call_goes_on_only_with_a_key_that_new_work_could_use() {
    for (reports_start, silence, paused, renewed) in [
        (false, 30 * MINUTE - 1, true, true),
        (false, 30 * MINUTE, true, false),
        (false, 31 * MINUTE, false, true),
        (true, 30 * MINUTE - 1, true, true),
        (true, 30 * MINUTE, true, false),
        (true, 3 * 60 * MINUTE, false, true),
    ] {
        let _clock = crate::InjectedClock::set(BACKOFF_AT);
        let harness = google();
        let route = harness.bind(reserved("colliculus"), None).await;
        let (_, call) = admit(&route, "call", None).await;
        if reports_start {
            observe(&route, "call", "admission_started", BACKOFF_AT, json!({})).await;
        }
        assert_eq!(admit(&route, "job", None).await.0, FrameType::Response);
        if paused {
            backoff(&route, "job", BACKOFF_AT, BACKOFF_AT + HOUR).await;
        }
        let _clock = crate::InjectedClock::set(BACKOFF_AT + silence);
        if renewed {
            assert_renewed(&route, &call, "call/renew/1").await;
            // The grant is a sign of life itself.
            let _clock = crate::InjectedClock::set(BACKOFF_AT + silence + 1_000);
            if !paused {
                assert_eq!(
                    admit(&route, "other-job", None).await.0,
                    FrameType::Response
                );
                let at = BACKOFF_AT + silence + 1_000;
                backoff(&route, "other-job", at, at + HOUR).await;
            }
            assert_renewed(&route, &call, "call/renew/2").await;
        } else {
            assert_refused(
                route
                    .call("route.account_for", &renewal(&call, "call/renew/1"))
                    .await,
            );
        }
    }
}

/// A call was granted while the clock ran two hours ahead, and nothing was
/// heard of it since. Its times are no sign of life after the correction, or it
/// would count as running until the clock got there again. A grant after the
/// correction is one.
#[tokio::test]
async fn a_silent_call_from_a_clock_that_ran_ahead_is_over_after_the_correction() {
    for reports_start in [false, true] {
        for granted_since in [false, true] {
            let _clock = crate::InjectedClock::set(BACKOFF_AT);
            let harness = google();
            let route = harness.bind(reserved("colliculus"), None).await;
            let call = {
                let ahead = BACKOFF_AT + 2 * HOUR;
                let _ahead = crate::InjectedClock::set(ahead);
                let (frame, call) = admit(&route, "call", None).await;
                assert_eq!(frame, FrameType::Response, "{call}");
                if reports_start {
                    observe(&route, "call", "admission_started", ahead, json!({})).await;
                }
                call
            };
            assert_eq!(admit(&route, "job", None).await.0, FrameType::Response);
            if granted_since {
                assert_renewed(&route, &call, "call/renew/1").await;
            }
            let paused = BACKOFF_AT + MINUTE;
            {
                let _paused = crate::InjectedClock::set(paused);
                backoff(&route, "job", paused, paused + HOUR).await;
            }
            if granted_since {
                let _soon = crate::InjectedClock::set(BACKOFF_AT + 20 * MINUTE);
                assert_renewed(&route, &call, "call/renew/2").await;
            }
            // More than half an hour after everything that counts.
            let _later = crate::InjectedClock::set(BACKOFF_AT + 55 * MINUTE);
            assert_refused(
                route
                    .call("route.account_for", &renewal(&call, "call/renew/3"))
                    .await,
            );
        }
    }
}

/// A choice doesn't name an engine whose only key the admission would refuse.
#[tokio::test]
async fn an_engine_behind_a_spending_limit_is_chosen_again_when_its_test_is_due() {
    let _clock = crate::InjectedClock::set(BACKOFF_AT);
    let harness = google();
    let route = harness.bind(reserved("colliculus"), None).await;
    selected(&route, &request()).await;
    assert_eq!(admit(&route, FIRST, None).await.0, FrameType::Response);
    backoff(&route, FIRST, BACKOFF_AT, RETRY_AT).await;
    let (frame, reply) = route.call("route.select", &request()).await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "no_route", "{reply}");
    let _due = crate::InjectedClock::set(PROBE_AT);
    let decision = selected(&route, &request()).await["decision_id"].clone();
    assert_probe(admit(&route, PROBE, Some(&decision)).await);
}
