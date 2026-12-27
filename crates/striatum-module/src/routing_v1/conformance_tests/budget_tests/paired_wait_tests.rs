use super::account_change_tests::{key_refused, under_pin};
use super::wait_answer_tests::{assert_wait, capable, opted_in, tracked};
use super::*;

fn surface(params: &mut Value, caller_bearing: bool) {
    if caller_bearing {
        params["caller"] = json!({"runner":fixture::RUNNER_ONE});
    }
}

async fn start(runner: &Route, caller_bearing: bool) -> Value {
    let mut admit = request("fixture-run");
    surface(&mut admit, caller_bearing);
    let (ty, answer) = runner.call("route.account_for", &admit).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["budget_hold"]["hold_id"], HOLD, "{answer}");
    let mut observation = json!({"kind":"admission_started", "event_id":"fixture-started",
        "admission_id":"fixture-run", "run_id":"fixture-run"});
    surface(&mut observation, caller_bearing);
    let (ty, started) = runner.call("route.account_observe", &observation).await;
    assert_eq!(ty, FrameType::Response, "{started}");
    answer["result"].clone()
}

fn fork(id: &str, caller_bearing: bool) -> Value {
    let mut fork = request(id);
    fork["fork_of"] = json!({"admission_id":"fixture-run"});
    fork["hold_wait_max_s"] = json!(0);
    surface(&mut fork, caller_bearing);
    fork
}

fn set_running(subject: &KitSubject, owner: &Provider, running: bool) {
    let mut modules = capable();
    if !running {
        modules[0]["state"] = json!("stopped");
    }
    tracked(subject).observe_catalog(&modules, Some(true), &owner.consumer);
}

fn evidence(harness: &Harness) -> [i64; 3] {
    harness
        .store()
        .with_reader_for_test(|conn| {
            conn.query_row(
                "SELECT (SELECT count(*) FROM account_observation),
                        (SELECT count(*) FROM block),
                        (SELECT count(*) FROM account_pin)",
                [],
                |row| Ok([row.get(0)?, row.get(1)?, row.get(2)?]),
            )
        })
        .unwrap()
}

#[tokio::test]
async fn live_paid_work_waits_and_retries_on_both_account_surfaces() {
    for mode in ["continue", "renew", "reassign"] {
        for caller_bearing in [false, true] {
            let (subject, _) = setup(true, false).await;
            let runner = opted_in(&subject, false).await;
            let owner = Provider::script_tracking_bindings(
                &subject.harness(),
                capable(),
                vec![Reply::Now(allow()), Reply::Now(allow())],
            )
            .await;
            let first = start(&runner, caller_bearing).await;
            let params = if mode == "continue" {
                json!({"mode":"continue", "admission_id":"fixture-run", "run_id":"fixture-run",
                    "conversation_key":"fixture-run", "previous_decision_id":first["reason"]["decision_id"],
                    "selection_id":"fixture-move", "exhausted":{"credential_id":first["account"]["credential_id"],
                        "account":first["account"]["account_id"], "limit_window":"signed_out",
                        "observed_at_ms":crate::now_ms()}})
            } else {
                if mode == "reassign" {
                    key_refused(&runner, &first).await;
                }
                let mut params = under_pin("fixture-followup", mode, &first);
                surface(&mut params, caller_bearing);
                params
            };
            let harness = subject.harness();
            let before = (
                spend_kit_tests::effects(&harness).unwrap(),
                evidence(&harness),
            );
            set_running(&subject, &owner, false);
            assert_wait(runner.call("route.account_for", &params).await);
            assert_eq!(owner.calls.lock().unwrap().len(), 1);
            assert_eq!(
                (
                    spend_kit_tests::effects(&harness).unwrap(),
                    evidence(&harness)
                ),
                before
            );

            set_running(&subject, &owner, true);
            let (ty, answer) = runner.call("route.account_for", &params).await;
            assert_eq!(
                ty,
                FrameType::Response,
                "{mode}, caller={caller_bearing}: {answer}"
            );
            let after = spend_kit_tests::effects(&harness).unwrap();
            if mode == "continue" {
                assert_eq!(
                    after.continuation_answers,
                    before.0.continuation_answers + 1
                );
            } else {
                assert!(after.placements > before.0.placements);
                if !caller_bearing {
                    assert_eq!(after.admission_answers, before.0.admission_answers + 1);
                }
            }
            let calls = owner.calls.lock().unwrap();
            assert_eq!(calls.len(), 2, "{mode}: {calls:?}");
            if mode == "continue" {
                assert_eq!(answer["result"]["kind"], "offer", "{answer}");
            } else if mode == "renew" {
                assert_eq!(calls[1]["params"]["request_id"], "fixture-run");
                assert_eq!(answer["result"]["account"], first["account"]);
            } else {
                assert_ne!(
                    answer["result"]["account"]["credential_id"],
                    first["account"]["credential_id"]
                );
            }
            if mode != "renew" {
                assert_eq!(calls[1]["params"]["hold_id"], HOLD);
            }
        }
    }
}

#[tokio::test]
async fn concurrent_forks_use_their_own_binding_on_both_account_surfaces() {
    for caller_bearing in [false, true] {
        let (subject, legacy) = setup(true, true).await;
        let runner = opted_in(&subject, false).await;
        let mut held = allow();
        held["hold_id"] = json!("fixture-fork-hold");
        let owner = Provider::script_tracking_bindings(
            &subject.harness(),
            capable(),
            vec![Reply::Now(allow()), Reply::Now(held)],
        )
        .await;
        let parent = start(&runner, caller_bearing).await;
        set_running(&subject, &owner, false);
        let opted_params = fork("fixture-opted-child", caller_bearing);
        let legacy_params = fork("fixture-legacy-child", caller_bearing);
        let (wait, (ty, legacy_answer)) = tokio::join!(
            runner.call("route.account_for", &opted_params),
            legacy.call("route.account_for", &legacy_params),
        );
        assert_wait(wait);
        no_admission(&subject, "fixture-opted-child");
        assert_eq!(ty, FrameType::Response, "{legacy_answer}");
        assert!(legacy_answer["result"].get("budget_hold").is_none());
        assert_eq!(owner.calls.lock().unwrap().len(), 1);

        set_running(&subject, &owner, true);
        let (ty, answer) = runner.call("route.account_for", &opted_params).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        assert_eq!(
            answer["result"]["budget_hold"]["hold_id"],
            "fixture-fork-hold"
        );
        assert_eq!(
            answer["result"]["account"]["credential_id"],
            parent["account"]["credential_id"]
        );
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[1]["params"]["request_id"], "fixture-opted-child");
        assert!(calls[1]["params"].get("hold_id").is_none());
    }
}

#[tokio::test]
async fn pending_approval_survives_an_outage_on_both_account_surfaces() {
    for caller_bearing in [false, true] {
        let (subject, legacy) = setup(true, false).await;
        let runner = opted_in(&subject, false).await;
        let pending = json!({"decision":"pending", "limit":limit(), "card_id":"fixture-pending"});
        let owner = Provider::script_tracking_bindings(
            &subject.harness(),
            capable(),
            vec![
                Reply::Now(allow()),
                Reply::Now(pending),
                Reply::Now(allow()),
            ],
        )
        .await;
        let first = start(&runner, caller_bearing).await;
        let mut params = under_pin("fixture-carded-renewal", "renew", &first);
        surface(&mut params, caller_bearing);
        let (ty, paused) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{paused}");
        assert_eq!(paused["code"], "spend_limit_reached", "{paused}");
        assert_eq!(paused["detail"]["card_id"], "fixture-pending");

        set_running(&subject, &owner, false);
        for (binding, reads_causes) in [(&runner, true), (&legacy, false)] {
            let (ty, repeated) = binding.call("route.account_for", &params).await;
            assert_eq!(ty, FrameType::Error, "{repeated}");
            assert_eq!(repeated["code"], paused["code"]);
            assert_eq!(repeated["detail"]["card_id"], paused["detail"]["card_id"]);
            assert_eq!(repeated["detail"]["limit"], paused["detail"]["limit"]);
            assert_eq!(
                repeated["detail"].get("causes"),
                if reads_causes {
                    paused["detail"].get("causes")
                } else {
                    None
                }
            );
        }
        no_admission(&subject, "fixture-carded-renewal");
        assert_eq!(owner.calls.lock().unwrap().len(), 2);

        set_running(&subject, &owner, true);
        let (ty, answer) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        assert_eq!(answer["result"]["budget_hold"], first["budget_hold"]);
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(
            calls[1], calls[2],
            "repeat the question that opened the card"
        );
    }
}
