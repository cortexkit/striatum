use super::*;
use cortexkit_role_budget::{
    BUDGET_RUN_APPROVAL_CAPABILITY, BUDGET_RUN_APPROVAL_PLACEMENT_CAPABILITY,
    BUDGET_RUN_ESTIMATE_CAPABILITY, BUDGET_UNPRICED_CAPABILITY,
};
use cortexkit_role_routing::capabilities::ACCOUNT_FIRST_STEP;
use cortexkit_role_routing_conformance::CheckOutcome;

const RUN: &str = "fixture-first-step-run";
const APPROVAL: &[&str] = &[
    BUDGET_RUN_APPROVAL_CAPABILITY,
    BUDGET_RUN_APPROVAL_PLACEMENT_CAPABILITY,
];

async fn admit(runner: &Route, params: &Value) -> Value {
    let (frame, answer) = runner.call("route.account_for", params).await;
    assert_eq!(frame, FrameType::Response, "{answer}");
    answer["result"].clone()
}

async fn refusal(runner: &Route, params: &Value, code: &str) -> Value {
    let (frame, answer) = runner.call("route.account_for", params).await;
    assert_eq!(frame, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], code, "{answer}");
    answer
}

fn sized(mut params: Value) -> Value {
    params["request_input_tokens"] = json!(300_000);
    params["expected_cache_read_tokens"] = json!(290_000);
    params["run_id"] = json!(RUN);
    params
}

fn rates(subject: &KitSubject, rates: &[(&str, f64)]) {
    let harness = subject.harness();
    let mut fact = harness
        .store()
        .get_facts()
        .unwrap()
        .into_iter()
        .find(|fact| format!("{}/{}", fact.provider_id, fact.model_id) == fixture::HOLD_FIRST)
        .unwrap();
    fact.max_output_tokens = Some(2_000);
    harness
        .store()
        .upsert_fact(&fact, FactSource::Override)
        .unwrap();
    pricing_tests::publish_plane_rates(subject, fact, rates);
}

#[tokio::test]
async fn first_step_worked_example_prices_all_tokens_and_replays_the_committed_hold() {
    const NANOS: u64 = 245_000_000;
    for caller_bearing in [false, true] {
        let (subject, runner) = setup(true, true).await;
        rates(
            &subject,
            &[
                ("rate.input", 1.0),
                ("rate.cache_read", 0.1),
                ("rate.output", 4.0),
                ("rate.input.above_context.200000", 5.0),
                ("rate.cache_read.above_context.200000", 0.5),
                ("rate.output.above_context.200000", 25.0),
            ],
        );
        let modules = unpriced_tests::owner_with(APPROVAL);
        let owner =
            Provider::register(&subject.harness(), modules.clone(), vec![Some(allow())]).await;
        let mut params = sized(on_account_surface(
            request("fixture-priced-step"),
            caller_bearing,
        ));
        params["mode"] = json!("admit");
        // The token estimate takes precedence even if the older byte hint is malformed.
        params["initial_input_bytes"] = json!("ignored");
        let hold = admit(&runner, &params).await["budget_hold"].clone();
        assert_eq!(hold["first_step_nanos"], NANOS);
        let calls = owner.calls.lock().unwrap().clone();
        assert_eq!(calls.len(), 1);
        let ask = &calls[0]["params"];
        assert_eq!(ask["est_cost_nanos"], NANOS);
        assert_eq!(
            ask["run"],
            json!({"runner":fixture::RUNNER_ONE,"run_id":RUN})
        );
        assert!(ask.get("max_cost_nanos").is_none());

        // Discard the first route's answer and reopen storage under a fresh
        // router. The same admission must not be re-priced or asked again.
        let harness = spend_kit_tests::reopen_checkpoint(&subject.harness(), "first-step-reopen");
        let (fresh, runner) = setup_with_harness(harness.clone(), true, true).await;
        harness
            .credentials()
            .lock()
            .unwrap()
            .spending_tracker
            .replace_catalog(&modules, &owner.consumer);
        rates(&fresh, &[("rate.input", 9.0), ("rate.output", 80.0)]);
        assert_eq!(admit(&runner, &params).await["budget_hold"], hold);
        for (field, value) in [
            ("request_input_tokens", json!(300_001)),
            ("expected_cache_read_tokens", json!(289_999)),
            ("run_id", json!("fixture-different-run")),
        ] {
            let mut changed = params.clone();
            changed[field] = value;
            refusal(&runner, &changed, "admission_conflict").await;
        }
        assert_eq!(*owner.calls.lock().unwrap(), calls);
    }
}

#[tokio::test]
async fn first_step_refusals_name_the_member_on_both_surfaces() {
    let (_subject, runner) = setup(false, false).await;
    for caller_bearing in [false, true] {
        let base = on_account_surface(request("fixture-invalid-step"), caller_bearing);
        for (field, value, with_input) in [
            ("request_input_tokens", json!(0), false),
            ("request_input_tokens", Value::Null, false),
            ("expected_cache_read_tokens", json!(1), false),
            ("expected_cache_read_tokens", json!(300_001), true),
            ("run_id", json!(RUN), false),
            ("run_id", json!(""), true),
            ("run_id", json!("run\n"), true),
            ("run_id", json!("x".repeat(513)), true),
        ] {
            let mut params = base.clone();
            if with_input {
                params["request_input_tokens"] = json!(300_000);
            }
            params[field] = value;
            let answer = refusal(&runner, &params, "invalid_request").await;
            assert_eq!(answer["detail"]["field"], field, "{answer}");
        }
        for mode in ["renew", "reassign", "continue"] {
            let mut params = sized(base.clone());
            params["mode"] = json!(mode);
            let answer = refusal(&runner, &params, "invalid_request").await;
            assert_eq!(
                answer["detail"]["field"], "request_input_tokens",
                "{answer}"
            );
        }
        let mut other_key = sized(base.clone());
        other_key["other_key"] =
            json!({"admission_id":"fixture-origin","limited_keys":["fixture-limited"]});
        let answer = refusal(&runner, &other_key, "invalid_request").await;
        assert_eq!(
            answer["detail"]["field"], "request_input_tokens",
            "{answer}"
        );
        super::super::super::describe::without_capability(ACCOUNT_FIRST_STEP, async {
            for (field, value) in [
                ("request_input_tokens", json!(1)),
                ("expected_cache_read_tokens", json!(0)),
                ("run_id", json!(RUN)),
            ] {
                let mut params = base.clone();
                params[field] = value;
                let answer = refusal(&runner, &params, "invalid_request").await;
                assert_eq!(answer["detail"]["field"], field, "{answer}");
            }
        })
        .await;
    }
}

#[tokio::test]
async fn first_step_size_alone_does_not_change_plan_placement() {
    let _clock = crate::InjectedClock::set(crate::now_ms());
    for caller_bearing in [false, true] {
        let (subject, runner) = setup(false, false).await;
        let harness = subject.harness();
        let principal = format!("reserved:{}", fixture::RUNNER_ONE);
        let recorded_load = |id| {
            let row = harness
                .store()
                .account_read(|tx| tx.admission(&principal, id))
                .unwrap()
                .unwrap();
            assert!(row.request_bytes_estimated);
            row.request_bytes
        };
        let scores = |answer: &Value| {
            let row = harness
                .store()
                .account_decision(answer["reason"]["decision_id"].as_str().unwrap())
                .unwrap()
                .unwrap();
            let decision: striatum_core::accounts::Decision =
                serde_json::from_str(&row.decision_json).unwrap();
            assert!(decision
                .explanation
                .accounts
                .iter()
                .any(|note| note.score.is_some()));
            decision
                .explanation
                .accounts
                .into_iter()
                .map(|note| (note.account_id, note.score, note.exclusions))
                .collect::<Vec<_>>()
        };
        let mut plain = on_account_surface(request("fixture-plan-step"), caller_bearing);
        plain.as_object_mut().unwrap().remove("initial_input_bytes");
        plain["initial_input_estimated"] = json!(true);
        let expected = admit(&runner, &plain).await;
        let expected_load = harness
            .operator_config()
            .allocator_policy(fixture::SUBSCRIPTION_PROVIDER)
            .estimated_request_bytes;
        assert_eq!(recorded_load("fixture-plan-step"), expected_load);
        let (frame, released) = runner
            .call(
                "route.account_release",
                &json!({"admission_id":"fixture-plan-step"}),
            )
            .await;
        assert_eq!(frame, FrameType::Response, "{released}");
        // Compare equally cold conversations without charging the earlier grant's load.
        plain["conversation_key"] = json!("fixture-plan-step-sized");
        plain["admission_id"] = json!("fixture-plan-step-sized");
        plain["request_input_tokens"] = json!(300_000);
        plain["initial_input_bytes"] = json!(1_200_000);
        plain["initial_input_estimated"] = json!(false);
        let actual = admit(&runner, &plain).await;
        assert_eq!(actual["account"], expected["account"]);
        assert_eq!(recorded_load("fixture-plan-step-sized"), expected_load);
        assert_eq!(scores(&actual), scores(&expected));
        assert!(actual.get("budget_hold").is_none());
    }
}

#[tokio::test]
async fn first_step_undeclared_published_check_passes() {
    super::super::super::describe::without_capability(ACCOUNT_FIRST_STEP, async {
        let report = run_suite(&KitSubject::for_suite("first-step-undeclared")).await;
        assert_eq!(
            report.outcome("account_first_step_undeclared"),
            Some(&CheckOutcome::Passed),
            "{}",
            report.render()
        );
    })
    .await;
}

#[tokio::test]
async fn first_step_is_not_on_a_renewal_using_the_same_hold() {
    for caller_bearing in [false, true] {
        let (subject, runner) = setup(true, true).await;
        let _owner =
            Provider::register(&subject.harness(), running_owner(), vec![Some(allow()); 2]).await;
        let params = sized(on_account_surface(request("fixture-run"), caller_bearing));
        let initial = admit(&runner, &params).await;
        assert!(
            initial["budget_hold"]["first_step_nanos"].is_u64(),
            "{initial}"
        );
        let (frame, started) = runner
            .call(
                "route.account_observe",
                &json!({
                    "kind":"admission_started", "event_id":"fixture-started",
                    "admission_id":"fixture-run", "run_id":RUN,
                }),
            )
            .await;
        assert_eq!(frame, FrameType::Response, "{started}");
        let renewal = on_account_surface(
            account_change_tests::under_pin("fixture-step-renew", "renew", &initial),
            caller_bearing,
        );
        let renewed = admit(&runner, &renewal).await;
        assert_eq!(renewed["budget_hold"]["hold_id"], HOLD);
        assert!(renewed["budget_hold"].get("first_step_nanos").is_none());
    }
}

#[tokio::test]
async fn first_step_omits_amount_for_whole_run_and_unpriced_holds() {
    for caller_bearing in [false, true] {
        let (subject, runner) = setup(true, true).await;
        let modules =
            unpriced_tests::owner_with(&[APPROVAL[0], APPROVAL[1], BUDGET_RUN_ESTIMATE_CAPABILITY]);
        let owner = Provider::register(&subject.harness(), modules, vec![Some(allow())]).await;
        let params = budget_request_vectors_tests::linked_run_request(
            &subject.harness(),
            "fixture-whole-step",
        )
        .await;
        let result = admit(&runner, &sized(on_account_surface(params, caller_bearing))).await;
        assert_eq!(result["budget_hold"]["hold_id"], HOLD);
        assert!(result["budget_hold"].get("first_step_nanos").is_none());
        let calls = owner.calls.lock().unwrap().clone();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["params"]["est_covers"], "run");
        assert!(calls[0]["params"].get("run").is_none());

        for unpriced_capability in [false, true] {
            let (subject, runner) = pricing_tests::setup_with_rates(true, [None; 2], &[]).await;
            let mut capabilities = APPROVAL.to_vec();
            if unpriced_capability {
                capabilities.push(BUDGET_UNPRICED_CAPABILITY);
            }
            let owner = Provider::register(
                &subject.harness(),
                unpriced_tests::owner_with(&capabilities),
                vec![Some(allow())],
            )
            .await;
            let params = sized(on_account_surface(
                request("fixture-unpriced-step"),
                caller_bearing,
            ));
            let result = admit(&runner, &params).await;
            assert_eq!(result["budget_hold"]["hold_id"], HOLD);
            assert!(result["budget_hold"].get("first_step_nanos").is_none());
            let calls = owner.calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            let ask = &calls[0]["params"];
            assert_eq!(
                ask.get("est_cost_nanos"),
                (!unpriced_capability).then(|| json!(1)).as_ref()
            );
            assert_eq!(
                ask["run"],
                json!({"runner":fixture::RUNNER_ONE,"run_id":RUN})
            );
        }
    }
}

#[tokio::test]
async fn first_step_open_card_and_unanswered_questions_keep_their_terms() {
    use cortexkit_role_budget::{BUDGET_STRICT_PLACEMENT_CAPABILITY, LIMITS_KNOWN_CAPABILITY};
    for caller_bearing in [false, true] {
        for supports_approval in [false, true] {
            for pending_card in [false, true] {
                let (subject, _) = setup(true, true).await;
                let runner = wait_answer_tests::opted_in(&subject, true).await;
                let base_capabilities =
                    [LIMITS_KNOWN_CAPABILITY, BUDGET_STRICT_PLACEMENT_CAPABILITY];
                let mut capabilities = base_capabilities.to_vec();
                if supports_approval {
                    capabilities.extend(APPROVAL);
                }
                let first = if pending_card {
                    Reply::Now(
                        json!({"decision":"pending", "limits":"set", "limit":limit(), "card_id":"fixture-first-step-card"}),
                    )
                } else {
                    Reply::Refuse("unavailable")
                };
                let owner = Provider::script_tracking_bindings(
                    &subject.harness(),
                    unpriced_tests::owner_with(&capabilities),
                    vec![
                        first,
                        Reply::StrictRepeat {
                            previous: Some(0),
                            covered: allow(),
                        },
                    ],
                )
                .await;
                // There is no cache-read rate, so all input uses the input rate.
                rates(&subject, &[("rate.input", 5.0), ("rate.output", 25.0)]);
                let mut params = sized(on_account_surface(
                    request("fixture-retry-step"),
                    caller_bearing,
                ));
                if caller_bearing {
                    params["caller"]["runner"] = json!("body-runner");
                }
                let (frame, first) = runner.call("route.account_for", &params).await;
                assert_eq!(frame, FrameType::Error, "{first}");
                if pending_card {
                    assert_eq!(
                        first["detail"]["card_id"], "fixture-first-step-card",
                        "{first}"
                    );
                } else {
                    assert_eq!(first["code"], "spend_check_unavailable", "{first}");
                }
                if supports_approval {
                    // The same issuer still owns the question, but its latest
                    // catalog entry doesn't list every word it understands.
                    wait_answer_tests::tracked(&subject).observe_catalog(
                        &unpriced_tests::owner_with(&base_capabilities),
                        Some(false),
                        &owner.consumer,
                    );
                }
                let result = admit(&runner, &params).await;
                assert_eq!(result["budget_hold"]["first_step_nanos"], 1_550_000_000);
                let calls = owner.calls.lock().unwrap();
                assert_eq!(calls.len(), 2);
                assert_eq!(calls[0], calls[1]);
                let expected_run =
                    supports_approval.then(|| json!({"runner":fixture::RUNNER_ONE,"run_id":RUN}));
                assert_eq!(calls[0]["params"].get("run"), expected_run.as_ref());
            }
        }
    }
}

#[tokio::test]
async fn first_step_open_card_after_restart_waits_for_the_issuing_owners_description() {
    use cortexkit_role_budget::{BUDGET_STRICT_PLACEMENT_CAPABILITY, LIMITS_KNOWN_CAPABILITY};
    let older = [LIMITS_KNOWN_CAPABILITY, BUDGET_STRICT_PLACEMENT_CAPABILITY];
    let mut newer = older.to_vec();
    newer.extend(APPROVAL);
    let complete = unpriced_tests::owner_with(&newer);
    for caller_bearing in [false, true] {
        let (subject, _) = setup(true, true).await;
        let runner = wait_answer_tests::opted_in(&subject, true).await;
        rates(&subject, &[("rate.input", 5.0), ("rate.output", 25.0)]);
        let owner = Provider::script_tracking_bindings(
            &subject.harness(),
            complete.clone(),
            vec![Reply::Now(json!({
                "decision":"pending", "limit":limit(), "card_id":"fixture-reopened-card",
            }))],
        )
        .await;
        let params = sized(on_account_surface(
            request("fixture-reopened-step"),
            caller_bearing,
        ));
        let pending = refusal(&runner, &params, "spend_limit_reached").await;
        assert_eq!(pending["detail"]["card_id"], "fixture-reopened-card");
        let expected_run = json!({"runner":fixture::RUNNER_ONE,"run_id":RUN});
        assert_eq!(
            owner.calls.lock().unwrap()[0]["params"]["run"],
            expected_run
        );

        let reopened =
            spend_kit_tests::reopen_checkpoint(&subject.harness(), "first-step-open-card");
        let (fresh, _) = setup_with_harness(reopened.clone(), true, true).await;
        let tracker = crate::routing_v1::budget::Budget::restore(reopened.store()).unwrap();
        reopened.credentials().lock().unwrap().spending_tracker = tracker.clone();
        let runner = wait_answer_tests::opted_in(&fresh, true).await;
        rates(&fresh, &[("rate.input", 5.0), ("rate.output", 25.0)]);
        let partial = unpriced_tests::owner_with(&older);
        let owner = Provider::script_tracking_bindings(
            &reopened,
            partial.clone(),
            vec![Reply::Now(allow()), Reply::Now(json!({"released":true}))],
        )
        .await;
        tracker.observe_catalog(&partial, Some(false), &owner.consumer);
        refusal(&runner, &params, "spend_check_unavailable").await;
        assert!(owner.calls.lock().unwrap().is_empty());

        tracker.observe_catalog(&complete, Some(true), &owner.consumer);
        assert_eq!(
            admit(&runner, &params).await["budget_hold"]["first_step_nanos"],
            1_550_000_000
        );
        assert_eq!(
            owner.calls.lock().unwrap()[0]["params"]["run"],
            expected_run
        );
        let (frame, released) = runner
            .call(
                "route.account_release",
                &json!({"admission_id":"fixture-reopened-step"}),
            )
            .await;
        assert_eq!(frame, FrameType::Response, "{released}");
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls[1]["method"], "budget.release");
        assert_eq!(calls[1]["params"]["hold_id"], HOLD);
    }
}
