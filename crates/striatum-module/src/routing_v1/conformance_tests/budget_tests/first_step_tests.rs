use super::*;
use cortexkit_role_budget::{
    BUDGET_RUN_APPROVAL_CAPABILITY, BUDGET_RUN_APPROVAL_PLACEMENT_CAPABILITY,
    BUDGET_RUN_ESTIMATE_CAPABILITY, BUDGET_STRICT_PLACEMENT_CAPABILITY, BUDGET_UNPRICED_CAPABILITY,
};
use cortexkit_role_routing::capabilities::ACCOUNT_FIRST_STEP;
use cortexkit_role_routing_conformance::CheckOutcome;

const RUN: &str = "fixture-first-step-run";
const APPROVAL: &[&str] = &[
    BUDGET_RUN_APPROVAL_CAPABILITY,
    BUDGET_RUN_APPROVAL_PLACEMENT_CAPABILITY,
];

fn step_owner(strict: bool, names_run: bool) -> Value {
    let mut capabilities = Vec::new();
    if strict {
        capabilities.push(BUDGET_STRICT_PLACEMENT_CAPABILITY);
    }
    if names_run {
        capabilities.extend(APPROVAL);
    }
    unpriced_tests::owner_with(&capabilities)
}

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
async fn first_step_requires_a_strict_question_even_when_the_owner_returns_a_hold() {
    for caller_bearing in [false, true] {
        for owner_strict in [false, true] {
            let (subject, ordinary_runner) = setup(true, true).await;
            let runner = if owner_strict {
                ordinary_runner
            } else {
                strict_runner(&subject).await
            };
            rates(&subject, &[("rate.input", 5.0), ("rate.output", 25.0)]);
            let owner = Provider::register(
                &subject.harness(),
                step_owner(owner_strict, true),
                vec![Some(allow())],
            )
            .await;
            let params = sized(on_account_surface(
                request("fixture-ordinary-step"),
                caller_bearing,
            ));
            let grant = admit(&runner, &params).await;
            let calls = owner.calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            assert!(calls[0]["params"].get("strict_placement").is_none());
            assert_eq!(calls[0]["params"]["est_cost_nanos"], 1_550_000_000);
            assert_eq!(grant["budget_hold"]["hold_id"], HOLD);
            assert!(
                grant["budget_hold"].get("first_step_nanos").is_none(),
                "{grant}"
            );
        }
    }
}

#[tokio::test]
async fn first_step_does_not_cover_a_guessed_catalog_rate() {
    for caller_bearing in [false, true] {
        for available in ["rate.input", "rate.output"] {
            let (subject, _) = setup(true, true).await;
            let runner = strict_runner(&subject).await;
            rates(&subject, &[(available, 5.0)]);
            let owner = Provider::register(
                &subject.harness(),
                step_owner(true, false),
                vec![Some(allow())],
            )
            .await;
            let params = sized(on_account_surface(
                request("fixture-guessed-step"),
                caller_bearing,
            ));
            let grant = admit(&runner, &params).await;
            let calls = owner.calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0]["params"]["strict_placement"], true);
            assert!(calls[0]["params"]["est_cost_nanos"].is_u64());
            assert_eq!(grant["budget_hold"]["hold_id"], HOLD);
            assert!(
                grant["budget_hold"].get("first_step_nanos").is_none(),
                "{grant}"
            );
        }
    }
}

#[tokio::test]
async fn first_step_continuation_does_not_mistake_its_run_id_for_a_pricing_member() {
    let (_subject, runner) = setup(false, false).await;
    for caller_bearing in [false, true] {
        let params = on_account_surface(
            json!({
                "admission_id":"fixture-continuing-step", "mode":"continue", "run_id":RUN,
                "other_key":{"admission_id":"fixture-origin","limited_keys":["fixture-limited"]},
            }),
            caller_bearing,
        );
        let answer = refusal(&runner, &params, "invalid_request").await;
        let old_field = if caller_bearing {
            "caller"
        } else {
            "other_key"
        };
        assert_eq!(answer["detail"]["field"], old_field, "{answer}");
    }
}

#[tokio::test]
async fn first_step_choice_echo_keeps_the_original_run_form() {
    use super::first_wait_tests::{choice, opted_in, wait};
    for caller_bearing in [false, true] {
        for sends_run in [false, true] {
            let (subject, _) = setup(true, true).await;
            let runner = opted_in(&subject).await;
            rates(&subject, &[("rate.input", 5.0), ("rate.output", 25.0)]);
            let owner = Provider::script_tracking_bindings(
                &subject.harness(),
                step_owner(true, sends_run),
                vec![Reply::Now(wait(json!(1731))), Reply::Now(allow())],
            )
            .await;
            let mut params = sized(on_account_surface(
                request("fixture-choice-step"),
                caller_bearing,
            ));
            params["choice"] = choice(runner.call("route.account_for", &params).await, Some(1731));
            wait_answer_tests::tracked(&subject).observe_catalog(
                &step_owner(true, !sends_run),
                Some(false),
                &owner.consumer,
            );
            admit(&runner, &params).await;
            let calls = owner.calls.lock().unwrap();
            assert_eq!(calls.len(), 2);
            let run = sends_run.then(|| json!({"runner":fixture::RUNNER_ONE,"run_id":RUN}));
            for call in &*calls {
                assert_eq!(call["params"].get("run"), run.as_ref(), "{call}");
            }
        }
    }
}

#[tokio::test]
async fn first_step_carried_allow_keeps_the_original_run_form() {
    let _held_replies = HeldReplyTimeout::extend();
    for caller_bearing in [false, true] {
        for sends_run in [false, true] {
            let (subject, _) = setup(true, true).await;
            let runner = strict_runner(&subject).await;
            rates(&subject, &[("rate.input", 5.0), ("rate.output", 25.0)]);
            let harness = subject.harness();
            let (permit, waiting) = tokio::sync::oneshot::channel();
            let owner = Provider::script_tracking_bindings(
                &harness,
                step_owner(true, sends_run),
                vec![Reply::Wait(waiting), Reply::Now(json!({"released":true}))],
            )
            .await;
            let params = sized(on_account_surface(
                request("fixture-carried-step"),
                caller_bearing,
            ));
            let (grant, ()) = tokio::join!(admit(&runner, &params), async {
                owner.received.notified().await;
                harness.replace_settings(|config| {
                    config["model_limits"][fixture::HOLD_FIRST] = json!({"output_tokens":1_000});
                });
                wait_answer_tests::tracked(&subject).observe_catalog(
                    &step_owner(true, !sends_run),
                    Some(false),
                    &owner.consumer,
                );
                permit.send(allow()).unwrap();
            });
            assert_eq!(grant["budget_hold"]["hold_id"], HOLD);
            assert_eq!(grant["limits"]["output_tokens"], 1_000);
            let calls = owner.calls.lock().unwrap();
            assert_eq!(calls.len(), 1, "{calls:?}");
            let run = sends_run.then(|| json!({"runner":fixture::RUNNER_ONE,"run_id":RUN}));
            assert_eq!(calls[0]["params"].get("run"), run.as_ref());
        }
    }
}

#[tokio::test]
async fn first_step_fork_prices_the_child_and_does_not_inherit_the_parents_cover() {
    for caller_bearing in [false, true] {
        let (subject, _) = setup(true, true).await;
        let runner = strict_runner(&subject).await;
        rates(&subject, &[("rate.input", 5.0), ("rate.output", 25.0)]);
        let mut child_allow = allow();
        child_allow["hold_id"] = json!("fixture-child-hold");
        let owner = Provider::register(
            &subject.harness(),
            step_owner(true, true),
            vec![Some(allow()), Some(child_allow)],
        )
        .await;
        let parent = sized(on_account_surface(
            request("fixture-parent-step"),
            caller_bearing,
        ));
        let parent = admit(&runner, &parent).await;
        let (frame, started) = runner
            .call(
                "route.account_observe",
                &json!({
                    "kind":"admission_started", "event_id":"fixture-start-parent",
                    "admission_id":"fixture-parent-step", "run_id":RUN,
                }),
            )
            .await;
        assert_eq!(frame, FrameType::Response, "{started}");
        let mut child = on_account_surface(request("fixture-child-step"), caller_bearing);
        child["fork_of"] = json!({"admission_id":"fixture-parent-step"});
        child["request_input_tokens"] = json!(10_000);
        child["expected_cache_read_tokens"] = json!(9_000);
        child["run_id"] = json!("fixture-child-run");
        child["hold_wait_max_s"] = json!(0);
        let grant = admit(&runner, &child).await;
        assert_eq!(grant["account"], parent["account"]);
        assert_eq!(parent["budget_hold"]["first_step_nanos"], 1_550_000_000);
        assert_eq!(grant["budget_hold"]["hold_id"], "fixture-child-hold");
        assert_eq!(grant["budget_hold"]["first_step_nanos"], 100_000_000);
        assert_eq!(admit(&runner, &child).await, grant);
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert!(calls[1]["params"].get("hold_id").is_none());
        assert_eq!(calls[1]["params"]["run"]["run_id"], "fixture-child-run");
        assert_eq!(calls[1]["params"]["est_cost_nanos"], 100_000_000);
    }
}

#[tokio::test]
async fn first_step_worked_example_prices_all_tokens_and_replays_the_committed_hold() {
    const NANOS: u64 = 245_000_000;
    for caller_bearing in [false, true] {
        let (subject, _) = setup(true, true).await;
        let runner = strict_runner(&subject).await;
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
        let modules = step_owner(true, true);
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
        let (fresh, _) = setup_with_harness(harness.clone(), true, true).await;
        let runner = strict_runner(&fresh).await;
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
        let (subject, _) = setup(true, true).await;
        let runner = strict_runner(&subject).await;
        rates(&subject, &[("rate.input", 5.0), ("rate.output", 25.0)]);
        let _owner = Provider::register(
            &subject.harness(),
            step_owner(true, false),
            vec![Some(allow()); 2],
        )
        .await;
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
