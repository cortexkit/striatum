use super::super::super::first_wait_tests::{choice, opted_in, wait};
use super::super::approval_resolution_tests::approvals;
use super::*;
use crate::task_profile_refresh::{
    cache, publish_snapshot_for_test, refresh_cache, reset_snapshot_for_test,
};
use striatum_core::{DecisionInput, ModelFact, UsageObservation};

const NOW: u64 = 1_800_000_000_000;
const STEP_WITH_RESERVE: u64 = 1_605_120_000;
const STEP_WITH_HISTORY: u64 = 255_120_000;
const PRICES: [(&str, f64); 2] = [("rate.input", 5.0), ("rate.output", 25.0)];

struct ClearProfiles;

impl Drop for ClearProfiles {
    fn drop(&mut self) {
        reset_snapshot_for_test();
    }
}

fn seed_closed_history(harness: &Harness) {
    seed_output_history(harness, 10_000.0);
}

fn seed_output_history(harness: &Harness, output: f64) {
    // Close the tasks well before either refresh so the same usage is eligible in both.
    let observed_at = (NOW - 2 * 86_400_000) as f64;
    for index in 0..20 {
        let id = format!("fixture-profile-task-{index}");
        let store = harness.store();
        store
            .record_decision_with_task_ref(
                &DecisionInput {
                    decision_id: Some(id.clone()),
                    consumer: Some(fixture::SUMMARY.into()),
                    target_agent: fixture::SUMMARY.into(),
                    selected_route_key: Some(fixture::HOLD_FIRST.into()),
                    selected_provider_id: Some(fixture::SUBSCRIPTION_PROVIDER.into()),
                    selected_model_id: Some("model-c".into()),
                    requirements_json: json!({"iq":50}).to_string(),
                    ..Default::default()
                },
                None,
                None,
                Some(&id),
            )
            .unwrap();
        store
            .seed_report_usage(
                &UsageObservation {
                    id: id.clone(),
                    route_key: fixture::HOLD_FIRST.into(),
                    capacity_key: fixture::HOLD_FIRST.into(),
                    provider_id: fixture::SUBSCRIPTION_PROVIDER.into(),
                    input_tokens: Some(2_000.0),
                    cached_read_tokens: Some(0.0),
                    cache_write_tokens: Some(0.0),
                    output_tokens: output,
                    reasoning_tokens: Some(0.0),
                    account_key: None,
                    observed_at,
                },
                &id,
            )
            .unwrap();
    }
    assert_eq!(
        harness.store().closed_task_usage(NOW as i64).unwrap().len(),
        20
    );
}

#[tokio::test]
async fn first_step_output_refresh_does_not_invalidate_cards_or_kept_questions() {
    let _clock = crate::InjectedClock::set(NOW);
    let _profiles = ClearProfiles;
    for caller_bearing in [false, true] {
        for pending in [false, true] {
            let (subject, _) = setup_with_rates(true, [Some(5.0), Some(25.0)], &PRICES).await;
            let harness = subject.harness();
            let runner = opted_in(&subject).await;
            let owner = Provider::script_tracking_bindings(
                &harness,
                super::super::super::wait_answer_tests::capable(),
                vec![
                    if pending {
                        Reply::Now(card())
                    } else {
                        Reply::Refuse("unavailable")
                    },
                    Reply::Now(allow()),
                ],
            )
            .await;
            publish_snapshot_for_test(Default::default());
            let mut params = request("fixture-step-refresh");
            if caller_bearing {
                params["caller"] = json!({"runner":fixture::RUNNER_ONE});
            }
            params["request_input_tokens"] = json!(1024);
            let (frame, refused) = runner.call("route.account_for", &params).await;
            assert_eq!(frame, FrameType::Error, "{refused}");
            if pending {
                assert_eq!(refused["detail"]["card_id"], "fixture-card");
            } else {
                assert_eq!(refused["code"], "spend_check_unavailable");
            }
            let original = calls(&owner);
            assert_eq!(original.len(), 1);
            assert!(is_strict(&original[0]));
            assert_eq!(original[0]["params"]["est_cost_nanos"], STEP_WITH_RESERVE);
            seed_output_history(&harness, 65_000.0);
            refresh_cache(
                cache(),
                harness.store(),
                &harness.config_path_for_test(),
                NOW as i64,
                Some(&harness.credentials()),
            )
            .unwrap();
            let fact = harness
                .store()
                .get_facts()
                .unwrap()
                .into_iter()
                .find(|fact| {
                    fact.provider_id == fixture::SUBSCRIPTION_PROVIDER && fact.model_id == "model-c"
                })
                .unwrap();
            assert_eq!(cache().snapshot().typical_output(&fact), Some(65_000.0));

            let (frame, grant) = runner.call("route.account_for", &params).await;
            assert_eq!(frame, FrameType::Response, "{grant}");
            assert_eq!(
                grant["result"]["budget_hold"]["first_step_nanos"],
                STEP_WITH_RESERVE
            );
            assert_eq!(calls(&owner), [original[0].clone(), original[0].clone()]);
        }
    }
}

fn publish_history(harness: &Harness, fact: &ModelFact) {
    refresh_cache(
        cache(),
        harness.store(),
        &harness.config_path_for_test(),
        NOW as i64,
        Some(&harness.credentials()),
    )
    .unwrap();
    assert_eq!(cache().snapshot().typical_output(fact), Some(10_000.0));
}

async fn capture_verdict(runner: &Route, owner: &Provider, params: &Value, nth: usize) -> Value {
    let detail = refused(runner, Reassign, params).await;
    if nth == 0 {
        assert_eq!(detail["card_id"], "fixture-card");
    }
    let asked = calls(owner);
    assert_eq!(asked.len(), nth + 1, "{asked:?}");
    let body = &asked[nth];
    assert_eq!(body["method"], "budget.verdict");
    assert!(is_strict(body));
    assert_eq!(body["params"]["request_id"], params["admission_id"]);
    eprintln!("verdict {nth}: {body}");
    body.clone()
}

fn assert_prices_pending(answer: (FrameType, Value)) {
    let (ty, answer) = answer;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
    assert_eq!(answer["detail"]["cause"], "prices_pending", "{answer}");
    assert_eq!(answer["detail"]["retry_after_ms"], 3000, "{answer}");
    assert_eq!(answer["detail"]["retry_after_s"], 3, "{answer}");
    assert!(
        answer["message"]
            .as_str()
            .unwrap()
            .contains("usage history"),
        "{answer}"
    );
    eprintln!("cold routing response: {answer}");
}

#[tokio::test]
async fn strict_budget_verdicts_across_task_profile_restart() {
    let _clock = crate::InjectedClock::set(NOW);
    let _profiles = ClearProfiles;
    for (id, linked, whole_run) in [
        ("fixture-profile-direct", false, false),
        ("fixture-profile-linked-step", true, false),
        ("fixture-profile-linked-run", true, true),
    ] {
        let subject = setup_with_rates(true, [Some(5.0), Some(25.0)], &PRICES)
            .await
            .0;
        let harness = subject.harness();
        let modules = if linked && !whole_run {
            owner_with(&[BUDGET_STRICT_PLACEMENT_CAPABILITY])
        } else {
            strict_owner()
        };
        // Keep the original question pending at shutdown. Later replies open no
        // card or hold, so the handler must quote again rather than replay one.
        let mut replies = vec![Some(card()), Some(refuse()), Some(refuse())];
        if whole_run {
            replies.push(Some(refuse()));
        }
        let owner = Provider::register(&harness, modules.clone(), replies).await;
        let runner = strict_runner(&subject).await;
        let params = if linked {
            linked_run_request(&harness, id).await
        } else {
            request(id)
        };
        seed_closed_history(&harness);
        let fact = harness
            .store()
            .get_facts()
            .unwrap()
            .into_iter()
            .find(|fact| {
                fact.provider_id == fixture::SUBSCRIPTION_PROVIDER && fact.model_id == "model-c"
            })
            .unwrap();

        publish_history(&harness, &fact);
        let warm = capture_verdict(&runner, &owner, &params, 0).await;

        // Keep persisted history and the loaded login prices fixed. A restart
        // loses Routing's pending request and its process-local task profiles.
        restart_with(&subject, &owner, &modules);
        reset_snapshot_for_test();
        assert!(cache().published_snapshot().is_none());
        let cold = if whole_run {
            Some(capture_verdict(&runner, &owner, &params, 1).await)
        } else {
            let reply = runner.call("route.account_for", &params).await;
            let asked = calls(&owner);
            assert_eq!(
                asked.len(),
                1,
                "{id}: cold step reached the owner: {asked:?}"
            );
            no_admission(&subject, id);
            assert_prices_pending(reply);
            None
        };

        publish_history(&harness, &fact);
        let next = if whole_run { 2 } else { 1 };
        let first = capture_verdict(&runner, &owner, &params, next).await;
        publish_history(&harness, &fact);
        let repeated = capture_verdict(&runner, &owner, &params, next + 1).await;

        let comparable = |mut body: Value| {
            if linked {
                assert_eq!(body["params"]["decision_id"], params["decision_id"]);
            } else {
                // Only the linked form has a selection id to reuse on a fresh ask.
                let id = body["params"]
                    .as_object_mut()
                    .unwrap()
                    .remove("decision_id");
                assert!(id.and_then(|id| id.as_str().map(str::to_owned)).is_some());
            }
            body
        };
        let [warm, first, repeated] = [warm, first, repeated].map(comparable);
        assert_eq!(first, warm, "{id}: first publication");
        assert_eq!(repeated, first, "{id}: identical publication");
        if whole_run {
            assert_eq!(warm["params"]["est_covers"], "run");
            assert_eq!(warm["params"]["est_cost_nanos"], RUN_PRICE_NANOS);
            assert_eq!(cold.map(comparable), Some(warm), "{id}: whole-run quote");
        } else {
            assert!(warm["params"].get("est_covers").is_none());
            assert_eq!(warm["params"]["est_cost_nanos"], STEP_WITH_HISTORY);
        }
        no_admission(&subject, id);
    }
}

#[tokio::test]
async fn strict_first_question_can_spend_after_loading_empty_history() {
    let _clock = crate::InjectedClock::set(NOW);
    let _profiles = ClearProfiles;
    let (subject, _) = setup_with_rates(true, [Some(5.0), Some(25.0)], &PRICES).await;
    let harness = subject.harness();
    let runner = strict_runner(&subject).await;
    let owner = Provider::register(&harness, strict_owner(), vec![Some(allow())]).await;
    let params = request("fixture-empty-history");
    reset_snapshot_for_test();
    assert_prices_pending(runner.call("route.account_for", &params).await);
    assert!(calls(&owner).is_empty());

    assert!(harness
        .store()
        .closed_task_usage(NOW as i64)
        .unwrap()
        .is_empty());
    refresh_cache(
        cache(),
        harness.store(),
        &harness.config_path_for_test(),
        NOW as i64,
        Some(&harness.credentials()),
    )
    .unwrap();
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(
        calls(&owner)[0]["params"]["est_cost_nanos"],
        STEP_WITH_RESERVE
    );
}

#[tokio::test]
async fn strict_first_question_can_spend_after_the_history_load_keeps_failing() {
    let _clock = crate::InjectedClock::set(NOW);
    let _profiles = ClearProfiles;
    let (subject, _) = setup_with_rates(true, [Some(5.0), Some(25.0)], &PRICES).await;
    let harness = subject.harness();
    let runner = strict_runner(&subject).await;
    let mut recovered = allow();
    recovered["hold_id"] = json!("fixture-history-recovered-hold");
    let owner = Provider::register(
        &harness,
        strict_owner(),
        vec![Some(allow()), Some(recovered)],
    )
    .await;
    owner.wait_for_startup_status().await;
    seed_closed_history(&harness);
    let ddl = |sql| {
        harness
            .store()
            .with_writer_for_test(|conn| conn.execute_batch(sql))
            .unwrap();
    };
    ddl("ALTER TABLE model_route_usage RENAME TO unavailable_usage");
    assert!(harness.store().closed_task_usage(NOW as i64).is_err());
    reset_snapshot_for_test();

    let id = "fixture-history-unavailable";
    let params = request(id);
    let _ = crate::logging::take_operator_warnings();
    tokio::time::pause();
    let began = tokio::time::Instant::now();
    let refresh = tokio::spawn(crate::task_profile_refresh::refresh_loop(
        cache(),
        Arc::clone(harness.store()),
        harness.config_path_for_test(),
        harness.credentials(),
    ));
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(61)).await;
    tokio::time::resume();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !crate::logging::take_operator_warnings()
            .iter()
            .any(|warning| warning.contains("task profile refresh failed"))
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the first history load failed");
    assert_prices_pending(runner.call("route.account_for", &params).await);
    assert!(calls(&owner).is_empty());
    no_admission(&subject, id);

    tokio::time::pause();
    tokio::time::sleep_until(began + Duration::from_secs(121)).await;
    tokio::time::resume();
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(
        calls(&owner)[0]["params"]["est_cost_nanos"],
        STEP_WITH_RESERVE
    );

    ddl("ALTER TABLE unavailable_usage RENAME TO model_route_usage");
    let fallback = cache().published_snapshot().unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(65)).await;
    tokio::time::resume();
    tokio::time::timeout(Duration::from_secs(5), async {
        while Arc::ptr_eq(&fallback, &cache().snapshot()) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the refresh recovered without a restart");
    let (ty, answer) = runner
        .call("route.account_for", &request("fixture-history-recovered"))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(
        calls(&owner)[1]["params"]["est_cost_nanos"],
        STEP_WITH_HISTORY
    );
    refresh.abort();
    let _ = refresh.await;
}

#[tokio::test]
async fn only_a_step_card_comparison_needs_profiles_and_empty_history_is_ready() {
    let _clock = crate::InjectedClock::set(NOW);
    let _profiles = ClearProfiles;
    for (id, whole_run) in [("fixture-step-card", false), ("fixture-run-card", true)] {
        let subject = setup_with_rates(true, [Some(5.0), Some(25.0)], &PRICES)
            .await
            .0;
        let harness = subject.harness();
        let owner =
            Provider::register(&harness, strict_owner(), vec![Some(card()), Some(allow())]).await;
        let runner = strict_runner(&subject).await;
        let params = if whole_run {
            linked_run_request(&harness, id).await
        } else {
            request(id)
        };
        let original = capture_verdict(&runner, &owner, &params, 0).await;
        let nanos = if whole_run {
            RUN_PRICE_NANOS
        } else {
            STEP_WITH_RESERVE
        };
        assert_eq!(original["params"]["est_cost_nanos"], nanos);

        // Keep the standing card so its live comparison, rather than a new
        // verdict, runs when the profile cache is unpublished.
        reset_snapshot_for_test();
        if !whole_run {
            assert_prices_pending(runner.call("route.account_for", &params).await);
            assert_eq!(calls(&owner), [original.clone()]);
            no_admission(&subject, id);
            publish_snapshot_for_test(Default::default());
        }
        granted(&runner, Reassign, &params).await;
        assert_eq!(calls(&owner), [original.clone(), original]);
    }
}

#[tokio::test]
async fn unsettled_step_card_waits_for_usage_history_after_reopen() {
    step_card_across_reopen(false).await;
}

#[tokio::test]
async fn unsettled_step_card_echo_keeps_its_choice_while_usage_history_loads() {
    step_card_across_reopen(true).await;
}

async fn step_card_across_reopen(echo: bool) {
    let _clock = crate::InjectedClock::set(NOW);
    let _profiles = ClearProfiles;
    let (subject, _) = setup_with_rates(true, [Some(5.0), Some(25.0)], &PRICES).await;
    let harness = subject.harness();
    let modules = owner_with(&["budget-limits-known/v1", BUDGET_STRICT_PLACEMENT_CAPABILITY]);
    let runner = opted_in(&subject).await;
    let mut replies = Vec::new();
    if echo {
        replies.push(Reply::Now(wait(json!(1731))));
    }
    replies.push(Reply::Now(card()));
    let tracker = Provider::script_tracking_bindings(&harness, modules.clone(), replies).await;
    seed_closed_history(&harness);
    let fact = harness
        .store()
        .get_facts()
        .unwrap()
        .into_iter()
        .find(|fact| {
            fact.provider_id == fixture::SUBSCRIPTION_PROVIDER && fact.model_id == "model-c"
        })
        .unwrap();
    publish_history(&harness, &fact);

    let id = "fixture-step-card-reopen";
    let mut params = request(id);
    if echo {
        params["choice"] = choice(runner.call("route.account_for", &params).await, Some(1731));
    }
    assert_eq!(
        refused(&runner, Reassign, &params).await["card_id"],
        "fixture-card"
    );
    let asked = calls(&tracker);
    assert_eq!(asked.len(), if echo { 2 } else { 1 });
    let initial = asked.last().unwrap();
    assert!(is_strict(initial));
    assert_eq!(initial["params"]["request_id"], id);
    assert_eq!(initial["params"]["est_cost_nanos"], STEP_WITH_HISTORY);
    assert!(initial["params"].get("est_covers").is_none());
    let bound = approvals(&subject);
    assert_eq!(bound.len(), 1);
    assert!(!bound[0].resolved);

    let reopened = spend_kit_tests::reopen_checkpoint(&harness, "step-card-reopen");
    assert_ne!(harness.store_path(), reopened.store_path());
    drop((subject, harness, runner, tracker));
    let (subject, _) = setup_with_harness(reopened.clone(), true, true).await;
    set_rates(&subject, [Some(5.0), Some(25.0)], &PRICES);
    reopened.credentials().lock().unwrap().spending_tracker =
        crate::routing_v1::budget::Budget::restore(reopened.store()).unwrap();
    let runner = opted_in(&subject).await;
    let replies = if echo {
        vec![]
    } else {
        vec![Reply::Now(card())]
    };
    let tracker = Provider::script_tracking_bindings(&reopened, modules, replies).await;
    reset_snapshot_for_test();
    assert!(cache().published_snapshot().is_none());
    let cold = runner.call("route.account_for", &params).await;
    if echo {
        assert_eq!(choice(cold, Some(1000)), params["choice"]);
    } else {
        assert_eq!(
            retry_class("account_selection_unavailable", &cold.1["detail"]),
            RetryClass::Transient
        );
        assert_prices_pending(cold);
    }
    assert!(calls(&tracker).is_empty());
    assert_eq!(approvals(&subject), bound);
    no_admission(&subject, id);

    publish_history(&reopened, &fact);
    if echo {
        // Publication makes the step price available, but doesn't establish
        // the restored card's terms. An echo must not poll that card.
        let warm = runner.call("route.account_for", &params).await;
        assert_eq!(choice(warm, Some(1000)), params["choice"]);
        assert!(calls(&tracker).is_empty());
    } else {
        assert_eq!(
            refused(&runner, Reassign, &params).await["card_id"],
            "fixture-card"
        );
        let repeated = calls(&tracker);
        assert_eq!(repeated.len(), 1, "{repeated:?}");
        let terms = |mut call: Value| {
            call["params"]
                .as_object_mut()
                .unwrap()
                .remove("decision_id");
            call
        };
        assert_eq!(terms(repeated[0].clone()), terms(initial.clone()));
    }
    assert_eq!(approvals(&subject), bound);
    no_admission(&subject, id);
}
