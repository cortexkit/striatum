use super::*;

mod merged_wait_tests;
use cortexkit_role_budget::SPENDING_UNSETTLED_CONSUMER;
use cortexkit_role_routing::{
    errors::{SpendingChoice, SpendingUnsettled},
    refusals::{retry_class, RetryClass},
    SPEND_CHECK_WAIT_CONSUMER,
};

pub(super) const DECLARATIONS: [&str; 3] = [
    FINAL_ON_RESUME,
    SPEND_CHECK_WAIT_CONSUMER,
    SPENDING_UNSETTLED_CONSUMER,
];

pub(super) async fn opted_in(subject: &KitSubject) -> Route {
    bind_reader(&subject.harness(), fixture::RUNNER_ONE, &DECLARATIONS).await
}

pub(super) fn wait(delay: Value) -> Value {
    json!({"decision":"wait", "retry_after_ms": delay})
}

pub(super) fn choice((ty, answer): (FrameType, Value), delay: Option<i64>) -> Value {
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "spending_unsettled", "{answer}");
    assert_eq!(answer.as_object().unwrap().len(), 3, "{answer}");
    assert_eq!(
        retry_class("spending_unsettled", &answer["detail"]),
        RetryClass::Transient
    );
    let opaque = answer["detail"]["choice"].as_str().unwrap();
    assert!(opaque.starts_with("v1:"), "{answer}");
    let expected = SpendingUnsettled::new(delay, SpendingChoice::new(opaque).unwrap());
    assert_eq!(answer["detail"], json!(expected));
    if let Some(delay) = delay {
        assert_eq!(answer["detail"]["retry_after_ms"], delay);
    }
    answer["detail"]["choice"].clone()
}

#[tokio::test]
async fn first_paid_wait_is_a_bare_error_on_both_surfaces_and_echo_does_not_allocate() {
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject).await;
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        wait_answer_tests::capable(),
        vec![
            Reply::Now(wait(json!(175))),
            Reply::Now(wait(json!(176))),
            Reply::Now(wait(json!(17_356))),
            Reply::Now(wait(json!(17_357))),
            Reply::Now(wait(json!("unreadable"))),
            Reply::Now(wait(json!(299))),
            Reply::Now(json!({"decision":"wait"})),
            Reply::Now(wait(json!(301))),
        ],
    )
    .await;
    let mut choices = Vec::new();
    for (index, (delay, next_delay)) in [
        (Some(175), 176),
        (Some(17_356), 17_357),
        (None, 299),
        (None, 301),
    ]
    .into_iter()
    .enumerate()
    {
        let id = format!("fixture-first-wait-{index}");
        let mut params = request(&id);
        if index % 2 == 1 {
            params["caller"] = json!({"runner":fixture::RUNNER_ONE});
        }
        let issued = choice(runner.call("route.account_for", &params).await, delay);
        assert!(!choices.contains(&issued));
        choices.push(issued.clone());
        no_admission(&subject, &id);
        params["choice"] = issued.clone();
        assert_eq!(
            choice(
                runner.call("route.account_for", &params).await,
                Some(next_delay)
            ),
            issued
        );
        no_admission(&subject, &id);
    }
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 8, "{calls:?}");
    assert!(calls.iter().all(|call| call["method"] == "budget.verdict"));
    for pair in calls.chunks_exact(2) {
        let mut initial = pair[0].clone();
        let mut repeated = pair[1].clone();
        initial["params"]
            .as_object_mut()
            .unwrap()
            .remove("decision_id");
        repeated["params"]
            .as_object_mut()
            .unwrap()
            .remove("decision_id");
        assert_eq!(initial, repeated);
    }
}

#[tokio::test]
async fn a_fork_wait_never_borrows_the_parent_grant() {
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject).await;
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        wait_answer_tests::capable(),
        vec![
            Reply::Now(allow()),
            Reply::Now(wait(json!(1731))),
            Reply::Now(wait(json!(1731))),
        ],
    )
    .await;
    let (parent, _) = start_continuation(&runner, "fixture-wait-parent").await;
    for caller_bearing in [false, true] {
        let id = format!("fixture-wait-fork-{caller_bearing}");
        let mut child = request(&id);
        child["fork_of"] = json!({"admission_id":"fixture-wait-parent"});
        child["hold_wait_max_s"] = json!(0);
        if caller_bearing {
            child["caller"] = json!({"runner":fixture::RUNNER_ONE});
        }
        choice(runner.call("route.account_for", &child).await, Some(1731));
        assert_eq!(
            owner.calls.lock().unwrap().last().unwrap()["params"]["request_id"],
            id
        );
        no_admission(&subject, &id);
    }
    assert_eq!(parent["budget_hold"]["hold_id"], HOLD);
    assert_eq!(owner.calls.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn a_wait_neither_resolves_the_card_nor_retires_its_remembered_refusal() {
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject).await;
    let owner = Provider::script_tracking_bindings(
        &subject.harness(),
        wait_answer_tests::capable(),
        vec![
            Reply::Now(
                json!({"decision":"pending", "limit":limit(), "card_id":"fixture-wait-card"}),
            ),
            Reply::Now(wait(json!(1731))),
            Reply::Refuse("unavailable"),
        ],
    )
    .await;
    let harness = subject.harness();
    let records = || {
        harness
            .store()
            .account_read(|tx| tx.load_spending_records())
            .unwrap()
    };
    let id = "fixture-wait-with-card";
    let params = request(id);
    let (frame, refusal) = runner.call("route.account_for", &params).await;
    assert_eq!(frame, FrameType::Error, "{refusal}");
    assert_eq!(refusal["code"], "spend_limit_reached", "{refusal}");
    let before = records();
    assert_eq!(before.approvals().len(), 1);
    choice(runner.call("route.account_for", &params).await, Some(1731));
    assert_eq!(records().approvals(), before.approvals());
    let (frame, silent) = runner.call("route.account_for", &params).await;
    assert_eq!(frame, FrameType::Error, "{silent}");
    assert_eq!(silent, refusal);
    assert_eq!(records().approvals(), before.approvals());
    no_admission(&subject, id);
    assert_eq!(owner.calls.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn legacy_warm_up_and_mixed_verdicts_stay_on_their_own_channels() {
    let (subject, legacy) = setup(true, true).await;
    let runner = opted_in(&subject).await;
    let trace = BindingTrace::default();
    let owner = Provider::script_with_binding_trace(
        &subject.harness(),
        wait_answer_tests::capable(),
        vec![Reply::Now(allow()), Reply::Now(allow())],
        Some(trace.clone()),
    )
    .await;
    owner.warm_received.notified().await;
    let legacy_params = request("fixture-legacy-channel");
    let opted_params = request("fixture-opted-channel");
    let (legacy_reply, opted_reply) = tokio::join!(
        legacy.call("route.account_for", &legacy_params),
        runner.call("route.account_for", &opted_params),
    );
    assert_eq!(legacy_reply.0, FrameType::Response, "{}", legacy_reply.1);
    assert_eq!(opted_reply.0, FrameType::Response, "{}", opted_reply.1);
    let trace = trace.lock().unwrap();
    let [warm, first, second] = trace.as_slice() else {
        panic!("{trace:?}")
    };
    assert_eq!(warm.0, "spend.limits.status");
    assert_eq!(warm.2, json!(["limits-known/v1", "open-spend-limit/v1"]));
    let calls = owner.calls.lock().unwrap();
    let (legacy, opted) = if calls[0]["params"]["request_id"] == "fixture-legacy-channel" {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(legacy.0, "budget.verdict");
    assert_eq!(legacy.1, warm.1);
    assert_eq!(legacy.2, warm.2);
    assert_eq!(opted.0, "budget.verdict");
    assert_ne!(opted.1, legacy.1);
    assert_eq!(
        opted.2,
        json!([
            "limits-known/v1",
            "open-spend-limit/v1",
            SPENDING_UNSETTLED_CONSUMER
        ])
    );
}

#[tokio::test]
async fn a_cold_open_timeout_is_silence_and_a_separate_warm_up_opens_the_next_channel() {
    let _deadline = RealVerdictDeadline::keep();
    let (subject, legacy) = setup(true, true).await;
    let runner = opted_in(&subject).await;
    let (gate, mut opens) = tokio::sync::mpsc::unbounded_channel();
    let trace = BindingTrace::default();
    let owner = Provider::script_with_open_gate(
        &subject.harness(),
        wait_answer_tests::capable(),
        vec![
            Reply::Now(json!({"decision":"allow","limits":"none"})),
            Reply::Now(wait(json!(1731))),
        ],
        Some(trace.clone()),
        Some(gate),
    )
    .await;
    owner.warm_received.notified().await;
    assert_eq!(
        legacy
            .call("route.account_for", &request("fixture-none"))
            .await
            .0,
        FrameType::Response
    );
    assert!(
        opens.try_recv().is_err(),
        "legacy activity cannot warm the opted-in channel"
    );
    let params = request("fixture-cold-open");
    let (reply, cold) = tokio::join!(runner.call("route.account_for", &params), async {
        let cold = opens.recv().await.unwrap();
        Provider::advance_past_deadline().await;
        cold
    });
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    assert!(reply.1["result"].get("budget_hold").is_none());
    assert_eq!(
        owner.calls.lock().unwrap().len(),
        1,
        "opening did not dispatch the verdict"
    );
    let capabilities = json!([
        "limits-known/v1",
        "open-spend-limit/v1",
        SPENDING_UNSETTLED_CONSUMER
    ]);
    assert_eq!(cold.0["consumer_capabilities"], capabilities);
    cold.2.send(()).unwrap();

    let warm = opens.recv().await.unwrap();
    assert_eq!(warm.0["consumer_capabilities"], capabilities);
    assert_ne!(warm.1, cold.1);
    assert_eq!(
        owner.calls.lock().unwrap().len(),
        1,
        "warm-up sent no verdict"
    );
    warm.2.send(()).unwrap();

    let reply = runner
        .call("route.account_for", &request("fixture-after-warm-open"))
        .await;
    choice(reply, Some(1731));
    let trace = trace.lock().unwrap();
    assert_eq!(trace.last().unwrap().1, warm.1, "{trace:?}");
    assert_eq!(owner.calls.lock().unwrap().len(), 2);
    assert!(opens.try_recv().is_err(), "the warmed binding was reused");
}

#[tokio::test]
async fn a_loss_of_strict_placement_while_opening_vetoes_the_first_frame() {
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject).await;
    let modules = wait_answer_tests::capable();
    let budget = wait_answer_tests::tracked(&subject);
    let (gate, mut opens) = tokio::sync::mpsc::unbounded_channel();
    let owner = Provider::script_with_open_gate(
        &subject.harness(),
        modules.clone(),
        vec![Reply::Now(allow())],
        Some(BindingTrace::default()),
        Some(gate),
    )
    .await;
    let params = request("fixture-open-veto");
    let (reply, ()) = tokio::join!(runner.call("route.account_for", &params), async {
        let (open, _, resume) = opens.recv().await.unwrap();
        assert!(open["consumer_capabilities"]
            .as_array()
            .unwrap()
            .contains(&json!(SPENDING_UNSETTLED_CONSUMER)));
        let mut changed = modules;
        changed[0]["capabilities"]["provides"]
            .as_array_mut()
            .unwrap()
            .retain(|cap| cap != cortexkit_role_budget::BUDGET_STRICT_PLACEMENT_CAPABILITY);
        budget.observe_catalog(&changed, Some(true), &owner.consumer);
        resume.send(()).unwrap();
    });
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    assert_eq!(reply.1["detail"]["cause"], "spending_tracker_update_needed");
    assert!(owner.calls.lock().unwrap().is_empty());
    no_admission(&subject, "fixture-open-veto");
}

#[tokio::test]
async fn a_drain_refusal_does_not_resend_and_the_next_attempt_uses_a_fresh_route() {
    let (subject, _) = setup(true, true).await;
    let runner = opted_in(&subject).await;
    let trace = BindingTrace::default();
    let owner = Provider::script_with_binding_trace(
        &subject.harness(),
        wait_answer_tests::capable(),
        vec![
            Reply::Refuse(subc_protocol::error_codes::MODULE_RELOADING),
            Reply::Now(wait(json!(1731))),
        ],
        Some(trace.clone()),
    )
    .await;
    let id = "fixture-draining-open";
    let params = request(id);
    wait_answer_tests::assert_wait(runner.call("route.account_for", &params).await);
    assert_eq!(owner.calls.lock().unwrap().len(), 1);
    no_admission(&subject, id);
    choice(runner.call("route.account_for", &params).await, Some(1731));
    let trace = trace.lock().unwrap();
    let checks: Vec<_> = trace
        .iter()
        .filter(|(method, _, _)| method == "budget.verdict")
        .collect();
    assert_eq!(checks.len(), 2, "{trace:?}");
    assert_ne!(
        checks[0].1, checks[1].1,
        "the failed handle cannot be reused"
    );
    assert_eq!(checks[0].2, checks[1].2);
}

#[tokio::test]
async fn a_wait_from_an_undeclared_owner_checkpoints_set_before_the_next_outage() {
    use striatum_store::{ModelSpendCatalog, ModelSpendLimits, ModelSpendState};

    let (subject, _) = setup(true, true).await;
    let harness = subject.harness();
    harness
        .store()
        .put_model_spend_state(&ModelSpendState {
            catalog: Some(ModelSpendCatalog::LimitsKnown),
            owner_module_id: Some(BUDGET_MODULE.into()),
            limits: ModelSpendLimits::None,
            multiple_owners: false,
        })
        .unwrap();
    harness.credentials().lock().unwrap().spending_tracker =
        crate::routing_v1::budget::Budget::restore(harness.store()).unwrap();
    let runner = opted_in(&subject).await;
    let modules = wait_answer_tests::capable();
    let trace = BindingTrace::default();
    let owner = Provider::script_with_binding_trace(
        &subject.harness(),
        modules.clone(),
        vec![Reply::Now(wait(json!(1731)))],
        Some(trace.clone()),
    )
    .await;
    let budget = wait_answer_tests::tracked(&subject);
    assert!(budget.may_go_on_without_verdict());
    let mut undeclared = modules.clone();
    undeclared[0]["capabilities"]["provides"]
        .as_array_mut()
        .unwrap()
        .retain(|cap| cap != cortexkit_role_budget::LIMITS_KNOWN_CAPABILITY);
    budget.observe_catalog(&undeclared, Some(false), &owner.consumer);
    let id = "fixture-undeclared-wait";
    choice(
        runner.call("route.account_for", &request(id)).await,
        Some(1731),
    );
    no_admission(&subject, id);
    assert!(trace
        .lock()
        .unwrap()
        .iter()
        .any(|(method, _, caps)| method == "budget.verdict"
            && caps == &json!(["open-spend-limit/v1", SPENDING_UNSETTLED_CONSUMER])));
    assert_eq!(
        subject
            .harness()
            .store()
            .model_spend_state()
            .unwrap()
            .limits,
        ModelSpendLimits::Set
    );

    let reopened =
        spend_kit_tests::reopen_checkpoint(&subject.harness(), "fixture-undeclared-wait-reopen");
    let (fresh, _) = setup_with_harness(reopened.clone(), true, true).await;
    reopened.credentials().lock().unwrap().spending_tracker =
        crate::routing_v1::budget::Budget::restore(reopened.store()).unwrap();
    let runner = opted_in(&fresh).await;
    let _silent = Provider::script_tracking_bindings(
        &fresh.harness(),
        modules,
        vec![Reply::Refuse("unavailable")],
    )
    .await;
    wait_answer_tests::assert_wait(
        runner
            .call("route.account_for", &request("fixture-outage-after-wait"))
            .await,
    );
    no_admission(&fresh, "fixture-outage-after-wait");
}
