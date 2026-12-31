use super::*;

#[tokio::test]
async fn held_reply_timeout_follows_a_handler_until_the_test_drops_it() {
    use crate::test_thread_state::waiting_for_held_replies;

    let guard = HeldReplyTimeout::extend();
    let (observed, on_handler) = tokio::sync::oneshot::channel();
    let (resume, after_drop) = tokio::sync::oneshot::channel();
    let handler = crate::run_route_handler_off_async_workers(async move {
        observed.send(waiting_for_held_replies()).unwrap();
        after_drop.await.unwrap();
        Ok(waiting_for_held_replies())
    });
    let (still_extended, was_extended) = tokio::join!(handler, async {
        let was_extended = on_handler.await.unwrap();
        drop(guard);
        resume.send(()).unwrap();
        was_extended
    });
    assert!(was_extended);
    assert!(!still_extended.unwrap());
    assert!(!waiting_for_held_replies());
}

pub(super) async fn wait_for_warm_ups(owner: &Provider, count: usize) {
    let result = tokio::time::timeout(Duration::from_secs(30), async {
        while owner.warm_ups.lock().unwrap().len() < count {
            owner.warm_received.notified().await;
        }
    })
    .await;
    assert!(result.is_ok(), "owner did not receive warm-up {count}");
}

fn assert_owner_warning(reason: &str) {
    let lines = crate::logging::take_operator_warnings();
    let warnings: Vec<_> = lines
        .iter()
        .filter(|line| line.contains("WARN: budget/v1 owner unavailable"))
        .collect();
    assert_eq!(warnings.len(), 1, "{lines:?}");
    assert!(
        warnings[0].contains(&format!("reason={reason:?}")),
        "{lines:?}"
    );
}

#[tokio::test]
async fn new_owner_gets_one_status_call_before_any_verdict() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(&subject.harness(), running_owner(), vec![Some(allow())]).await;
    subject
        .harness()
        .credentials()
        .lock()
        .unwrap()
        .spending_tracker
        .replace_catalog(&running_owner(), &owner.consumer);
    wait_for_warm_ups(&owner, 1).await;
    assert!(owner.calls.lock().unwrap().is_empty());

    let (ty, answer) = runner
        .call("route.account_for", &request("fixture-warm-owner"))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["budget_hold"]["hold_id"], HOLD);
    assert_eq!(
        *owner.warm_ups.lock().unwrap(),
        [json!({"method":"spend.limits.status","params":{}})]
    );
    assert_eq!(owner.calls.lock().unwrap()[0]["method"], "budget.verdict");
}

#[tokio::test]
async fn same_owner_gaining_limits_known_warms_and_uses_a_new_binding() {
    let (subject, runner) = setup(true, true).await;
    let trace = BindingTrace::default();
    let allow = || Reply::Now(json!({"decision":"allow"}));
    let owner = Provider::script_with_binding_trace(
        &subject.harness(),
        running_owner(),
        vec![allow(), allow()],
        Some(trace.clone()),
    )
    .await;
    wait_for_warm_ups(&owner, 1).await;
    let (ty, answer) = runner
        .call("route.account_for", &request("fixture-before-limits-known"))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");

    let upgraded = unpriced_tests::owner_with(&["budget-limits-known/v1"]);
    subject
        .harness()
        .credentials()
        .lock()
        .unwrap()
        .spending_tracker
        .replace_catalog(&upgraded, &owner.consumer);
    wait_for_warm_ups(&owner, 2).await;
    let (ty, answer) = runner
        .call("route.account_for", &request("fixture-after-limits-known"))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");

    let trace = trace.lock().unwrap();
    let [warm_old, check_old, warm_new, check_new] = trace.as_slice() else {
        panic!("expected one warm-up and verdict on each binding: {trace:?}");
    };
    assert_eq!(warm_old.0, "spend.limits.status");
    assert_eq!(warm_new.0, "spend.limits.status");
    assert_eq!(check_old.0, "budget.verdict");
    assert_eq!(check_new.0, "budget.verdict");
    assert_eq!(warm_old.1, check_old.1);
    assert_eq!(warm_new.1, check_new.1);
    let legacy = json!(["open-spend-limit/v1"]);
    let capable = json!(["limits-known/v1", "open-spend-limit/v1"]);
    assert_eq!(warm_old.2, legacy);
    assert_eq!(check_old.2, legacy);
    assert_eq!(warm_new.2, capable);
    assert_eq!(check_new.2, capable);
    assert_ne!(warm_old.1, warm_new.1);
}

#[tokio::test]
async fn reply_learns_only_from_the_declaration_on_its_own_send() {
    let _held_replies = HeldReplyTimeout::extend();
    let (subject, runner) = setup(true, true).await;
    let trace = BindingTrace::default();
    let capable = unpriced_tests::owner_with(&["budget-limits-known/v1"]);
    let (release, outstanding) = tokio::sync::oneshot::channel();
    let none = json!({"decision":"allow","limits":"none"});
    let owner = Provider::script_with_binding_trace(
        &subject.harness(),
        capable.clone(),
        vec![Reply::Wait(outstanding), Reply::Now(none.clone())],
        Some(trace.clone()),
    )
    .await;
    let credentials = subject.harness().credentials();
    let budget = credentials.lock().unwrap().spending_tracker.clone();
    wait_for_warm_ups(&owner, 1).await;
    budget.replace_catalog(&running_owner(), &owner.consumer);
    wait_for_warm_ups(&owner, 2).await;

    let params = request("fixture-limits-in-flight");
    let ((ty, answer), ()) = tokio::join!(runner.call("route.account_for", &params), async {
        owner.received.notified().await;
        // Without catalog_complete, the missing capability doesn't end the
        // installation. A generation change must not mask a stale declaration.
        budget.replace_catalog(&capable, &owner.consumer);
        release.send(none).unwrap();
    });
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert!(
        !budget.may_go_on_without_verdict(),
        "a reply on the old binding cannot teach none"
    );
    wait_for_warm_ups(&owner, 3).await;
    let (ty, answer) = runner
        .call("route.account_for", &request("fixture-limits-current"))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert!(budget.may_go_on_without_verdict());
    let trace = trace.lock().unwrap();
    let checks: Vec<_> = trace
        .iter()
        .filter(|(method, _, _)| method == "budget.verdict")
        .collect();
    assert_eq!(checks.len(), 2);
    assert_eq!(checks[0].2, json!(["open-spend-limit/v1"]));
    assert_eq!(
        checks[1].2,
        json!(["limits-known/v1", "open-spend-limit/v1"])
    );
}

#[tokio::test]
async fn approval_readability_and_limits_decoding_are_independent() {
    let (subject, runner) = setup(true, true).await;
    let capable = unpriced_tests::owner_with(&["budget-limits-known/v1"]);
    let none = json!({"decision":"allow","limits":"none"});
    let mut invalid_approval = none.clone();
    invalid_approval["approval"] = json!({"elicitation_id":"fixture-card"});
    let mut malformed_word = allow();
    malformed_word["limits"] = json!({"not":"a limits word"});
    let refusal = json!({"decision":"refuse", "limit":limit(), "limits":[]});
    let _owner = Provider::script_with_binding_trace(
        &subject.harness(),
        capable,
        vec![
            Reply::Now(invalid_approval),
            Reply::Now(none.clone()),
            Reply::Now(malformed_word),
            Reply::Now(none),
            Reply::Now(refusal),
        ],
        Some(BindingTrace::default()),
    )
    .await;
    let budget = subject
        .harness()
        .credentials()
        .lock()
        .unwrap()
        .spending_tracker
        .clone();

    let (ty, answer) = runner
        .call("route.account_for", &request("fixture-invalid-approval"))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert!(answer["result"].get("budget_hold").is_none());
    assert!(!budget.may_go_on_without_verdict());

    runner
        .call("route.account_for", &request("fixture-known-none"))
        .await;
    assert!(budget.may_go_on_without_verdict());
    let (ty, answer) = runner
        .call("route.account_for", &request("fixture-malformed-word"))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["budget_hold"]["hold_id"], HOLD);
    assert!(!budget.may_go_on_without_verdict());

    runner
        .call("route.account_for", &request("fixture-reset-to-none"))
        .await;
    assert!(budget.may_go_on_without_verdict());
    let (ty, answer) = runner
        .call(
            "route.account_for",
            &request("fixture-malformed-word-refusal"),
        )
        .await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "spend_limit_reached");
    assert!(!budget.may_go_on_without_verdict());
}

fn stall_first_tightening(
    subject: &KitSubject,
) -> (
    crate::routing_v1::budget::Budget,
    Arc<tokio::sync::Notify>,
    tokio::sync::oneshot::Sender<()>,
) {
    use striatum_store::{ModelSpendCatalog, ModelSpendLimits, ModelSpendState};

    let (release, stalled) = tokio::sync::oneshot::channel();
    let stalled = Mutex::new(Some(stalled));
    let saving = Arc::new(tokio::sync::Notify::new());
    let budget = crate::routing_v1::budget::Budget::with_checkpoint_for_test(
        ModelSpendState {
            catalog: Some(ModelSpendCatalog::LimitsKnown),
            owner_module_id: Some(BUDGET_MODULE.into()),
            limits: ModelSpendLimits::None,
            multiple_owners: false,
        },
        {
            let saving = saving.clone();
            move |record| {
                let Some(stalled) = stalled.lock().unwrap().take() else {
                    return true;
                };
                assert_eq!(record.limits, ModelSpendLimits::Set);
                saving.notify_one();
                let _ = stalled.blocking_recv();
                false
            }
        },
    );
    subject
        .harness()
        .credentials()
        .lock()
        .unwrap()
        .spending_tracker = budget.clone();
    (budget, saving, release)
}

#[tokio::test]
async fn a_stalled_then_failed_checkpoint_does_not_discard_a_final_held_allow() {
    let (subject, runner) = setup(true, true).await;
    let (budget, saving, release) = stall_first_tightening(&subject);
    let owner = Provider::script_with_binding_trace(
        &subject.harness(),
        unpriced_tests::owner_with(&["budget-limits-known/v1"]),
        vec![Reply::Now(allow())],
        Some(BindingTrace::default()),
    )
    .await;
    wait_for_warm_ups(&owner, 1).await;
    assert!(budget.may_go_on_without_verdict());

    let params = request("fixture-final-checkpoint-deadline");
    let checking = runner.call("route.account_for", &params);
    tokio::pin!(checking);
    tokio::select! {
        response = &mut checking => panic!("the final tightening hasn't saved: {response:?}"),
        _ = saving.notified() => {}
    }
    // An independent check that gets no verdict must see the limit before SQLite does.
    assert!(!budget.may_go_on_without_verdict());
    release.send(()).unwrap();
    let (ty, response) = checking.await;
    assert_eq!(ty, FrameType::Response, "{response}");
    assert_eq!(response["result"]["budget_hold"]["hold_id"], HOLD);
}

#[tokio::test]
async fn recovery_lookup_sends_the_extension_while_its_checkpoint_is_stalled() {
    let _held_replies = HeldReplyTimeout::extend();
    let (subject, runner) = setup(true, false).await;
    let (budget, saving, release) = stall_first_tightening(&subject);
    let mut none = allow();
    none["limits"] = json!("none");
    let (answer_extension, extension_answer) = tokio::sync::oneshot::channel();
    let owner = Provider::script_with_binding_trace(
        &subject.harness(),
        unpriced_tests::owner_with(&[
            "budget-limits-known/v1",
            cortexkit_role_budget::BUDGET_RUN_ESTIMATE_CAPABILITY,
            cortexkit_role_budget::BUDGET_STRICT_PLACEMENT_CAPABILITY,
        ]),
        vec![
            Reply::Now(none),
            Reply::Now(allow()),
            Reply::Wait(extension_answer),
        ],
        Some(BindingTrace::default()),
    )
    .await;
    wait_for_warm_ups(&owner, 1).await;
    let first = account_change_tests::started(&runner).await;
    owner.received.notified().await;
    account_change_tests::key_refused(&runner, &first).await;
    budget.forget_holds_for_test();
    let moved = account_change_tests::under_pin("fixture-moved", "reassign", &first);
    let checking = runner.call("route.account_for", &moved);
    tokio::pin!(checking);
    tokio::select! {
        response = &mut checking => panic!("the extension hasn't answered: {response:?}"),
        _ = async {
            saving.notified().await;
            loop {
                let received = owner.received.notified();
                if owner.calls.lock().unwrap().len() == 3 {
                    break;
                }
                received.await;
            }
        } => {}
    }
    assert!(!budget.may_go_on_without_verdict());
    assert_eq!(owner.calls.lock().unwrap()[2]["params"]["hold_id"], HOLD);
    release.send(()).unwrap();
    answer_extension
        .send(json!({"decision":"refuse", "limit":limit()}))
        .unwrap();
    let (ty, response) = checking.await;
    assert_eq!(ty, FrameType::Error, "{response}");
    assert_eq!(response["code"], "spend_limit_reached");
}

#[tokio::test]
async fn timed_out_verdict_warns_with_reason_and_warms_again() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![None, Some(allow())],
    )
    .await;
    wait_for_warm_ups(&owner, 1).await;
    let params = request("fixture-warm-after-timeout");
    let ((ty, answer), ()) = tokio::join!(
        runner.call("route.account_for", &params),
        owner.expire_verdict(),
    );
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert!(answer["result"].get("budget_hold").is_none());
    assert_owner_warning("timed_out");
    wait_for_warm_ups(&owner, 2).await;

    let (ty, answer) = runner
        .call("route.account_for", &request("fixture-warm-recovered"))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["budget_hold"]["hold_id"], HOLD);
    assert_eq!(owner.warm_ups.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn refused_verdict_warns_once_with_the_owners_code() {
    let (subject, runner) = setup(true, true).await;
    let _owner = Provider::script(
        &subject.harness(),
        running_owner(),
        vec![
            Reply::Refuse("owner_refused_test"),
            Reply::Refuse("not_permitted"),
        ],
    )
    .await;
    for id in ["fixture-warm-refused-first", "fixture-warm-refused-second"] {
        let (ty, answer) = runner.call("route.account_for", &request(id)).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        assert!(answer["result"].get("budget_hold").is_none());
    }
    assert_owner_warning("owner_refused_test");
}

async fn assert_paid_admission_without_budget_reply(id: &str, body: &'static [u8], reason: &str) {
    let (subject, runner) = setup(true, true).await;
    let owner =
        Provider::script(&subject.harness(), running_owner(), vec![Reply::Wire(body)]).await;
    let (ty, answer) = runner.call("route.account_for", &request(id)).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["account"]["method"], "apikey");
    assert!(answer["result"].get("budget_hold").is_none(), "{answer}");
    assert_owner_warning(reason);
    assert_eq!(owner.calls.lock().unwrap()[0]["method"], "budget.verdict");
}

#[tokio::test]
async fn body_refusal_warns_with_owner_code_and_admits_without_hold() {
    assert_paid_admission_without_budget_reply(
        "fixture-body-refusal",
        br#"{"code":"not_permitted","message":"Owner refused the request"}"#,
        "not_permitted",
    )
    .await;
}

#[tokio::test]
async fn bare_verdict_is_unreadable_and_admits_without_hold() {
    assert_paid_admission_without_budget_reply(
        "fixture-bare-verdict",
        br#"{"decision":"allow","hold_id":"not-an-envelope","hold_expires_at_ms":1900000000000}"#,
        "unreadable_answer",
    )
    .await;
}

#[tokio::test]
async fn verdict_with_extra_envelope_member_is_unreadable_and_admits_without_hold() {
    assert_paid_admission_without_budget_reply(
        "fixture-extra-envelope-member",
        br#"{"result":{"decision":"allow","hold_id":"not-a-sole-result","hold_expires_at_ms":1900000000000},"extra":true}"#,
        "unreadable_answer",
    )
    .await;
}

#[tokio::test]
async fn non_string_limit_reason_is_unreadable_and_admits_without_hold() {
    assert_paid_admission_without_budget_reply(
        "fixture-malformed-reason",
        br#"{"result":{"decision":"refuse","limit":{"scope":"overall","period":"day","limit_nanos":10000,"spent_nanos":10000,"resets_at_ms":1900000000000,"reason":17}}}"#,
        "unreadable_answer",
    )
    .await;
}

#[tokio::test]
async fn valid_limit_reason_is_forwarded_in_spending_refusal_detail() {
    let (subject, runner) = setup(true, true).await;
    let limit = json!({
        "scope":"overall", "period":"day", "limit_nanos":10000, "spent_nanos":10000,
        "resets_at_ms":EXPIRES, "reason":"totals_unsynced"
    });
    let _owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(json!({"decision":"refuse", "limit":limit}))],
    )
    .await;
    let id = "fixture-valid-limit-reason";
    let (ty, answer) = runner.call("route.account_for", &request(id)).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "spend_limit_reached", "{answer}");
    assert_eq!(answer["detail"], json!({"limit":limit}));
    no_admission(&subject, id);
}
