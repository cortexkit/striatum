use super::*;

#[tokio::test]
async fn delegated_provider_change_does_not_grant_an_old_paid_choice() {
    use first_wait_tests::{choice, wait, DECLARATIONS};

    let _clock = crate::InjectedClock::set(classes::NOW);
    let harness = roster(false);
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[KEY]}));
    let caller = harness.bind(reserved(classes::OWNER), Some(ID)).await;
    let runner = bind_reader(&harness, classes::RUNNER, &DECLARATIONS).await;
    let tracker = Provider::script_tracking_bindings(
        &harness,
        wait_answer_tests::capable(),
        vec![Reply::Now(wait(json!(613))), Reply::Now(allow())],
    )
    .await;
    let mut request = demand();
    request["pin"] = json!(KEY_PIN);
    let paid = result(caller.call("route.select", &request).await);
    assert!(!limit_bit(&harness, &paid));
    let id = "delegated-changed-choice";
    let mut admission = admission(&json!({"answer":paid}), id);
    let issued = choice(
        runner.call("route.account_for", &admission).await,
        Some(613),
    );

    daemon.set(ID, json!({"delegated_providers":[PLAN]}));
    daemon.changed(ID).await;
    request["pin"] = json!(PLAN_PIN);
    let covered = result(caller.call("route.select", &request).await);
    assert!(limit_bit(&harness, &covered));
    admission["provider"] = json!(PLAN);
    admission["model"] = covered["route"]["model"].clone();
    admission["decision_id"] = covered["decision_id"].clone();
    admission["choice"] = issued.clone();
    assert_eq!(
        choice(
            runner.call("route.account_for", &admission).await,
            Some(1000)
        ),
        issued
    );
    assert_eq!(tracker.calls.lock().unwrap().len(), 1);
    assert!(harness
        .store()
        .v1_admission(&format!("reserved:{}", classes::RUNNER), id)
        .unwrap()
        .is_none());

    admission.as_object_mut().unwrap().remove("choice");
    let admitted = result(runner.call("route.account_for", &admission).await);
    assert_eq!(
        admitted["account"]["credential_id"], "oauth:test",
        "{admitted}"
    );
    assert!(admitted.get("budget_hold").is_none(), "{admitted}");
    assert_eq!(tracker.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn delegated_covered_work_keeps_both_restrictions_after_reopen() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let harness = roster(false);
    declare_fixture_decision_accounts(&mut harness.credentials().lock().unwrap(), classes::RUNNER);
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[PLAN, KEY]}));
    let caller = harness.bind(reserved(classes::OWNER), Some(ID)).await;
    let mut request = demand();
    request["cost"] = json!("nothing_extra");
    let selected = result(caller.call("route.select", &request).await);
    assert_eq!(selected["route"]["provider"], PLAN, "{selected}");
    assert!(limit_bit(&harness, &selected));

    let mut panel = panel_request();
    panel["cost"] = request["cost"].clone();
    let answer = result(caller.call("route.select_panel", &panel).await);
    let seats = answer["seats"].as_array().unwrap();
    assert_eq!(seats.len(), 1, "{answer}");
    assert_eq!(seats[0]["answer"]["route"]["provider"], PLAN, "{answer}");
    let seat = &seats[0];
    for selected in [&selected, &seat["answer"]] {
        let bound = harness
            .store()
            .bound_decision(selected["decision_id"].as_str().unwrap())
            .unwrap()
            .unwrap();
        assert!(bound.facts.project_nonpayable, "{selected}");
        assert!(bound.facts.cost_restriction.is_some(), "{selected}");
    }

    daemon.set(ID, json!({"delegated_providers":[KEY]}));
    daemon.changed(ID).await;
    let (_, refused) = caller.call("route.select", &request).await;
    assert_eq!(
        refused["detail"]["reason"], "none_without_extra_cost",
        "{refused}"
    );
    request["pin"] = json!(PLAN_PIN);
    let (_, refused) = caller.call("route.select", &request).await;
    assert_eq!(refused["detail"]["reason"], "project_settings", "{refused}");
    for estimate in [false, true] {
        panel["estimate"] = json!(estimate);
        let answer = result(caller.call("route.select_panel", &panel).await);
        assert_eq!(answer["seats"], json!([]), "{answer}");
        let causes = answer["shortfall"]["detail"]["causes"].as_array().unwrap();
        let plan = causes
            .iter()
            .find(|cause| cause["model"] == PLAN_PIN)
            .unwrap();
        assert_eq!(plan["reason"], "project_settings", "{answer}");
        assert!(
            causes.iter().any(|cause| cause["model"] == KEY_PIN
                && cause["detail"]["detail"]["reason"] == "none_without_extra_cost"),
            "{answer}"
        );
    }

    let panel_id = answer["panel_id"].as_str().unwrap();
    let principal = format!("reserved:{}", classes::OWNER);
    let saved = harness.store().v1_panel(panel_id, &principal).unwrap();
    let replacement = result(
        caller
            .call(
                "route.select_panel",
                &json!({"replace":{"panel_id":panel_id,"slot":0}}),
            )
            .await,
    );
    assert_eq!(replacement["cause"], "no_candidate", "{replacement}");
    assert_eq!(
        harness.store().v1_panel(panel_id, &principal).unwrap(),
        saved
    );

    let reopened = spend_kit_tests::reopen_checkpoint(&harness, "delegated-covered-reopen");
    let config = harness.config.lock().unwrap().clone();
    reopened.replace_settings(|settings| *settings = config);
    reopened.set_credentials(harness.credentials().lock().unwrap().clone());
    classes::oauth_reading(10.0);
    let runner = reopened.bind(reserved(classes::RUNNER), None).await;
    let allowed = result(
        runner
            .call(
                "route.account_for",
                &admission(seat, "reopened-covered-seat"),
            )
            .await,
    );
    assert_eq!(
        allowed["account"]["credential_id"], "oauth:test",
        "{allowed}"
    );
    assert!(allowed.get("budget_hold").is_none(), "{allowed}");
    classes::oauth_reading(100.0);
    let (frame, refused) = runner
        .call(
            "route.account_for",
            &admission(seat, "reopened-covered-quota"),
        )
        .await;
    assert_eq!(frame, FrameType::Error, "{refused}");
    assert_eq!(refused["code"], "account_pool_exhausted", "{refused}");

    reopened.store().prune_v1_decisions(i64::MAX, 10).unwrap();
    let id = selected["decision_id"].as_str().unwrap();
    assert!(reopened.store().bound_decision(id).unwrap().is_none());
    assert!(
        reopened
            .store()
            .unbound_decision(id)
            .unwrap()
            .unwrap()
            .facts
            .project_nonpayable
    );
    let mut legacy = admission(&json!({"answer":selected}), "pruned-covered-selection");
    legacy["caller"] = json!({"runner":classes::RUNNER});
    let (frame, refused) = runner.call("route.account_for", &legacy).await;
    assert_eq!(frame, FrameType::Error, "{refused}");
    assert_eq!(refused["code"], "unknown_decision", "{refused}");
}
