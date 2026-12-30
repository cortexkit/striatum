use super::*;

mod decision_replay_tests;
mod fork_continue_tests;
mod restart_tests;

fn name_decision(params: &mut Value, legacy: bool, decision: Option<&str>) {
    let field = if legacy {
        params["caller"] = json!({"runner":fixture::RUNNER_ONE});
        "model_decision_id"
    } else {
        "decision_id"
    };
    if let Some(decision) = decision {
        params[field] = json!(decision);
    }
}

#[tokio::test]
async fn project_payment_pin_only_renewal_can_request_bought_credit() {
    for legacy in [false, true] {
        let (subject, _) = setup(false, true).await;
        let runner = strict_runner(&subject).await;
        let harness = subject.harness();
        kit_bind(&harness);
        let first = start_kit_run(&runner, &kit_admission("original", true)).await;
        assert_eq!(first["account"]["credential_id"], "credential-1", "{first}");
        assert!(first["budget_hold"].is_null(), "{first}");

        credit_conversation_tests::readings(100.0);
        let owner = Provider::register(
            &harness,
            strict_owner(),
            vec![Some(json!({"decision":"allow"})), Some(allow())],
        )
        .await;
        let mut bound = account_change_tests::under_pin("bound-renewal", "renew", &first);
        name_decision(&mut bound, legacy, Some("restricted"));
        let blocked = runner.call("route.account_for", &bound).await;
        assert_eq!(
            blocked.0,
            FrameType::Error,
            "legacy={legacy}: {}",
            blocked.1
        );
        assert_eq!(blocked.1["code"], "account_pool_exhausted", "{}", blocked.1);
        assert_no_kit_grant(&harness, "bound-renewal");
        assert!(owner.calls.lock().unwrap().is_empty());

        let mut pin_only = account_change_tests::under_pin("pin-renewal", "renew", &first);
        name_decision(&mut pin_only, legacy, None);
        let (ty, renewed) = runner.call("route.account_for", &pin_only).await;
        assert_eq!(ty, FrameType::Response, "legacy={legacy}: {renewed}");
        assert_eq!(renewed["result"]["account"], first["account"], "{renewed}");
        assert_eq!(renewed["result"]["paid_credits"], true, "{renewed}");
        assert_eq!(
            renewed["result"]["budget_hold"]["hold_id"], HOLD,
            "{renewed}"
        );
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 2, "{calls:?}");
        assert!(calls.iter().all(|call| call["method"] == "budget.verdict"));
        let lookup = &calls[0]["params"];
        assert_eq!(lookup["request_id"], "original", "{lookup}");
        assert_eq!(lookup["est_cost_nanos"], 0, "{lookup}");
        assert!(lookup.get("credential_id").is_none(), "{lookup}");
        let placement = &calls[1]["params"];
        assert_eq!(placement["request_id"], "original", "{placement}");
        assert_eq!(placement["credential_id"], "credential-1", "{placement}");
        assert_eq!(placement["strict_placement"], true, "{placement}");
        assert!(placement.get("hold_id").is_none(), "{placement}");
    }
}

#[tokio::test]
async fn project_payment_pin_only_reassignment_can_request_a_paid_key() {
    use cortexkit_claustrum_client::ChargeBasis;

    for legacy in [false, true] {
        let (subject, _) = setup(true, false).await;
        let runner = strict_runner(&subject).await;
        let harness = subject.harness();
        kit_bind(&harness);
        kit_charge_basis(&harness, ChargeBasis::SubscriptionIncluded);
        let first = start_kit_run(&runner, &kit_admission("original", true)).await;
        assert_eq!(first["account"]["credential_id"], "credential-1", "{first}");
        assert!(first["budget_hold"].is_null(), "{first}");

        account_change_tests::key_refused(&runner, &first).await;
        kit_charge_basis(&harness, ChargeBasis::Unknown);
        let owner = Provider::register(
            &harness,
            strict_owner(),
            vec![Some(json!({"decision":"allow"})), Some(allow())],
        )
        .await;
        let mut bound = account_change_tests::under_pin("bound-reassignment", "reassign", &first);
        name_decision(&mut bound, legacy, Some("restricted"));
        assert_no_eligible(&runner.call("route.account_for", &bound).await);
        assert_no_kit_grant(&harness, "bound-reassignment");
        assert!(owner.calls.lock().unwrap().is_empty());

        let mut pin_only = account_change_tests::under_pin("pin-reassignment", "reassign", &first);
        name_decision(&mut pin_only, legacy, None);
        let (ty, moved) = runner.call("route.account_for", &pin_only).await;
        assert_eq!(ty, FrameType::Response, "legacy={legacy}: {moved}");
        assert_ne!(moved["result"]["account"], first["account"], "{moved}");
        assert_eq!(moved["result"]["budget_hold"]["hold_id"], HOLD, "{moved}");
        let calls = owner.calls.lock().unwrap();
        let paid = calls.last().unwrap();
        assert_eq!(paid["method"], "budget.verdict");
        assert_eq!(
            paid["params"]["credential_id"],
            moved["result"]["account"]["credential_id"]
        );
        assert!(paid["params"]["credential_id"].is_string(), "{paid}");
    }
}
