use super::*;

#[tokio::test]
async fn no_card_reaches_the_tracker_but_does_not_change_admission_identity() {
    for caller_bearing in [false, true] {
        let (subject, runner) = setup(true, true).await;
        let owner =
            Provider::register(&subject.harness(), running_owner(), vec![Some(allow())]).await;
        let mut params = request("short-job");
        if caller_bearing {
            params["caller"] = json!({"runner":fixture::RUNNER_ONE});
        }
        for bad in [json!(false), json!("ask"), json!("")] {
            params["card"] = bad;
            let (ty, answer) = runner.call("route.account_for", &params).await;
            assert_eq!(ty, FrameType::Error, "{answer}");
            assert_eq!(answer["code"], "invalid_request", "{answer}");
            assert_eq!(answer["detail"]["field"], "card", "{answer}");
        }
        assert!(owner.calls.lock().unwrap().is_empty());
        params["card"] = json!("never");
        let (ty, first) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Response, "{first}");
        params["card"] = Value::Null;
        let (ty, again) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Response, "{again}");
        assert_eq!(again["result"]["account"], first["result"]["account"]);
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "{calls:?}");
        assert_eq!(calls[0]["params"]["card"], "never");
    }
}

#[tokio::test]
async fn no_card_spending_refusal_does_not_open_a_card_or_reserve_an_account() {
    for caller_bearing in [false, true] {
        let (subject, runner) = setup(true, true).await;
        let owner = Provider::register(
            &subject.harness(),
            running_owner(),
            vec![Some(json!({"decision":"refuse", "limit":limit()}))],
        )
        .await;
        let mut params = request("short-refused");
        params["card"] = json!("never");
        if caller_bearing {
            params["caller"] = json!({"runner":fixture::RUNNER_ONE});
        }
        let (ty, answer) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{answer}");
        assert_eq!(answer["code"], "spend_limit_reached", "{answer}");
        assert_eq!(answer["detail"], json!({"limit":limit()}));
        no_admission(&subject, "short-refused");
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["params"]["card"], "never");
    }
}

#[tokio::test]
async fn release_gives_the_place_to_the_waiter_not_a_new_arrival() {
    let (subject, runner) = setup(false, true).await;
    subject
        .configure_account_concurrency("account-1", 1)
        .await
        .unwrap();
    let ask = |id: &str, chat: &str| {
        json!({
            "provider":fixture::SUBSCRIPTION_PROVIDER, "model":"model-c",
            "admission_id":id, "conversation_key":chat,
        })
    };
    let admit = |p| {
        let runner = &runner;
        async move { runner.call("route.account_for", &p).await }
    };
    let (ty, reply) = admit(ask("first", "first")).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    let full = |(ty, reply): (FrameType, Value)| {
        assert_eq!(ty, FrameType::Error, "{reply}");
        assert_eq!(reply["detail"]["reason"], "concurrency_full", "{reply}");
    };
    full(admit(ask("while-reserved", "waiting-chat")).await);
    for first in [true, false] {
        let (ty, reply) = runner
            .call("route.account_release", &json!({"admission_id":"first"}))
            .await;
        assert_eq!(ty, FrameType::Response, "{reply}");
        assert_eq!(reply["result"]["release"]["released"], first, "{reply}");
        assert_eq!(reply["result"]["release"]["lease_ended"], first, "{reply}");
        full(admit(ask("late", "late")).await);
        if first {
            let (ty, reply) = admit(ask("retry", "waiting-chat")).await;
            assert_eq!(ty, FrameType::Response, "{reply}");
        }
    }
}

#[tokio::test]
async fn release_refuses_an_unknown_member_by_name() {
    let (_subject, runner) = setup(true, true).await;
    let params = json!({"admission_id":"unused", "another":true});
    let (ty, answer) = runner.call("route.account_release", &params).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "invalid_request");
    assert_eq!(answer["detail"]["field"], "another", "{answer}");
}
