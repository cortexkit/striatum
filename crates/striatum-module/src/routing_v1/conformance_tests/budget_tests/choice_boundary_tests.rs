use super::*;
use cortexkit_role_routing::errors::{Refusal, RefusalCode};
use cortexkit_role_routing::refusals::{retry_class, RetryClass};

const CAPABILITIES: [&str; 3] = [
    FINAL_ON_RESUME,
    "spend-check-wait/v1",
    "spending-unsettled/v1",
];
const ECHO: &str = "fixture-opaque-echo";

fn surface(mut params: Value, caller_bearing: bool) -> Value {
    if caller_bearing {
        params["caller"] = json!({"runner":fixture::RUNNER_ONE});
    }
    params
}

fn invalid_choice((frame, reply): (FrameType, Value)) {
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "invalid_request", "{reply}");
    assert_eq!(reply["detail"]["field"], "choice", "{reply}");
}

fn unsettled((frame, reply): (FrameType, Value), echo: &Value) {
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "spending_unsettled", "{reply}");
    assert_eq!(
        reply["detail"],
        json!({"retry_after_ms":1000, "choice":echo})
    );
    assert_eq!(
        retry_class("spending_unsettled", &reply["detail"]),
        RetryClass::Transient
    );
    let refusal = Refusal::with(RefusalCode::SpendingUnsettled, "fixture", &reply["detail"]);
    assert_eq!(refusal.wait_until_ms(), None);
}

#[tokio::test]
async fn echoes_require_all_three_words_on_the_same_bound_route() {
    let (subject, _) = setup(true, true).await;
    let harness = subject.harness();
    let modules = wait_answer_tests::capable();
    let owner =
        Provider::script_tracking_bindings(&harness, modules.clone(), vec![Reply::Now(allow())])
            .await;
    let mut routes = Vec::new();
    for mask in 0..8 {
        let declared: Vec<_> = CAPABILITIES
            .into_iter()
            .enumerate()
            .filter_map(|(bit, cap)| (mask & (1 << bit) != 0).then_some(cap))
            .collect();
        routes.push(bind_reader(&harness, fixture::RUNNER_ONE, &declared).await);
    }
    let mut stopped = modules.clone();
    stopped[0]["state"] = json!("stopped");
    let budget = wait_answer_tests::tracked(&subject);
    for catalog in [&modules, &stopped, &modules] {
        budget.observe_catalog(catalog, Some(true), &owner.consumer);
        for (mask, route) in routes.iter().enumerate() {
            for legacy in [false, true] {
                let id = format!("fixture-negotiated-{mask}-{legacy}");
                let mut params = surface(request(&id), legacy);
                params["choice"] = json!(ECHO);
                let reply = route.call("route.account_for", &params).await;
                if mask == 7 {
                    unsettled(reply, &params["choice"]);
                } else {
                    invalid_choice(reply);
                }
                no_admission(&subject, &id);
            }
        }
    }
    assert!(owner.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn the_echo_is_bounded_and_moves_still_need_the_expected_pin() {
    let (subject, _) = setup(false, false).await;
    let runner = bind_reader(&subject.harness(), fixture::RUNNER_ONE, &CAPABILITIES).await;
    let original = account_change_tests::started(&runner).await;
    for legacy in [false, true] {
        let id = format!("fixture-format-{legacy}");
        let mut params = surface(request(&id), legacy);
        for choice in [json!(" "), json!("~".repeat(256))] {
            params["choice"] = choice.clone();
            unsettled(runner.call("route.account_for", &params).await, &choice);
        }
        for choice in [
            json!(""),
            json!("a".repeat(257)),
            json!("a\u{7f}"),
            json!("é"),
            Value::Null,
            json!(42),
            json!({"value":ECHO}),
        ] {
            params["choice"] = choice;
            let reply = runner.call("route.account_for", &params).await;
            assert!(!reply.1.to_string().contains(ECHO));
            invalid_choice(reply);
        }
        no_admission(&subject, &id);
        for mode in ["renew", "reassign"] {
            let id = format!("fixture-pin-{legacy}-{mode}");
            let mut params = surface(
                account_change_tests::under_pin(&id, mode, &original),
                legacy,
            );
            params["choice"] = json!(ECHO);
            unsettled(
                runner.call("route.account_for", &params).await,
                &params["choice"],
            );
            params.as_object_mut().unwrap().remove("expected_pin");
            let (frame, refused) = runner.call("route.account_for", &params).await;
            assert_eq!(frame, FrameType::Error, "{refused}");
            assert_eq!(refused["code"], "invalid_request", "{refused}");
            assert!(refused.to_string().contains("expected_pin"), "{refused}");
            no_admission(&subject, &id);
        }
        let id = format!("fixture-fork-{legacy}");
        let mut fork = surface(request(&id), legacy);
        fork["fork_of"] = json!({"admission_id":"fixture-run"});
        fork["choice"] = json!(ECHO);
        unsettled(
            runner.call("route.account_for", &fork).await,
            &fork["choice"],
        );
        no_admission(&subject, &id);
    }
}

#[tokio::test]
async fn an_echo_never_commits_fresh_work_but_a_recorded_admission_still_replays() {
    let (subject, _) = setup(false, false).await;
    let harness = subject.harness();
    let runner = bind_reader(&harness, fixture::RUNNER_ONE, &CAPABILITIES).await;
    let old = bind_reader(&harness, fixture::RUNNER_ONE, &[]).await;
    for legacy in [false, true] {
        let id = format!("fixture-replay-{legacy}");
        let mut params = surface(request(&id), legacy);
        params["choice"] = json!(ECHO);
        unsettled(
            runner.call("route.account_for", &params).await,
            &params["choice"],
        );
        no_admission(&subject, &id);
        params.as_object_mut().unwrap().remove("choice");
        let (frame, original) = runner.call("route.account_for", &params).await;
        assert_eq!(frame, FrameType::Response, "{original}");
        params["choice"] = json!(ECHO);
        let (frame, replay) = runner.call("route.account_for", &params).await;
        assert_eq!(frame, FrameType::Response, "{replay}");
        assert_eq!(replay, original);
        invalid_choice(old.call("route.account_for", &params).await);
        params["conversation_key"] = json!("different-conversation");
        let (frame, conflict) = runner.call("route.account_for", &params).await;
        assert_eq!(frame, FrameType::Error, "{conflict}");
        assert_eq!(conflict["code"], "admission_conflict", "{conflict}");
        params["choice"] = Value::Null;
        invalid_choice(runner.call("route.account_for", &params).await);
    }
}

#[tokio::test]
async fn a_continuation_echo_is_an_error_not_a_stored_answer() {
    let (subject, _) = setup(false, false).await;
    let harness = subject.harness();
    let runner = bind_reader(&harness, fixture::RUNNER_ONE, &CAPABILITIES).await;
    let (_, mut params) = start_continuation(&runner, "fixture-continuation-echo").await;
    params["choice"] = json!(ECHO);
    unsettled(
        runner.call("route.account_for", &params).await,
        &params["choice"],
    );
    let principal = format!("reserved:{}", fixture::RUNNER_ONE);
    let selection = params["selection_id"].as_str().unwrap();
    assert!(harness
        .store()
        .account_read(|tx| tx.continuation(&principal, selection))
        .unwrap()
        .is_none());

    params.as_object_mut().unwrap().remove("choice");
    let (frame, recorded) = runner.call("route.account_for", &params).await;
    assert_eq!(frame, FrameType::Response, "{recorded}");
    params["choice"] = json!(ECHO);
    let (frame, replay) = runner.call("route.account_for", &params).await;
    assert_eq!(frame, FrameType::Response, "{replay}");
    assert_eq!(replay, recorded);
}

#[tokio::test]
async fn access_is_decided_before_an_echo_error() {
    let (subject, _) = setup(false, false).await;
    let harness = subject.harness();
    let outsider = bind_reader(&harness, "fixture-other-module", &[]).await;
    for legacy in [false, true] {
        let mut params = surface(request("fixture-forbidden"), legacy);
        let original = outsider.call("route.account_for", &params).await;
        assert_eq!(original.0, FrameType::Error, "{}", original.1);
        assert_eq!(original.1["code"], "account_not_authorized");
        for invalid in [Value::Null, json!(ECHO)] {
            params["choice"] = invalid;
            let (frame, refused) = outsider.call("route.account_for", &params).await;
            assert_eq!(frame, original.0);
            assert_eq!(refused, original.1);
        }
    }

    let media = "fixture-media-module";
    crate::routing_v1::consumers::replace_catalog(&json!([
        {"module_id":media,"nonce_verified":true,"role_declarations":{
            "media-provider/v1":{"engines":[{"kind":"transcribe","provider":"fixture-audio",
                "model":"fixture-words","local":false,"formats":["audio/wav"],
                "languages":["en"],"latency_class":"interactive"}]}
        }}
    ]));
    let caller = bind_reader(&harness, media, &CAPABILITIES).await;
    let mut params = request("fixture-media-choice");
    params["choice"] = Value::Null;
    let (frame, refusal) = caller.call("route.account_for", &params).await;
    assert_eq!(frame, FrameType::Error, "{refusal}");
    assert_eq!(refusal["code"], "account_not_authorized", "{refusal}");
    params["mode"] = json!("continue");
    let (frame, refusal) = caller.call("route.account_for", &params).await;
    assert_eq!(frame, FrameType::Error, "{refusal}");
    assert_eq!(refusal["code"], "invalid_request", "{refusal}");
    assert_eq!(refusal["detail"]["field"], "mode", "{refusal}");
    params["mode"] = json!("admit");
    params["provider"] = json!("fixture-audio");
    params["model"] = json!("fixture-words");
    invalid_choice(caller.call("route.account_for", &params).await);
}
