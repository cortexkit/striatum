use super::*;

#[path = "restricted_continuation_tests.rs"]
mod continuations;
#[path = "pin_generation_tests.rs"]
mod pin_generations;
#[path = "restricted_recovery_tests.rs"]
mod recovery;
#[path = "admission_replay_tests.rs"]
mod replay;
#[path = "rule_source_tests.rs"]
mod rule_sources;

const RUNNER: &str = crate::routing_v1::gateway_tests::RUNNER;

fn admission(provider: &str, id: &str, with_caller: bool) -> Value {
    let mut params = json!({
        "provider":provider, "model":"claude", "admission_id":id, "conversation_key":id,
        "hold_wait_max_s":0,
    });
    if with_caller {
        params["caller"] = json!({"runner": RUNNER});
    }
    params
}

async fn ask(runner: &Route, request: &Value) -> Value {
    let (frame, body) = runner.call("route.account_for", request).await;
    assert_eq!(frame, FrameType::Response, "{request}: {body}");
    body["result"].clone()
}

async fn deny(runner: &Route, request: &Value, code: &str) -> Value {
    let (frame, body) = runner.call("route.account_for", request).await;
    assert_eq!(frame, FrameType::Error, "{request}: {body}");
    assert_eq!(body["code"], code, "{request}: {body}");
    assert!(body.get("result").is_none(), "{body}");
    body["detail"].clone()
}

fn assert_grant(answer: &Value, login: &str, echo: Option<&str>, restricted: bool) {
    assert_eq!(answer["account"]["credential_id"], login, "{answer}");
    assert!(
        !answer["paid_credits"].as_bool().unwrap_or(false),
        "{answer}"
    );
    assert_eq!(
        answer.get("cost"),
        echo.map(|echo| json!(echo)).as_ref(),
        "{answer}"
    );
    assert!(answer.get("cost_restriction").is_none(), "{answer}");
    let pin = answer["pin"]["id"].as_str().unwrap();
    assert!(
        pin.starts_with(if restricted {
            "cost_nothing_extra:pin_"
        } else {
            "pin_"
        }),
        "{answer}"
    );
}

fn verify_fact(harness: &Harness, id: &str, source: Value) {
    let row = crate::account_state::open_preflight_admission(
        harness.store(),
        &format!("reserved:{RUNNER}"),
        id,
        NOW as i64,
    )
    .unwrap()
    .unwrap();
    let stored = harness
        .store()
        .account_decision(&row.decision_id)
        .unwrap()
        .unwrap();
    let decision: Value = serde_json::from_str(&stored.decision_json).unwrap();
    assert_eq!(
        decision["cost_restriction"],
        json!({"rule":"nothing_extra","source":source})
    );
    assert!(
        !row.reply_json.contains("cost_restriction"),
        "{}",
        row.reply_json
    );
}

#[tokio::test]
async fn restricted_admission_grants_only_current_plan_keys_with_explicit_echo() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        for method in ["apikey", "gateway"] {
            let (harness, shape) = key_fixture(method);
            let provider = shape["eligible_routes"][0]["provider"].as_str().unwrap();
            let plan = credential(method, COVERED);
            let metered = credential(method, METERED);
            let unknown = credential(method, UNKNOWN);
            let runner = harness.bind(reserved(RUNNER), None).await;
            let room = &[
                (&*plan, NOW, 20, Some(RESET)),
                (&*metered, NOW, 5, Some(RESET)),
                (&*unknown, NOW, 2, Some(RESET)),
            ];
            key_readings(&harness, provider, room);
            for with_caller in [false, true] {
                let id = if with_caller {
                    "caller-explicit"
                } else {
                    "v1-explicit"
                };
                let mut request = admission(provider, id, with_caller);
                request["cost"] = json!("nothing_extra");
                let answer = ask(&runner, &request).await;
                assert_grant(&answer, &plan, Some("nothing_extra"), true);
                verify_fact(&harness, id, json!({"kind":"cost"}));
                assert_eq!(ask(&runner, &request).await, answer);
                request["cost"] = Value::Null;
                deny(&runner, &request, "admission_conflict").await;
            }
            key_readings(
                &harness,
                provider,
                &[(&plan, NOW - 3_600_000, 20, Some(RESET)), room[1], room[2]],
            );
            for with_caller in [false, true] {
                let mut request = admission(provider, "stale-headroom", with_caller);
                request["cost"] = json!("nothing_extra");
                let refusal = deny(&runner, &request, "account_unservable").await;
                assert_eq!(refusal["reason"], "none_without_extra_cost", "{refusal}");
                assert!(refusal.get("reset_at_ms").is_none(), "{refusal}");
            }
        }
    })
    .await;
}

#[tokio::test]
async fn restricted_admission_reads_the_named_rule_checks_quota_and_keeps_the_ledger_rule() {
    let _clock = crate::InjectedClock::set(NOW);
    let method = "apikey";
    let (harness, mut shape) = key_fixture(method);
    let provider = shape["eligible_routes"][0]["provider"]
        .as_str()
        .unwrap()
        .to_owned();
    let plan = credential(method, COVERED);
    let metered = credential(method, METERED);
    let caller = harness.bind(reserved("example-consumer"), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let room = &[
            (&*plan, NOW, 20, Some(RESET)),
            (&*metered, NOW, 5, Some(RESET - 30_000)),
        ];
        key_readings(&harness, &provider, room);
        let ordinary = admission(&provider, "ordinary", false);
        let ordinary_answer = ask(&runner, &ordinary).await;
        assert_grant(&ordinary_answer, &plan, None, false);
        let mut null = ordinary.clone();
        null["cost"] = Value::Null;
        assert_eq!(ask(&runner, &null).await, ordinary_answer);
        let stored = harness
            .store()
            .v1_admission(&format!("reserved:{RUNNER}"), "ordinary")
            .unwrap()
            .unwrap();
        assert!(
            !stored.body_json.contains("\"cost\""),
            "{}",
            stored.body_json
        );

        let ordinary_selection = selected(&caller, &shape).await;
        shape["cost"] = json!("nothing_extra");
        let selection = selected(&caller, &shape).await;
        let id = selection["decision_id"].as_str().unwrap();
        for with_caller in [false, true] {
            let admission_id = if with_caller {
                "caller-named"
            } else {
                "v1-named"
            };
            let mut request = admission(&provider, admission_id, with_caller);
            request["cost"] = Value::Null;
            request["decision_id"] = json!(id);
            if with_caller {
                request["decision_id"] = ordinary_selection["decision_id"].clone();
                request["model_decision_id"] = json!(id);
            }
            assert_grant(&ask(&runner, &request).await, &plan, None, true);
            verify_fact(&harness, admission_id, json!({"kind":"decision", "id":id}));
        }

        key_readings(
            &harness,
            &provider,
            &[(&plan, NOW, 100, Some(RESET)), room[1]],
        );
        let mut request = admission(&provider, "lost-allowance", false);
        request["decision_id"] = json!(id);
        let timed = deny(&runner, &request, "account_pool_exhausted").await;
        assert_eq!(timed["reset_at_ms"], RESET, "{timed}");
        key_readings(&harness, &provider, &[(&plan, NOW, 100, None), room[1]]);
        let untimed = deny(&runner, &request, "account_unservable").await;
        assert_eq!(untimed["reason"], "none_without_extra_cost", "{untimed}");

        key_readings(&harness, &provider, room);
        let other_selection = selected(&caller, &shape).await;
        let other_id = other_selection["decision_id"].as_str().unwrap();
        let expires_at = harness
            .store()
            .v1_decision(other_id)
            .unwrap()
            .unwrap()
            .expires_at_ms;
        harness
            .store()
            .prune_v1_decisions(expires_at + 1, 100)
            .unwrap();
        assert!(harness.store().bound_decision(other_id).unwrap().is_none());
        assert!(harness
            .store()
            .unbound_decision(other_id)
            .unwrap()
            .is_some());
        request["decision_id"] = json!(other_id);
        deny(&runner, &request, "unknown_decision").await;
        request["caller"] = json!({"runner":RUNNER});
        assert_grant(&ask(&runner, &request).await, &plan, None, true);
        verify_fact(
            &harness,
            "lost-allowance",
            json!({"kind":"decision", "id":other_id}),
        );
    })
    .await;
}

#[tokio::test]
async fn restricted_admission_cannot_mix_rules_on_a_retained_generation() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = key_fixture("apikey");
    let runner = harness.bind(reserved(RUNNER), None).await;
    let plan = credential("apikey", COVERED);
    key_readings(
        &harness,
        "anthropic-platform",
        &[(&plan, NOW, 20, Some(RESET))],
    );
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        for restricted in [false, true] {
            let first_id = format!("first-{restricted}");
            let mut first = admission("anthropic-platform", &first_id, false);
            if restricted {
                first["cost"] = json!("nothing_extra");
            }
            let granted = ask(&runner, &first).await;
            let mut conflicting = first.clone();
            conflicting["admission_id"] = json!(format!("second-{restricted}"));
            if restricted {
                conflicting.as_object_mut().unwrap().remove("cost");
            } else {
                conflicting["cost"] = json!("nothing_extra");
            }
            deny(&runner, &conflicting, "account_selection_unavailable").await;
            assert_eq!(ask(&runner, &first).await, granted);
        }
    })
    .await;
}

#[tokio::test]
async fn admission_shape_refuses_cost_by_name_on_both_surfaces() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = key_fixture("apikey");
    let runner = harness.bind(reserved(RUNNER), None).await;
    for with_caller in [false, true] {
        let baseline = admission("anthropic-platform", "bad-cost", with_caller);
        let mut continuation = baseline.clone();
        continuation["mode"] = json!("continue");
        continuation["cost"] = Value::Null;
        describe::without_capability(COST_NOTHING_EXTRA, async {
            for cost in [Value::Null, json!("nothing_extra")] {
                let mut params = baseline.clone();
                params["cost"] = cost;
                assert_eq!(
                    deny(&runner, &params, "invalid_request").await["field"],
                    "cost"
                );
            }
            assert_eq!(
                deny(&runner, &continuation, "invalid_request").await["field"],
                "cost"
            );
        })
        .await;
        describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
            for cost in [
                json!(false),
                json!("other"),
                json!([]),
                json!({"nothing_extra":null}),
            ] {
                let mut params = baseline.clone();
                params["cost"] = cost;
                assert_eq!(
                    deny(&runner, &params, "invalid_request").await["field"],
                    "cost"
                );
            }
            for field in ["decision_id", "model_decision_id"]
                .into_iter()
                .take(if with_caller { 2 } else { 1 })
            {
                let mut params = baseline.clone();
                params["cost"] = json!("nothing_extra");
                params[field] = json!("unknown-fixture-decision");
                assert_eq!(
                    deny(&runner, &params, "invalid_request").await["field"],
                    "cost"
                );
                params["cost"] = Value::Null;
                deny(&runner, &params, "unknown_decision").await;
            }
            for mode in ["continue", "renew", "reassign"] {
                let mut params = baseline.clone();
                params["mode"] = json!(mode);
                params["cost"] = json!("nothing_extra");
                assert_eq!(
                    deny(&runner, &params, "invalid_request").await["field"],
                    "cost"
                );
            }
            assert_eq!(
                deny(&runner, &continuation, "invalid_request").await["field"],
                "cost"
            );
        })
        .await;
    }
}
