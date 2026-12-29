use super::{super::continuations::publish, *};
use cortexkit_claustrum_client::ChargeBasis::SubscriptionIncluded;

const ORIGINAL: &str = "apikey:anthropic:fixture-reassign-original";
const ALTERNATE: &str = "apikey:anthropic:fixture-reassign-alternate";

fn pin_ref(grant: &Value) -> Value {
    json!({"id":grant["pin"]["id"], "generation":grant["pin"]["generation"]})
}

fn publish_alternate(harness: &Harness) {
    publish(
        harness,
        &[(ALTERNATE, SubscriptionIncluded, 15, Some(RESET))],
    );
}

async fn reassign_source(
    with_caller: bool,
    restricted: bool,
) -> (Arc<Harness>, Route, Value, Value) {
    let (harness, shape) = key_fixture("apikey");
    harness.edit_config(|config| {
        config["providers"][PROVIDER]["accounts"]["strategy"] = json!("round_robin");
    });
    let runner = harness.bind(reserved(RUNNER), None).await;
    publish(
        &harness,
        &[(ORIGINAL, SubscriptionIncluded, 20, Some(RESET))],
    );
    let mut initial = admission(PROVIDER, "reassign-source", with_caller);
    if restricted {
        initial["cost"] = json!("nothing_extra");
    }
    let first = ask(&runner, &initial).await;
    assert_grant(
        &first,
        ORIGINAL,
        restricted.then_some("nothing_extra"),
        restricted,
    );
    close(&harness, vec!["reassign-source".into()]);
    publish_alternate(&harness);

    let mut request = admission(PROVIDER, "reassign-move", with_caller);
    request["mode"] = json!("reassign");
    request["conversation_key"] = initial["conversation_key"].clone();
    request["expected_pin"] = pin_ref(&first);
    (harness, runner, shape, request)
}

async fn move_to_alternate(runner: &Route, request: &Value, restricted: bool) -> Value {
    let moved = ask(runner, request).await;
    assert_grant(&moved, ALTERNATE, None, restricted);
    assert_ne!(moved["pin"]["id"], request["expected_pin"]["id"]);
    assert_eq!(
        moved["pin"]["generation"].as_u64().unwrap(),
        request["expected_pin"]["generation"].as_u64().unwrap() + 1
    );
    moved
}

#[tokio::test]
async fn exact_reassign_replay_accepts_the_pre_move_pin() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        // Check all four cases on each side of restart even if another fails.
        let mut mismatches = Vec::new();
        for with_caller in [false, true] {
            for restricted in [false, true] {
                let (harness, runner, _, request) = reassign_source(with_caller, restricted).await;
                let moved = move_to_alternate(&runner, &request, restricted).await;
                if restricted {
                    verify_fact(
                        &harness,
                        "reassign-move",
                        json!({"kind":"pin", "id":request["expected_pin"]["id"]}),
                    );
                }

                drop(runner);
                let mut current = harness;
                for restarted in [false, true] {
                    if restarted {
                        current = reopen(&current);
                    }
                    let runner = current.bind(reserved(RUNNER), None).await;
                    let before = durable_grants(&current);
                    let (frame, body) = runner.call("route.account_for", &request).await;
                    if frame != FrameType::Response || body["result"] != moved {
                        mismatches.push(format!(
                            "caller={with_caller}, restricted={restricted}, restarted={restarted}: {frame:?} {body}"
                        ));
                    }
                    assert_eq!(durable_grants(&current), before);
                }
            }
        }
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    })
    .await;
}

#[tokio::test]
async fn reassign_replay_checks_missing_and_substituted_named_decisions() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        for with_caller in [false, true] {
            let member = if with_caller {
                "model_decision_id"
            } else {
                "decision_id"
            };
            for restricted in [false, true] {
                let (harness, runner, shape, mut request) =
                    reassign_source(with_caller, restricted).await;
                let consumer = harness.bind(reserved("example-consumer"), None).await;
                let covered = set(&shape, "cost", "nothing_extra");
                let (original_rule, other_rule) = if restricted {
                    (&covered, &shape)
                } else {
                    (&shape, &covered)
                };
                let original = selected(&consumer, original_rule).await["decision_id"].clone();
                let same = selected(&consumer, original_rule).await["decision_id"].clone();
                let different = selected(&consumer, other_rule).await["decision_id"].clone();
                let missing = selected(&consumer, other_rule).await["decision_id"].clone();
                request[member] = original.clone();
                let moved = move_to_alternate(&runner, &request, restricted).await;
                if restricted {
                    verify_fact(
                        &harness,
                        "reassign-move",
                        json!({"kind":"decision", "id":original}),
                    );
                }
                assert_eq!(ask(&runner, &request).await, moved);
                forget_decision(&harness, &original);
                forget_decision(&harness, &missing);

                drop(runner);
                drop(consumer);
                let mut current = harness;
                for restarted in [false, true] {
                    if restarted {
                        current = reopen(&current);
                    }
                    let runner = current.bind(reserved(RUNNER), None).await;
                    let before = durable_grants(&current);
                    assert_eq!(ask(&runner, &request).await, moved);
                    let substituted = set(&request, member, same.clone());
                    if with_caller {
                        assert_eq!(ask(&runner, &substituted).await, moved);
                    } else {
                        deny(&runner, &substituted, "admission_conflict").await;
                    }
                    deny(
                        &runner,
                        &set(&request, member, different.clone()),
                        "admission_conflict",
                    )
                    .await;
                    let substituted = set(&request, member, missing.clone());
                    match (with_caller, restricted) {
                        (true, false) => assert_eq!(ask(&runner, &substituted).await, moved),
                        (true, true) => {
                            deny(&runner, &substituted, "unknown_decision").await;
                        }
                        (false, _) => {
                            deny(&runner, &substituted, "admission_conflict").await;
                        }
                    }
                    // This grant does not record the pre-move pin as its cost source.
                    deny(&runner, &remove(&request, member), "admission_conflict").await;
                    assert_eq!(durable_grants(&current), before);
                }
            }
        }
    })
    .await;
}

#[tokio::test]
async fn reassign_stale_expected_pin_is_not_fresh_admission_authority() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        for with_caller in [false, true] {
            for restricted in [false, true] {
                let (harness, runner, _, request) = reassign_source(with_caller, restricted).await;
                let moved = move_to_alternate(&runner, &request, restricted).await;
                let mut wrong_generation = pin_ref(&moved);
                wrong_generation["generation"] = request["expected_pin"]["generation"].clone();

                drop(runner);
                let mut current = harness;
                for restarted in [false, true] {
                    if restarted {
                        current = reopen(&current);
                    }
                    publish_alternate(&current);
                    let runner = current.bind(reserved(RUNNER), None).await;
                    let before = durable_grants(&current);
                    for expected in [&request["expected_pin"], &wrong_generation] {
                        let stale = set(&request, "expected_pin", expected.clone());
                        for mode in ["admit", "renew", "reassign"] {
                            let mut fresh = set(&stale, "admission_id", format!("fresh-{mode}"));
                            fresh["mode"] = json!(mode);
                            deny(&runner, &fresh, "pin_generation_conflict").await;
                        }
                    }
                    deny(
                        &runner,
                        &set(&request, "expected_pin", pin_ref(&moved)),
                        "admission_conflict",
                    )
                    .await;
                    assert_eq!(durable_grants(&current), before);
                }
            }
        }
    })
    .await;
}
