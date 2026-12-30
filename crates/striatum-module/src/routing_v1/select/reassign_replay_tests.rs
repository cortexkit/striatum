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
                for closed in [false, true] {
                    let mut expected = moved.clone();
                    if closed {
                        close(&current, vec!["reassign-move".into()]);
                        if with_caller {
                            expected["admission"]["state"] = json!("finished");
                        }
                    }
                    for restarted in [false, true] {
                        if restarted {
                            current = reopen(&current);
                        }
                        let runner = current.bind(reserved(RUNNER), None).await;
                        let before = durable_grants(&current);
                        crate::account_state::initialize(current.store()).unwrap();
                        let reads = current
                            .store()
                            .trace_admission_group_reads_for_test()
                            .unwrap();
                        current.store().reload_account_state_for_test().unwrap();
                        reads.take();
                        let (frame, body) = runner.call("route.account_for", &request).await;
                        if frame != FrameType::Response || body["result"] != expected {
                            mismatches.push(format!(
                                "caller={with_caller}, restricted={restricted}, closed={closed}, restarted={restarted}: {frame:?} {body}"
                            ));
                        }
                        let (ordinary, keyed) = reads.take();
                        let case = format!(
                            "caller={with_caller}, restricted={restricted}, closed={closed}, restarted={restarted}"
                        );
                        assert!(ordinary.is_empty(), "{case}: {ordinary:?}");
                        assert_eq!(keyed.len(), usize::from(closed), "{case}: {keyed:?}");
                        assert_eq!(durable_grants(&current), before);
                    }
                }
            }
        }
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    })
    .await;
}

#[tokio::test]
async fn covered_pin_admit_renew_and_fork_replay_after_another_move_and_reopen() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, runner, _, mut admit) = reassign_source(true, true).await;
        admit["mode"] = json!("admit");
        let replacement = move_to_alternate(&runner, &admit, true).await;

        let mut renew = set(&admit, "mode", "renew");
        renew["admission_id"] = json!("renew-replacement");
        renew["expected_pin"] = pin_ref(&replacement);
        let renewed = ask(&runner, &renew).await;
        assert_grant(&renewed, ALTERNATE, None, true);

        let mut fork = admission(PROVIDER, "fork-replacement", true);
        fork["fork_of"] = json!({"admission_id":admit["admission_id"]});
        let forked = ask(&runner, &fork).await;
        assert_grant(&forked, ALTERNATE, None, true);

        publish(
            &harness,
            &[(ORIGINAL, SubscriptionIncluded, 20, Some(RESET))],
        );
        let mut next = set(&admit, "admission_id", "replacement-moved-again");
        next["expected_pin"] = pin_ref(&replacement);
        let last = ask(&runner, &next).await;
        assert_grant(&last, ORIGINAL, None, true);
        assert!(last["pin"]["generation"].as_u64() > replacement["pin"]["generation"].as_u64());

        let reopened = reopen(&harness);
        let runner = reopened.bind(reserved(RUNNER), None).await;
        let grants = durable_grants(&reopened);
        assert_eq!(ask(&runner, &admit).await, replacement);
        assert_eq!(ask(&runner, &renew).await, renewed);
        assert_eq!(ask(&runner, &fork).await, forked);
        assert_eq!(durable_grants(&reopened), grants);
    })
    .await;
}

#[tokio::test]
async fn ordinary_reassign_with_no_recorded_scope_does_not_prove_unnamed_replay() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        for with_caller in [false, true] {
            let (harness, runner, _, request) = reassign_source(with_caller, false).await;
            let moved = move_to_alternate(&runner, &request, false).await;
            assert_eq!(ask(&runner, &request).await, moved);
            drop(runner);

            // Older grants have neither probe-scope column populated.
            let changed = db(&harness)
                .execute(
                    "UPDATE account_admission SET input_size_class=NULL
                     WHERE principal=?1 AND admission_id=?2
                       AND input_size_class IS NOT NULL AND model_decision_id IS NULL",
                    params![format!("reserved:{RUNNER}"), "reassign-move"],
                )
                .unwrap();
            assert_eq!(changed, 1);
            harness.store().reload_account_state_for_test().unwrap();

            let mut current = harness;
            for restarted in [false, true] {
                if restarted {
                    current = reopen(&current);
                }
                let runner = current.bind(reserved(RUNNER), None).await;
                let before = durable_grants(&current);
                if with_caller {
                    deny(&runner, &request, "admission_conflict").await;
                } else {
                    assert_eq!(ask(&runner, &request).await, moved);
                }
                assert_eq!(durable_grants(&current), before);
            }
        }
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
