use super::{final_question_tests::*, *};

const C: &str = "credential-3";

fn refused(key: &str, nanos: u64) -> Value {
    let mut reply = own_limit(key);
    reply["limit"]["spent_nanos"] = json!(nanos);
    reply
}

fn wider_limit() -> Value {
    let mut reply = own_limit(A);
    reply["limit"]["scope"] = json!("project");
    reply["limit"]["id"] = json!("fixture-project");
    reply
}

fn assert_limit((ty, answer): (FrameType, Value), expected: &Value) {
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "spend_limit_reached", "{answer}");
    assert_eq!(answer["detail"]["limit"], expected["limit"]);
}

fn assert_grant((ty, answer): (FrameType, Value), key: &str) {
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["account"]["credential_id"], key);
}

fn initial(keys: &[&str], card_never: bool) -> Vec<Value> {
    keys.iter()
        .chain((!card_never).then(|| &keys[0]))
        .map(|key| own_limit(key))
        .collect()
}

#[tokio::test]
async fn raised_own_limits_reopen_finished_searches_and_keep_the_new_pin() {
    for caller_bearing in [false, true] {
        for (raised, restart, card_never) in [
            (B, false, false),
            (A, false, false),
            (C, false, false),
            (B, true, false),
            (B, false, true),
        ] {
            grant_after_raise(caller_bearing, raised, restart, card_never).await;
        }
    }
}

async fn grant_after_raise(caller_bearing: bool, raised: &str, restart: bool, card_never: bool) {
    let _clock = crate::InjectedClock::set(crate::now_ms());
    let (subject, runner) = computer_pair().await;
    if raised == C {
        set_key_roster(&subject, true).await;
    }
    let harness = subject.harness();
    let keys = if raised == C {
        &[A, B, C][..]
    } else {
        &[A, B][..]
    };
    let mut params = on_account_surface(request(ID), caller_bearing);
    if card_never {
        params["card"] = json!("never");
    }
    let initial = initial(keys, card_never);
    let retry = keys
        .iter()
        .take_while(|key| **key != raised)
        .map(|key| own_limit(key))
        .chain([allow(), json!({"decision":"allow"})]);
    let retry: Vec<_> = retry.map(Some).collect();
    let replies = initial.iter().cloned().map(Some).chain(
        (!restart)
            .then_some(retry.iter().cloned())
            .into_iter()
            .flatten(),
    );
    let owner = Provider::register(&harness, strict_owner(), replies.collect()).await;
    assert_limit(
        runner.call("route.account_for", &params).await,
        &own_limit(A),
    );
    let last = owner.calls.lock().unwrap().last().unwrap().clone();
    let (subject, runner, owner, offset) = if restart {
        let (fresh, runner) = reopen(&harness).await;
        let owner = Provider::register(&fresh.harness(), strict_owner(), retry.clone()).await;
        (fresh, runner, owner, 0)
    } else {
        (subject, runner, owner, initial.len())
    };

    assert_grant(runner.call("route.account_for", &params).await, raised);
    assert!(record(&subject.harness(), ID).is_none());
    let mut later = params.clone();
    later["admission_id"] = json!("fixture-later-turn");
    assert_grant(runner.call("route.account_for", &later).await, raised);
    let calls = owner.calls.lock().unwrap();
    let calls = &calls[offset..];
    assert_eq!(calls.len(), retry.len());
    for (index, call) in calls[..calls.len() - 1].iter().enumerate() {
        if index == 0 && !card_never {
            assert_eq!(call, &last);
        } else {
            verify_question(&call["params"], ID, keys[index]);
        }
    }
    assert_eq!(calls.last().unwrap()["params"]["credential_id"], raised);
}

#[tokio::test]
async fn five_finished_retries_ask_every_key_once_and_keep_the_final_refusal() {
    for caller_bearing in [false, true] {
        for card_never in [false, true] {
            let _clock = crate::InjectedClock::set(crate::now_ms());
            let (subject, runner) = computer_pair().await;
            let harness = subject.harness();
            let first = refused(A, 300);
            let initial = initial(&[A, B], card_never);
            let retry = [first.clone(), refused(B, 400)];
            let replies = initial
                .iter()
                .cloned()
                .chain((0..5).flat_map(|_| retry.clone()))
                .map(Some)
                .collect();
            let owner = Provider::register(&harness, strict_owner(), replies).await;
            let mut params = on_account_surface(request(ID), caller_bearing);
            if card_never {
                params["card"] = json!("never");
            }
            assert_limit(
                runner.call("route.account_for", &params).await,
                &own_limit(A),
            );
            let sent = owner.calls.lock().unwrap().last().unwrap().clone();
            let mut offset = initial.len();
            for _ in 0..5 {
                assert_limit(runner.call("route.account_for", &params).await, &first);
                let row = record(&harness, ID).unwrap().record;
                assert_eq!(row.outcome, KeySearchOutcome::Refused);
                assert_eq!(
                    row.own_limits
                        .keys()
                        .map(String::as_str)
                        .collect::<Vec<_>>(),
                    [A, B]
                );
                let calls = owner.calls.lock().unwrap();
                assert_eq!(calls.len(), offset + 2);
                if card_never {
                    verify_question(&calls[offset]["params"], ID, A);
                } else {
                    assert_eq!(calls[offset], sent);
                }
                verify_question(&calls[offset + 1]["params"], ID, B);
                offset += 2;
            }
        }
    }
}

#[tokio::test]
async fn a_wider_refusal_or_pending_card_stops_the_finished_retry() {
    let _clock = crate::InjectedClock::set(crate::now_ms());
    for caller_bearing in [false, true] {
        for (alternate, card) in [(false, false), (true, false), (false, true)] {
            let (subject, runner) = computer_pair().await;
            if alternate {
                set_key_roster(&subject, true).await;
            }
            let harness = subject.harness();
            let keys = if alternate {
                &[A, B, C][..]
            } else {
                &[A, B][..]
            };
            let mut replies = initial(keys, false);
            let first_retry = replies.len();
            if alternate {
                replies.push(own_limit(A));
            }
            let stop = if card {
                json!({"decision":"pending", "limit":own_limit(A)["limit"], "card_id":"fixture-retry-card"})
            } else {
                wider_limit()
            };
            replies.push(stop.clone());
            let owner = Provider::register(
                &harness,
                strict_owner(),
                replies.into_iter().map(Some).collect(),
            )
            .await;
            let params = on_account_surface(request(ID), caller_bearing);
            assert_limit(
                runner.call("route.account_for", &params).await,
                &own_limit(A),
            );
            let result = runner.call("route.account_for", &params).await;
            if card {
                assert_eq!(result.0, FrameType::Error, "{}", result.1);
                assert_eq!(result.1["detail"]["card_id"], "fixture-retry-card");
            } else {
                assert_limit(result, &stop);
            }
            let calls = owner.calls.lock().unwrap();
            assert_eq!(calls.len(), first_retry + if alternate { 2 } else { 1 });
            assert_eq!(calls[first_retry - 1], calls[first_retry]);
            if alternate {
                verify_question(&calls[first_retry + 1]["params"], ID, B);
            }
        }
    }
}

#[tokio::test]
async fn a_lost_alternate_answer_in_a_finished_retry_survives_restart() {
    let _deadline = RealVerdictDeadline::keep();
    for caller_bearing in [false, true] {
        let _clock = crate::InjectedClock::set(crate::now_ms());
        let (subject, _) = computer_pair().await;
        let harness = subject.harness();
        let runner = bind_reader(&harness, fixture::RUNNER_ONE, &[WAIT, FINAL_ON_RESUME]).await;
        let witness = harness.clone();
        let renewed = refused(A, 300);
        let mut replies: Vec<_> = initial(&[A, B], false)
            .into_iter()
            .map(Reply::Now)
            .collect();
        replies.extend([
            Reply::Now(renewed.clone()),
            Reply::Apply(Box::new(move |call| {
                let row = record(&witness, ID).unwrap().record;
                assert_eq!(row.outcome, KeySearchOutcome::Outstanding);
                assert_eq!(
                    row.own_limits
                        .keys()
                        .map(String::as_str)
                        .collect::<Vec<_>>(),
                    [A]
                );
                assert_eq!(
                    serde_json::to_value(&row.outstanding.body).unwrap(),
                    call["params"]
                );
                Reply::Never
            })),
        ]);
        let owner = Provider::script(&harness, strict_owner(), replies).await;
        let params = on_account_surface(request(ID), caller_bearing);
        assert_limit(
            runner.call("route.account_for", &params).await,
            &own_limit(A),
        );
        let (ty, waiting) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{waiting}");
        assert_eq!(waiting["code"], "spend_check_unavailable");
        let sent = owner.calls.lock().unwrap().clone();
        assert_eq!(sent.len(), 5);
        assert_eq!(sent[2], sent[3]);
        verify_question(&sent[4]["params"], ID, B);

        let (fresh, runner) = reopen(&harness).await;
        let owner = Provider::register(
            &fresh.harness(),
            strict_owner(),
            vec![Some(own_limit(B)), Some(allow())],
        )
        .await;
        assert_limit(runner.call("route.account_for", &params).await, &renewed);
        assert_eq!(*owner.calls.lock().unwrap(), [sent[4].clone()]);
        assert_grant(runner.call("route.account_for", &params).await, A);
        assert_eq!(
            *owner.calls.lock().unwrap(),
            [sent[4].clone(), sent[2].clone()]
        );
    }
}
