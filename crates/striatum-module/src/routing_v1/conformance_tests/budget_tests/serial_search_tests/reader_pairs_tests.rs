use super::*;

const START: u64 = 1_800_000_000_000;
const ALT: &str = "fixture-alternate";

#[derive(Clone, Copy)]
enum Case {
    MissingAlternate,
    MissingFinal,
    LimitReached,
    NoOtherKey,
    WiderLimit,
}

impl Case {
    fn name(self) -> &'static str {
        match self {
            Self::MissingAlternate => "missing-alternate",
            Self::MissingFinal => "missing-final",
            Self::LimitReached => "limit-reached",
            Self::NoOtherKey => "no-other-key",
            Self::WiderLimit => "wider-limit",
        }
    }
}

struct Exchange {
    key: &'static str,
    card_never: bool,
    answer: Option<Value>,
}

impl Exchange {
    fn limit(key: &'static str, card_never: bool) -> Self {
        Self {
            key,
            card_never,
            answer: Some(own_limit(key)),
        }
    }

    fn wide(key: &'static str, card_never: bool) -> Self {
        let mut exchange = Self::limit(key, card_never);
        exchange.answer.as_mut().unwrap()["limit"]["scope"] = json!("project");
        exchange.answer.as_mut().unwrap()["limit"]["id"] = json!("fixture-project");
        exchange
    }

    fn silent(key: &'static str, card_never: bool) -> Self {
        Self {
            key,
            card_never,
            answer: None,
        }
    }
}

fn exchanges(case: Case, strict: bool) -> (Vec<Exchange>, Vec<Exchange>) {
    use Case::*;
    use Exchange as Ask;
    match (case, strict) {
        (MissingAlternate, true) => (
            vec![Ask::limit(A, true), Ask::silent(B, true)],
            vec![Ask::limit(B, true)],
        ),
        (MissingFinal, true) => (
            vec![
                Ask::limit(A, true),
                Ask::limit(B, true),
                Ask::silent(A, false),
            ],
            vec![Ask::limit(A, false)],
        ),
        (MissingAlternate, false) => (vec![Ask::limit(A, true)], vec![Ask::limit(A, true)]),
        (MissingFinal, false) => (vec![Ask::limit(A, false)], vec![Ask::limit(A, false)]),
        (LimitReached, true) => (
            vec![Ask::limit(A, true), Ask::limit(B, true)],
            vec![Ask::limit(A, true), Ask::limit(B, true)],
        ),
        (LimitReached, false) => (vec![Ask::limit(A, true)], vec![Ask::limit(A, true)]),
        (NoOtherKey, _) => (vec![Ask::limit(B, true)], vec![Ask::limit(B, true)]),
        (WiderLimit, true) => (
            vec![Ask::limit(A, true), Ask::wide(B, true), Ask::wide(B, false)],
            vec![Ask::wide(B, false)],
        ),
        (WiderLimit, false) => (vec![Ask::wide(A, false)], vec![Ask::wide(A, false)]),
    }
}

fn capture_step(
    owner: &Provider,
    offset: usize,
    params: &Value,
    reply: (FrameType, Value),
    exchanges: &[Exchange],
    strict: bool,
) -> Value {
    let calls = owner.calls.lock().unwrap();
    let calls = &calls[offset..];
    assert_eq!(calls.len(), exchanges.len(), "{params}: {calls:?}");
    let tracker = calls
        .iter()
        .zip(exchanges)
        .map(|(call, exchange)| {
            assert_eq!(call["method"], "budget.verdict");
            let ask = &call["params"];
            assert_eq!(ask["credential_id"], exchange.key, "{call}");
            assert_eq!(ask["request_id"], params["admission_id"], "{call}");
            assert_eq!(ask.get("card"), exchange.card_never.then(|| json!("never")).as_ref(), "{call}");
            assert_eq!(ask.get("strict_placement"), strict.then(|| json!(true)).as_ref(), "{call}");
            json!({"question": call, "answer": exchange.answer.as_ref().map(|body| json!({"type":"response", "body":{"result":body}}))})
        })
        .collect::<Vec<_>>();
    let (frame_type, body) = reply;
    let frame_type = match frame_type {
        FrameType::Response => "response",
        FrameType::Error => "error",
        other => panic!("unexpected runner reply frame type: {other:?}"),
    };
    json!({
        "runner_request":{"method":"route.account_for", "params":params},
        "tracker":tracker,
        "runner_reply":{"type":frame_type, "body":body},
    })
}

async fn capture(case: Case, consumer: &[&str], strict: bool, caller_bearing: bool) -> Value {
    let _clock = crate::InjectedClock::set(START);
    let _ids = striatum_store::replay::Inputs::new(START as i64).install();
    let (subject, _) = final_question_tests::computer_pair().await;
    let harness = subject.harness();
    let runner = bind_reader(&harness, fixture::RUNNER_ONE, consumer).await;
    let (first, replay) = exchanges(case, strict);
    let linked = matches!(case, Case::NoOtherKey);
    let source = linked_admission_tests::source_request(&subject).await;
    let seed = [Exchange {
        key: A,
        card_never: strict,
        answer: Some(allow()),
    }];
    let prefix = if linked { &seed[..] } else { &[][..] };
    let modules = if strict {
        strict_owner()
    } else {
        running_owner()
    };
    let owner = Provider::register(
        &harness,
        modules.clone(),
        prefix
            .iter()
            .chain(&first)
            .chain(&replay)
            .map(|ask| ask.answer.clone())
            .collect(),
    )
    .await;
    let mut steps = Vec::new();
    let mut params = on_account_surface(request(ID), caller_bearing);
    // Older Trackers get a fresh ordinary check, so keep its selection decision
    // explicit rather than letting each check create a new implicit decision.
    params["decision_id"] = source["decision_id"].clone();
    if linked {
        let reply = runner.call("route.account_for", &source).await;
        assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
        assert_eq!(reply.1["result"]["account"]["credential_id"], A);
        steps.push(capture_step(&owner, 0, &source, reply, prefix, strict));
        params = source;
        params["other_key"] = json!({"admission_id":params["admission_id"], "limited_keys":[A]});
        params["admission_id"] = json!(ALT);
    }
    if matches!(case, Case::LimitReached | Case::MissingAlternate) {
        params["card"] = json!("never");
    }

    let missing = strict && matches!(case, Case::MissingAlternate | Case::MissingFinal);
    let paired = consumer.contains(&WAIT) && consumer.contains(&FINAL_ON_RESUME);
    for (offset, exchanges) in [
        (prefix.len(), &first),
        (prefix.len() + first.len(), &replay),
    ] {
        let is_missing = missing && offset == prefix.len();
        let (code, exhausted) = if linked {
            ("no_other_key", true)
        } else if is_missing {
            (
                if paired {
                    "spend_check_unavailable"
                } else {
                    "account_selection_unavailable"
                },
                false,
            )
        } else {
            (
                "spend_limit_reached",
                strict && !matches!(case, Case::WiderLimit) && consumer.contains(&EXHAUSTED),
            )
        };
        let reply = {
            let _deadline = is_missing.then(RealVerdictDeadline::keep);
            runner.call("route.account_for", &params).await
        };
        assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
        assert_eq!(reply.1["code"], code, "{}", reply.1);
        assert_eq!(
            reply.1["detail"].get("keys_exhausted"),
            exhausted.then(|| json!(true)).as_ref(),
            "{}",
            reply.1
        );
        if linked || is_missing {
            assert!(reply.1["detail"].get("limit").is_none(), "{}", reply.1);
        }
        if matches!(case, Case::WiderLimit) {
            assert_eq!(
                reply.1["detail"]["limit"]["id"], "fixture-project",
                "{}",
                reply.1
            );
        }
        steps.push(capture_step(
            &owner, offset, &params, reply, exchanges, strict,
        ));
    }
    {
        let calls = owner.calls.lock().unwrap();
        let sent = &calls[prefix.len() + first.len() - 1];
        let repeated = calls.last().unwrap();
        if caller_bearing && !strict {
            // An older Tracker gets a fresh ordinary check. The caller-bearing
            // form names the allocator's new decision rather than its selection.
            let without_decision = |call: &Value| {
                let mut call = call.clone();
                let id = call["params"]
                    .as_object_mut()
                    .unwrap()
                    .remove("decision_id");
                (call, id.unwrap())
            };
            let (sent, first_id) = without_decision(sent);
            let (repeated, next_id) = without_decision(repeated);
            assert_ne!(first_id, next_id);
            assert_eq!(sent, repeated);
        } else if !(strict && matches!(case, Case::LimitReached)) {
            assert_eq!(
                sent,
                repeated,
                "{}: same question on retry with Tracker strict={strict} and runner {consumer:?}",
                case.name()
            );
        }
    }

    json!({
        "case":case.name(), "now_ms":START,
        "runner_capabilities":consumer,
        "tracker_capabilities":modules[0]["capabilities"]["provides"],
        "steps":steps,
    })
}

#[tokio::test]
async fn key_search_reader_pairs() {
    use cortexkit_role_routing::capabilities::ACCOUNT_FOR_OTHER_KEY;

    let captures =
        crate::routing_v1::describe::with_candidate_capabilities(&[ACCOUNT_FOR_OTHER_KEY], async {
            let mut captures = Vec::new();
            for case in [
                Case::MissingAlternate,
                Case::MissingFinal,
                Case::LimitReached,
                Case::NoOtherKey,
                Case::WiderLimit,
            ] {
                for strict in [false, true] {
                    for consumer in [&[][..], &[WAIT, FINAL_ON_RESUME, EXHAUSTED][..]] {
                        captures.push(capture(case, consumer, strict, false).await);
                        if !matches!(case, Case::NoOtherKey) {
                            capture(case, consumer, strict, true).await;
                        }
                    }
                }
            }
            for consumer in [&[WAIT][..], &[FINAL_ON_RESUME][..]] {
                captures.push(capture(Case::MissingAlternate, consumer, true, false).await);
                capture(Case::MissingAlternate, consumer, true, true).await;
            }
            captures
        })
        .await;
    if let Some(path) = std::env::var_os("CAPTURE_KEY_SEARCH_READER_PAIRS") {
        let bytes = serde_json::to_string_pretty(&captures).unwrap() + "\n";
        std::fs::write(path, bytes).unwrap();
    }
}
