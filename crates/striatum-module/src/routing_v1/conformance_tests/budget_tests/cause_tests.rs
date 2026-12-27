use super::*;

fn pending() -> Value {
    json!({"decision":"pending", "limit":limit(), "card_id":"sample-card-pending"})
}

#[tokio::test]
async fn spending_detail_only_changes_on_the_route_that_requested_causes() {
    let (subject, old) = setup(true, false).await;
    let harness = subject.harness();
    let reader = bind_reader(&harness, fixture::RUNNER_ONE, &["causes/v1"]).await;
    let other = bind_reader(&harness, fixture::RUNNER_ONE, &["causes/v10"]).await;
    let owner = Provider::register(&harness, running_owner(), vec![Some(pending()); 6]).await;
    let recorded = include_bytes!(concat!(env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/route-spend-limit-v1.1/caller-bearing-with-decision-pause-then-approve.pending.reply.json"));
    let expected: Value = serde_json::from_slice(recorded).unwrap();
    for bearing in [false, true] {
        let mut params = request(if bearing {
            "with-caller"
        } else {
            "without-caller"
        });
        if bearing {
            params["caller"] = json!({"runner":fixture::RUNNER_ONE});
        }
        for (route, enabled) in [(&old, false), (&reader, true), (&other, false)] {
            let (ty, mut reply) = route.call("route.account_for", &params).await;
            assert_eq!(ty, FrameType::Error, "{reply}");
            if enabled {
                assert_eq!(
                    reply["detail"].as_object_mut().unwrap().remove("causes"),
                    Some(
                        json!([{"code":"spending_approval_pending","group":"wait","started":"unknown"}])
                    )
                );
            }
            assert_eq!(reply, expected);
        }
    }
    assert_eq!(owner.calls.lock().unwrap().len(), 6);
}

#[tokio::test]
async fn replaying_a_spending_hold_uses_the_current_routes_reader() {
    for first_reads in [false, true] {
        let (subject, old) = setup(true, false).await;
        let harness = subject.harness();
        let reader = bind_reader(&harness, fixture::RUNNER_ONE, &["causes/v1"]).await;
        let owner = Provider::register(
            &harness,
            running_owner(),
            vec![
                Some(allow()),
                Some(json!({"decision":"refuse", "limit":limit()})),
            ],
        )
        .await;
        let (_, params) = start_continuation(&old, "fixture-resumed").await;
        for enabled in [first_reads, !first_reads, first_reads] {
            let route = if enabled { &reader } else { &old };
            let (ty, mut held) = route.call("route.account_for", &params).await;
            assert_eq!(ty, FrameType::Response, "{held}");
            if enabled {
                assert_eq!(
                    held["result"]["detail"]
                        .as_object_mut()
                        .unwrap()
                        .remove("causes"),
                    Some(json!([{"code":"spending_limit","group":"limit","started":"unknown"}]))
                );
            }
            assert_eq!(
                held["result"],
                json!({"kind":"hold","routing_code":"spend_limit_reached",
                "detail":{"limit":limit()},"until_ms":EXPIRES})
            );
        }
        assert_eq!(owner.calls.lock().unwrap().len(), 2);
    }
}
