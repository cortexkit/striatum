use super::*;
use cortexkit_role_routing::account::AccountForAnswer;

mod replaced_pin_replay_tests;

fn caller_bearing(id: &str) -> Value {
    let mut params = request(id);
    params["caller"] = json!({"runner":fixture::RUNNER_ONE});
    params
}

async fn bind_head(harness: &Arc<Harness>) -> Route {
    bind_head_with_capabilities(harness, None).await
}

async fn bind_head_with_capabilities(
    harness: &Arc<Harness>,
    consumer_capabilities: Option<Vec<String>>,
) -> Route {
    use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
    use subc_protocol::session::ModuleControlRequest;
    use subc_protocol::{BindIdentity, Principal, RouteTarget};
    let principal = |module_id: &str| Principal::Reserved {
        module_id: module_id.into(),
    };
    let mut attributes = ScopeAttributes::default();
    attributes.agent_id = Some("fixture-head-agent".into());
    let scope = ScopeStamp::new(principal("prefrontal"), "fixture-head", 1, ScopeKind::Head)
        .with_owner_authorized(true)
        .with_attributes(attributes);
    let channel = harness.reserve_channel();
    let bind = ModuleControlRequest::RouteBind {
        route_channel: channel,
        epoch: 1,
        target: RouteTarget::ManagementSurface {
            module_id: DEFAULT_MODULE_ID.into(),
        },
        identity: BindIdentity::new("fixture-project", "fixture-session"),
        principal: Some(principal(fixture::RUNNER_ONE)),
        consumer_capabilities,
        role_versions: None,
        admission_facts: None,
        scope: Some(scope),
        call_mode: None,
    };
    let mut bind = serde_json::to_value(bind).unwrap();
    bind["scope"]["project_id"] = json!("fixture-project");
    harness.bind_frame(bind, channel, 1).await
}

#[tokio::test]
async fn a_runner_declares_final_refusal_support_on_each_binding_separately() {
    let (subject, _) = setup(true, false).await;
    let harness = subject.harness();
    let marked = bind_head_with_capabilities(
        &harness,
        Some(vec!["other/v1".into(), "account-final-on-resume/v1".into()]),
    )
    .await;
    let old = bind_head(&harness).await;
    let unknown =
        bind_head_with_capabilities(&harness, Some(vec!["account-final-on-resume/v10".into()]))
            .await;
    for (route, expected) in [(marked, true), (old, false), (unknown, false)] {
        let caller =
            crate::routing_v1::Caller::for_route(harness.routes(), route.channel, route.epoch)
                .unwrap();
        assert_eq!(caller.attested_module(), Some(fixture::RUNNER_ONE));
        assert_eq!(caller.account_final_on_resume, expected);
    }
}

#[tokio::test]
async fn spend_check_wait_is_local_to_the_bound_channel_and_epoch() {
    use crate::routing_v1::Caller;

    let (subject, _) = setup(true, false).await;
    let harness = subject.harness();
    let route_capabilities = [
        "spend-check-wait/v1",
        "causes/v1",
        FINAL_ON_RESUME,
        "spending-unsettled/v1",
    ];
    let mut routes = Vec::new();
    for mask in 0..16 {
        let declared: Vec<_> = route_capabilities
            .into_iter()
            .enumerate()
            .filter_map(|(bit, cap)| (mask & (1 << bit) != 0).then_some(cap))
            .collect();
        let route = bind_reader(&harness, fixture::RUNNER_ONE, &declared).await;
        routes.push(route);
    }
    // Keep every binding live so a module-wide flag cannot pass this check.
    for (mask, route) in routes.iter().enumerate() {
        let caller = Caller::for_route(harness.routes(), route.channel, route.epoch).unwrap();
        assert_eq!(caller.attested_module(), Some(fixture::RUNNER_ONE));
        assert_eq!(caller.spend_check_wait, mask & 5 == 5, "binding {mask}");
        assert_eq!(caller.spending_unsettled, mask & 13 == 13, "binding {mask}");
        assert_eq!(caller.reads_causes, mask & 2 != 0, "binding {mask}");
        assert_eq!(
            caller.account_final_on_resume,
            mask & 4 != 0,
            "binding {mask}"
        );
    }

    let bound = &routes[13];
    let original = Caller::for_route(harness.routes(), bound.channel, bound.epoch).unwrap();
    let epoch = bound.epoch + 1;
    harness
        .bind_frame(
            json!({
                "op":"route.bind", "route_channel":bound.channel, "epoch":epoch,
                "target":{"kind":"management_surface","module_id":DEFAULT_MODULE_ID},
                "identity":{"harness":"fixture-runner","session":"fixture-rebind"},
                "principal":reserved(fixture::RUNNER_ONE),
                "consumer_capabilities":["spend-check-wait/v10", "spending-unsettled/v1"],
            }),
            bound.channel,
            epoch,
        )
        .await;
    assert!(original.spend_check_wait);
    assert!(original.spending_unsettled);
    assert!(!original.binding_is_current());
    assert!(Caller::for_route(harness.routes(), bound.channel, bound.epoch).is_none());
    for caller in [
        Caller::for_route(harness.routes(), bound.channel, epoch).unwrap(),
        Caller::for_event(fixture::RUNNER_ONE),
        Caller::unverified(&format!("reserved:{}", fixture::RUNNER_ONE)),
    ] {
        assert!(!caller.spend_check_wait);
        assert!(!caller.spending_unsettled);
    }
}

#[tokio::test]
async fn caller_bearing_paid_admission_returns_hold_and_sends_the_stamped_agent() {
    let (subject, _) = setup(true, true).await;
    let runner = bind_head(&subject.harness()).await;
    let owner = Provider::register(&subject.harness(), running_owner(), vec![Some(allow())]).await;
    let id = "fixture-caller-bearing-allow";
    let params = caller_bearing(id);
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let result = &answer["result"];
    assert_eq!(result["account"]["method"], "apikey");
    assert_eq!(
        result["budget_hold"],
        json!({"hold_id":HOLD,"expires_at_ms":EXPIRES,"owner":BUDGET_MODULE})
    );
    let _: AccountForAnswer = serde_json::from_value(result.clone()).unwrap();
    assert!(
        result["pin"]["lease_valid_until_ms"].is_u64(),
        "caller-bearing lease expiry is in Unix milliseconds"
    );
    let (ty, replay) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{replay}");
    let _: AccountForAnswer = serde_json::from_value(replay["result"].clone()).unwrap();
    assert_eq!(replay, answer);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    let ask = &calls[0]["params"];
    assert_eq!(ask["request_id"], id);
    assert_eq!(ask["agent_id"], "fixture-head-agent");
    assert_eq!(ask["project_id"], "fixture-project");
    assert_eq!(ask["decision_id"], result["reason"]["decision_id"]);
}

#[tokio::test]
async fn caller_bearing_paid_admission_decodes_when_budget_allows_without_a_hold() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(json!({"decision":"allow"}))],
    )
    .await;
    let (ty, answer) = runner
        .call(
            "route.account_for",
            &caller_bearing("fixture-unreserved-caller"),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let result: AccountForAnswer = serde_json::from_value(answer["result"].clone()).unwrap();
    assert_eq!(result.account.method, "apikey");
    assert!(result.budget_hold.is_none());
    assert_eq!(owner.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn caller_bearing_paid_admission_returns_spend_refusal_without_a_lease() {
    let (subject, runner) = setup(true, true).await;
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(json!({"decision":"refuse","limit":limit()}))],
    )
    .await;
    let id = "fixture-caller-bearing-refuse";
    let (ty, answer) = runner.call("route.account_for", &caller_bearing(id)).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "spend_limit_reached");
    assert_eq!(answer["detail"], json!({"limit":limit()}));
    no_admission(&subject, id);
    assert_eq!(owner.calls.lock().unwrap().len(), 1);
}
