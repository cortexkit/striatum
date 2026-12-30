use super::*;
use crate::routing_v1::{
    conformance_tests::Route,
    describe,
    select::{readings_by_provider, select_typed_with_fallback},
};
use cortexkit_claustrum_client::{ChargeBasis, ListedCredential, ScopedCredentialListing};
use cortexkit_role_routing::capabilities::COST_NOTHING_EXTRA;

const NOW: u64 = 1_800_000_000_000;
const RESET: u64 = NOW + 600_000;
const CONSUMER: &str = "prefrontal.mason";
const PROJECT: &str = "order-project";
const SLOT: &str = "spec_designer";
const OTHER: &str = "third-provider/model-c";

const CHEAP_LOGIN: &str = "apikey:cheap-provider:fixture-plan-key";
const DEAR_LOGIN: &str = "apikey:dear-provider:fixture-plan-key";
const DEAR_PAID: &str = "apikey:dear-provider:fixture-paid-key";
const OTHER_LOGIN: &str = "apikey:third-provider:fixture-plan-key";

fn fixture() -> Arc<Harness> {
    let harness = harness(&[
        (CHEAP, true, true, 200_000),
        (DEAR, true, true, 200_000),
        (OTHER, true, true, 200_000),
    ]);
    {
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        for module in ["zeta-runner", "alpha-runner"] {
            crate::routing_v1::conformance_tests::declare_fixture_decision_accounts(
                &mut credentials,
                module,
            );
        }
    }
    harness.edit_config(|config| {
        config["providers"]["dear-provider"]["accounts"]["metered_fallback"] = json!(true);
    });
    harness
}

fn listing(harness: &Harness, dear_basis: ChargeBasis) {
    use ChargeBasis::{MeteredApi, SubscriptionIncluded};
    let listing = ScopedCredentialListing {
        view: format!("fixture-order-{dear_basis:?}"),
        credentials: [
            ("cheap-provider", CHEAP_LOGIN, SubscriptionIncluded),
            ("dear-provider", DEAR_LOGIN, dear_basis),
            ("dear-provider", DEAR_PAID, MeteredApi),
            ("third-provider", OTHER_LOGIN, SubscriptionIncluded),
        ]
        .into_iter()
        .map(|(provider, id, charge_basis)| ListedCredential {
            id: id.into(),
            account_id: Some(id.into()),
            state: "active".into(),
            categories: vec!["llm-provider".into()],
            credential_type: "apikey".into(),
            auth_method: Some("apikey".into()),
            provider_ids: vec![provider.into()],
            serves: vec![provider.into()],
            charge_basis,
            ..Default::default()
        })
        .collect(),
        grant_tuples: crate::broca_credentials::every_permission(),
        ..Default::default()
    };
    harness
        .credentials()
        .lock()
        .unwrap()
        .apply_listing(&listing, NOW);
    crate::account_quota::apply_roster_listing(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        &listing,
        NOW as i64,
    );
}

fn readings(harness: &Harness, dear: (u64, u64, Option<u64>), other: (u64, Option<u64>)) {
    readings_by_provider(
        harness,
        [
            ("cheap-provider", CHEAP_LOGIN, NOW, 20, Some(RESET)),
            ("dear-provider", DEAR_LOGIN, dear.0, dear.1, dear.2),
            ("dear-provider", DEAR_PAID, NOW, 20, Some(RESET - 30_000)),
            ("third-provider", OTHER_LOGIN, NOW, other.0, other.1),
        ],
    );
}

async fn assert_pick(caller: &Route, request: &Value, want: &str) -> Value {
    let reply = caller.call("route.select", request).await;
    assert_eq!(route_of(&reply), want, "{request}: {}", reply.1);
    let answer = reply.1["result"].clone();
    assert_eq!(answer.get("cost"), request.get("cost"), "{answer}");
    answer
}

async fn assert_refusal(
    caller: &Route,
    request: &Value,
    code: &str,
    reason: &str,
    reset: Option<u64>,
) -> Value {
    let (kind, body) = caller.call("route.select", request).await;
    assert_eq!(kind, FrameType::Error, "{request}: {body}");
    assert_eq!(body["code"], code, "{request}: {body}");
    let detail = &body["detail"];
    assert_eq!(detail["reason"], reason, "{request}: {body}");
    assert_eq!(
        detail.get("reset_at_ms"),
        reset.map(|at| json!(at)).as_ref(),
        "{request}: {body}"
    );
    assert!(detail.get("retry_after_s").is_none(), "{body}");
    detail.clone()
}

#[tokio::test]
async fn every_fixed_model_uses_its_own_coverage_and_never_falls_back() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture();
    let caller = harness
        .bind(reserved("example-consumer"), Some(PROJECT))
        .await;
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        for source in ["request", "slot", "consumer", "project"] {
            harness.edit_config(|config| {
                config["consumers"][CONSUMER] = json!({"owner": "example-consumer"});
                config["consumers"][SLOT] = json!({"pin": {"model": DEAR}});
                match source {
                    // This pin can serve, so it would be a valid ordinary fallback.
                    "request" => config["consumers"][CONSUMER]["pin"] = json!({"model": CHEAP}),
                    "consumer" => config["consumers"][CONSUMER]["pin"] = json!({"model": DEAR}),
                    "project" => {
                        config["consumers"][CONSUMER]["projects"][PROJECT] = json!({"pin": DEAR})
                    }
                    _ => {}
                }
            });
            harness.project_daemon().await.no_overrides(PROJECT);
            let mut plain = select(CONSUMER);
            match source {
                "request" => plain["pin"] = json!(DEAR),
                "slot" => plain["pin_slot"] = json!(SLOT),
                _ => {}
            }
            for fallback in [false, true] {
                let mut plain = plain.clone();
                if fallback {
                    plain["pin_fallback"] = json!("route");
                }
                let mut restricted = plain.clone();
                restricted["cost"] = json!("nothing_extra");
                let pin = if source == "slot" { SLOT } else { DEAR };
                let settings_only_fallback = fallback && matches!(source, "consumer" | "project");
                if settings_only_fallback {
                    // This shape cannot reach typed selection over the wire.
                    let (kind, body) = caller.call("route.select", &restricted).await;
                    assert_eq!(kind, FrameType::Error, "{source}: {body}");
                    assert_eq!(body["code"], "invalid_request", "{body}");
                    assert_eq!(body["detail"]["field"], "pin_fallback", "{body}");
                    restricted.as_object_mut().unwrap().remove("pin_fallback");
                }
                use ChargeBasis::{MeteredApi, SubscriptionIncluded};
                for (basis, reading, refusal) in [
                    (
                        MeteredApi,
                        (NOW, 20, Some(RESET)),
                        Some(("costs_extra", None)),
                    ),
                    (SubscriptionIncluded, (NOW, 20, Some(RESET)), None),
                    (
                        SubscriptionIncluded,
                        (NOW, 100, Some(RESET)),
                        Some(("quota_exhausted", Some(RESET))),
                    ),
                    (
                        SubscriptionIncluded,
                        (NOW, 100, None),
                        Some(("quota_exhausted", None)),
                    ),
                    (
                        SubscriptionIncluded,
                        (NOW - 3_600_000, 20, Some(RESET)),
                        Some(("backoff", Some(NOW + 60_000))),
                    ),
                ] {
                    listing(&harness, basis);
                    readings(&harness, reading, (20, Some(RESET)));
                    if basis == MeteredApi && !settings_only_fallback {
                        assert_pick(&caller, &plain, DEAR).await;
                    }
                    if settings_only_fallback {
                        let reply =
                            select_typed_with_fallback(&harness, &caller, &restricted).await;
                        if let Some((reason, reset)) = refusal {
                            let refused = reply.unwrap_err();
                            assert_eq!(
                                refused.code.as_str(),
                                "pin_unavailable",
                                "{source}: {refused:?}"
                            );
                            assert_eq!(refused.detail["pin"], pin, "{refused:?}");
                            assert_eq!(refused.detail["reason"], reason, "{refused:?}");
                            assert_eq!(
                                refused.detail.get("reset_at_ms"),
                                reset.map(|at| json!(at)).as_ref(),
                                "{refused:?}"
                            );
                            assert!(refused.detail.get("retry_after_s").is_none(), "{refused:?}");
                        } else {
                            let answer = reply.unwrap();
                            assert_eq!(answer["route"]["provider"], "dear-provider", "{answer}");
                            assert_eq!(answer["route"]["model"], "model-b", "{answer}");
                            assert_eq!(answer["cost"], "nothing_extra", "{answer}");
                        }
                    } else if let Some((reason, reset)) = refusal {
                        let detail =
                            assert_refusal(&caller, &restricted, "pin_unavailable", reason, reset)
                                .await;
                        assert_eq!(detail["pin"], pin, "{source}: {detail}");
                    } else {
                        assert_pick(&caller, &restricted, DEAR).await;
                    }
                }
            }
        }
    })
    .await;
}

#[tokio::test]
async fn settings_order_beats_affinity_and_stays_closed_when_it_runs_out() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture();
    let caller = harness.bind(reserved("example-consumer"), None).await;
    listing(&harness, ChargeBasis::SubscriptionIncluded);
    readings(&harness, (NOW, 20, Some(RESET)), (20, Some(RESET)));

    let mut outside = select(CONSUMER);
    outside["affinity"] = json!("outside-order");
    let mut later = select(CONSUMER);
    later["affinity"] = json!("later-in-order");
    later["pin"] = json!(OTHER);
    assert_pick(&caller, &later, OTHER).await;
    later.as_object_mut().unwrap().remove("pin");

    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        outside["cost"] = json!("nothing_extra");
        assert_pick(&caller, &outside, CHEAP).await;
        outside.as_object_mut().unwrap().remove("cost");
        harness.edit_config(|config| {
            config["consumers"][CONSUMER]["mode"] = json!("ladder");
            config["consumers"][CONSUMER]["ladder"] = json!([DEAR, OTHER]);
        });
        assert_pick(&caller, &outside, CHEAP).await;
        assert_pick(&caller, &later, OTHER).await;

        outside["cost"] = json!("nothing_extra");
        later["cost"] = json!("nothing_extra");
        assert_pick(&caller, &outside, DEAR).await;
        assert_pick(&caller, &later, DEAR).await;

        readings(&harness, (NOW, 100, Some(RESET)), (20, Some(RESET)));
        assert_pick(&caller, &outside, OTHER).await;
        readings(
            &harness,
            (NOW, 100, Some(RESET)),
            (100, Some(RESET + 20_000)),
        );
        assert_refusal(
            &caller,
            &outside,
            "no_route",
            "quota_or_cooldown",
            Some(RESET),
        )
        .await;
    })
    .await;
}

#[tokio::test]
async fn ordered_model_refused_on_paid_login_can_still_take_its_plan_key() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = fixture();
    harness.edit_config(|config| {
        config["consumers"][CONSUMER]["mode"] = json!("ladder");
        config["consumers"][CONSUMER]["ladder"] = json!([DEAR, OTHER]);
    });
    listing(&harness, ChargeBasis::SubscriptionIncluded);
    readings(&harness, (NOW, 100, Some(RESET)), (20, Some(RESET)));
    let caller = harness.bind(reserved("example-consumer"), None).await;
    let runner = harness.bind(reserved("zeta-runner"), None).await;

    let mut buy = select(CONSUMER);
    buy["pin"] = json!(DEAR);
    let decision = assert_pick(&caller, &buy, DEAR).await;
    let paid = json!({
        "provider":"dear-provider", "model":"model-b", "admission_id":"paid-run",
        "conversation_key":"fixture-paid-conversation",
        "decision_id":decision["decision_id"],
        "candidates":{"view_digest":"fixture-paid-only",
            "accounts":[{"account_id":DEAR_PAID,"credential_id":DEAR_PAID}]}
    });
    let (kind, body) = runner.call("route.account_for", &paid).await;
    assert_eq!(kind, FrameType::Response, "{body}");
    assert_eq!(
        body["result"]["account"]["credential_id"], DEAR_PAID,
        "{body}"
    );
    for event in [
        json!({"kind":"admission_started", "event_id":"paid-started",
            "admission_id":"paid-run", "run_id":"fixture-paid-run"}),
        json!({"kind":"account_limit_exhausted", "event_id":"paid-exhausted",
            "admission_id":"paid-run", "limit_window":"credit", "retry_at_ms":RESET}),
    ] {
        let (kind, body) = runner.call("route.account_observe", &event).await;
        assert_eq!(kind, FrameType::Response, "{body}");
        assert_eq!(body["result"]["observation"]["bound"], true, "{body}");
    }
    let mut again = paid;
    again["admission_id"] = json!("another-paid-run");
    again["conversation_key"] = json!("another-paid-conversation");
    let (kind, body) = runner.call("route.account_for", &again).await;
    assert_eq!(
        kind,
        FrameType::Error,
        "the paid login is still fenced: {body}"
    );

    readings(&harness, (NOW, 20, Some(RESET)), (20, Some(RESET)));
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let mut request = select(CONSUMER);
        request["cost"] = json!("nothing_extra");
        let selected = assert_pick(&caller, &request, DEAR).await;
        let (kind, body) = runner.call("route.account_for", &json!({
            "provider":"dear-provider", "model":"model-b", "admission_id":"covered-run",
            "conversation_key":"fixture-covered-conversation", "decision_id":selected["decision_id"],
        })).await;
        assert_eq!(kind, FrameType::Response, "{body}");
        assert_eq!(body["result"]["account"]["credential_id"], DEAR_LOGIN, "{body}");
    }).await;
}
