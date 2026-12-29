use super::{rule_sources::reopen, *};
use cortexkit_role_routing::account_continue::ContinueAnswer;

const PROVIDER: &str = "anthropic-platform";
const START: &str = "apikey:anthropic:fixture-continue-start";
const SPARE: &str = "apikey:anthropic:fixture-continue-spare";
const OVERAGE: &str = "apikey:anthropic:fixture-continue-overage";
const RUN: &str = "fixture-continue-run";

pub(super) fn publish(harness: &Harness, entries: &[(&str, ChargeBasis, u64, Option<u64>)]) {
    let listing = ScopedCredentialListing {
        view: format!("fixture-continue-{entries:?}"),
        credentials: entries
            .iter()
            .map(|&(id, charge_basis, _, _)| ListedCredential {
                id: id.into(),
                account_id: Some(id.into()),
                state: "active".into(),
                categories: vec!["llm-provider".into()],
                credential_type: "apikey".into(),
                auth_method: Some("apikey".into()),
                provider_ids: vec![PROVIDER.into()],
                serves: vec!["anthropic".into()],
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
    let readings: Vec<_> = entries
        .iter()
        .map(|&(id, _, used, reset)| {
            let mut week = json!({"windowMinutes":10080,"usedPercent":used});
            if let Some(reset) = reset {
                week["resetsAt"] = json!(rfc3339(reset as i64));
            }
            let mut reading = json!({"provider":"fixture-quota", "apiProvider":PROVIDER,
                "account":id,"credentialRef":id,"source":"vault","fetchedAt":rfc3339(NOW as i64),
                "usage":{"primary":{"windowMinutes":300,"usedPercent":7,
                    "resetsAt":rfc3339(RESET as i64)},"secondary":week}});
            if id == OVERAGE {
                reading["spend"] = json!([{"id":"extra_usage","spendable":true,
                    "label":"Extra usage","funding":"purchased","basis":"reported",
                    "remaining":{"minor":5000,"exponent":2,"unit":"USD"}}]);
            }
            reading
        })
        .collect();
    harness.set_quota_cache_for_test(crate::QuotaCache {
        windows: readings
            .iter()
            .cloned()
            .map(|reading| serde_json::from_value(reading).unwrap())
            .collect(),
        refreshed_at_ms: NOW,
        available: true,
        ..Default::default()
    });
    let mut quota = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
    crate::account_quota::apply_roster_listing(&mut quota, &listing, NOW as i64);
    crate::account_quota::apply_provider_reply(
        &mut quota,
        "fixture-quota",
        &serde_json::to_vec(&json!({"result":readings,"completeProviders":["fixture-quota"]}))
            .unwrap(),
        NOW as i64,
    )
    .unwrap();
}

async fn start(runner: &Route, event: &str, served: Option<&Value>) {
    let mut params =
        json!({"event_id":event,"kind":"admission_started","admission_id":RUN,"run_id":RUN});
    if let Some(offer) = served {
        params["served_account_id"] = offer["account"].clone();
        params["credential_id"] = offer["credential_id"].clone();
    }
    let (frame, reply) = runner.call("route.account_observe", &params).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    assert_eq!(reply["result"]["observation"]["bound"], true, "{reply}");
}

fn continuation(previous: &Value, reset: Option<u64>) -> Value {
    let mut request = json!({"mode":"continue","run_id":RUN,"admission_id":RUN,
        "conversation_key":RUN,"previous_decision_id":previous,"selection_id":"fixture-continue",
        "exhausted":{"credential_id":START,"account":START,"limit_window":"seven_day",
            "observed_at_ms":NOW}});
    if let Some(reset) = reset {
        request["exhausted"]["resets_at_ms"] = json!(reset);
    }
    request
}

async fn answer(runner: &Route, request: &Value) -> (ContinueAnswer, Value) {
    let body = ask(runner, request).await;
    assert!(body.get("cost").is_none(), "{body}");
    assert!(body.get("cost_restriction").is_none(), "{body}");
    (serde_json::from_value(body.clone()).unwrap(), body)
}

fn recorded(harness: &Harness, decision: &Value) -> Value {
    let row = harness
        .store()
        .account_decision(decision.as_str().unwrap())
        .unwrap()
        .unwrap();
    serde_json::from_str(&row.decision_json).unwrap()
}

#[tokio::test]
async fn restricted_continuation_records_the_rule_for_replay_and_recovery_after_reopen() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        use ChargeBasis::{MeteredApi, SubscriptionIncluded};
        let (harness, mut shape) = key_fixture("apikey");
        publish(&harness, &[(START, SubscriptionIncluded, 20, Some(RESET))]);
        let consumer = harness.bind(reserved("example-consumer"), None).await;
        shape["cost"] = json!("nothing_extra");
        let selection = selected(&consumer, &shape).await;
        assert_eq!(selection["cost"], "nothing_extra", "{selection}");

        let reopened = reopen(&harness);
        drop(consumer);
        drop(harness);
        let harness = reopened;
        publish(&harness, &[(START, SubscriptionIncluded, 20, Some(RESET))]);
        let runner = harness.bind(reserved(RUNNER), None).await;
        let mut initial = admission(PROVIDER, RUN, false);
        initial["decision_id"] = selection["decision_id"].clone();
        let first = ask(&runner, &initial).await;
        assert_grant(&first, START, None, true);

        let reopened = reopen(&harness);
        drop(runner);
        drop(harness);
        let harness = reopened;
        publish(&harness, &[(START, SubscriptionIncluded, 20, Some(RESET))]);
        let runner = harness.bind(reserved(RUNNER), None).await;
        assert_eq!(ask(&runner, &initial).await, first);
        start(&runner, "original-started", None).await;

        publish(
            &harness,
            &[
                (START, SubscriptionIncluded, 100, Some(RESET)),
                (SPARE, SubscriptionIncluded, 15, Some(RESET)),
                (OVERAGE, SubscriptionIncluded, 100, None),
            ],
        );
        let request = continuation(&selection["decision_id"], Some(RESET));
        let (reply, wire) = answer(&runner, &request).await;
        let ContinueAnswer::Offer(offer) = reply else {
            panic!("expected a covered continuation offer: {wire}");
        };
        assert_eq!(offer.credential_id, SPARE, "{wire}");
        let decision = recorded(&harness, &wire["decision_id"]);
        assert_eq!(
            decision["cost_restriction"],
            json!({
                "rule":"nothing_extra", "source":{"kind":"parent_admission", "id":RUN}
            })
        );
        assert_ne!(decision["outcome"]["reason"], "paid_credits", "{decision}");
        let id = wire["decision_id"].as_str().unwrap();
        for facts in [
            harness.store().bound_decision(id).unwrap().unwrap().facts,
            harness.store().unbound_decision(id).unwrap().unwrap().facts,
        ] {
            assert_eq!(
                facts.cost_restriction,
                Some(striatum_store::CostRestriction::NothingExtra)
            );
        }
        start(&runner, "continuation-started", Some(&wire)).await;
        let moved = ask(&runner, &initial).await;
        assert_grant(&moved, SPARE, None, true);

        let reopened = reopen(&harness);
        drop(runner);
        drop(harness);
        publish(
            &reopened,
            &[
                (SPARE, MeteredApi, 15, Some(RESET)),
                (OVERAGE, MeteredApi, 10, Some(RESET)),
            ],
        );
        let runner = reopened.bind(reserved(RUNNER), None).await;
        assert_eq!(answer(&runner, &request).await.1, wire);
        assert_eq!(ask(&runner, &initial).await, moved);
        let pin = json!({"id":moved["pin"]["id"],"generation":moved["pin"]["generation"]});
        for mode in ["reassign", "admit"] {
            let mut derived = admission(PROVIDER, mode, false);
            derived["mode"] = json!(mode);
            derived["conversation_key"] = json!(RUN);
            derived["expected_pin"] = pin.clone();
            let detail = deny(&runner, &derived, "account_unservable").await;
            assert_eq!(detail["reason"], "none_without_extra_cost", "{detail}");
        }

        publish(
            &reopened,
            &[
                (SPARE, SubscriptionIncluded, 15, Some(RESET)),
                (OVERAGE, MeteredApi, 10, Some(RESET)),
            ],
        );
        let mut fork = admission(PROVIDER, "restart-fork", false);
        fork["fork_of"] = json!({"admission_id":RUN});
        assert_grant(&ask(&runner, &fork).await, SPARE, None, true);
        verify_fact(
            &reopened,
            "restart-fork",
            json!({"kind":"parent_admission", "id":RUN}),
        );

        let mut pin = pin;
        for mode in ["renew", "reassign"] {
            let mut derived = admission(PROVIDER, mode, false);
            derived["mode"] = json!(mode);
            derived["conversation_key"] = json!(RUN);
            derived["expected_pin"] = pin.clone();
            let grant = ask(&runner, &derived).await;
            assert_grant(&grant, SPARE, None, true);
            verify_fact(&reopened, mode, json!({"kind":"pin", "id":pin["id"]}));
            pin = json!({"id":grant["pin"]["id"],"generation":grant["pin"]["generation"]});
        }
    })
    .await;
}

#[tokio::test]
async fn restricted_continuation_returns_a_timed_hold_or_an_untimed_refusal_instead_of_overage() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        use ChargeBasis::SubscriptionIncluded;
        for (restricted, reset) in [(true, Some(RESET)), (true, None), (false, Some(RESET))] {
            let (harness, _) = key_fixture("apikey");
            let runner = harness.bind(reserved(RUNNER), None).await;
            publish(&harness, &[(START, SubscriptionIncluded, 20, Some(RESET))]);
            let mut initial = admission(PROVIDER, RUN, false);
            if restricted {
                initial["cost"] = json!("nothing_extra");
            }
            let admitted = ask(&runner, &initial).await;
            start(&runner, "original-started", None).await;
            publish(
                &harness,
                &[
                    (START, SubscriptionIncluded, 100, reset),
                    (OVERAGE, SubscriptionIncluded, 100, None),
                ],
            );
            let request = continuation(&admitted["reason"]["decision_id"], reset);
            let (answer, wire) = answer(&runner, &request).await;
            match (restricted, reset, answer) {
                (true, Some(at), ContinueAnswer::Hold(hold)) => {
                    assert_eq!(hold.routing_code, "account_pool_exhausted", "{wire}");
                    assert_eq!(hold.until_ms, Some(at), "{wire}");
                }
                (true, None, ContinueAnswer::Refuse(refusal)) => {
                    assert_eq!(refusal.routing_code, "account_unservable", "{wire}");
                    assert_eq!(
                        refusal.detail["reason"], "none_without_extra_cost",
                        "{wire}"
                    );
                }
                (false, _, ContinueAnswer::Offer(offer)) => {
                    assert_eq!(offer.credential_id, OVERAGE, "{wire}");
                    let decision = recorded(&harness, &wire["decision_id"]);
                    assert_eq!(decision["outcome"]["reason"], "paid_credits", "{decision}");
                    assert!(decision.get("cost_restriction").is_none());
                    start(&runner, "continuation-started", Some(&wire)).await;
                    let moved = ask(&runner, &initial).await;
                    assert_eq!(moved["account"]["credential_id"], OVERAGE, "{moved}");
                    assert!(moved.get("cost").is_none(), "{moved}");
                }
                _ => panic!("restricted={restricted} reset={reset:?}: {wire}"),
            }
        }
    })
    .await;
}

#[tokio::test]
async fn covered_work_neither_waits_for_the_tracker_nor_changes_its_refusal() {
    use crate::routing_v1::conformance_tests::bind_with_unsettled_tracker;
    use ChargeBasis::{MeteredApi, SubscriptionIncluded};

    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, _) = key_fixture("apikey");
        publish(&harness, &[(START, SubscriptionIncluded, 20, Some(RESET))]);
        let (runner, verdicts) = bind_with_unsettled_tracker(&harness, RUNNER).await;
        let mut initial = admission(PROVIDER, RUN, false);
        initial["cost"] = json!("nothing_extra");
        let served = ask(&runner, &initial).await;
        assert_grant(&served, START, Some("nothing_extra"), true);
        assert_eq!(verdicts(), 0);

        let reopened = reopen(&harness);
        publish(&reopened, &[(START, SubscriptionIncluded, 20, Some(RESET))]);
        let (runner, verdicts) = bind_with_unsettled_tracker(&reopened, RUNNER).await;
        assert_eq!(ask(&runner, &initial).await, served);
        start(&runner, "original-started-with-spending-waits", None).await;
        publish(
            &reopened,
            &[
                (START, SubscriptionIncluded, 100, None),
                (SPARE, SubscriptionIncluded, 20, Some(RESET)),
                (OVERAGE, MeteredApi, 10, Some(RESET)),
            ],
        );
        let mut question = continuation(&served["reason"]["decision_id"], None);
        let (reply, wire) = answer(&runner, &question).await;
        let ContinueAnswer::Offer(offer) = reply else {
            panic!("expected a covered continuation: {wire}");
        };
        assert_eq!(offer.credential_id, SPARE, "{wire}");

        publish(
            &reopened,
            &[
                (START, SubscriptionIncluded, 100, None),
                (SPARE, SubscriptionIncluded, 100, None),
                (OVERAGE, MeteredApi, 10, Some(RESET)),
            ],
        );
        question["selection_id"] = json!("fixture-covered-continuation-refusal");
        let (reply, wire) = answer(&runner, &question).await;
        let ContinueAnswer::Refuse(refusal) = reply else {
            panic!("expected the covered-only refusal: {wire}");
        };
        assert_eq!(refusal.routing_code, "account_unservable", "{wire}");
        assert_eq!(
            refusal.detail["reason"], "none_without_extra_cost",
            "{wire}"
        );
        let mut fresh = admission(PROVIDER, "fixture-covered-admission-refusal", false);
        fresh["cost"] = json!("nothing_extra");
        let detail = deny(&runner, &fresh, "account_unservable").await;
        assert_eq!(detail["reason"], "none_without_extra_cost", "{detail}");
        assert_eq!(verdicts(), 0);
    })
    .await;
}
