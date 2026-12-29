use super::*;
use crate::routing_v1::{
    conformance_tests::{install_catalog, install_panel_families, reserved, Harness, Route},
    describe, select,
};
use cortexkit_role_routing::capabilities::COST_NOTHING_EXTRA;
use cortexkit_role_routing_conformance::fixture;
use striatum_store::CostRestriction;
use subc_protocol::FrameType;

const NOW: u64 = 1_800_000_000_000;
const RESET: u64 = NOW + 600_000;

fn configured(size: usize) -> Arc<Harness> {
    let harness = Harness::new("covered-panel");
    let mut catalog = fixture::catalog();
    for (model, family) in catalog
        .models
        .iter_mut()
        .zip(["alpha", "beta", "gamma", "delta"])
    {
        model.family = Some(family.into());
        // Ordinary ranking prefers the paid candidates, so the cost control
        // cannot pass merely because the covered ones ranked first anyway.
        model.iq = if model.priced_per_token { 99 } else { 90 };
    }
    for account in &mut catalog.accounts {
        account.account_id.clone_from(&account.credential_id);
    }
    install_catalog(&harness, &catalog);
    install_panel_families(&harness, &catalog);
    harness.edit_config(|config| {
        config["panels"]["audit"] = json!({"top_k":size,"by":"iq","extra":0,"floor":0});
        config["consumers"][fixture::SUMMARY] = json!({"owner":"prefrontal"});
        config["providers"][fixture::PRICED_PROVIDER]["pin_only"] = json!(false);
    });
    harness
}

fn request(estimate: bool) -> Value {
    let mut request = json!({"class":"audit","consumer":fixture::SUMMARY,"seed":"fixed"});
    if estimate {
        request["estimate"] = json!(true);
    }
    request
}

async fn panel(caller: &Route, request: &Value) -> Value {
    let (kind, body) = caller.call("route.select_panel", request).await;
    assert_eq!(kind, FrameType::Response, "{body}");
    body["result"].clone()
}

async fn refused_cost(caller: &Route, request: &Value) {
    let (kind, body) = caller.call("route.select_panel", request).await;
    assert_eq!(kind, FrameType::Error, "{body}");
    assert_eq!(body["code"], "invalid_request", "{body}");
    assert_eq!(body["detail"]["field"], "cost", "{body}");
}

#[tokio::test]
async fn cost_members_are_validated_in_live_panels_and_estimates() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = configured(2);
    let caller = harness.bind(reserved("prefrontal"), None).await;
    for estimate in [false, true] {
        let ordinary = request(estimate);
        describe::without_capability(COST_NOTHING_EXTRA, async {
            for cost in [Value::Null, json!("nothing_extra")] {
                let mut body = ordinary.clone();
                body["cost"] = cost;
                refused_cost(&caller, &body).await;
            }
        })
        .await;
        describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
            for cost in [json!("other"), json!(false)] {
                let mut body = ordinary.clone();
                body["cost"] = cost;
                refused_cost(&caller, &body).await;
            }
            let mut body = ordinary.clone();
            body["cost"] = Value::Null;
            let mut answer = panel(&caller, &body).await;
            let mut without = panel(&caller, &ordinary).await;
            // Live panels create new opaque IDs, but null otherwise has the
            // same answer as absence, including the absence of all cost echoes.
            for answer in [&mut answer, &mut without] {
                answer.as_object_mut().unwrap().remove("panel_id");
                let seats = answer["seats"].as_array_mut().unwrap();
                assert_eq!(seats.len(), 2);
                for seat in seats {
                    seat["answer"]
                        .as_object_mut()
                        .unwrap()
                        .remove("decision_id");
                    assert!(seat["answer"].get("cost").is_none(), "{seat}");
                }
                assert!(answer.get("cost").is_none(), "{answer}");
            }
            assert_eq!(answer, without);
        })
        .await;
    }
}

#[tokio::test]
async fn covered_panels_and_estimates_keep_width_and_store_only_live_decisions() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = configured(3);
    let caller = harness.bind(reserved("prefrontal"), None).await;
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let ordinary = panel(&caller, &request(false)).await;
        assert_eq!(ordinary["seats"].as_array().unwrap().len(), 3, "{ordinary}");
        assert!(ordinary["seats"]
            .as_array()
            .unwrap()
            .iter()
            .any(|seat| seat["answer"]["route"]["provider"] == fixture::PRICED_PROVIDER));

        for size in [2, 3] {
            harness.edit_config(|config| config["panels"]["audit"]["top_k"] = json!(size));
            for estimate in [true, false] {
                let mut body = request(estimate);
                body["cost"] = json!("nothing_extra");
                let typed =
                    parse_select_panel_request_serving(&body, &describe::capabilities()).unwrap();
                let answer = panel(&caller, &body).await;
                let seats = answer["seats"].as_array().unwrap();
                assert_eq!(answer["policy"]["size"], size, "{answer}");
                assert_eq!(seats.len(), 2, "{answer}");
                assert_eq!(answer.get("shortfall").is_some(), size == 3, "{answer}");
                assert_ne!(seats[0]["family"], seats[1]["family"], "{answer}");
                for seat in seats {
                    assert_eq!(
                        seat["answer"]["route"]["provider"],
                        fixture::SUBSCRIPTION_PROVIDER,
                        "{seat}"
                    );
                    if !estimate {
                        let id = seat["answer"]["decision_id"].as_str().unwrap();
                        let bound = harness.store().bound_decision(id).unwrap().unwrap();
                        let ledger = harness.store().unbound_decision(id).unwrap().unwrap();
                        assert_eq!(
                            bound.facts.cost_restriction,
                            Some(CostRestriction::NothingExtra)
                        );
                        assert_eq!(
                            ledger.facts.cost_restriction,
                            Some(CostRestriction::NothingExtra)
                        );
                        assert!(!bound.facts.login_not_required);
                    }
                }
                if estimate {
                    let estimate: SelectPanelEstimate = serde_json::from_value(answer).unwrap();
                    check_panel_estimate_cost(&typed, &estimate).unwrap();
                } else {
                    let answer: SelectPanelAnswer = serde_json::from_value(answer).unwrap();
                    check_panel_answer(&typed, &answer).unwrap();
                    let raw = harness
                        .store()
                        .v1_panel(&answer.panel_id, "reserved:prefrontal")
                        .unwrap()
                        .unwrap();
                    let stored: StoredPanel = serde_json::from_str(&raw).unwrap();
                    assert_eq!(stored.request.cost, typed.cost);
                }
            }
        }
    })
    .await;
}

#[tokio::test]
async fn empty_covered_panels_and_estimates_have_shortfalls_and_only_covered_resets() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = configured(2);
    let caller = harness.bind(reserved("prefrontal"), None).await;
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        for missing in [true, false] {
            if !missing {
                select::key_readings(
                    &harness,
                    fixture::SUBSCRIPTION_PROVIDER,
                    &[
                        ("credential-1", NOW, 100, Some(RESET)),
                        ("credential-2", NOW, 100, Some(RESET)),
                    ],
                );
            }
            for estimate in [false, true] {
                let mut body = request(estimate);
                body["cost"] = json!("nothing_extra");
                if missing {
                    body["available_routes"] = json!([
                        format!("{}/model-a", fixture::PRICED_PROVIDER),
                        format!("{}/model-b", fixture::PRICED_PROVIDER),
                    ]);
                }
                let answer = panel(&caller, &body).await;
                assert_eq!(answer["cost"], "nothing_extra", "{answer}");
                assert_eq!(answer["policy"]["size"], 2, "{answer}");
                assert_eq!(answer["seats"], json!([]), "{answer}");
                let causes = answer["shortfall"]["detail"]["causes"].as_array().unwrap();
                let relevant = if missing {
                    "none_without_extra_cost"
                } else {
                    "quota_or_cooldown"
                };
                assert!(
                    causes
                        .iter()
                        .any(|cause| cause["detail"]["detail"]["reason"] == relevant),
                    "{answer}"
                );
                let resets: Vec<_> = causes
                    .iter()
                    .filter_map(|cause| cause["reset_at_ms"].as_u64())
                    .collect();
                if missing {
                    assert!(resets.is_empty(), "{answer}");
                } else {
                    assert_eq!(resets, [RESET, RESET], "{answer}");
                }
            }
        }
    })
    .await;
}

#[tokio::test]
async fn unread_logins_do_not_look_like_a_shortfall() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = configured(2);
    let ready = harness.credentials();
    let mut unread = crate::BrocaCredentials::default();
    {
        let ready = ready.lock().unwrap();
        unread.runner_declarations = ready.runner_declarations.clone();
        unread.runner_serves = ready.runner_serves.clone();
        unread.publish_billing_catalog(ready.billing_catalog.clone());
    }
    harness.set_credentials(unread);
    let caller = harness.bind(reserved("prefrontal"), None).await;
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        for estimate in [false, true] {
            let mut body = request(estimate);
            body["cost"] = json!("nothing_extra");
            let (kind, reply) = caller.call("route.select_panel", &body).await;
            assert_eq!(kind, FrameType::Error, "{reply}");
            assert_eq!(reply["code"], "routing_not_ready", "{reply}");
        }
    })
    .await;
}

#[tokio::test]
async fn removing_paid_candidates_does_not_lower_the_quality_floor() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = configured(2);
    harness.edit_config(|config| config["panels"]["audit"]["floor"] = json!(100));
    let caller = harness.bind(reserved("prefrontal"), None).await;
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        for estimate in [true, false] {
            let mut body = request(estimate);
            let ordinary = panel(&caller, &body).await;
            assert_eq!(ordinary["seats"].as_array().unwrap().len(), 2, "{ordinary}");
            body["cost"] = json!("nothing_extra");
            let answer = panel(&caller, &body).await;
            assert_eq!(answer["seats"], json!([]), "{answer}");
            assert_eq!(answer["shortfall"]["code"], "floor_unmeetable", "{answer}");
            assert_eq!(answer["policy"]["size"], 2, "{answer}");
            assert_eq!(answer["policy"]["floor"], 100, "{answer}");
        }
    })
    .await;
}

#[test]
fn costs_extra_passes_the_slot_to_a_spare_without_promising_a_return() {
    use cortexkit_role_routing::{errors::PinUnavailableReason, select::RouteRef};

    let route = RouteRef {
        provider: "example".into(),
        model: "first".into(),
        variant: None,
    };
    let refusal = Refusal::pin_unavailable(
        &route.pin(),
        PinUnavailableReason::parse("costs_extra"),
        None,
    );
    let rejected = seat_rejection(&route, &refusal).unwrap();
    assert!(rejected.refillable);
    assert!(!rejected.returns_soon);
    assert!(!rejected.out_of_quota);
}
