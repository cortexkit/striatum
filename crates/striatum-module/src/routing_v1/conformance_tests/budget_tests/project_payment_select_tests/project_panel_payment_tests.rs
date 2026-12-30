use super::*;

mod combined_payment_tests;
mod seat_charge_tests;

const KEYLESS: &str = "example-keyless";

fn roster(all_plans: bool) -> Arc<Harness> {
    roster_with_spares(all_plans, false)
}

fn roster_with_spares(all_plans: bool, more_spares: bool) -> Arc<Harness> {
    let harness = two_providers(false);
    let mut credentials = harness.credentials().lock().unwrap().clone();
    let mut plan = classes::account_fact(PLAN);
    plan.family = Some("claude".into());
    plan.scores.elo = 3000.0;
    plan.supports_tool_use = Some(true);
    let mut second_plan = plan.clone();
    second_plan.model_id = "second-plan".into();
    second_plan.family = Some("gpt".into());
    second_plan.scores.elo = 2900.0;
    let mut key = classes::account_fact(KEY);
    key.family = Some("gemini".into());
    key.auth_methods = Some(vec!["apikey".into()]);
    key.scores.elo = 2800.0;
    key.supports_tool_use = Some(true);
    let mut spare = key.clone();
    spare.model_id = "paid-spare".into();
    spare.family = Some("grok".into());
    spare.scores.elo = 2700.0;
    let mut facts = vec![plan, key, spare];
    if all_plans {
        facts.push(second_plan);
    }
    if more_spares {
        let mut free = crate::routing_v1::panels_tests::in_memory_fact(KEYLESS, "free", None);
        free.family = Some("gpt".into());
        free.scores.elo = 2900.0;
        let mut spare = facts[2].clone();
        spare.model_id = "late-spare".into();
        spare.family = Some("qwen".into());
        spare.scores.elo = 2600.0;
        facts.extend([free, spare]);
    }
    harness.install_facts(&facts);
    let models: serde_json::Map<String, Value> = facts
        .iter()
        .map(|fact| {
            (
                fact.route_id().legacy_route_key(),
                json!({"existence":"present","model.lineage":fact.family,
            "capability.tool_call":true,"limit.context":200_000,"limit.output":32_000}),
            )
        })
        .collect();
    let catalog = crate::fusiform_catalog::decode_catalog_get(
        &serde_json::to_vec(&json!({
            "catalog_version":900,"resolved_at_ms":classes::NOW,"models":models,
        }))
        .unwrap(),
    )
    .unwrap();
    harness
        .store()
        .apply_fusiform_catalog(catalog.parts().0, catalog.parts().1)
        .unwrap();
    let mut listing = credentials.listed_credentials().to_vec();
    let mut fallback = listing
        .iter()
        .find(|row| row.id == "apikey:test")
        .unwrap()
        .clone();
    fallback.id = "apikey:plan-fallback".into();
    fallback.account_id = Some("plan-fallback-account".into());
    fallback.provider_ids = vec![PLAN.into()];
    fallback.serves = vec![PLAN.into()];
    listing.push(fallback);
    credentials.apply_listing(
        &cortexkit_claustrum_client::ScopedCredentialListing {
            view: "panel-credentials".into(),
            credentials: listing,
            ..Default::default()
        },
        classes::NOW,
    );
    credentials.refresh_serving_methods(&Default::default(), &facts, classes::NOW as i64, &[]);
    let included: Vec<_> = facts
        .iter()
        .filter(|fact| fact.provider_id == PLAN)
        .map(|fact| {
            let mut fact = fact.clone();
            let billing = fact.billing_plane.as_mut().unwrap();
            billing.auth_method = "oauth".into();
            billing.kind = "subscription".into();
            fact
        })
        .collect();
    facts.extend(included);
    credentials.publish_billing_catalog(
        crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&facts),
    );
    harness.set_credentials(credentials);
    if more_spares {
        harness.publish_runner_serves(
            classes::RUNNER,
            &json!({"generation":"alternative-to-paid", "entries":[
                {"provider":PLAN,"models":"all"}, {"provider":KEY,"models":"all"},
                {"provider":KEYLESS,"models":["free"],"login":"none"}
            ]}),
        );
    }
    harness.edit_config(|config| {
        config["panels"]["audit"] = json!({"top_k":2,"by":"iq","extra":0,"floor":0});
        config["providers"][KEY]["pin_only"] = json!(false);
        config["providers"][PLAN]["accounts"] = json!({"metered_fallback":true});
    });
    harness
}

#[tokio::test]
async fn project_panels_do_not_reuse_the_first_pass_payment_allowance_at_refill() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let harness = roster_with_spares(false, true);
    harness.edit_config(|config| config["panels"]["audit"]["top_k"] = json!(3));
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[PLAN, KEY]}));
    let caller = harness.bind(reserved(classes::OWNER), Some(ID)).await;
    let ordinary = harness.bind(reserved(classes::OWNER), None).await;
    let mut estimate = panel_request();
    estimate["estimate"] = json!(true);
    let baseline = result(ordinary.call("route.select_panel", &estimate).await);
    let providers: Vec<_> = baseline["seats"]
        .as_array()
        .unwrap()
        .iter()
        .map(|seat| seat["answer"]["route"]["provider"].as_str().unwrap())
        .collect();
    assert_eq!(providers, [PLAN, KEYLESS, KEY], "{baseline}");
    let selected = result(caller.call("route.select_panel", &panel_request()).await);
    let seats = selected["seats"].as_array().unwrap();
    assert_eq!(seats.len(), 2, "{selected}");
    assert!(limit_bit(&harness, &seats[0]["answer"]));
    assert!(!limit_bit(&harness, &seats[1]["answer"]));
    let causes = selected["shortfall"]["detail"]["causes"]
        .as_array()
        .unwrap();
    for model in ["example-metered/paid-spare", "example-metered/late-spare"] {
        let blocked = causes.iter().find(|cause| cause["model"] == model).unwrap();
        assert_eq!(blocked["reason"], "project_settings", "{selected}");
        assert_eq!(
            blocked["detail"]["detail"]["causes"][0]["values"]["provider"]["id"],
            KEYLESS
        );
    }
}

fn panel_request() -> Value {
    json!({"class":"audit","consumer":CONSUMER,"seed":"fixed"})
}

fn admission(seat: &Value, id: &str) -> Value {
    let model = &seat["answer"]["route"];
    json!({"provider":model["provider"],"model":model["model"],"decision_id":seat["answer"]["decision_id"],
        "admission_id":id,"conversation_key":id,"initial_input_bytes":4096})
}

#[tokio::test]
async fn project_panels_bind_plan_seats_and_only_the_assigned_paid_refill_can_charge() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    for all_plans in [false, true] {
        let harness = roster(all_plans);
        if !all_plans {
            harness.edit_config(|config| {
                config["concurrency"]["enforcement_enabled"] = json!(true);
                config["concurrency"]["providers"][KEY] =
                    json!({"scope":"account_model","limit":1});
            });
        }
        let daemon = harness.project_daemon().await;
        daemon.set(ID, json!({"delegated_providers":[PLAN, KEY]}));
        let caller = harness.bind(reserved(classes::OWNER), Some(ID)).await;
        let ordinary = harness.bind(reserved(classes::OWNER), None).await;
        let runner = harness.bind(reserved(classes::RUNNER), None).await;
        if !all_plans {
            let ordinary_panel =
                result(ordinary.call("route.select_panel", &panel_request()).await);
            let key = &ordinary_panel["seats"][1];
            assert_eq!(key["answer"]["route"]["provider"], KEY, "{ordinary_panel}");
            let booked = result(
                runner
                    .call("route.account_for", &admission(key, "book-key"))
                    .await,
            );
            assert_eq!(
                booked["account"]["credential_id"], "apikey:test",
                "{booked}"
            );
            result(
                runner
                    .call(
                        "route.account_observe",
                        &json!({"kind":"admission_started",
                "admission_id":"book-key","run_id":"key-running","event_id":"key-started"}),
                    )
                    .await,
            );
        }
        let selected = result(caller.call("route.select_panel", &panel_request()).await);
        let seats = selected["seats"].as_array().unwrap();
        assert_eq!(seats.len(), 2, "{selected}");
        assert_eq!(seats[0]["answer"]["route"]["provider"], PLAN, "{selected}");
        let expected = if all_plans {
            "second-plan"
        } else {
            "paid-spare"
        };
        assert_eq!(seats[1]["answer"]["route"]["model"], expected, "{selected}");
        classes::oauth_reading(100.0);
        let tracker = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
        for (index, seat) in seats.iter().enumerate() {
            let id = format!("seat-after-quota-{index}");
            let reply = runner
                .call("route.account_for", &admission(seat, &id))
                .await;
            if index == 0 || all_plans {
                assert_eq!(reply.0, FrameType::Error, "{reply:?}");
                assert_eq!(reply.1["code"], "account_pool_reserve_limited", "{reply:?}");
                assert!(harness
                    .store()
                    .v1_admission(&format!("reserved:{}", classes::RUNNER), &id)
                    .unwrap()
                    .is_none());
            } else {
                let granted = result(reply);
                assert_eq!(granted["account"]["credential_id"], "apikey:test");
                assert!(granted["budget_hold"]["hold_id"].is_string(), "{granted}");
            }
        }
        assert_eq!(tracker.calls.lock().unwrap().len(), usize::from(!all_plans));
        assert!(limit_bit(&harness, &seats[0]["answer"]));
        assert_eq!(limit_bit(&harness, &seats[1]["answer"]), all_plans);
    }
}

#[tokio::test]
async fn project_replacement_compares_the_remaining_plan_before_permitting_a_charge() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let harness = roster(true);
    harness.edit_config(|config| config["panels"]["audit"]["top_k"] = json!(1));
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[PLAN]}));
    let caller = harness.bind(reserved(classes::OWNER), Some(ID)).await;
    let initial = result(caller.call("route.select_panel", &panel_request()).await);
    assert_eq!(initial["seats"][0]["answer"]["route"]["provider"], PLAN);
    let id = initial["panel_id"].as_str().unwrap();
    let principal = format!("reserved:{}", classes::OWNER);
    let before = harness.store().v1_panel(id, &principal).unwrap();
    daemon.set(ID, json!({"delegated_providers":[KEY]}));
    daemon.changed(ID).await;
    let mut request = json!({"replace":{"panel_id":id,"slot":0}});
    let without_payment = result(caller.call("route.select_panel", &request).await);
    assert_eq!(
        without_payment["cause"], "no_candidate",
        "{without_payment}"
    );
    assert_eq!(harness.store().v1_panel(id, &principal).unwrap(), before);

    request["exclude"] = json!(["synthetic/second-plan"]);
    let payable = result(caller.call("route.select_panel", &request).await);
    assert_eq!(
        payable["seat"]["answer"]["route"]["provider"], KEY,
        "{payable}"
    );
    assert!(!limit_bit(&harness, &payable["seat"]["answer"]));
}

#[tokio::test]
async fn project_panels_cannot_move_a_paid_allowance_between_phases() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let harness = roster(false);
    harness.edit_config(|config| {
        config["panels"]["audit"] =
            json!({"top_k":1,"by":"iq","extra":1,"extra_by":"iq","floor":0});
    });
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[KEY]}));
    let caller = harness.bind(reserved(classes::OWNER), Some(ID)).await;
    let ordinary = harness.bind(reserved(classes::OWNER), None).await;
    let mut estimate = panel_request();
    estimate["estimate"] = json!(true);
    let baseline = result(ordinary.call("route.select_panel", &estimate).await);
    assert_eq!(
        baseline["seats"][0]["answer"]["route"]["provider"], PLAN,
        "{baseline}"
    );
    assert_eq!(
        baseline["seats"][1]["answer"]["route"]["provider"], KEY,
        "{baseline}"
    );
    let selected = result(caller.call("route.select_panel", &panel_request()).await);
    let seats = selected["seats"].as_array().unwrap();
    assert_eq!(seats.len(), 1, "{selected}");
    assert_eq!(seats[0]["phase"], "extra", "{selected}");
    assert_eq!(seats[0]["answer"]["route"]["provider"], KEY, "{selected}");
    assert!(!limit_bit(&harness, &seats[0]["answer"]));
    let causes = selected["shortfall"]["detail"]["causes"]
        .as_array()
        .unwrap();
    let barred = causes
        .iter()
        .find(|cause| cause["model"] == KEY_PIN)
        .unwrap();
    assert_eq!(barred["reason"], "project_settings", "{barred}");
    assert_eq!(
        barred["detail"]["detail"]["causes"][0]["values"]["provider"]["id"],
        PLAN
    );
}
