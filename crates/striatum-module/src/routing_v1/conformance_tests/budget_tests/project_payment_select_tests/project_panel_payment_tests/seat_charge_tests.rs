use super::*;
use cortexkit_claustrum_client::{ChargeBasis, ScopedCredentialListing};
use striatum_core::billing::BillingRate;

fn panel_pair(covered: bool) -> Arc<Harness> {
    let harness = two_providers(false);
    let mut credentials = harness.credentials().lock().unwrap().clone();
    let mut first = classes::account_fact(PLAN);
    let mut second = classes::account_fact(KEY);
    for (fact, family, elo) in [(&mut first, "claude", 3000.0), (&mut second, "gpt", 2900.0)] {
        fact.family = Some(family.into());
        fact.scores.elo = elo;
        fact.supports_tool_use = Some(true);
        if !covered {
            fact.auth_methods = Some(vec!["apikey".into()]);
        }
    }
    if !covered {
        first.input_rate = Some(0.0);
        first.cost_per_m_tok_out = Some(0.0);
        let rates = &mut first.billing_plane.as_mut().unwrap().rates;
        for field in ["rate.input", "rate.output"] {
            rates.insert(field.into(), BillingRate::Priced { rate: 0.0 });
        }
    }
    let facts = [first, second];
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
        &serde_json::to_vec(
            &json!({"catalog_version":900,"resolved_at_ms":classes::NOW,"models":models}),
        )
        .unwrap(),
    )
    .unwrap();
    harness
        .store()
        .apply_fusiform_catalog(catalog.parts().0, catalog.parts().1)
        .unwrap();

    let mut rows = credentials.listed_credentials().to_vec();
    rows.iter_mut()
        .find(|row| row.id == "apikey:test")
        .unwrap()
        .charge_basis = ChargeBasis::MeteredApi;
    let mut plan = rows
        .iter()
        .find(|row| row.id == "oauth:test")
        .unwrap()
        .clone();
    if covered {
        plan.id = "oauth:spare".into();
        plan.account_id = Some("spare-plan-account".into());
        plan.provider_ids = vec![KEY.into()];
        plan.serves = vec![KEY.into()];
    } else {
        rows.retain(|row| row.id != plan.id);
        plan.id = "apikey:zero-rate".into();
        plan.credential_type = "apikey".into();
        plan.auth_method = Some("apikey".into());
    }
    rows.push(plan);
    let listing = ScopedCredentialListing {
        view: "fixture-panel-pair".into(),
        credentials: rows,
        grant_tuples: crate::broca_credentials::every_permission(),
        ..Default::default()
    };
    credentials.apply_listing(&listing, classes::NOW);
    credentials.refresh_serving_methods(&Default::default(), &facts, classes::NOW as i64, &[]);
    let mut planes = facts.to_vec();
    if covered {
        planes.extend(facts.iter().cloned().map(|mut fact| {
            let plane = fact.billing_plane.as_mut().unwrap();
            plane.auth_method = "oauth".into();
            plane.kind = "subscription".into();
            fact
        }));
    }
    credentials.publish_billing_catalog(
        crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&planes),
    );
    harness.set_credentials(credentials);
    crate::account_quota::apply_roster_listing(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        &listing,
        classes::NOW as i64,
    );
    harness.edit_config(|config| {
        config["panels"]["audit"] = json!({"top_k":2,"by":"iq","extra":0,"floor":0});
        config["providers"][KEY]["pin_only"] = json!(false);
        config["providers"][KEY]["accounts"] = json!({"metered_fallback":true});
    });
    harness
}

fn providers(panel: &Value) -> Vec<&str> {
    panel["seats"]
        .as_array()
        .unwrap()
        .iter()
        .map(|seat| seat["answer"]["route"]["provider"].as_str().unwrap())
        .collect()
}

#[tokio::test]
async fn project_panels_do_not_spend_phase_allowance_on_a_zero_rate_key() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let harness = panel_pair(false);
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[PLAN, KEY]}));
    let ordinary = harness.bind(reserved(classes::OWNER), None).await;
    let project = harness.bind(reserved(classes::OWNER), Some(ID)).await;
    let mut replies = Vec::new();
    for estimate in [false, true] {
        for paired in [false, true] {
            let mut request = panel_request();
            if estimate {
                request["estimate"] = json!(true);
            }
            if !paired {
                request["available_routes"] = json!([PLAN_PIN]);
            }
            let baseline = result(ordinary.call("route.select_panel", &request).await);
            let restricted = result(project.call("route.select_panel", &request).await);
            replies.push((paired, baseline, restricted));
        }
    }
    for (paired, baseline, restricted) in replies {
        let expected = if paired {
            &[PLAN, KEY][..]
        } else {
            &[PLAN][..]
        };
        assert_eq!(providers(&baseline), expected, "{baseline}");
        assert_eq!(providers(&restricted), expected, "{restricted}");
    }
}

#[tokio::test]
async fn an_ordinary_panel_leaves_a_busy_plan_seat_empty_instead_of_charging_for_a_spare() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let harness = panel_pair(true);
    harness.edit_config(|config| {
        config["paid_keys"] = json!("after_plans");
        config["panels"]["audit"]["top_k"] = json!(1);
        config["concurrency"]["enforcement_enabled"] = json!(true);
        config["concurrency"]["providers"][PLAN] = json!({"limit":1});
        config["providers"][PLAN]["subscription"] = json!(true);
        config["providers"][KEY]["subscription"] = json!(true);
    });
    spare_quota(&harness, 100, false);
    let caller = harness.bind(reserved(classes::OWNER), None).await;
    let runner = harness.bind(reserved(classes::RUNNER), None).await;
    let tracker = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
    let original = result(caller.call("route.select_panel", &panel_request()).await);
    assert_eq!(providers(&original), [PLAN], "{original}");
    let booked = result(
        runner
            .call(
                "route.account_for",
                &admission(&original["seats"][0], "busy-plan-seat"),
            )
            .await,
    );
    assert_eq!(booked["account"]["credential_id"], "oauth:test", "{booked}");
    result(
        runner
            .call(
                "route.account_observe",
                &json!({"kind":"admission_started",
        "admission_id":"busy-plan-seat","run_id":"busy-plan-seat","event_id":"start-plan-seat"}),
            )
            .await,
    );

    let mut plan_only = panel_request();
    plan_only["available_routes"] = json!([PLAN_PIN]);
    let busy = result(caller.call("route.select_panel", &plan_only).await);
    assert!(
        providers(&busy).is_empty() && busy["shortfall"].to_string().contains("concurrency_full"),
        "{busy}"
    );

    let mut spare_only = panel_request();
    spare_only["available_routes"] = json!([KEY_PIN]);
    let control = result(caller.call("route.select_panel", &spare_only).await);
    assert_eq!(providers(&control), [KEY], "{control}");
    let paid = result(
        runner
            .call(
                "route.account_for",
                &admission(&control["seats"][0], "paid-spare-control"),
            )
            .await,
    );
    assert_eq!(paid["account"]["credential_id"], "apikey:test", "{paid}");
    let control_calls = tracker.calls.lock().unwrap().len();

    let panel = result(caller.call("route.select_panel", &panel_request()).await);
    assert!(
        providers(&panel).is_empty(),
        "{panel}; spare binding: {:?}",
        panel["seats"][0]["answer"]["decision_id"]
            .as_str()
            .and_then(|id| harness.store().bound_decision(id).unwrap())
    );
    let causes = panel["shortfall"]["detail"]["causes"].as_array().unwrap();
    assert!(
        causes.iter().any(|cause| cause["model"] == PLAN_PIN
            && cause["detail"]["detail"]["reason"] == "concurrency_full"),
        "{panel}"
    );

    {
        let _later = crate::InjectedClock::set(classes::NOW + 1_000);
        spare_quota(&harness, 10, true);
        let panel = result(caller.call("route.select_panel", &panel_request()).await);
        assert_eq!(providers(&panel), [KEY], "{panel}");
        let seat = &panel["seats"][0];
        let facts = harness
            .store()
            .bound_decision(seat["answer"]["decision_id"].as_str().unwrap())
            .unwrap()
            .unwrap()
            .facts;
        assert!(
            facts.project_nonpayable && facts.panel_spare_nonpayable,
            "{facts:?}"
        );
        assert!(seat["answer"].get("cost").is_none(), "{seat}");

        let _later = crate::InjectedClock::set(classes::NOW + 2_000);
        spare_quota(&harness, 100, true);
        let refusal = runner
            .call(
                "route.account_for",
                &admission(seat, "spare-no-longer-included"),
            )
            .await;
        assert_eq!(refusal.0, FrameType::Error, "{refusal:?}");
        assert!(!refusal.1.to_string().contains("project"), "{refusal:?}");
    }
    assert_eq!(tracker.calls.lock().unwrap().len(), control_calls);
}

fn spare_quota(harness: &Harness, used: u32, publish_summary: bool) {
    let now = crate::now_ms() as i64;
    let readings = [
        (PLAN, "oauth-account", "oauth:test", 10),
        (KEY, "spare-plan-account", "oauth:spare", used),
    ].map(|(provider, account, credential, used)| json!({
        "provider":"fixture-panel-quota", "apiProvider":provider, "account":account,
        "credentialRef":credential, "source":"vault", "fetchedAt":crate::account_selection::rfc3339(now),
        "usage":{"primary":{"usedPercent":used,"windowMinutes":300,
            "resetsAt":crate::account_selection::rfc3339(now + 60_000)},
            "secondary":{"usedPercent":used,"windowMinutes":10080,
            "resetsAt":crate::account_selection::rfc3339(now + 600_000)}}
    }));
    if publish_summary {
        // Account readings can arrive before the catalog's quota summary.
        // The initial comparison leaves the summary empty so static scoring
        // proposes a spare and the handler has to check its actual allowance.
        harness.set_quota_cache_for_test(crate::QuotaCache {
            windows: readings
                .iter()
                .map(|reading| serde_json::from_value(reading.clone()).unwrap())
                .collect(),
            refreshed_at_ms: now as u64,
            available: true,
            ..Default::default()
        });
    }
    crate::account_quota::apply_provider_reply(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        "fixture-panel-quota",
        &serde_json::to_vec(
            &json!({"result":readings,"completeProviders":["fixture-panel-quota"]}),
        )
        .unwrap(),
        now,
    )
    .unwrap();
}
