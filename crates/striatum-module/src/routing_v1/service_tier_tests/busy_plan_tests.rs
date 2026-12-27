use super::*;

const KEY_PROVIDER: &str = "example-metered";
const KEY_MODEL: &str = "standard-only";

fn with_standard_key(plans: &[&str], key_is_stronger: bool) -> Arc<Harness> {
    let (harness, mut credentials) = setup(plans, true, true);
    let mut listing = credentials.listed_credentials().to_vec();
    listing.push(ListedCredential {
        id: "apikey:example-metered".into(),
        account_id: Some("metered-account".into()),
        state: "active".into(),
        categories: vec!["llm-provider".into()],
        provider_ids: vec![KEY_PROVIDER.into()],
        serves: vec![KEY_PROVIDER.into()],
        credential_type: "apikey".into(),
        auth_method: Some("apikey".into()),
        ..Default::default()
    });
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "plan-and-key".into(),
            credentials: listing,
            ..Default::default()
        },
        NOW,
    );
    let mut facts = harness.store().get_facts().unwrap();
    let mut key = crate::tests::fact(KEY_PROVIDER, KEY_MODEL);
    if key_is_stronger {
        key.scores.eq = 2_500.0;
    }
    key.auth_methods = Some(vec!["apikey".into()]);
    key.billing_plane = Some(BillingPlane {
        provider_id: KEY_PROVIDER.into(),
        auth_method: "apikey".into(),
        kind: "upstream".into(),
        selection_reason: "metered key".into(),
        rates: [
            ("rate.input".into(), BillingRate::Priced { rate: 2.0 }),
            ("rate.output".into(), BillingRate::Priced { rate: 10.0 }),
        ]
        .into_iter()
        .collect(),
    });
    facts.push(key);
    harness.install_facts(&facts);
    credentials.refresh_serving_methods(&Default::default(), &facts, NOW as i64, &[]);
    let catalog = served()["catalog.get — provider default endpoint"]["response"].clone();
    credentials.publish_billing_catalog(
        crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&facts)
            .with_test_catalog(&serde_json::to_vec(&catalog).unwrap())
            .with_wire_apis(&credentials.wire_apis),
    );
    super::super::conformance_tests::publish_runner_serves(
        &mut credentials,
        RUNNER,
        &json!({
            "generation":"plan-and-key", "entries":[
                {"provider":"openai", "models":[MODEL]},
                {"provider":KEY_PROVIDER,"models":[KEY_MODEL]},
            ],
        }),
    );
    harness.set_credentials(credentials);
    harness.edit_config(|config| {
        config["paid_keys"] = json!("after_plans");
        config["providers"][KEY_PROVIDER]["pin_only"] = json!(false);
        config["concurrency"] = json!({"providers":{"openai":{"limit":1}}});
    });
    harness
}

#[tokio::test]
async fn tier_fallback_does_not_change_payer_for_a_busy_plan() {
    let _clock = crate::InjectedClock::set(NOW);
    for (plans, lower_plan) in [
        (&["pro_200"][..], false),
        (&["pro_200", "unknown-plan"][..], true),
    ] {
        let harness = with_standard_key(plans, !lower_plan);
        let owner = harness.bind(reserved("tier-owner"), None).await;
        let runner = harness.bind(reserved(RUNNER), None).await;
        let (frame, first) = owner.call("route.select", &select_sol("fast")).await;
        assert_eq!(frame, FrameType::Response, "{first}");
        assert_eq!(first["result"]["service_tier_chosen"], "fast", "{first}");
        let mut start = account_request("fills-fast-slot", None);
        start["decision_id"] = first["result"]["decision_id"].clone();
        let (frame, admitted) = runner.call("route.account_for", &start).await;
        assert_eq!(frame, FrameType::Response, "{admitted}");
        assert_eq!(admitted["result"]["account"]["credential_id"], "oauth:0");

        let mut automatic = select("fast");
        if !lower_plan {
            // The higher collaboration score of the Standard-only key lets
            // it take work at Standard that the plan would take at Fast.
            automatic["requirements"]["eq"] = json!(100);
            let mut standard_only = automatic.clone();
            standard_only["service_tier"] = json!("standard");
            let (frame, standard) = owner.call("route.select", &standard_only).await;
            assert_eq!(frame, FrameType::Response, "{standard}");
            assert_eq!(
                standard["result"]["route"]["provider"], KEY_PROVIDER,
                "{standard}"
            );
        }
        let (frame, selected) = owner.call("route.select", &automatic).await;
        if lower_plan {
            assert_eq!(frame, FrameType::Response, "{selected}");
            assert_eq!(
                selected["result"]["route"]["provider"], "openai",
                "{selected}"
            );
            assert_eq!(
                selected["result"]["service_tier_chosen"], "standard",
                "{selected}"
            );
        } else {
            assert_eq!(frame, FrameType::Error, "{selected}");
            assert_eq!(
                selected["detail"]["reason"], "concurrency_full",
                "{selected}"
            );
            assert_eq!(selected["detail"]["reset_at_ms"], NOW + 30_000);
        }

        let mut excluded = select("fast");
        excluded["exclude"] = json!([format!("openai/{MODEL}")]);
        let (frame, paid) = owner.call("route.select", &excluded).await;
        assert_eq!(frame, FrameType::Response, "{paid}");
        assert_eq!(paid["result"]["route"]["provider"], KEY_PROVIDER, "{paid}");
        assert_eq!(paid["result"]["service_tier_chosen"], "standard", "{paid}");
    }
}

#[tokio::test]
async fn tier_fallback_queues_caller_slots_without_committing_a_probe() {
    let _clock = crate::InjectedClock::set(NOW);
    let plan = format!("openai/{MODEL}");
    let key = format!("{KEY_PROVIDER}/{KEY_MODEL}");
    for (plan_tier, chosen) in [("pro_200", "fast"), ("unknown-plan", "standard")] {
        let harness = with_standard_key(&[plan_tier], false);
        let owner = harness.bind(reserved("tier-owner"), None).await;
        let connection = rusqlite::Connection::open(harness.store_path()).unwrap();
        let count = |selected_only| -> u32 {
            connection.query_row(
                "SELECT count(*) FROM model_route_decisions WHERE NOT ?1 OR selected_route_key IS NOT NULL",
                [selected_only], |row| row.get(0),
            ).unwrap()
        };

        // The key really is selectable at Standard without naming it.
        let mut without_plan = select("standard");
        without_plan["exclude"] = json!([plan]);
        let (frame, paid) = owner.call("route.select", &without_plan).await;
        assert_eq!(frame, FrameType::Response, "{paid}");
        assert_eq!(paid["result"]["route"]["provider"], KEY_PROVIDER, "{paid}");
        assert_eq!(paid["result"]["price"]["basis"], "metered", "{paid}");

        for prefer in [false, true] {
            let before = count(false);
            let selections_before = count(true);
            let mut request = select("fast");
            request["detail"] = json!(true);
            request["concurrency_slots"] = json!([{"key":plan,"running":1,"limit":1,"queued":2}]);
            if prefer {
                request["prefer"] = json!([key]);
            }
            let (frame, queued) = owner.call("route.select", &request).await;
            assert_eq!(frame, FrameType::Response, "{queued}");
            let reply = &queued["result"];
            assert_eq!(reply["route"]["provider"], "openai", "{queued}");
            assert_eq!(reply["route"]["model"], MODEL, "{queued}");
            assert_eq!(reply["service_tier_chosen"], chosen, "{queued}");
            assert_eq!(
                reply["detail"]["score"]["objective"]["subscriptionCovered"], true,
                "{queued}"
            );
            assert!(
                reply["detail"]["explanation"]
                    .to_string()
                    .contains(&format!("queued on {plan} (1/1)")),
                "{queued}"
            );
            assert_eq!(count(true), selections_before + 1, "{queued}");

            let fallback = stored_tier_fallback(&harness, &queued);
            if chosen == "fast" {
                assert_eq!(count(false), before + 1, "{queued}");
                assert!(fallback.is_null(), "{fallback}");
            } else {
                assert_eq!(fallback["requested"], "fast", "{fallback}");
                assert_eq!(fallback["chosen"], "standard", "{fallback}");
                let attempts = fallback["attempts"].as_array().unwrap();
                assert_eq!(attempts.len(), 1, "{fallback}");
                assert_eq!(attempts[0]["tier"], "fast", "{fallback}");
            }
        }
    }
}
