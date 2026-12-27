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
