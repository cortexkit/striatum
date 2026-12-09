use super::*;

pub(super) fn configure_harness(
    harness: Arc<Harness>,
    provider: &str,
    converted_legacy: bool,
    version: Option<u32>,
) -> (Arc<Harness>, BrocaCredentials) {
    let fact = account_fact(provider);
    // Historical fixtures seed only decisions before upgrading. Current fact
    // writers require the current schema, so install those facts after upgrade.
    if version.is_none() {
        harness.install_facts(&[fact.clone()]);
        catalog_fact(&harness, &fact);
    }
    let mut subscription = fact.clone();
    subscription.billing_plane.as_mut().unwrap().auth_method = "oauth".into();
    subscription.billing_plane.as_mut().unwrap().kind = "subscription".into();
    subscription
        .billing_plane
        .as_mut()
        .unwrap()
        .rates
        .insert("rate.output".into(), BillingRate::Priced { rate: 1.0 });
    let mut credentials = BrocaCredentials::default();
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "mixed-vault".into(),
            credentials: ["oauth", "apikey"]
                .into_iter()
                .map(|method| ListedCredential {
                    id: format!("{method}:test"),
                    account_id: Some(format!("{method}-account")),
                    state: "active".into(),
                    categories: vec!["llm-provider".into()],
                    provider_ids: vec![provider.into()],
                    serves: vec![provider.into()],
                    credential_type: method.into(),
                    auth_method: Some(method.into()),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        },
        NOW,
    );
    credentials.refresh_serving_methods(&Default::default(), &[fact.clone()], NOW as i64, &[]);
    credentials.publish_billing_catalog(
        crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&[fact, subscription]),
    );
    credentials.publish_plan_prices(&json!({"prices":[]}));
    super::super::conformance_tests::publish_fixture_providers(
        &mut credentials,
        RUNNER,
        &[provider],
        true,
    );
    // A legacy settings document chooses Broca rather than the fixture runner.
    // Both offer the same test provider so settings conversion doesn't change
    // which account-policy case the test exercises.
    super::super::conformance_tests::publish_fixture_providers(
        &mut credentials,
        "broca",
        &[provider],
        true,
    );
    harness.set_credentials(credentials.clone());
    harness.edit_config(|config| {
        if converted_legacy {
            *config = crate::test_config::convert_archived(include_str!(
                "../../../fixtures/synthetic-routing-config.jsonc"
            ));
        }
        config["runners"] = json!([{"module":RUNNER,"via_vault":true}]);
        config["consumers"] = json!({
            "mason":{"owner":OWNER,"mode":"demand"},
            "codemode":{"owner":OWNER,"mode":"demand","pay_per_token":true},
            "flow":{"owner":OWNER,"mode":"demand","pay_per_token":true}
        });
    });
    (harness, credentials)
}

fn setup_without_vault_account_ids() -> Arc<Harness> {
    let (harness, mut credentials) = setup("synthetic", false);
    let mut listing = ScopedCredentialListing {
        view: "credentials-without-account-ids".into(),
        credentials: credentials.listed_credentials().to_vec(),
        ..Default::default()
    };
    for row in &mut listing.credentials {
        row.account_id = None;
        row.incarnation = Some(format!("incarnation-{}", row.id));
        row.record_version = 1;
    }
    credentials.apply_listing(&listing, NOW);
    harness.set_credentials(credentials);
    crate::account_quota::apply_roster_listing(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        &listing,
        NOW as i64,
    );
    harness
}

fn publish_reading(reading: Value, at: i64) {
    crate::account_quota::apply_usage_reply(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        &serde_json::to_vec(&json!({"result":[reading]})).unwrap(),
        at,
    )
    .unwrap();
}

#[tokio::test]
async fn apikey_admission_keeps_credential_id_and_applies_provider_spend() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = setup_without_vault_account_ids();
    harness.edit_config(|config| {
        config["providers"]["synthetic"]["accounts"]["spend_budget_usd"] = json!(40.0);
    });
    let publish_balance = |remaining, at| {
        publish_reading(
            json!({
                "provider":"platform", "apiProvider":"synthetic", "source":"vault",
                "account":"provider-user", "credentialRef":"apikey:test",
                "fetchedAt":crate::account_selection::rfc3339(at),
                "usage":{}, "spend":[{"id":"balance",
                    "total":{"minor":4500,"exponent":2,"unit":"USD"},
                    "remaining":{"minor":remaining,"exponent":2,"unit":"USD"}}]
            }),
            at,
        );
    };
    publish_balance(1000, NOW as i64 - 1000);
    let caller = harness.bind(reserved(OWNER), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let selected = caller
        .call(
            "route.select",
            &json!({"consumer":"codemode", "requirements":{"iq":30}, "pin":"synthetic/model"}),
        )
        .await;
    assert_eq!(selected.0, FrameType::Response, "{}", selected.1);
    let request = |id| {
        let mut request = account_request("synthetic", id);
        request["decision_id"] = selected.1["result"]["decision_id"].clone();
        request["candidates"] = json!({"view_digest":"runner-list", "accounts":[
            {"account_id":"apikey:test", "credential_id":"apikey:test"}
        ]});
        request
    };
    let admitted = runner.call("route.account_for", &request("funded")).await;
    assert_credential(&admitted, "apikey:test");
    assert_eq!(admitted.1["result"]["account"]["account_id"], "apikey:test");

    publish_balance(0, NOW as i64);
    let refused = runner.call("route.account_for", &request("spent")).await;
    assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
    let decision = harness
        .store()
        .account_decisions(striatum_store::DECISION_MODE_SERVE, 10)
        .unwrap()
        .into_iter()
        .find(|row| row.admission_id.as_deref() == Some("spent"))
        .unwrap();
    let decision: Value = serde_json::from_str(&decision.decision_json).unwrap();
    assert_eq!(
        decision["explanation"]["accounts"][0]["exclusions"],
        json!([{"reason":"spend_budget"}]),
        "{decision}"
    );
}

#[tokio::test]
async fn signin_admission_uses_the_account_learned_from_the_reading() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = setup_without_vault_account_ids();
    publish_reading(
        json!({
            "provider":"test-source", "apiProvider":"synthetic", "source":"vault",
            "account":"provider-user", "credentialRef":"oauth:test",
            "fetchedAt":crate::account_selection::rfc3339(NOW as i64),
            "usage":{"primary":{"usedPercent":10.0,"windowMinutes":300,
                "resetsAt":crate::account_selection::rfc3339(NOW as i64 + 3_600_000)}}
        }),
        NOW as i64,
    );
    let runner = harness.bind(reserved(RUNNER), None).await;
    let mut request = account_request("synthetic", "learned-signin");
    request["candidates"] = json!({"view_digest":"runner-list", "accounts":[
        {"account_id":"provider-user", "credential_id":"oauth:test"}
    ]});
    let admitted = runner.call("route.account_for", &request).await;
    assert_credential(&admitted, "oauth:test");
    assert_eq!(
        admitted.1["result"]["account"]["account_id"],
        "provider-user"
    );
}
