use super::*;
mod quota_source_tests;
mod several_accounts_tests;
mod tests;

const ACCOUNT: &str = "only-chatgpt-account";
const CREDENTIAL: &str = "oauth:only-chatgpt-login";
const MODELS: [&str; 3] = ["gpt-6-luna", "gpt-6.1-sol", "gpt-6.1-terra"];

fn one_account() -> Arc<Harness> {
    account_with_models(&MODELS)
}

fn one_probe_account() -> Arc<Harness> {
    account_with_models(&MODELS[..1])
}

fn account_with_models(models: &[&str]) -> Arc<Harness> {
    accounts_with_models(&[(ACCOUNT, CREDENTIAL)], models)
}

/// Every login is a plan's sign-in, or an API key when its id starts with
/// `apikey:`.
fn accounts_with_models(logins: &[(&str, &str)], models: &[&str]) -> Arc<Harness> {
    let method = |credential: &str| match credential.starts_with("apikey:") {
        true => "apikey",
        false => "oauth",
    };
    let keys = logins.iter().any(|(_, id)| method(id) == "apikey");
    let harness = Harness::new("transient-backoff-select");
    let mut credentials = BrocaCredentials::default();
    // Only these OpenAI routes can serve this demand, so a refusal can come
    // only from a block on their one account whose recovery test another
    // request has claimed.
    rusqlite::Connection::open(harness.store_path())
        .unwrap()
        .execute("DELETE FROM model_facts", [])
        .unwrap();
    let facts: Vec<_> = models
        .iter()
        .map(|model| {
            let mut fact = crate::tests::fact("openai", model);
            fact.auth_methods = Some(vec!["oauth".into()]);
            if keys {
                fact.auth_methods = Some(vec!["oauth".into(), "apikey".into()]);
            }
            fact.billing_plane = Some(BillingPlane {
                provider_id: "openai".into(),
                auth_method: if keys { "apikey" } else { "oauth" }.into(),
                kind: if keys { "upstream" } else { "subscription" }.into(),
                selection_reason: "single subscription account fixture".into(),
                rates: [("rate.output".into(), BillingRate::Priced { rate: 1.0 })]
                    .into_iter()
                    .collect(),
            });
            fact
        })
        .collect();
    harness.install_facts(&facts);
    for fact in &facts {
        catalog_fact(&harness, fact);
    }
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "one-account".into(),
            credentials: logins
                .iter()
                .map(|(account, credential)| ListedCredential {
                    id: (*credential).into(),
                    account_id: Some((*account).into()),
                    state: "active".into(),
                    categories: vec!["llm-provider".into()],
                    provider_ids: vec!["openai".into()],
                    serves: vec!["openai".into()],
                    credential_type: match method(credential) {
                        "apikey" => "api_key",
                        other => other,
                    }
                    .into(),
                    auth_method: Some(method(credential).into()),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        },
        NOW,
    );
    credentials.refresh_serving_methods(&Default::default(), &facts, NOW as i64, &[]);
    credentials.publish_billing_catalog(
        crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&facts),
    );
    credentials.publish_plan_prices(&json!({"prices":[]}));
    publish_fixture_providers(&mut credentials, "broca", &["openai"], true);
    harness.set_credentials(credentials);
    harness.edit_config(|config| {
        config["runners"] = json!([{"module":"broca", "via_vault":true}]);
        config["consumers"] = json!({
            "prefrontal.mason":{"owner":"prefrontal", "mode":"demand"},
            "prefrontal.sidekick.map":{"owner":"prefrontal", "mode":"demand"}
        });
    });
    harness
}

fn admission(id: &str) -> Value {
    json!({"provider":"openai", "model":MODELS[0], "admission_id":id,
        "conversation_key":id, "candidates":{"view_digest":"one-account",
        "accounts":[{"account_id":ACCOUNT, "credential_id":CREDENTIAL}]}})
}
