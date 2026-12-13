use super::*;
use crate::fusiform_catalog::{PlaneCatalog, CONTEXT_OVERRIDE_GOLDEN};
use serde_json::value::RawValue;
use std::collections::BTreeMap;

const SOL: &str = "gpt-6.2-sol";
const LUNA: &str = "gpt-5.6-luna";

fn synthetic_sol_plane(method: &str, kind: &str, context: Option<u64>) -> Vec<u8> {
    let mut row = json!({
        "existence":"present", "wire.family":"openai.responses",
        "rate.output":{"state":"priced","currency":"USD","exponent":9,"units":1000000000}
    });
    if let Some(context) = context {
        row["limit.context"] = json!(context);
    }
    serde_json::to_vec(&json!({
        "plane":{"provider_id":"openai","auth_method":method,"kind":kind},
        "models":{"openai/gpt-6.2-sol":row}
    }))
    .unwrap()
}

fn with_planes(model: &str, planes: PlaneCatalog) -> Arc<Harness> {
    let (harness, mut credentials) = setup("openai", false);
    let mut fact = crate::tests::fact("openai", model);
    fact.context_window = Some(1_050_000.0);
    fact.auth_methods = Some(vec!["chatgpt".into(), "apikey".into()]);
    fact.login_methods_documented = true;
    harness
        .store()
        .upsert_fact(&fact, striatum_core::FactSource::Override)
        .unwrap();
    catalog_fact(&harness, &fact);
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "context-plane-test".into(),
            credentials: ["chatgpt", "apikey"]
                .into_iter()
                .map(|method| ListedCredential {
                    id: format!("{method}:openai"),
                    account_id: Some(format!("{method}-account")),
                    state: "active".into(),
                    categories: vec!["llm-provider".into()],
                    provider_ids: vec!["openai".into()],
                    serves: vec!["openai".into()],
                    credential_type: if method == "apikey" {
                        "apikey"
                    } else {
                        "oauth"
                    }
                    .into(),
                    auth_method: Some(method.into()),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        },
        NOW,
    );
    credentials.refresh_serving_methods(&Default::default(), &[fact], NOW as i64, &[]);
    credentials.publish_billing_catalog(planes);
    harness.set_credentials(credentials);
    harness
}

async fn assert_context_fit(
    harness: &Arc<Harness>,
    model: &str,
    signin_window: u64,
    above_signin: u64,
) {
    let caller = harness.bind(reserved(OWNER), None).await;
    let mut reported_signin_window = None;
    // Both consumers can use the same model. Only codemode is configured to
    // pay per token, so it selects the API-key class even with a sign-in available.
    for (consumer, context, subscription) in [
        ("mason", 400_000, Some(true)),
        ("codemode", 400_000, Some(false)),
        ("codemode", above_signin, Some(false)),
        ("codemode", 1_050_000, Some(false)),
        ("mason", above_signin, None),
        ("codemode", 1_050_001, None),
    ] {
        let reply = caller
            .call(
                "route.select",
                &json!({
                    "consumer":consumer, "requirements":{"iq":0,"context_window":context},
                    "available_routes":[format!("openai/{model}")], "detail":true
                }),
            )
            .await;
        let label = format!("{model} for {consumer} at {context} tokens: {reply:?}");
        if let Some(subscription) = subscription {
            assert_eq!(reply.0, FrameType::Response, "{label}");
            assert_eq!(reply.1["result"]["route"]["model"], model, "{label}");
            let covered = &reply.1["result"]["detail"]["score"]["objective"]["subscriptionCovered"];
            assert_eq!(covered.as_bool().unwrap_or(false), subscription, "{label}");
            let reported = reply.1["result"]["context_window"].as_u64();
            if subscription {
                reported_signin_window = reported;
            } else {
                assert_eq!(reported, Some(1_050_000), "{label}");
            }
        } else {
            assert_eq!(reply.0, FrameType::Error, "{label}");
            assert_eq!(reply.1["code"], "no_route", "{label}");
            assert!(
                reply.1["message"].as_str().unwrap().contains("context"),
                "{label}"
            );
        }
    }
    assert_eq!(reported_signin_window, Some(signin_window), "{model}");
}

#[tokio::test]
async fn select_context_uses_the_captured_luna_auth_planes() {
    let _clock = crate::InjectedClock::set(NOW);
    let cases: BTreeMap<String, BTreeMap<String, &RawValue>> =
        serde_json::from_slice(CONTEXT_OVERRIDE_GOLDEN).unwrap();
    let response = |case: &str| cases[case]["response"].get().as_bytes();
    let planes = PlaneCatalog::ordinary_test_catalog(&[])
        .with_test_plane(response("chatgpt luna — bulk, unfiltered"))
        .with_test_plane(response("apikey luna — published cache-write"));
    let harness = with_planes(LUNA, planes);
    assert_context_fit(&harness, LUNA, 872_000, 900_000).await;
}

#[tokio::test]
async fn select_context_uses_the_synthetic_sol_signin_limit_and_ordinary_api_fallback() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = with_planes(SOL, synthetic_sol_planes());
    assert_context_fit(&harness, SOL, 500_000, 600_000).await;
}

fn synthetic_sol_planes() -> PlaneCatalog {
    // The captured replies have no 500,000-token row. These synthetic pages
    // also exercise the ordinary-window fallback for a served plane with no limit.
    PlaneCatalog::ordinary_test_catalog(&[])
        .with_test_plane(&synthetic_sol_plane(
            "chatgpt",
            "quota_proxy",
            Some(500_000),
        ))
        .with_test_plane(&synthetic_sol_plane("apikey", "upstream", None))
}

#[tokio::test]
async fn select_context_keeps_an_explicit_operator_override_over_the_priced_plane() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = with_planes(SOL, synthetic_sol_planes());
    harness.edit_config(|config| {
        config["models"]["openai/gpt-6.2-sol"]["context_window_tokens"] = json!(450_000);
    });
    let caller = harness.bind(reserved(OWNER), None).await;
    let request = |context| {
        json!({
            "consumer":"mason", "requirements":{"iq":0,"context_window":context},
            "available_routes":["openai/gpt-6.2-sol"], "detail":true
        })
    };
    let too_large = caller.call("route.select", &request(475_000)).await;
    assert_eq!(too_large.0, FrameType::Error, "{too_large:?}");
    assert_eq!(too_large.1["code"], "no_route", "{too_large:?}");
    assert!(too_large.1["message"].as_str().unwrap().contains("context"));
    let fits = caller.call("route.select", &request(400_000)).await;
    assert_eq!(fits.0, FrameType::Response, "{fits:?}");
    assert_eq!(fits.1["result"]["context_window"], 450_000);
    assert_eq!(
        fits.1["result"]["detail"]["score"]["objective"]["subscriptionCovered"],
        true
    );
}
