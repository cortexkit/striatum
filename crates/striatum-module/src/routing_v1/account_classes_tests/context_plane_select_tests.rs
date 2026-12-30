use super::*;
use crate::fusiform_catalog::{PlaneCatalog, CONTEXT_OVERRIDE_GOLDEN};
use serde_json::value::RawValue;
use std::collections::BTreeMap;

const SOL: &str = "gpt-6.2-sol";
const LUNA: &str = "gpt-5.6-luna";

fn synthetic_sol_plane(
    method: &str,
    kind: &str,
    context: Option<u64>,
    output: Option<u64>,
) -> Vec<u8> {
    let mut row = json!({
        "existence":"present", "wire.family":"openai.responses",
        "rate.output":{"state":"priced","currency":"USD","exponent":9,"units":1000000000}
    });
    if let Some(context) = context {
        row["limit.context"] = json!(context);
    }
    if let Some(output) = output {
        row["limit.output"] = json!(output);
    }
    serde_json::to_vec(&json!({
        "plane":{"provider_id":"openai","auth_method":method,"kind":kind},
        "models":{"openai/gpt-6.2-sol":row}
    }))
    .unwrap()
}

pub(in super::super) fn with_planes(model: &str, planes: PlaneCatalog) -> Arc<Harness> {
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
            None,
        ))
        .with_test_plane(&synthetic_sol_plane("apikey", "upstream", None, None))
}

#[tokio::test]
async fn panel_package_fits_the_paying_planes_window() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = with_planes(SOL, synthetic_sol_planes());
    harness.edit_config(|config| {
        config["panels"]["audit"] = json!({"top_k":1,"by":"iq","extra":0,"floor":0});
    });
    let caller = harness.bind(reserved(OWNER), None).await;
    for estimate in [false, true] {
        let reply = caller
            .call(
                "route.select_panel",
                &json!({"consumer":"mason", "class":"audit", "seed":"fixed", "estimate":estimate,
                    "available_routes":[format!("openai/{SOL}")], "package_tokens":230_000}),
            )
            .await;
        assert_eq!(reply.0, FrameType::Response, "{reply:?}");
        let panel = &reply.1["result"];
        assert_eq!(panel["seats"], json!([]), "{panel}");
        assert_eq!(panel["shortfall"]["code"], "package_unmeetable", "{panel}");
        let causes = panel["shortfall"]["detail"]["causes"].as_array().unwrap();
        let small = causes
            .iter()
            .find(|cause| cause["reason"] == "package_too_large")
            .unwrap();
        assert_eq!(small["detail"]["context_window"], 500_000, "{panel}");
        assert_eq!(small["detail"]["budget_tokens"], 226_000, "{panel}");
    }
}

#[tokio::test]
async fn panel_package_bounds_match_the_budget_quote_for_effective_seat_limits() {
    use cortexkit_role_routing::{budget, select::SelectAnswer};

    let _clock = crate::InjectedClock::set(NOW);
    for (consumer, plane_window, plane_output, rule, expected) in [
        ("mason", 500_000, 64_000, None, (500_000, 64_000)),
        ("codemode", 500_000, 64_000, None, (1_050_000, 32_000)),
        ("mason", 500_000, 500_000, None, (500_000, 32_000)),
        (
            "mason",
            500_000,
            120_000,
            Some((100_000, 200_000)),
            (100_000, 120_000),
        ),
        (
            "mason",
            500_000,
            64_000,
            Some((250_000, 12_000)),
            (250_000, 12_000),
        ),
        (
            "mason",
            500_000,
            64_000,
            Some((700_000, 100_000)),
            (500_000, 64_000),
        ),
    ] {
        let planes = PlaneCatalog::ordinary_test_catalog(&[])
            .with_test_plane(&synthetic_sol_plane(
                "chatgpt",
                "quota_proxy",
                Some(plane_window),
                Some(plane_output),
            ))
            .with_test_plane(&synthetic_sol_plane("apikey", "upstream", None, None));
        let harness = with_planes(SOL, planes);
        harness.edit_config(|config| {
            config["panels"]["audit"] = json!({"top_k":1,"by":"iq","extra":0,"floor":0});
            if let Some((context, output)) = rule {
                config["model_limits"][format!("openai/{SOL}")] =
                    json!({"context_tokens":context,"output_tokens":output});
            }
        });
        let caller = harness.bind(reserved(OWNER), None).await;
        let mut request = json!({"consumer":consumer,"class":"audit","seed":"fixed",
            "available_routes":[format!("openai/{SOL}")], "package_tokens":1});
        let reply = caller.call("route.select_panel", &request).await;
        assert_eq!(reply.0, FrameType::Response, "{reply:?}");
        let answer: SelectAnswer =
            serde_json::from_value(reply.1["result"]["seats"][0]["answer"].clone()).unwrap();
        assert_eq!((answer.context_window, answer.max_output_tokens), expected);
        let quoted = budget::quote(&[budget::BudgetSeat::from_select_answer(&answer)], None)
            .unwrap()
            .package
            .tokens;

        request["estimate"] = json!(true);
        request["package_tokens"] = json!(quoted);
        request["requirements"] = json!({"context_window":expected.0});
        let fits = caller.call("route.select_panel", &request).await;
        assert_eq!(fits.0, FrameType::Response, "{fits:?}");
        let seat = &fits.1["result"]["seats"][0]["answer"];
        assert_eq!(seat["context_window"], expected.0, "{fits:?}");
        assert_eq!(seat["max_output_tokens"], expected.1, "{fits:?}");

        request["package_tokens"] = json!(quoted + 1);
        let over = caller.call("route.select_panel", &request).await;
        assert_eq!(over.0, FrameType::Response, "{over:?}");
        assert_eq!(over.1["result"]["seats"], json!([]), "{over:?}");
        let causes = over.1["result"]["shortfall"]["detail"]["causes"]
            .as_array()
            .unwrap();
        let small = causes
            .iter()
            .find(|cause| cause["reason"] == "package_too_large")
            .unwrap();
        assert_eq!(small["detail"]["budget_tokens"], quoted, "{over:?}");

        request["package_tokens"] = json!(quoted);
        request["requirements"]["context_window"] = json!(expected.0 + 1);
        let over = caller.call("route.select_panel", &request).await;
        assert_eq!(over.0, FrameType::Response, "{over:?}");
        assert_eq!(over.1["result"]["seats"], json!([]), "{over:?}");
        assert!(
            over.1["result"]["shortfall"]["detail"]["causes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|cause| cause["reason"] == "capability"),
            "{over:?}"
        );
    }
}

#[tokio::test]
async fn select_model_limits_fit_the_workload_and_report_its_window() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = with_planes(SOL, synthetic_sol_planes());
    harness.edit_config(|config| {
        for consumer in ["prefrontal.mason", "prefrontal.head"] {
            config["consumers"][consumer] = json!({"owner": OWNER, "mode": "demand"});
        }
        config["model_limits"]["openai/gpt-6.2-sol"]["workloads"]["prefrontal.mason"] = json!({
            "context_tokens": 250_000, "output_tokens": 12_000
        });
    });
    let caller = harness.bind(reserved(OWNER), None).await;
    for (consumer, requirements, expected_window) in [
        (
            "prefrontal.mason",
            json!({"iq":0,"context_window":400_000}),
            None,
        ),
        (
            "prefrontal.head",
            json!({"iq":0,"context_window":400_000}),
            Some(500_000),
        ),
        ("prefrontal.mason", json!({"iq":0}), Some(250_000)),
        (
            "prefrontal.mason",
            json!({"iq":0,"max_output_tokens":12_001}),
            None,
        ),
        (
            "prefrontal.head",
            json!({"iq":0,"max_output_tokens":12_001}),
            Some(500_000),
        ),
    ] {
        let reply = caller.call("route.select", &json!({
            "consumer": consumer, "requirements": requirements, "available_routes": ["openai/gpt-6.2-sol"]
        })).await;
        if let Some(window) = expected_window {
            assert_eq!(
                reply.0,
                FrameType::Response,
                "{consumer} {requirements}: {reply:?}"
            );
            assert_eq!(reply.1["result"]["route"]["model"], SOL);
            assert_eq!(reply.1["result"]["context_window"], window);
            let result = &reply.1["result"];
            assert_eq!(result["limits"]["context_tokens"], window);
            let output = if consumer == "prefrontal.mason" {
                12_000
            } else {
                32_000
            };
            assert_eq!(result["limits"]["output_tokens"], output);
            assert_eq!(result["max_output_tokens"], output);
            if consumer == "prefrontal.mason" {
                assert_eq!(
                    result["limits"]["source"]["output_tokens"],
                    json!({
                        "from":"rule", "level":"computer", "key":"openai/gpt-6.2-sol",
                        "workload":"prefrontal.mason"
                    })
                );
            }
        } else {
            assert_eq!(
                reply.0,
                FrameType::Error,
                "{consumer} {requirements}: {reply:?}"
            );
            assert_eq!(reply.1["code"], "no_route");
        }
    }
}

#[tokio::test]
async fn select_model_limits_use_cached_project_leaves_with_fresh_global_settings() {
    use crate::managed_settings::test_daemon::ID;

    let _clock = crate::InjectedClock::set(NOW);
    let harness = with_planes(SOL, synthetic_sol_planes());
    harness.edit_config(|config| {
        config["model_limits"]["openai/gpt-6.2-sol"] = json!({
            "context_tokens": 350_000, "output_tokens": 20_000,
        });
    });
    let path = harness.config_path_for_test();
    let mut latest: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let daemon = harness.project_daemon().await;
    daemon.set(
        ID,
        json!({"model_limits":{"openai/gpt-6.2-sol":{"context_tokens":250_000}}}),
    );
    let scoped = harness.bind(reserved(OWNER), Some(ID)).await;
    let unscoped = harness.bind(reserved(OWNER), None).await;
    let mut request = json!({
        "consumer":"mason", "requirements":{"iq":0,"max_output_tokens":16_000},
        "pin":"openai/gpt-6.2-sol", "settings":{"project_id":ID},
    });
    let before = scoped.call("route.select", &request).await;
    assert_eq!(before.0, FrameType::Response, "{before:?}");
    assert_eq!(before.1["result"]["context_window"], 250_000);
    let unscoped_reply = unscoped.call("route.select", &request).await;
    assert_eq!(unscoped_reply.0, FrameType::Response, "{unscoped_reply:?}");
    assert_eq!(unscoped_reply.1["result"]["context_window"], 350_000);

    latest["model_limits"]["openai/gpt-6.2-sol"] = json!({
        "context_tokens": 400_000, "output_tokens": 12_000,
    });
    crate::config_overrides::apply_managed(&path, &latest).unwrap();
    let refused = scoped.call("route.select", &request).await;
    assert_eq!(refused.0, FrameType::Error, "{refused:?}");
    assert_eq!(refused.1["code"], "pin_unavailable");
    request["requirements"] = json!({"iq":0,"max_output_tokens":12_000});
    let after = scoped.call("route.select", &request).await;
    assert_eq!(after.0, FrameType::Response, "{after:?}");
    assert_eq!(after.1["result"]["context_window"], 250_000);
    assert_eq!(daemon.gets(ID), 1, "the project view must stay cached");
}

#[tokio::test]
async fn select_model_limits_project_provider_beats_the_global_model() {
    use crate::managed_settings::test_daemon::ID;

    let _clock = crate::InjectedClock::set(NOW);
    let harness = with_planes(SOL, synthetic_sol_planes());
    harness.edit_config(|config| {
        config["model_limits"]["openai/gpt-6.2-sol"] = json!({
            "context_tokens": 450_000, "output_tokens": 20_000,
        });
    });
    let daemon = harness.project_daemon().await;
    daemon.set(
        ID,
        json!({"model_limits":{"openai":{"context_tokens":400_000}}}),
    );
    let caller = harness.bind(reserved(OWNER), Some(ID)).await;
    let reply = caller
        .call(
            "route.select",
            &json!({
                "consumer":"mason", "requirements":{"iq":0,"max_output_tokens":20_000},
                "pin":"openai/gpt-6.2-sol", "settings":{"project_id":ID},
            }),
        )
        .await;
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    assert_eq!(reply.1["result"]["context_window"], 400_000);
}

#[tokio::test]
async fn select_context_keeps_an_explicit_operator_override_over_the_priced_plane() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = with_planes(SOL, synthetic_sol_planes());
    harness.edit_config(|config| {
        config["model_limits"]["openai/gpt-6.2-sol"]["context_tokens"] = json!(450_000);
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
