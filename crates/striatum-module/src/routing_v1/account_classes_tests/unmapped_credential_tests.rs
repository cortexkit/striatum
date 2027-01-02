use super::*;

#[tokio::test]
async fn an_unmapped_api_key_is_not_offered_until_assigned() {
    check_login("apikey").await;
}

#[tokio::test]
async fn an_unmapped_sign_in_is_not_offered_until_assigned() {
    check_login("oauth").await;
}

async fn check_login(method: &str) {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup("example", false);
    super::super::conformance_tests::install_head_snapshot(&harness);
    let id = format!("{method}:example");
    let mut listing = ScopedCredentialListing {
        view: "unassigned".into(),
        credentials: vec![ListedCredential {
            id: id.clone(),
            categories: vec!["llm-provider".into()],
            credential_type: method.into(),
            auth_method: Some(method.into()),
            state: "active".into(),
            serves: vec!["example".into()],
            refresh_adapter: (method == "oauth").then(|| "example".into()),
            account_id: (method == "oauth").then(|| "example-account".into()),
            ..Default::default()
        }],
        grant_tuples: crate::broca_credentials::every_permission(),
        ..Default::default()
    };
    let person = harness.bind(json!({"kind":"direct"}), None).await;
    let owner = harness.bind(reserved(OWNER), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    // Both account classes are eligible for automatic selection under this
    // provider's test policy. There are no other models or credentials.
    let consumer = if method == "apikey" {
        "codemode"
    } else {
        "mason"
    };
    for assigned in [false, true] {
        if assigned {
            listing.view = "assigned".into();
            listing.credentials[0].provider_ids = vec!["example".into()];
        }
        let shared = harness.credentials();
        {
            let mut credentials = shared.lock().unwrap();
            assert!(credentials.apply_listing(&listing, NOW));
            let health = credentials.health_report(NOW);
            if !assigned {
                assert_eq!(
                    health.status,
                    subc_protocol::session::HealthStatus::Degraded
                );
                assert_eq!(health.summary.as_deref(), Some("AI Model Routing can offer no model, because none of your model keys or sign-ins names a provider; to see them, run `ck auth status`."));
            }
            let metrics = health.metrics.unwrap();
            assert_eq!(
                metrics["unmappedCredentials"],
                json!(usize::from(!assigned))
            );
            assert_eq!(
                metrics["unmappedCredentialIds"],
                if assigned { json!([]) } else { json!([id]) }
            );
        }
        let (ty, head) = person
            .call("route.head_choices", &json!({"runner_module":RUNNER}))
            .await;
        assert_eq!(ty, FrameType::Response, "{head}");
        assert_eq!(
            head["result"]["models"]
                .as_array()
                .unwrap()
                .iter()
                .any(|row| row["provider"] == "example" && row["model"] == "model"),
            assigned,
            "{head}"
        );
        let (ty, ladder) = person
            .call("route.ladder_choices", &json!({"consumer":consumer}))
            .await;
        assert_eq!(ty, FrameType::Response, "{ladder}");
        assert_eq!(
            ladder["result"]["models"]
                .as_array()
                .unwrap()
                .iter()
                .any(|row| row["choices"][0]["value"] == "example/model"),
            assigned,
            "{ladder}"
        );
        let (ty, selection) = owner
            .call(
                "route.select",
                &json!({"consumer":consumer,"requirements":{"iq":0}}),
            )
            .await;
        if assigned {
            assert_eq!(ty, FrameType::Response, "{selection}");
            assert_eq!(
                selection["result"]["route"]["provider"], "example",
                "{selection}"
            );
        } else {
            assert_eq!(ty, FrameType::Error, "{selection}");
            assert_eq!(selection["code"], "no_route", "{selection}");
        }
        for with_caller in [false, true] {
            let mut params =
                account_request("example", &format!("{method}-{assigned}-{with_caller}"));
            if with_caller {
                params["caller"] = json!({"runner":RUNNER});
            }
            let reply = runner.call("route.account_for", &params).await;
            if assigned {
                assert_credential(&reply, &id);
            } else {
                assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
                assert_eq!(reply.1["code"], "auth_required", "{}", reply.1);
                assert_eq!(
                    reply.1["detail"]["causes"],
                    json!([{"code":"login_needed","group":"sign_in"}]),
                    "{}",
                    reply.1
                );
                assert!(reply.1["detail"]["retry_after_ms"].is_null(), "{}", reply.1);
            }
        }
    }
}
