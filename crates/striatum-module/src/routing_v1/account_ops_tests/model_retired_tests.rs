use super::super::account_classes_tests::{
    account_fact, backoff_fixture, catalog_fact, chosen_account, OWNER, RUNNER,
};
use super::*;
use striatum_core::RouteStateStore;

const RECORDED: &str = include_str!("../../../fixtures/broca-model-retired-prepin/examples.jsonl");

#[tokio::test]
async fn bound_model_retired_report_stops_placing_the_route() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup("synthetic", false);
    let consumer = harness.bind(reserved(OWNER), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let pin = json!({"consumer":"mason", "requirements":{"iq":30,"eq":0}, "pin":"synthetic/model"});
    let selected = consumer.call("route.select", &pin).await;
    let decision = &response(&selected)["decision_id"];
    let mut admission = request("retired-admission");
    admission["decision_id"] = decision.clone();
    response(&runner.call("route.account_for", &admission).await);

    let report = json!({"kind":"model_retired", "event_id":"retired-event", "admission_id":"retired-admission",
        "provider":"synthetic", "model":"model", "provider_code":"ModelDeprecated", "status":410});
    let reads = harness.store().trace_account_reads_for_test().unwrap();
    let observed = runner.call("route.account_observe", &report).await;
    let reads = reads.take();
    let refused = consumer.call("route.select", &pin).await;
    assert_eq!(
        refused.0,
        FrameType::Error,
        "select: {}; observe: {}",
        refused.1,
        observed.1
    );
    assert_eq!(refused.1["code"], "pin_unavailable");
    assert_eq!(refused.1["detail"]["reason"], "deprecated_upstream");
    assert_eq!(response(&observed)["observation"]["bound"], true);
    assert_no_account_reads(reads);
}

fn assert_no_account_reads(reads: striatum_store::group_reads::BlockReads) {
    assert!(
        reads.reader.is_empty() && reads.writer.is_empty() && reads.checks.is_empty(),
        "retirement reports must read only published account state: {reads:#?}"
    );
}

#[tokio::test]
async fn replays_every_recorded_retirement_frame_through_the_account_handler() {
    let _clock = crate::InjectedClock::set(NOW);
    let recorded: Vec<Value> = RECORDED
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(recorded.len(), 8);
    for (session, frames) in recorded.chunks_exact(4).enumerate() {
        // The two recorded sessions use the same local admission id.
        let provider = "opencode-go";
        let model = "muse-spark";
        let (harness, mut credentials) = setup(provider, false);
        let mut fact = account_fact(provider);
        fact.model_id = model.into();
        let mut subscription = fact.clone();
        subscription.billing_plane.as_mut().unwrap().auth_method = "oauth".into();
        subscription.billing_plane.as_mut().unwrap().kind = "subscription".into();
        let alternative = account_fact(provider);
        harness.install_facts(&[fact.clone(), alternative.clone()]);
        catalog_fact(&harness, &fact);
        credentials.refresh_serving_methods(
            &Default::default(),
            &[fact.clone(), alternative.clone()],
            NOW as i64,
            &[],
        );
        credentials.publish_billing_catalog(
            crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&[
                fact,
                subscription,
                alternative,
            ]),
        );
        harness.set_credentials(credentials);
        harness
            .edit_config(|config| config["runners"] = json!([{"module":"broca","via_vault":true}]));
        let consumer = harness.bind(reserved(OWNER), None).await;
        let runner = harness.bind(reserved("broca"), None).await;
        let pin = json!({"consumer":"mason","requirements":{"iq":30,"eq":0},"pin":"opencode-go/muse-spark"});
        let selected = consumer.call("route.select", &pin).await;
        response(
            &runner
                .call(
                    "route.account_for",
                    &json!({"provider":provider,"model":model,
            "admission_id":"run-retired","conversation_key":"retirement-recording",
            "decision_id":response(&selected)["decision_id"]}),
                )
                .await,
        );

        let mut ids = std::collections::BTreeSet::new();
        let mut retired_id = String::new();
        for frame in frames {
            let method = frame["method"].as_str().unwrap();
            assert_eq!(method, "route.account_observe");
            let reply = runner.call(method, &frame["params"]).await;
            let observation = &response(&reply)["observation"];
            assert_eq!(observation["bound"], true, "{frame}");
            assert_eq!(observation["duplicate"], false, "{frame}");
            let id = observation["id"].as_str().unwrap();
            assert!(ids.insert(id.to_owned()), "each recorded event is distinct");
            let selected = consumer.call("route.select", &pin).await;
            match frame["params"]["kind"].as_str().unwrap() {
                "admission_started" | "attempt" => {
                    assert_eq!(selected.0, FrameType::Response, "{}", selected.1)
                }
                "model_retired" | "run_finished" => assert_retired_pin(&selected),
                kind => panic!("unexpected recorded kind {kind}"),
            }
            if frame["params"]["kind"] == "model_retired" {
                retired_id = id.to_owned();
                assert_eq!(observation["effects"].as_array().unwrap().len(), 1);
            }
        }
        let report = &frames[2]["params"];
        let replay = runner.call("route.account_observe", report).await;
        assert_eq!(
            response(&replay)["observation"],
            json!({"id":retired_id,"bound":true,"duplicate":true,"effects":[]})
        );
        let findings = retirement_findings(&harness);
        assert_eq!(findings.len(), 1);
        let sample = &findings[0]["samples"][0];
        assert_eq!(sample["provider"], provider);
        assert_eq!(sample["model"], model);
        assert_eq!(sample["provider_code"], "ModelDeprecated");
        assert_eq!(sample["status"], 410);
        assert_eq!(sample["observed_at_ms"], 1_790_683_199_993_u64);
        assert_eq!(
            sample["replacement"],
            if session == 0 {
                json!("muse-ember-1.1")
            } else {
                Value::Null
            }
        );
    }
}

fn assert_retired_pin(refused: &(FrameType, Value)) {
    assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
    assert_eq!(refused.1["code"], "pin_unavailable");
    assert_eq!(refused.1["detail"]["reason"], "deprecated_upstream");
}

fn retirement_findings(harness: &Harness) -> Vec<Value> {
    let evidence =
        crate::diagnostics_findings::Evidence::gather(harness.store(), NOW as i64, 60_000).unwrap();
    crate::diagnostics_findings::report(&evidence, NOW as i64, 60_000)["findings"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|finding| finding["check"] == "model_retired_reported")
        .cloned()
        .collect()
}

fn report(admission: &str, event: &str) -> Value {
    json!({"kind":"model_retired", "event_id":event, "admission_id":admission,
        "provider":"synthetic", "model":"model", "provider_code":"ModelDeprecated", "status":410})
}

#[tokio::test]
async fn model_retired_refuses_malformed_bodies_and_does_not_bind_closed_or_unknown_admissions() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = setup("synthetic", false);
    let consumer = harness.bind(reserved(OWNER), None).await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let pin = json!({"consumer":"mason","requirements":{"iq":30},"pin":"synthetic/model"});
    response(
        &runner
            .call("route.account_for", &request("already-closed"))
            .await,
    );
    response(&runner.call("route.account_observe", &json!({"kind":"admission_started","event_id":"start","admission_id":"already-closed","run_id":"already-closed"})).await);
    response(&runner.call("route.account_observe", &json!({"kind":"run_finished","event_id":"finish","admission_id":"already-closed","run_id":"already-closed"})).await);

    let reads = harness.store().trace_account_reads_for_test().unwrap();
    for (field, invalid) in [
        ("admission_id", Value::Null),
        ("status", json!(99)),
        ("replacement", json!("")),
    ] {
        let mut body = report("already-closed", "malformed");
        body[field] = invalid;
        let refused = runner.call("route.account_observe", &body).await;
        assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
        assert_eq!(refused.1["code"], "invalid_request");
        assert_eq!(refused.1["detail"]["field"], field);
    }
    for (admission, event) in [("already-closed", "closed"), ("not-yet-open", "unbound")] {
        let body = report(admission, event);
        let reply = runner.call("route.account_observe", &body).await;
        let observation = &response(&reply)["observation"];
        assert_eq!(observation["bound"], false);
        assert_eq!(observation["duplicate"], false);
        assert_eq!(observation["effects"], json!([]));
    }
    assert_no_account_reads(reads.take());
    response(
        &runner
            .call("route.account_for", &request("not-yet-open"))
            .await,
    );
    let replay = runner
        .call("route.account_observe", &report("not-yet-open", "unbound"))
        .await;
    let replay = &response(&replay)["observation"];
    assert_eq!(replay["duplicate"], true);
    assert_eq!(replay["bound"], false);
    assert_eq!(replay["effects"], json!([]));
    response(&consumer.call("route.select", &pin).await);
}

#[tokio::test]
async fn model_retired_survives_another_accounts_success_and_restart_until_operator_clear() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = backoff_fixture();
    let runner = harness.bind(reserved("broca"), None).await;
    let other = harness.bind(reserved(RUNNER), None).await;
    let consumer = harness.bind(reserved(OWNER), None).await;
    let pin = json!({"consumer":"mason","requirements":{"iq":30},"pin":"synthetic/model"});
    response(&consumer.call("route.select", &pin).await);
    for (runner, id, account) in [(&runner, "reports", "first"), (&other, "serves", "other")] {
        let reply = runner
            .call("route.account_for", &chosen_account(id, "model", account))
            .await;
        assert_eq!(response(&reply)["account"]["account_id"], account);
    }
    response(&other.call("route.account_observe", &json!({"kind":"admission_started","event_id":"started-other","admission_id":"serves","run_id":"serves"})).await);
    let mut body = report("reports", "model-gone");
    body["caller"] = json!({"runner":"broca"});
    body["message"] = json!("private prompt echoed by provider");
    let refused = runner.call("route.account_observe", &body).await;
    assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
    assert_eq!(refused.1["detail"]["field"], "message");
    body.as_object_mut().unwrap().remove("message");
    body["replacement"] = json!("second");
    let reply = runner.call("route.account_observe", &body).await;
    let first = &response(&reply)["observation"];
    assert_eq!(first["bound"], true);
    let id = first["id"].clone();
    assert_eq!(first["effects"].as_array().unwrap().len(), 1);

    let reply = other
        .call(
            "route.account_observe",
            &json!({"kind":"attempt","event_id":"served-after-retirement",
        "admission_id":"serves","served_account_id":"other","credential_id":"oauth:other",
        "attempt_outcome":{"status":"served"}}),
        )
        .await;
    assert_eq!(response(&reply)["observation"]["bound"], true);
    response(
        &other
            .call(
                "route.account_observe",
                &json!({"kind":"run_finished","event_id":"completed-other",
         "admission_id":"serves","run_id":"serves"}),
            )
            .await,
    );
    assert_retired_pin(&consumer.call("route.select", &pin).await);
    let denied = other
        .call(
            "route.account_for",
            &chosen_account("new", "model", "other"),
        )
        .await;
    assert_eq!(denied.0, FrameType::Error, "{}", denied.1);
    assert_eq!(denied.1["detail"]["reason"], "deprecated_upstream");
    response(
        &other
            .call(
                "route.account_for",
                &chosen_account("sibling", "second", "other"),
            )
            .await,
    );

    let mut later = report("reports", "another-report");
    later["replacement"] = json!("not-the-first-replacement");
    later["observed_at_ms"] = json!(NOW + 1);
    let reply = runner.call("route.account_observe", &later).await;
    assert_eq!(response(&reply)["observation"]["effects"], json!([]));
    let findings = retirement_findings(&harness);
    assert_eq!(findings[0]["samples"][0]["replacement"], "second");
    assert_eq!(findings[0]["last_seen_ms"], NOW);
    assert!(!json!(findings).to_string().contains("private prompt"));
    drop((runner, other, consumer));

    let harness = super::super::conformance_tests::upgrade_harness(harness);
    let runner = harness.bind(reserved("broca"), None).await;
    let consumer = harness.bind(reserved(OWNER), None).await;
    assert_retired_pin(&consumer.call("route.select", &pin).await);
    assert_eq!(retirement_findings(&harness).len(), 1);
    let expected = json!({"id":id,"duplicate":true,"bound":true,"effects":[]});
    let replay = runner.call("route.account_observe", &body).await;
    assert_eq!(response(&replay)["observation"], expected);

    let operator = harness.bind(json!({"kind":"direct"}), None).await;
    response(
        &operator
            .call(
                "route.clear_cooldown",
                &json!({"routeKey":"synthetic/model"}),
            )
            .await,
    );
    assert!(retirement_findings(&harness).is_empty());
    let replay = runner.call("route.account_observe", &body).await;
    assert_eq!(response(&replay)["observation"], expected);
    response(&consumer.call("route.select", &pin).await);
}

#[tokio::test]
async fn model_retired_clears_when_the_catalog_takes_over_deprecated_or_absent_routes() {
    let _clock = crate::InjectedClock::set(NOW);
    for present in [true, false] {
        let (harness, _) = setup("synthetic", false);
        let runner = harness.bind(reserved(RUNNER), None).await;
        let consumer = harness.bind(reserved(OWNER), None).await;
        let pin = json!({"consumer":"mason","requirements":{"iq":30},"pin":"synthetic/model"});
        response(&runner.call("route.account_for", &request("retired")).await);
        response(
            &runner
                .call(
                    "route.account_observe",
                    &report("retired", "catalog-takeover"),
                )
                .await,
        );
        assert_retired_pin(&consumer.call("route.select", &pin).await);
        assert_eq!(retirement_findings(&harness).len(), 1);

        let fact = account_fact("synthetic");
        if !present {
            // An omitted manual-only override remains eligible under existing catalog policy.
            harness
                .store()
                .upsert_fact(
                    &fact,
                    striatum_core::route_state_store::FactSource::Unscored,
                )
                .unwrap();
        }
        let mut update = striatum_store::FusiformFactUpdate {
            provider_id: fact.provider_id,
            model_id: fact.model_id,
            auth_methods: fact.auth_methods,
            login_methods_documented: fact.login_methods_documented,
            present,
            context_window: fact.context_window,
            max_output_tokens: fact.max_output_tokens,
            cost_tier: fact.cost_tier,
            cost_per_mtok_out: fact.cost_per_m_tok_out,
            input_rate: None,
            cache_read_rate: None,
            cache_write_rate: None,
            reasoning_rate: None,
            supports_vision: fact.supports_vision,
            supports_tool_use: fact.supports_tool_use,
            reasoning_efforts: None,
            catalog_efforts: None,
            canonical_id: None,
            upstream_status: present.then(|| "deprecated".into()),
            model_type: None,
            model_kind: None,
            mode_of: None,
            lineage: None,
        };
        let apply = |update, version| {
            harness
                .store()
                .apply_fusiform_catalog(
                    &[update],
                    striatum_store::FusiformCatalogCursor {
                        catalog_version: version,
                        resolved_at_ms: NOW as i64,
                    },
                )
                .unwrap()
        };
        apply(update.clone(), 100);
        assert!(retirement_findings(&harness).is_empty());
        let unavailable = consumer.call("route.select", &pin).await;
        assert_eq!(unavailable.0, FrameType::Error, "{}", unavailable.1);
        if present {
            assert_retired_pin(&unavailable);
        }

        update.present = true;
        update.upstream_status = None;
        apply(update, 101);
        harness
            .store()
            .upsert_fact(
                &account_fact("synthetic"),
                striatum_core::route_state_store::FactSource::Override,
            )
            .unwrap();
        response(&consumer.call("route.select", &pin).await);
    }
}
