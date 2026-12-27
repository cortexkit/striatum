use super::super::account_classes_tests::{
    account_fact, backoff_fixture, catalog_fact, chosen_account, OWNER, RUNNER,
};
use super::super::conformance_tests::publish_fixture_models;
use super::*;
use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use striatum_core::RouteStateStore;

const RECORDED: &str = include_str!("../../../fixtures/broca-model-retired-prepin/examples.jsonl");
const THALAMUS_PARAMS: &[u8] =
    include_bytes!("../../../fixtures/thalamus-model-retired-v1/account-observe.json");
const THALAMUS: &str = "thalamus-harness";
const THALAMUS_PRINCIPAL: &str = "reserved:thalamus-harness";
const GO_PROVIDER: &str = "opencode-go";
const GO_MODEL: &str = "fixture-retired-model";
const GO_KEY: &str = "apikey:opencode-go";
const REPORTED_ADMISSION: &str = "d8db12b8-55e4-88e1-85b1-a7dbb073b557";
const LATER_ADMISSION: &str = "later-admission";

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
    crate::causes::common::tests::paired(
        "model_retired",
        refused.1,
        json!([
            {"code":"model_retired","group":"provider","values":{"provider":{"id":"synthetic"}}}
        ]),
        false,
    );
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

async fn thalamus_retirement_fixture() -> (Arc<Harness>, Route, Route) {
    let (harness, mut credentials) = setup(GO_PROVIDER, false);
    let mut fact = account_fact(GO_PROVIDER);
    fact.model_id = GO_MODEL.into();
    fact.auth_methods = Some(vec!["apikey".into()]);
    let facts = [fact];
    harness.install_facts(&facts);
    catalog_fact(&harness, &facts[0]);
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "fixture-go-key".into(),
            credentials: vec![ListedCredential {
                id: GO_KEY.into(),
                account_id: Some("fixture-go-account".into()),
                state: "active".into(),
                categories: vec!["llm-provider".into()],
                provider_ids: vec![GO_PROVIDER.into()],
                serves: vec![GO_PROVIDER.into()],
                credential_type: "apikey".into(),
                auth_method: Some("apikey".into()),
                ..Default::default()
            }],
            ..Default::default()
        },
        NOW,
    );
    credentials.refresh_serving_methods(&Default::default(), &facts, NOW as i64, &[]);
    credentials.publish_billing_catalog(
        crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&facts),
    );
    publish_fixture_models(&mut credentials, THALAMUS, &facts, true);
    harness.set_credentials(credentials);
    harness.edit_config(|config| config["runners"] = json!([{"module":THALAMUS,"via_vault":true}]));
    let runner = harness.bind(reserved(THALAMUS), None).await;
    let consumer = harness.bind(reserved(OWNER), None).await;
    (harness, runner, consumer)
}

fn thalamus_retirement_pin() -> Value {
    json!({"consumer":"mason","requirements":{"iq":30,"eq":0},"pin":format!("{GO_PROVIDER}/{GO_MODEL}")})
}

fn thalamus_retirement_admission(id: &str) -> Value {
    json!({"provider":GO_PROVIDER,"model":GO_MODEL,"admission_id":id,"conversation_key":id})
}

async fn open_thalamus_retirement_admissions(runner: &Route) {
    for id in [REPORTED_ADMISSION, LATER_ADMISSION] {
        let reply = runner
            .call("route.account_for", &thalamus_retirement_admission(id))
            .await;
        let admitted = response(&reply);
        assert_eq!(admitted["account"]["credential_id"], GO_KEY, "{admitted}");
    }
}

fn thalamus_admission_is_open(harness: &Harness, id: &str) -> bool {
    crate::account_state::snapshot(harness.store())
        .unwrap()
        .admissions
        .open_admission(THALAMUS_PRINCIPAL, id)
        .is_some()
}

async fn replay_thalamus_retirement(runner: &Route) -> Value {
    let (kind, body) = runner
        .call_raw_params("route.account_observe", THALAMUS_PARAMS)
        .await;
    let reply = (kind, serde_json::from_slice(&body).unwrap());
    response(&reply)["observation"].clone()
}

#[tokio::test]
async fn thalamus_model_retired_recording_binds_and_blocks_once() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, runner, consumer) = thalamus_retirement_fixture().await;
    let pin = thalamus_retirement_pin();
    response(&consumer.call("route.select", &pin).await);
    open_thalamus_retirement_admissions(&runner).await;
    assert!(thalamus_admission_is_open(&harness, REPORTED_ADMISSION));
    assert!(thalamus_admission_is_open(&harness, LATER_ADMISSION));

    let first = replay_thalamus_retirement(&runner).await;
    let id = first["id"].as_str().filter(|id| !id.is_empty()).unwrap();
    assert_eq!(first["bound"], true, "{first}");
    assert_eq!(first["duplicate"], false, "{first}");
    let effects = first["effects"].as_array().unwrap();
    assert_eq!(effects.len(), 1, "{first}");
    // The v1 reply lists effects as strings, including structured effects
    // carried as JSON text.
    let effect: Value = serde_json::from_str(effects[0].as_str().unwrap()).unwrap();
    assert_eq!(
        effect,
        json!({"effect":"deprecated_upstream","provider":GO_PROVIDER,"model":GO_MODEL})
    );
    assert!(thalamus_admission_is_open(&harness, LATER_ADMISSION));
    assert_retired_pin(&consumer.call("route.select", &pin).await);
    let denied = runner
        .call(
            "route.account_for",
            &thalamus_retirement_admission("after-retirement"),
        )
        .await;
    assert_eq!(denied.0, FrameType::Error, "{}", denied.1);
    assert_eq!(
        denied.1["detail"]["reason"], "deprecated_upstream",
        "{}",
        denied.1
    );

    let findings = retirement_findings(&harness);
    assert_eq!(findings.len(), 1, "{findings:?}");
    let duplicate = replay_thalamus_retirement(&runner).await;
    assert_eq!(
        duplicate,
        json!({"id":id,"bound":true,"duplicate":true,"effects":[]})
    );
    assert_eq!(retirement_findings(&harness), findings);
}

#[tokio::test]
async fn thalamus_model_retired_recording_cannot_bind_to_the_later_admission() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, runner, consumer) = thalamus_retirement_fixture().await;
    open_thalamus_retirement_admissions(&runner).await;
    let started = runner
        .call(
            "route.account_observe",
            &json!({"kind":"admission_started","event_id":"start-reported-admission",
                "admission_id":REPORTED_ADMISSION,"run_id":"fixture-run"}),
        )
        .await;
    assert_eq!(response(&started)["observation"]["bound"], true);
    let finished = runner
        .call(
            "route.account_observe",
            &json!({"kind":"run_finished","event_id":"finish-reported-admission",
                "admission_id":REPORTED_ADMISSION,"run_id":"fixture-run"}),
        )
        .await;
    assert_eq!(response(&finished)["observation"]["bound"], true);
    assert!(!thalamus_admission_is_open(&harness, REPORTED_ADMISSION));
    // The later admission is for the same route and account, but is not the
    // admission named by the report. It must not be used as a fallback.
    assert!(thalamus_admission_is_open(&harness, LATER_ADMISSION));

    let unbound = replay_thalamus_retirement(&runner).await;
    let id = unbound["id"].as_str().filter(|id| !id.is_empty()).unwrap();
    assert_eq!(
        unbound,
        json!({"id":id,"bound":false,"duplicate":false,"effects":[]})
    );
    assert!(retirement_findings(&harness).is_empty());
    response(
        &consumer
            .call("route.select", &thalamus_retirement_pin())
            .await,
    );
    let next = runner
        .call(
            "route.account_for",
            &thalamus_retirement_admission("after-unbound-report"),
        )
        .await;
    assert_eq!(response(&next)["account"]["credential_id"], GO_KEY);
}

#[tokio::test]
async fn thalamus_model_retired_reader_capabilities_are_advertised() {
    let harness = Harness::new("thalamus-model-retired-describe");
    let runner = harness.bind(reserved(THALAMUS), None).await;
    let reply = runner.call("role.describe", &json!({})).await;
    let description = response(&reply);
    let capabilities = description["capabilities"].as_array().unwrap();
    for required in ["observe_model_retired", "observe_backoff"] {
        assert!(
            capabilities.contains(&json!(required)),
            "missing {required}: {description}"
        );
    }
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

/// A wrong retirement report has no time limit, so the finding must give the
/// person a command that really ends it.
#[tokio::test]
async fn the_command_in_the_finding_undoes_a_wrong_retirement_report() {
    use crate::operator_commands::{parse_startup_mode, StartupMode};

    let _clock = crate::InjectedClock::set(NOW);
    let (harness, runner, consumer) = thalamus_retirement_fixture().await;
    // The picker answers only from a catalog that has been read.
    let catalog = json!({"catalog_version": 1, "resolved_at_ms": NOW, "models": {
        format!("{GO_PROVIDER}/{GO_MODEL}"): {"existence": "present", "capability.tool_call": true},
    }});
    let catalog = serde_json::to_vec(&catalog).unwrap();
    harness.credentials().lock().unwrap().catalog_snapshot =
        Some(crate::fusiform_catalog::decode_catalog_get(&catalog).unwrap());
    open_thalamus_retirement_admissions(&runner).await;
    assert_offered_to_chats(&harness, &consumer, true).await;
    replay_thalamus_retirement(&runner).await;
    let pin = thalamus_retirement_pin();
    assert_retired_pin(&consumer.call("route.select", &pin).await);
    assert_offered_to_chats(&harness, &consumer, false).await;

    let findings = retirement_findings(&harness);
    let hint = findings[0]["hint"].as_str().unwrap();
    let command = hint.split('`').nth(1).expect("the finding names a command");
    let args = command.strip_prefix("ck striatum ").unwrap().split(' ');
    let StartupMode::Routing(command) =
        parse_startup_mode(args.map(std::ffi::OsString::from)).unwrap()
    else {
        panic!("{command} isn't a routing command");
    };
    let request: Value = serde_json::from_slice(&command.request_body().unwrap()).unwrap();
    let person = harness.bind(json!({"kind":"direct"}), None).await;
    let (ty, reply) = person
        .call_raw(request["method"].as_str().unwrap(), &request["params"])
        .await;
    assert_eq!(ty, FrameType::Response);
    assert_eq!(
        command.render_reply(&reply).unwrap(),
        format!("cleared: {GO_PROVIDER}/{GO_MODEL}")
    );
    assert!(retirement_findings(&harness).is_empty());
    response(&consumer.call("route.select", &pin).await);
    assert_offered_to_chats(&harness, &consumer, true).await;
}

/// A chat's first message on a retired model would be refused, so neither the
/// app's picker nor the settings page may offer it.
async fn assert_offered_to_chats(harness: &Harness, consumer: &Route, offered: bool) {
    let reply = consumer
        .call("route.head_choices", &json!({"runner_module":THALAMUS}))
        .await;
    let listed = response(&reply)["models"]
        .as_array()
        .unwrap()
        .iter()
        .any(|choice| choice["provider"] == GO_PROVIDER && choice["model"] == GO_MODEL);
    assert_eq!(listed, offered, "{}", reply.1);
    let page = crate::head_choices::page_models(
        &harness.store().get_selection_catalog().unwrap(),
        &harness.operator_config(),
        &harness.credentials().lock().unwrap(),
        &crate::account_state::snapshot(harness.store())
            .unwrap()
            .blocks,
        NOW,
    );
    let model = format!("{GO_PROVIDER}/{GO_MODEL}");
    assert_eq!(page.contains(&model), offered, "{page:?}");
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
            named_only: false,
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
                        trust_id: None,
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
