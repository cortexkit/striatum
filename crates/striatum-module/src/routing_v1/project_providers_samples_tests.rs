//! Capture the Settings service's config.get bodies and Routing's answers on
//! service-stamped routes. Both use a scratch fixture with no provider calls.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use cortexkit_causes::{CauseList, Causes};
use cortexkit_claustrum_client::ScopedCredentialListing;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_protocol::config::{ConfigGetReply, ConfigGetRequest, ConfigStatus, Layer};
use subc_protocol::FrameType;

use super::account_classes_tests as accounts;
use super::conformance_tests::{reserved, Harness, Route};
use super::panels_tests::in_memory_fact;
use crate::managed_settings::test_daemon::Daemon;

const WORKER: &str = "prefrontal.mason";
const CHAIR: &str = "prefrontal.athena.synthesizer";
const ORDINARY: &str = "fixture.chat";
const PLAN: &str = "synthetic";
const PLAN_MODEL: &str = "synthetic/model";
const FREE: &str = "example-keyless";
const FREE_MODEL: &str = "example-keyless/free";
const HOME: &str = "fixture-project-home";
const EMPTY: &str = "fixture-project-empty";
const TARGET: &str = "fixture-project-target";
const COLD: &str = "fixture-project-cold";
const UNUSABLE: &str = "fixture-project-unusable";
const SELECT: &str = "route.select";
const PANEL: &str = "route.select_panel";
const UPDATE: &str = "UPDATE_ROUTE_PROJECT_PROVIDERS_VECTORS";

fn fixture() -> Arc<Harness> {
    let (harness, mut credentials) = accounts::setup(PLAN, false);
    let mut free = in_memory_fact(FREE, "free", None);
    free.scores.elo = 1900.0;
    free.family = Some("gpt".into());
    let mut plan = accounts::account_fact(PLAN);
    plan.scores.elo = 1700.0;
    plan.family = Some("claude".into());
    let facts = [plan, free];
    harness.install_facts(&facts);
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "fixture-project-credentials".into(),
            credentials: credentials
                .listed_credentials()
                .iter()
                .filter(|row| row.id == "oauth:test")
                .cloned()
                .collect(),
            ..Default::default()
        },
        accounts::NOW,
    );
    credentials.refresh_serving_methods(&Default::default(), &facts, accounts::NOW as i64, &[]);
    harness.set_credentials(credentials);
    harness.publish_runner_serves(
        accounts::RUNNER,
        &json!({"generation":"fixture-project-models", "entries":[
            {"provider":PLAN,"models":["model"]},
            {"provider":FREE,"models":["free"],"login":"none"}
        ]}),
    );
    harness.edit_config(|config| {
        for consumer in [WORKER, CHAIR, ORDINARY] {
            config["consumers"][consumer] = json!({"owner":accounts::OWNER,"mode":"demand"});
        }
        config["panels"]["audit"] = json!({"top_k":2,"by":"iq","extra":0,"floor":0});
    });
    accounts::oauth_reading(10.0);
    harness
}

fn select_params(consumer: &str) -> Value {
    json!({"consumer":consumer,"requirements":{"iq":0,"context_window":1},
        "prefer":[FREE_MODEL]})
}

fn panel_params(estimate: bool) -> Value {
    json!({"consumer":ORDINARY,"class":"audit","seed":"fixture-review","estimate":estimate,
        "available_routes":[FREE_MODEL,PLAN_MODEL]})
}

fn result(reply: (FrameType, Value)) -> Value {
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    reply.1["result"].clone()
}

async fn capture_route(
    harness: &Harness,
    route: &Route,
    project: &str,
    method: &str,
    params: &Value,
    expected: FrameType,
) -> Value {
    let request = route.request_frame(method, params);
    assert_eq!(harness.caller_of(&request).stamped_project(), Some(project));
    let body: Value = serde_json::from_slice(&request.body).unwrap();
    let reply = harness.handle(request).await;
    let answer: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(reply.header.ty, expected, "{method}: {answer}");
    let mut pair = json!({"route_scope":{"project_id":project}, "request":body});
    let outcome = if expected == FrameType::Error {
        "refusal"
    } else {
        "reply"
    };
    pair[outcome] = answer;
    pair
}

fn capture_settings(daemon: &Daemon, project: &str, rule: Option<Value>) -> Value {
    let captured = daemon.take_project_gets(project);
    let [get] = captured.as_slice() else {
        panic!(
            "expected one config.get for {project}, got {}",
            captured.len()
        );
    };
    assert_eq!(get.reply_kind, FrameType::Response);
    let request: ConfigGetRequest = serde_json::from_slice(&get.request).unwrap();
    assert_eq!(request.project_id.as_deref(), Some(project));
    let reply: ConfigGetReply = serde_json::from_slice(&get.reply).unwrap();
    assert!(reply.pending.is_none());
    let active = reply.active.unwrap();
    assert_eq!(active.project_id.as_deref(), Some(project));
    assert_eq!(active.effective.get("delegated_providers"), rule.as_ref());
    assert!(active.left_out.is_empty());
    assert_eq!(active.more_left_out, None);
    if rule.is_some() {
        assert_eq!(active.status, ConfigStatus::Unstamped);
        assert_eq!(
            active.sources.get("/delegated_providers"),
            Some(&Layer::Project)
        );
    } else {
        assert_eq!(active.status, ConfigStatus::Active);
        assert!(!active.sources.contains_key("/delegated_providers"));
    }
    json!({"request":serde_json::from_slice::<Value>(&get.request).unwrap(),
        "reply":serde_json::from_slice::<Value>(&get.reply).unwrap()})
}

fn assert_project_refusal(refusal: &Value, code: &str) {
    assert_eq!(refusal["code"], code, "{refusal}");
    assert_eq!(refusal["detail"]["reason"], "project_settings", "{refusal}");
    for location in [refusal, &refusal["detail"]] {
        for time in ["retry_after_ms", "reset_at_ms"] {
            assert!(location.get(time).is_none(), "{refusal}");
        }
    }
}

fn assert_causes(list: &CauseList, refusal: &Value, expected: &str, provider: Option<&str>) {
    let entries = &refusal["detail"]["causes"];
    let causes: Causes = serde_json::from_value(entries.clone()).unwrap();
    assert_eq!(causes.iter().count(), 1, "{refusal}");
    for cause in causes.iter() {
        assert_eq!(cause.code, expected);
        cause.check().unwrap();
        list.allows(cause).unwrap();
    }
    assert_eq!(entries[0]["values"]["provider"]["id"].as_str(), provider);
    if provider.is_none() {
        assert!(entries[0].get("values").is_none());
    }
}

fn decision_and_panel_counts(harness: &Harness) -> (i64, i64) {
    harness
        .store()
        .with_writer_for_test(|conn| {
            Ok((
                conn.query_row("SELECT count(*) FROM model_route_decisions", [], |row| {
                    row.get(0)
                })?,
                conn.query_row("SELECT count(*) FROM routing_v1_panel", [], |row| {
                    row.get(0)
                })?,
            ))
        })
        .unwrap()
}

fn check_or_record(samples: BTreeMap<&str, Value>) {
    let directory =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/route-project-providers-v1");
    let updating = std::env::var_os(UPDATE).is_some_and(|value| value == "1");
    if updating {
        std::fs::create_dir_all(&directory).unwrap();
    }
    let mut checksums = String::new();
    for (name, sample) in &samples {
        let contents = format!("{}\n", serde_json::to_string(sample).unwrap());
        let path = directory.join(name);
        if updating {
            std::fs::write(path, &contents).unwrap();
        } else {
            assert_eq!(
                std::fs::read_to_string(path).unwrap(),
                contents,
                "{name} no longer matches the handler; see the README to re-record"
            );
        }
        checksums.push_str(&format!("{:x}  {name}\n", Sha256::digest(contents)));
    }
    let manifest = directory.join("SHA256SUMS");
    if updating {
        std::fs::write(manifest, checksums).unwrap();
    } else {
        assert_eq!(std::fs::read_to_string(manifest).unwrap(), checksums);
    }
    for entry in std::fs::read_dir(directory).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        assert!(
            samples.contains_key(name.as_str())
                || matches!(name.as_str(), "README.md" | "SHA256SUMS"),
            "unlisted sample file: {name}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn project_provider_frames_match_the_desktop_samples() {
    let _clock = crate::InjectedClock::set(accounts::NOW);
    let _ids = striatum_store::replay::Inputs::new(accounts::NOW as i64).install();
    let harness = fixture();
    let daemon = harness.project_daemon().await;
    let causes = CauseList::parse(&crate::causes::published_json().unwrap()).unwrap();
    let mut samples = BTreeMap::new();

    daemon.no_overrides(HOME);
    daemon.set(EMPTY, json!({"delegated_providers":[]}));
    daemon.set(TARGET, json!({"delegated_providers":[PLAN]}));
    daemon.set(UNUSABLE, json!({"delegated_providers":true}));
    for project in [HOME, EMPTY, TARGET] {
        daemon.record_project_gets(project);
    }

    let owner = reserved(accounts::OWNER);
    let home = harness.bind(owner.clone(), Some(HOME)).await;
    let empty = harness.bind(owner.clone(), Some(EMPTY)).await;
    let target = harness.bind(owner.clone(), Some(TARGET)).await;
    let cold = harness.bind(owner.clone(), Some(COLD)).await;
    let unusable = harness.bind(owner.clone(), Some(UNUSABLE)).await;
    let unstamped = harness.bind(owner, None).await;
    let worker = select_params(WORKER);

    let before = decision_and_panel_counts(&harness);
    for (name, method, params) in [
        ("select-waiting.json", SELECT, worker.clone()),
        ("panel-waiting.json", PANEL, panel_params(false)),
    ] {
        let pair = capture_route(&harness, &cold, COLD, method, &params, FrameType::Error).await;
        assert_project_refusal(&pair["refusal"], "routing_not_ready");
        samples.insert(name, pair);
    }
    assert_eq!(daemon.gets(COLD), 1, "the panel reuses the first miss");
    assert_eq!(decision_and_panel_counts(&harness), before);

    let mut home_worker = worker.clone();
    home_worker["settings"] = json!({"project_id":HOME});
    let baseline = result(home.call(SELECT, &home_worker).await);
    assert_eq!(baseline["project_settings"], "none");
    assert_eq!(baseline["route"]["provider"], FREE);
    for (route, params) in [
        (&unstamped, worker.clone()),
        (&target, select_params(ORDINARY)),
    ] {
        assert_eq!(
            result(route.call(SELECT, &params).await)["route"]["provider"],
            FREE
        );
    }
    let baseline_panel = result(home.call(PANEL, &panel_params(true)).await);
    assert_eq!(
        baseline_panel["seats"].as_array().unwrap().len(),
        2,
        "{baseline_panel}"
    );

    let pair = capture_route(&harness, &empty, EMPTY, SELECT, &worker, FrameType::Error).await;
    assert_project_refusal(&pair["refusal"], "no_route");
    assert_causes(
        &causes,
        &pair["refusal"],
        "project_provider_not_allowed",
        Some(FREE),
    );
    samples.insert("select-blocked.json", pair);

    let pair = capture_route(
        &harness,
        &unusable,
        UNUSABLE,
        SELECT,
        &worker,
        FrameType::Error,
    )
    .await;
    assert_project_refusal(&pair["refusal"], "no_route");
    assert_causes(
        &causes,
        &pair["refusal"],
        "project_provider_rule_unusable",
        None,
    );
    samples.insert("select-unusable.json", pair);

    // The same worker and owner may look up a different project. Only the
    // target route carries that project's attestation; a body id isn't proof.
    let mut target_worker = worker.clone();
    target_worker["settings"] = json!({"project_id":TARGET});
    let (kind, mismatched) = home.call(SELECT, &target_worker).await;
    assert_eq!(kind, FrameType::Error, "{mismatched}");
    assert_ne!(
        mismatched["detail"]["reason"], "project_settings",
        "{mismatched}"
    );
    assert_eq!(mismatched["detail"]["field"], "settings.project_id");
    let pair = capture_route(
        &harness,
        &target,
        TARGET,
        SELECT,
        &target_worker,
        FrameType::Response,
    )
    .await;
    let selected = &pair["reply"]["result"];
    assert_eq!(selected["route"]["provider"], PLAN, "{selected}");
    assert_eq!(selected["project_settings"], "applied");
    let decision = selected["decision_id"].as_str().unwrap();
    assert!(
        harness
            .store()
            .bound_decision(decision)
            .unwrap()
            .unwrap()
            .facts
            .project_nonpayable
    );
    let runner = harness.bind(reserved(accounts::RUNNER), None).await;
    let admitted = result(
        runner
            .call(
                "route.account_for",
                &json!({
                    "provider":PLAN,"model":"model","decision_id":decision,
                    "conversation_key":"fixture-review","admission_id":"fixture-review-admission"
                }),
            )
            .await,
    );
    assert_eq!(
        admitted["account"]["credential_id"], "oauth:test",
        "{admitted}"
    );
    assert!(admitted.get("budget_hold").is_none(), "{admitted}");
    samples.insert("select-narrowed.json", pair);

    let chair = select_params(CHAIR);
    assert_eq!(
        result(target.call(SELECT, &chair).await)["route"]["provider"],
        PLAN
    );
    let mut chair_pin = chair;
    chair_pin["pin"] = json!(FREE_MODEL);
    let pair = capture_route(
        &harness,
        &target,
        TARGET,
        SELECT,
        &chair_pin,
        FrameType::Error,
    )
    .await;
    assert_project_refusal(&pair["refusal"], "pin_unavailable");
    assert_causes(
        &causes,
        &pair["refusal"],
        "project_provider_not_allowed",
        Some(FREE),
    );
    samples.insert("chair-pin-blocked.json", pair);

    let pair = capture_route(
        &harness,
        &empty,
        EMPTY,
        PANEL,
        &panel_params(false),
        FrameType::Response,
    )
    .await;
    let zero = &pair["reply"]["result"];
    assert!(zero["seats"].as_array().unwrap().is_empty(), "{zero}");
    assert_eq!(zero["shortfall"]["code"], "size_reduced", "{zero}");
    let rejected = zero["shortfall"]["detail"]["causes"].as_array().unwrap();
    assert_eq!(rejected.len(), 2, "{zero}");
    for (model, provider) in [(FREE_MODEL, FREE), (PLAN_MODEL, PLAN)] {
        let candidate = rejected.iter().find(|row| row["model"] == model).unwrap();
        assert_eq!(candidate["reason"], "project_settings", "{candidate}");
        assert_causes(
            &causes,
            &candidate["detail"],
            "project_provider_not_allowed",
            Some(provider),
        );
    }
    samples.insert("panel-zero-seats.json", pair);
    let narrowed_panel = result(target.call(PANEL, &panel_params(true)).await);
    let seats = narrowed_panel["seats"].as_array().unwrap();
    assert_eq!(seats.len(), 1, "{narrowed_panel}");
    assert_eq!(seats[0]["answer"]["route"]["provider"], PLAN);

    for (name, project, rule) in [
        ("config-omitted.json", HOME, None),
        ("config-empty.json", EMPTY, Some(json!([]))),
        ("config-allowlist.json", TARGET, Some(json!([PLAN]))),
    ] {
        samples.insert(name, capture_settings(&daemon, project, rule));
    }

    daemon.set(COLD, json!({"delegated_providers":[PLAN]}));
    daemon.changed(COLD).await;
    assert_eq!(
        result(cold.call(SELECT, &worker).await)["route"]["provider"],
        PLAN
    );
    check_or_record(samples);
}
