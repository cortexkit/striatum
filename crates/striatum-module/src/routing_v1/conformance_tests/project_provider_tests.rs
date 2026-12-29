use super::{reserved, Harness};
use crate::managed_settings::projects::DelegatedProject;
use crate::managed_settings::test_daemon::{self, Daemon, ID};
use cortexkit_role_routing::errors::PinUnavailableReason;
use cortexkit_role_routing_conformance::fixture;
use serde_json::{json, Value};
use std::sync::Arc;
use striatum_core::RouteStateStore;
use subc_protocol::config::{ConfigGetReply, ConfigStatus};
use subc_protocol::FrameType;

mod project_panel_tests;

const A: &str = "example-cloud";
const B: &str = "example-cloud-special";
const MODEL_A: &str = "example-cloud/large";
const MODEL_B: &str = "example-cloud-special/small";
const MASON: &str = "prefrontal.mason";
const CHAIR: &str = "prefrontal.athena.synthesizer";
const DELEGATED: &[&str] = &[
    MASON,
    CHAIR,
    "prefrontal.lab",
    "prefrontal.scenario",
    "prefrontal.wake",
    "prefrontal.wake.child",
];
const ORDINARY: &[&str] = &[
    "prefrontal",
    "prefrontal-lookalike.mason",
    "example.ordinary",
];

fn setup() -> Arc<Harness> {
    let harness = Harness::new("project-providers");
    let mut strong = crate::tests::fact(A, "large");
    strong.scores.elo = 1550.0;
    let mut weak = crate::tests::fact(B, "small");
    weak.scores.elo = 1120.0;
    harness.install_facts(&[strong, weak]);
    harness.edit_config(|config| {
        for consumer in DELEGATED.iter().chain(ORDINARY) {
            config["consumers"][consumer]["owner"] =
                json!(fixture::CONSUMER.trim_start_matches("reserved:"));
        }
    });
    harness
}

fn request(consumer: &str) -> Value {
    json!({"consumer":consumer,"requirements":{"iq":0,"context_window":1}})
}

fn answer(reply: (FrameType, Value)) -> Value {
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    reply.1["result"].clone()
}

pub(super) fn assert_waiting(reply: &(FrameType, Value)) {
    assert_eq!(reply.0, FrameType::Error, "{reply:?}");
    assert_eq!(reply.1["code"], "routing_not_ready", "{reply:?}");
    assert_eq!(reply.1["detail"]["reason"], "project_settings", "{reply:?}");
    assert!(
        reply.1["detail"].get("retry_after_ms").is_none(),
        "{reply:?}"
    );
    assert!(reply.1["detail"].get("reset_at_ms").is_none(), "{reply:?}");
}

fn assert_project_refusal(reply: &(FrameType, Value), code: &str, cause: &str) {
    assert_eq!(reply.0, FrameType::Error, "{reply:?}");
    assert_eq!(reply.1["code"], code, "{reply:?}");
    assert_eq!(reply.1["detail"]["reason"], "project_settings", "{reply:?}");
    assert!(reply.1["detail"].get("reset_at_ms").is_none(), "{reply:?}");
    assert!(reply.1["detail"].to_string().contains(cause), "{reply:?}");
}

#[tokio::test]
async fn stamped_dotted_consumers_use_the_exact_provider_and_other_selects_do_not() {
    let harness = setup();
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[A]}));
    daemon.set("project-other", json!({"delegated_providers":[B]}));
    let route = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    for consumer in DELEGATED {
        let mut params = request(consumer);
        params["pin"] = json!(MODEL_B);
        let reply = route.call("route.select", &params).await;
        assert_project_refusal(&reply, "pin_unavailable", "project_provider_not_allowed");
        let parsed: PinUnavailableReason =
            serde_json::from_value(reply.1["detail"]["reason"].clone()).unwrap();
        assert_eq!(
            parsed.as_str(),
            "project_settings",
            "the pinned reader retains unknown reasons"
        );
    }
    assert_eq!(daemon.gets(ID), 1);
    for consumer in ORDINARY {
        let mut params = request(consumer);
        params["pin"] = json!(MODEL_B);
        assert_eq!(
            answer(route.call("route.select", &params).await)["route"]["provider"],
            B
        );
    }
    let unscoped = harness.bind(reserved(fixture::CONSUMER), None).await;
    let other = harness
        .bind(reserved(fixture::CONSUMER), Some("project-other"))
        .await;
    let mut params = request(MASON);
    params["pin"] = json!(MODEL_B);
    for control in [&unscoped, &other] {
        let outcome = answer(control.call("route.select", &params).await);
        assert_eq!(outcome["route"]["provider"], B);
        assert!(outcome.get("project_settings").is_none());
    }
    params["settings"] = json!({"project_id":"project-other"});
    assert_eq!(
        answer(other.call("route.select", &params).await)["project_settings"],
        "applied"
    );
    let mismatch = route.call("route.select", &params).await;
    assert_eq!(mismatch.0, FrameType::Error, "{mismatch:?}");
    assert_ne!(
        mismatch.1["detail"]["reason"], "project_settings",
        "{mismatch:?}"
    );
}

#[tokio::test]
async fn empty_rules_deny_automatic_selection_and_a_changed_rule_beats_old_affinity() {
    let harness = setup();
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[A]}));
    let route = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    let mut params = request(MASON);
    params["affinity"] = json!("synthetic-work");
    params["prefer"] = json!([MODEL_A]);
    let initial = answer(route.call("route.select", &params).await);
    assert_eq!(initial["route"]["provider"], A);
    daemon.set(ID, json!({"delegated_providers":[B]}));
    daemon.changed(ID).await;
    assert_eq!(
        answer(route.call("route.select", &params).await)["route"]["provider"],
        B
    );
    daemon.set(ID, json!({"delegated_providers":[]}));
    daemon.changed(ID).await;
    assert_project_refusal(
        &route.call("route.select", &params).await,
        "no_route",
        "project_provider_not_allowed",
    );
}

#[tokio::test]
async fn an_allowlist_never_lowers_the_automatic_quality_floor() {
    let harness = setup();
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[B]}));
    let unscoped = harness.bind(reserved(fixture::CONSUMER), None).await;
    let route = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    let mut params = request(MASON);
    params["requirements"]["iq"] = json!(99);
    assert_eq!(
        answer(unscoped.call("route.select", &params).await)["route"]["provider"],
        A
    );
    assert_project_refusal(
        &route.call("route.select", &params).await,
        "no_route",
        "project_provider_not_allowed",
    );
    params["requirements"]["iq"] = json!(1);
    assert_eq!(
        answer(route.call("route.select", &params).await)["route"]["provider"],
        B
    );
}

#[tokio::test]
async fn project_pins_slots_and_fallback_keep_their_contract_reasons() {
    let harness = setup();
    harness.edit_config(|config| {
        config["consumers"]["example-slot"]["pin"] = json!({"model":MODEL_A});
        config["consumers"][CHAIR]["projects"][ID]["pin"] = json!(MODEL_A);
    });
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[B]}));
    let route = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    let mut slot = request(MASON);
    slot["pin_slot"] = json!("example-slot");
    let refused = route.call("route.select", &slot).await;
    assert_project_refusal(&refused, "pin_unavailable", "project_provider_not_allowed");
    assert_eq!(refused.1["detail"]["pin"], "example-slot");
    let configured = route.call("route.select", &request(CHAIR)).await;
    assert_project_refusal(
        &configured,
        "pin_unavailable",
        "project_provider_not_allowed",
    );

    let mut params = request(MASON);
    params["pin"] = json!(MODEL_A);
    params["pin_fallback"] = json!("route");
    params["detail"] = json!(true);
    let selected = answer(route.call("route.select", &params).await);
    assert_eq!(selected["route"]["provider"], B);
    assert_eq!(selected["pin_outcome"], "fell_back");
    assert_eq!(selected["detail"]["pin_reason"], "project_settings");
    let parsed: PinUnavailableReason =
        serde_json::from_value(selected["detail"]["pin_reason"].clone()).unwrap();
    assert_eq!(parsed.as_str(), "project_settings");

    daemon.set(ID, json!({"delegated_providers":[]}));
    daemon.changed(ID).await;
    assert_project_refusal(
        &route.call("route.select", &params).await,
        "no_route",
        "project_provider_not_allowed",
    );
}

#[tokio::test]
async fn invalid_pin_syntax_keeps_the_wire_refusal_even_with_fallback() {
    let harness = setup();
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":true}));
    let unscoped = harness.bind(reserved(fixture::CONSUMER), None).await;
    let mut malformed = request(MASON);
    malformed["pin"] = json!("not-a-pin");
    let baseline = unscoped.call("route.select", &malformed).await;
    assert_eq!(baseline.0, FrameType::Error, "{baseline:?}");
    assert_eq!(baseline.1["code"], "pin_unavailable", "{baseline:?}");
    assert_eq!(baseline.1["detail"]["reason"], "invalid", "{baseline:?}");

    for project in ["missing-project", ID] {
        let stamped = harness
            .bind(reserved(fixture::CONSUMER), Some(project))
            .await;
        for route in [&unscoped, &stamped] {
            let mut params = malformed.clone();
            params["settings"] = json!({"project_id":project});
            assert_eq!(route.call("route.select", &params).await, baseline);
            params["pin_fallback"] = json!("route");
            assert_eq!(route.call("route.select", &params).await, baseline);
        }
        assert_eq!(
            daemon.gets(project),
            0,
            "pin syntax is checked before a project lookup"
        );
    }
}

#[tokio::test]
async fn personal_exclusions_and_unknown_slots_precede_an_unusable_project_rule() {
    let harness = setup();
    harness.edit_config(|config| config["models"][MODEL_A]["not_for"] = json!([MASON]));
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":true}));
    let route = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    let mut params = request(MASON);
    params["pin"] = json!(MODEL_A);
    let excluded = route.call("route.select", &params).await;
    assert_eq!(excluded.1["detail"]["reason"], "excluded", "{excluded:?}");
    let mut slot = request(MASON);
    slot["pin_slot"] = json!("unknown-slot");
    let refused = route.call("route.select", &slot).await;
    assert_eq!(refused.1["detail"]["reason"], "unknown_slot", "{refused:?}");
    params["pin"] = json!(MODEL_B);
    assert_project_refusal(
        &route.call("route.select", &params).await,
        "no_route",
        "project_provider_rule_unusable",
    );
}

fn overlap(project: &str, active: Value, pending: Value) -> ConfigGetReply {
    let mut current =
        test_daemon::project_view(&json!({}), project, &json!({"delegated_providers":active}));
    current.generation = 2;
    current.status = ConfigStatus::Active;
    let mut next =
        test_daemon::project_view(&json!({}), project, &json!({"delegated_providers":pending}));
    next.generation = 3;
    next.status = ConfigStatus::Pending;
    next.attempt = Some(8);
    ConfigGetReply::new(Some(current), Some(next))
}

async fn assert_overlap_retained(
    harness: &Harness,
    daemon: &Daemon,
    project: &str,
    attempts: usize,
) {
    assert_eq!(
        daemon.report_attempts(),
        attempts,
        "the daemon received the acknowledgement"
    );
    let path = harness.config_path_for_test();
    let view = crate::managed_settings::RequestViews::default()
        .lookup(&path, project)
        .await;
    assert!(
        matches!(view.delegated, DelegatedProject::Overlap { .. }),
        "an unconfirmed acknowledgement must leave both views"
    );
    assert_eq!(
        daemon.gets(project),
        1,
        "the lookup used the same cached pair"
    );
}

#[tokio::test]
async fn a_lost_acknowledgement_keeps_both_rules_until_the_service_confirms() {
    let harness = setup();
    let daemon = harness.project_daemon().await;
    daemon.deliver(ID, overlap(ID, json!([A]), json!([B])));
    daemon.drop_report_replies(true);
    let route = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    let params = request(MASON);
    let filter = striatum_store::DecisionListFilter {
        limit: 100,
        ..Default::default()
    };
    let before = harness.store().list_decisions(&filter).unwrap().len();
    tokio::time::pause();
    let call = route.call("route.select", &params);
    tokio::pin!(call);
    tokio::select! {
        answer = &mut call => panic!("the acknowledgement is still outstanding: {answer:?}"),
        () = async {
            while daemon.report_attempts() == 0 {
                tokio::task::yield_now().await;
            }
        } => {}
    }
    // Cross the acknowledgement timer's tick, but not the outer request
    // deadline. At exactly one second a paused clock can leave the timer pending.
    tokio::time::advance(std::time::Duration::from_millis(1100)).await;
    assert_waiting(&call.await);
    assert_overlap_retained(&harness, &daemon, ID, 1).await;
    assert_eq!(
        harness.store().list_decisions(&filter).unwrap().len(),
        before
    );
    daemon.drop_report_replies(false);
    daemon.set(ID, json!({"delegated_providers":[B]}));
    daemon.changed(ID).await;
    assert_eq!(
        answer(route.call("route.select", &params).await)["route"]["provider"],
        B
    );
}

#[tokio::test]
async fn pending_overlap_waits_without_a_decision_then_uses_the_confirmed_rule() {
    let harness = setup();
    let daemon = harness.project_daemon().await;
    daemon.refuse_reports(Some("config_busy"));
    tokio::time::pause();
    let filter = striatum_store::DecisionListFilter {
        limit: 100,
        ..Default::default()
    };
    let before = harness.store().list_decisions(&filter).unwrap().len();
    for (index, (project, active, pending)) in [
        (ID, json!([A]), json!([B])),
        ("bad-active", json!(true), json!([B])),
        ("bad-pending", json!([A]), json!(true)),
    ]
    .into_iter()
    .enumerate()
    {
        daemon.deliver(project, overlap(project, active, pending));
        let route = harness
            .bind(reserved(fixture::CONSUMER), Some(project))
            .await;
        let params = request(MASON);
        assert_waiting(&route.call("route.select", &params).await);
        assert_waiting(&route.call("route.select", &params).await);
        assert_overlap_retained(&harness, &daemon, project, index + 1).await;
        assert_eq!(
            harness.store().list_decisions(&filter).unwrap().len(),
            before
        );
    }
    let route = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    daemon.set(ID, json!({"delegated_providers":[B]}));
    daemon.changed(ID).await;
    assert_eq!(
        answer(route.call("route.select", &request(MASON)).await)["route"]["provider"],
        B
    );
}

#[tokio::test]
async fn pending_overlap_allows_the_shared_standard_route_after_a_fast_attempt() {
    let harness = setup();
    let shared = harness.credentials();
    {
        let mut credentials = shared.lock().unwrap();
        let wire = "openai.responses";
        credentials.wire_apis.insert(MODEL_A.into(), wire.into());
        credentials.runner_service_tiers.insert(
            "broca".into(),
            super::super::runners::service_tiers_from_describe(&json!({
                "capabilities":["service_tier"],
                "service_tiers":{(wire):{"levels":["fast"],"served":"reported"}}
            }))
            .unwrap(),
        );
        let rate = json!({"state":"priced","currency":"USD","units":2,"exponent":0});
        let billable = json!({"catalog_version":1,"resolved_at_ms":0,"models":{
            (MODEL_A):{"existence":"present","rate.input":rate,"rate.output":rate,"rate.input.mode.fast":rate,"rate.output.mode.fast":rate},
            (MODEL_B):{"existence":"present","rate.input":rate,"rate.output":rate}
        }});
        let billing = credentials
            .billing_catalog
            .clone()
            .with_test_catalog(&serde_json::to_vec(&billable).unwrap())
            .with_wire_apis(&credentials.wire_apis);
        credentials.publish_billing_catalog(billing);
        super::publish_fixture_providers(&mut credentials, "broca", &[A, B], true);
    }
    let daemon = harness.project_daemon().await;
    daemon.refuse_reports(Some("config_busy"));
    tokio::time::pause();
    daemon.deliver(ID, overlap(ID, json!([A, B]), json!([B])));
    let route = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    let mut params = request(MASON);
    params["service_tier"] = json!("fast");
    let unscoped = harness.bind(reserved(fixture::CONSUMER), None).await;
    let baseline = answer(unscoped.call("route.select", &params).await);
    assert_eq!(baseline["route"]["provider"], A, "{baseline}");
    assert_eq!(baseline["service_tier_chosen"], "fast", "{baseline}");
    let selected = answer(route.call("route.select", &params).await);
    assert_overlap_retained(&harness, &daemon, ID, 1).await;
    assert_eq!(selected["route"]["provider"], B);
    assert_eq!(selected["service_tier_chosen"], "standard");
}

#[tokio::test]
async fn only_permitted_routes_supply_a_reset_time_and_identical_refusals_stand() {
    let now = 1_800_000_000_000;
    let _clock = crate::InjectedClock::set(now);
    let harness = setup();
    let reset = now + 60_000;
    harness
        .store()
        .update_route_state(
            MODEL_A,
            MODEL_A,
            &striatum_core::RouteStateUpdate {
                cooldown_until: Some(reset as f64),
                observed_at_ms: Some(now as i64),
                ..Default::default()
            },
        )
        .unwrap();
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[A]}));
    let route = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    let mut params = request(MASON);
    params["eligible_routes"] = json!([{"provider":A,"model":"large"}]);
    let timed = route.call("route.select", &params).await;
    assert_eq!(timed.0, FrameType::Error, "{timed:?}");
    assert_eq!(timed.1["detail"]["reset_at_ms"], reset, "{timed:?}");
    assert_ne!(timed.1["detail"]["reason"], "project_settings", "{timed:?}");

    daemon.set(ID, json!({"delegated_providers":[B]}));
    daemon.changed(ID).await;
    assert_project_refusal(
        &route.call("route.select", &params).await,
        "no_route",
        "project_provider_not_allowed",
    );
    params["pin"] = json!(MODEL_A);
    assert_project_refusal(
        &route.call("route.select", &params).await,
        "pin_unavailable",
        "project_provider_not_allowed",
    );

    let mut impossible = request(MASON);
    impossible["requirements"]["structured_output"] = json!(true);
    let scoped = route.call("route.select", &impossible).await;
    let unscoped = harness.bind(reserved(fixture::CONSUMER), None).await;
    let baseline = unscoped.call("route.select", &impossible).await;
    assert_eq!(scoped.0, FrameType::Error, "{scoped:?}");
    assert_eq!(scoped.1["code"], baseline.1["code"], "{scoped:?}");
    assert_eq!(
        scoped.1["detail"]["reason"], baseline.1["detail"]["reason"],
        "{scoped:?}"
    );
    assert_ne!(scoped.1["detail"]["reason"], "project_settings");
}

#[tokio::test]
async fn project_status_distinguishes_confirmed_absence_from_a_current_omitted_rule() {
    let harness = setup();
    let daemon = harness.project_daemon().await;
    tokio::time::pause();
    let route = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    let mut params = request(MASON);
    params["settings"] = json!({"project_id":ID});
    assert_waiting(&route.call("route.select", &params).await);
    tokio::time::advance(std::time::Duration::from_secs(30)).await;
    let absent = answer(route.call("route.select", &params).await);
    assert_eq!(absent["project_settings"], "unresolved");
    assert_eq!(daemon.gets(ID), 2);
    params.as_object_mut().unwrap().remove("settings");
    assert!(answer(route.call("route.select", &params).await)
        .get("project_settings")
        .is_none());
    assert_eq!(daemon.gets(ID), 2);

    daemon.no_overrides(ID);
    daemon.changed(ID).await;
    params["settings"] = json!({"project_id":ID});
    super::super::select::take_input_builds(&harness);
    assert_eq!(
        answer(route.call("route.select", &params).await)["project_settings"],
        "none"
    );
    assert_eq!(
        super::super::select::take_input_builds(&harness),
        [1, 1, 1],
        "an omitted rule runs only the live attempt"
    );
}
