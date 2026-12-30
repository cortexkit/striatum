use super::{install_catalog, install_panel_families, reserved, Harness};
use crate::managed_settings::test_daemon::{Advertise, Daemon, ID};
use crate::preferences_changed::Wake;
use cortexkit_role_routing_conformance::fixture;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use subc_protocol::FrameType;

const MASON: &str = "prefrontal.mason";
const NONDELEGATED: &str = "example.ordinary";
const AGENT: &str = "thalamus-harness";
const MODEL: &str = "anthropic/model-a";
const HARNESSES: [&str; 3] = ["opencode2", "claude-code", "pi"];

fn fixture_with_runners(hosted: &[&str]) -> Arc<Harness> {
    let harness = Harness::new("project-runners");
    let mut catalog = fixture::catalog();
    catalog.accounts.clear();
    for model in &mut catalog.models {
        model.provider = "anthropic".into();
        model.priced_per_token = true;
    }
    catalog.runners[0].module = "broca".into();
    catalog.runners[0].harnesses = None;
    catalog.runners[0].default_harness = None;
    catalog.runners[1].module = AGENT.into();
    catalog.runners[1].harnesses = Some(hosted.iter().map(|name| (*name).into()).collect());
    // An explicit placement is not the runner's default-harness lookup.
    catalog.runners[1].default_harness = hosted.last().map(|name| (*name).into());
    for runner in &mut catalog.runners {
        runner.route_keys = catalog
            .models
            .iter()
            .map(|model| model.route_key())
            .collect();
    }
    super::install_verified_catalog(&harness, &catalog);
    install_panel_families(&harness, &catalog);
    harness.edit_config(|config| {
        for consumer in [
            MASON,
            "prefrontal.sidekick",
            "prefrontal.sidekick.review",
            NONDELEGATED,
        ] {
            config["consumers"][consumer]["owner"] =
                json!(fixture::CONSUMER.trim_start_matches("reserved:"));
        }
        config["panels"]["audit"] = json!({"top_k":1,"by":"iq"});
    });
    harness
}

fn runner_layer(consumer: &str, runners: Value) -> Value {
    json!({"consumers":{consumer:{"runners":runners}}})
}

fn agent(harness: &str) -> Value {
    json!({"module":AGENT,"harness":harness})
}

fn request(consumer: &str) -> Value {
    json!({"consumer":consumer,"requirements":{"iq":0},"pin":MODEL})
}

fn assert_agent(answer: &Value, harness: &str) {
    assert_eq!(answer["runner"]["module"], AGENT, "{answer}");
    assert_eq!(answer["runner"]["harness"], harness, "{answer}");
    assert!(
        answer["explanation"].as_str().unwrap().contains(AGENT),
        "{answer}"
    );
}

fn result(reply: (FrameType, Value)) -> Value {
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    reply.1["result"].clone()
}

#[tokio::test]
async fn mason_uses_project_harness_order_and_other_scopes_keep_broca() {
    for (index, expected) in HARNESSES.into_iter().enumerate() {
        let harness = fixture_with_runners(&HARNESSES[index..]);
        let daemon = harness.project_daemon().await;
        daemon.set(ID, runner_layer(MASON, json!(HARNESSES.map(agent))));
        daemon.no_overrides("pj-other");
        let caller = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
        let params = request(MASON);
        let reply = caller.call("route.select", &params).await;
        if index == 0 {
            println!(
                "scratch project decision: {}",
                json!({
                    "scope_project_id": ID, "request": {"method":"route.select","params":params}, "answer":reply.1
                })
            );
        }
        assert_agent(&result(reply), expected);
        for other in [Some("pj-other"), None] {
            let caller = harness.bind(reserved(fixture::CONSUMER), other).await;
            let answer = result(caller.call("route.select", &params).await);
            assert_eq!(answer["runner"]["module"], "broca");
        }
        let unscoped = harness.bind(reserved(fixture::CONSUMER), None).await;
        let mut tiers_only = params.clone();
        tiers_only["settings"] = json!({"project_id":ID});
        let answer = result(unscoped.call("route.select", &tiers_only).await);
        assert_eq!(answer["project_settings"], "applied");
        assert_eq!(answer["runner"]["module"], "broca");
    }
}

#[tokio::test]
async fn more_specific_user_runner_list_beats_project_parent() {
    let harness = fixture_with_runners(&HARNESSES);
    harness.edit_config(|config| {
        config["consumers"]["prefrontal.sidekick.review"]["runners"] = json!([{"module":"broca"}]);
    });
    let daemon = harness.project_daemon().await;
    daemon.set(
        ID,
        runner_layer("prefrontal.sidekick", json!([agent("claude-code")])),
    );
    let caller = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    let answer = result(
        caller
            .call("route.select", &request("prefrontal.sidekick.review"))
            .await,
    );
    assert_eq!(answer["runner"]["module"], "broca", "{answer}");
}

#[tokio::test]
async fn project_runner_refusal_names_claude_code_when_no_sidekick_model_runs_on_it() {
    let consumer = "prefrontal.sidekick.explore";
    let harness = Harness::new("sidekick-runner-refusal");
    let mut catalog = fixture::catalog();
    catalog.accounts.clear();
    for model in &mut catalog.models {
        model.provider = match model.model.as_str() {
            "model-a" | "model-b" => "anthropic",
            _ => "example-provider",
        }
        .into();
        model.priced_per_token = true;
    }
    catalog.runners.truncate(1);
    catalog.runners[0].module = AGENT.into();
    catalog.runners[0].route_keys = catalog
        .models
        .iter()
        .map(|model| model.route_key())
        .collect();
    install_catalog(&harness, &catalog);
    let models: serde_json::Map<_, _> = catalog
        .models
        .iter()
        .map(|model| {
            (
                model.route_key(),
                json!({
                    "existence":"present", "capability.tool_call":true,
                    "workload.lookup.excluded":model.route_key() == "anthropic/model-b"
                }),
            )
        })
        .collect();
    let snapshot = crate::fusiform_catalog::decode_catalog_get(
        serde_json::to_vec(&json!({"catalog_version":42,"resolved_at_ms":123,"models":models}))
            .unwrap(),
    )
    .unwrap();
    crate::fusiform_catalog::apply_mapped_catalog(
        harness.store(),
        &snapshot,
        Some(&harness.credentials()),
        None,
    )
    .unwrap();
    let declaration = super::super::runners::parse_declaration(&json!({"runner":{
        "harnesses":["opencode2", "claude-code"], "starts_sessions":true,
        "harness_limits":{
            "opencode2":{},
            "claude-code":{"capabilities":["plans","fork_answer","submit_tool","final_text","output_cap","one_off"]}
        }
    }})).unwrap().unwrap();
    harness
        .credentials()
        .lock()
        .unwrap()
        .runner_declarations
        .insert(AGENT.into(), declaration);
    harness.publish_runner_serves(AGENT, &json!({"generation":"sidekick-project-fixture", "harnesses":{
        "opencode2":[{"provider":"anthropic","models":["model-a","model-b"]},{"provider":"example-provider","models":["model-c","model-d"]}],
        "claude-code":[{"provider":"anthropic","models":["model-a","model-b"]}]
    }}));
    harness.edit_config(|config| {
        config["consumers"][consumer] = json!({
            "owner":fixture::CONSUMER.trim_start_matches("reserved:"), "workload":"lookup"
        });
        config["models"][MODEL]["not_for"] = json!([consumer]);
    });
    let daemon = harness.project_daemon().await;
    daemon.set(ID, runner_layer(consumer, json!([agent("claude-code")])));
    let caller = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    let (frame, reply) = caller
        .call(
            "route.select",
            &json!({"consumer":consumer,"requirements":{"iq":0}}),
        )
        .await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "no_route", "{reply}");
    let reply = paired_runner("project_runner_routes", reply);
    assert_eq!(
        reply["detail"],
        json!({"reason":"harness_unavailable", "runners":[{
            "module":AGENT, "harness":"claude-code", "reason":"excluded_by_policy", "filter":"harness_routes",
            "unavailable_harnesses":[{"harness":"claude-code", "reason":"model_not_served",
                "message":"The model isn't in this harness's serves list."}]
        }]})
    );
    assert_eq!(
        reply["message"],
        "No model this request may use runs on thalamus-harness/claude-code"
    );
}

fn paired_runner(label: &str, reply: Value) -> Value {
    crate::causes::common::tests::paired(
        label,
        reply,
        json!([
            {"code":"runner_unavailable","group":"settings"}
        ]),
        false,
    )
}

#[tokio::test]
async fn request_runner_filter_cannot_add_an_enrolled_runner_left_out_of_the_project() {
    let harness = fixture_with_runners(&HARNESSES);
    let daemon = harness.project_daemon().await;
    daemon.set(
        ID,
        runner_layer(MASON, json!([agent("opencode2"), agent("claude-code")])),
    );
    let caller = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    let mut params = request(MASON);
    params["runners"] = json!(["broca"]);
    let reply = caller.call("route.select", &params).await;
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    assert_eq!(reply.1["detail"]["reason"], "harness_unavailable");
    params["runners"] = json!([AGENT]);
    params["harness"] = json!("claude-code");
    let answer = result(caller.call("route.select", &params).await);
    assert_agent(&answer, "claude-code");
}

fn mason_declared_on_broca() -> Arc<Harness> {
    let harness = fixture_with_runners(&HARNESSES);
    super::install_head_snapshot(&harness);
    super::super::consumers::replace_catalog(&json!([{
        "module_id":"prefrontal", "nonce_verified":true,
        "role_declarations":{"routing/v1":{"consumers":[{
            "name":MASON, "iq":70, "eq":0, "placement":{"module":"broca"},
            "priority":"worker", "tools":"required", "workload":"code"
        }]}}
    }]));
    let full = [
        "plans",
        "fork_answer",
        "submit_tool",
        "final_text",
        "output_cap",
        "one_off",
    ];
    let declaration = super::super::runners::parse_declaration(&json!({"runner":{
        "harnesses":["opencode2", "pi", "claude-code"],
        "default_harness":"opencode2", "starts_sessions":true,
        "harness_limits":{
            "opencode2":{"capabilities":full}, "claude-code":{"capabilities":full},
            "pi":{"capabilities":&full[..4]}
        }
    }}))
    .unwrap()
    .unwrap();
    harness
        .credentials()
        .lock()
        .unwrap()
        .runner_declarations
        .insert(AGENT.into(), declaration);
    let models =
        json!([{"provider":"anthropic","models":["model-a","model-b","model-c","model-d"]}]);
    harness.publish_runner_serves(
        AGENT,
        &json!({"generation":"mason-project-fixture", "harnesses":{
            "opencode2":models,"pi":models,"claude-code":models
        }}),
    );
    harness.edit_config(|config| {
        config["runners"] = json!([
            {"module":"broca","via_vault":true}, {"module":AGENT,"via_vault":true}
        ]);
        config["consumers"][MASON] = json!({"below_bar":"refuse"});
    });
    harness
}

fn mason_request() -> Value {
    json!({"consumer":MASON, "requirements":{"harness_capabilities":[]}})
}

#[tokio::test]
async fn declared_mason_placement_falls_back_when_project_list_is_disjoint() {
    let harness = mason_declared_on_broca();
    let project = "mason-disjoint";
    let daemon = harness.project_daemon().await;
    daemon.set(project, runner_layer(MASON, json!(HARNESSES.map(agent))));
    let caller = harness.bind(reserved("prefrontal"), Some(project)).await;
    crate::logging::take_operator_warnings();
    for _ in 0..2 {
        assert_eq!(
            result(caller.call("route.select", &mason_request()).await)["runner"]["module"],
            "broca"
        );
    }
    let warnings = crate::logging::take_operator_warnings();
    let warnings: Vec<_> = warnings
        .iter()
        .filter(|warning| warning.contains(MASON))
        .collect();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    for token in [project, "broca", AGENT, "opencode2", "claude-code", "pi"] {
        assert!(warnings[0].contains(token), "{}", warnings[0]);
    }
}

#[tokio::test]
async fn declared_mason_placement_keeps_partial_overlap_and_honors_caller_filter() {
    let harness = mason_declared_on_broca();
    let project = "mason-partial";
    let daemon = harness.project_daemon().await;
    daemon.set(
        project,
        runner_layer(MASON, json!([agent("opencode2"), {"module":"broca"}])),
    );
    let caller = harness.bind(reserved("prefrontal"), Some(project)).await;
    let mut params = mason_request();
    assert_eq!(
        result(caller.call("route.select", &params).await)["runner"]["module"],
        "broca"
    );
    params["runners"] = json!([AGENT]);
    let (frame, reply) = caller.call("route.select", &params).await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "no_route", "{reply}");
    let reply = paired_runner("project_runner_placement", reply);
    assert_eq!(
        reply["detail"],
        json!({
            "reason":"harness_unavailable", "missing":{},
            "runners":[
                {"module":AGENT, "harness":"opencode2", "reason":"excluded_by_policy",
                 "filter":"declared_placement", "declared_module":"broca"},
                {"module":"broca", "reason":"excluded_by_policy", "filter":"request_runners"}
            ]
        })
    );
}

#[tokio::test]
async fn declared_mason_placement_never_widens_global_enrollment() {
    let harness = mason_declared_on_broca();
    let project = "mason-unenrolled";
    harness.edit_config(|config| {
        config["runners"] = json!([{"module":AGENT,"via_vault":true}]);
    });
    let daemon = harness.project_daemon().await;
    // The warning is reported only once per project, so use another project
    // to show that removing the explicit entry still allows automatic enrollment.
    let automatic = "mason-automatic";
    daemon.set(automatic, runner_layer(MASON, json!(HARNESSES.map(agent))));
    let enrolled = harness.bind(reserved("prefrontal"), Some(automatic)).await;
    assert_eq!(
        result(enrolled.call("route.select", &mason_request()).await)["runner"]["module"],
        "broca"
    );
    assert!(harness
        .credentials()
        .lock()
        .unwrap()
        .catalog_enrolled_runners
        .remove("broca")
        .is_some());
    daemon.set(project, runner_layer(MASON, json!(HARNESSES.map(agent))));
    let caller = harness.bind(reserved("prefrontal"), Some(project)).await;
    crate::logging::take_operator_warnings();
    let (frame, reply) = caller.call("route.select", &mason_request()).await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "no_route", "{reply}");
    let reply = paired_runner("project_runner_enrollment", reply);
    assert_eq!(
        reply["detail"],
        json!({
            "reason":"harness_unavailable", "missing":{},
            "runners":HARNESSES.map(|harness| json!({
                "module":AGENT, "harness":harness, "reason":"excluded_by_policy",
                "filter":"global_enrollment", "declared_module":"broca"
            }))
        })
    );
    assert!(crate::logging::take_operator_warnings()
        .iter()
        .any(|line| line.contains(project)
            && line.contains("declared runner is not globally enrolled")));
}

#[tokio::test]
async fn project_runner_change_refreshes_only_the_notified_project() {
    let harness = fixture_with_runners(&HARNESSES);
    let daemon = harness.project_daemon().await;
    daemon.set(ID, runner_layer(MASON, json!([agent("opencode2")])));
    daemon.set("pj-other", runner_layer(MASON, json!([agent("pi")])));
    let caller = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    let other = harness
        .bind(reserved(fixture::CONSUMER), Some("pj-other"))
        .await;
    let params = request(MASON);
    for _ in 0..2 {
        assert_agent(
            &result(caller.call("route.select", &params).await),
            "opencode2",
        );
        assert_agent(&result(other.call("route.select", &params).await), "pi");
    }
    assert_eq!((daemon.gets(ID), daemon.gets("pj-other")), (1, 1));
    daemon.set(ID, runner_layer(MASON, json!([agent("claude-code")])));
    daemon.changed(ID).await;
    assert_agent(
        &result(caller.call("route.select", &params).await),
        "claude-code",
    );
    assert_agent(&result(other.call("route.select", &params).await), "pi");
    assert_eq!((daemon.gets(ID), daemon.gets("pj-other")), (2, 1));
    daemon.no_overrides(ID);
    daemon.changed(ID).await;
    assert_eq!(
        result(caller.call("route.select", &params).await)["runner"]["module"],
        "broca"
    );
}

#[tokio::test]
async fn panel_seat_follows_project_runners_in_live_and_estimate_paths() {
    let harness = fixture_with_runners(&HARNESSES);
    let daemon = harness.project_daemon().await;
    daemon.set(ID, runner_layer(MASON, json!([agent("claude-code")])));
    let caller = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    for estimate in [false, true] {
        let answer = result(caller.call("route.select_panel", &json!({
            "class":"audit", "consumer":MASON, "available_routes":[MODEL], "estimate":estimate
        })).await);
        let seat = &answer["seats"][0]["answer"];
        assert_eq!(seat["runner"]["module"], AGENT, "{answer}");
        assert_eq!(seat["runner"]["harness"], "claude-code", "{answer}");
    }
}

#[derive(Clone, Default)]
struct WarningLog(Arc<Mutex<Vec<String>>>);

impl tracing::Subscriber for WarningLog {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, _: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                use std::fmt::Write;
                write!(self.0, "{value:?} ").unwrap();
            }
        }
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[tokio::test]
async fn unenrolled_runner_is_skipped_and_the_rest_applies() {
    let harness = fixture_with_runners(&HARNESSES);
    let daemon = harness.project_daemon().await;
    daemon.set(
        ID,
        json!({"consumers":{
            MASON:{"runners":[{"module":"not-enrolled"}, agent("opencode2")]},
            "prefrontal.sidekick":{"runners":[agent("pi")]}
        }}),
    );
    let caller = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    let mut params = request(MASON);
    params["settings"] = json!({"project_id":ID});
    let answer = result(caller.call("route.select", &params).await);
    assert_agent(&answer, "opencode2");
    assert_eq!(answer["project_settings"], "applied");
    assert_agent(
        &result(
            caller
                .call("route.select", &request("prefrontal.sidekick"))
                .await,
        ),
        "pi",
    );
}

#[tokio::test]
async fn daemon_project_ignores_user_only_fields_and_warns_once_per_unknown_name() {
    let harness = fixture_with_runners(&HARNESSES);
    harness.edit_config(|config| {
        config["consumers"]
            .as_object_mut()
            .unwrap()
            .remove("sidekick");
    });
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({
        "runners": [{"module":"not-enrolled"}],
        "consumers": {
            MASON: {"pin":{"model":"anthropic/model-b"}, "runners":[{"module":AGENT,"harness":"opencode2","via_vault":true}]},
            "sidekick":{"service_tier":"fast"},
            "prefrontal.mason.child":{"service_tier":"fast"},
            "prefrontal.sidekick.review":{},
        }
    }));
    let caller = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    let mut params = request(MASON);
    params.as_object_mut().unwrap().remove("pin");
    let warnings = WarningLog::default();
    let _subscriber = tracing::subscriber::set_default(warnings.clone());
    for _ in 0..2 {
        let frame = caller.request_frame("route.select", &params);
        assert_agent(&result(harness.finish_dispatched(frame).await), "opencode2");
    }
    let log = warnings.0.lock().unwrap().join("\n");
    assert_eq!(log.matches("ignored user-only fields").count(), 1, "{log}");
    assert_eq!(
        log.matches("unknown consumer in project routing settings")
            .count(),
        1,
        "{log}"
    );
    assert!(log.contains("\"sidekick\""), "{log}");
}

#[tokio::test]
async fn user_edit_alone_never_warns_about_a_project_but_its_own_user_only_field_does() {
    use crate::managed_settings::test_daemon;
    use subc_protocol::config::{ConfigGetReply, ConfigLayer, ConfigLayerSnapshot};

    let harness = fixture_with_runners(&HARNESSES);
    let mut edited = Value::Null;
    harness.edit_config(|config| edited = config.clone());
    // The daemon already has the person's edit; routing still runs without it.
    edited["quality_at_100"] = json!({"elo":1500});
    edited["consumers"][MASON]["iq"] = json!(40);
    edited["consumers"]["prefrontal.new"] = json!({"owner":"prefrontal", "iq":10});
    edited["consumers"]
        .as_object_mut()
        .unwrap()
        .remove("prefrontal.sidekick");
    let user_layer = |project: &str| {
        let mut layer = ConfigLayerSnapshot::file(
            crate::DEFAULT_MODULE_ID,
            ConfigLayer::User,
            "/ignored/user/striatum.jsonc",
            Some(serde_json::to_vec(&edited).unwrap()),
        );
        layer.project_id = Some(project.into());
        layer
    };
    let allowed = runner_layer(MASON, json!([agent("claude-code")]));
    let mut user_only = allowed.clone();
    user_only["consumers"][MASON]["pin"] = json!({"model":"anthropic/model-b"});
    let daemon = harness.project_daemon().await;
    let path = harness.config_path_for_test();
    let warnings = WarningLog::default();
    let _subscriber = tracing::subscriber::set_default(warnings.clone());
    for (project, layer, with_user_layer, expected) in [
        ("pj-no-file", None, true, 0),
        ("pj-tier-only", Some(&allowed), true, 0),
        ("pj-no-user-layer", Some(&allowed), false, 0),
        ("pj-sets-pin", Some(&user_only), true, 1),
        (
            "pj-sets-top-level",
            Some(&json!({"runners":[{"module":"broca"}]})),
            true,
            1,
        ),
    ] {
        let mut view = match layer {
            Some(layer) => test_daemon::project_view(&edited, project, layer),
            None => test_daemon::active(edited.clone(), Some(project)),
        };
        if with_user_layer {
            view.layers.insert(0, user_layer(project));
        }
        daemon.deliver(project, ConfigGetReply::new(Some(view), None));
        warnings.0.lock().unwrap().clear();
        let resolved = crate::managed_settings::project_view(&path, project)
            .await
            .unwrap();
        assert_eq!(
            resolved.consumers.contains_key(MASON),
            layer.is_some_and(|layer| layer.get("consumers").is_some()),
            "{project}"
        );
        let log = warnings.0.lock().unwrap().join("\n");
        assert_eq!(
            log.matches("ignored user-only fields").count(),
            expected,
            "{project}: {log}"
        );
    }
}

#[tokio::test]
async fn project_routes_and_harnesses_cannot_widen_a_global_entry() {
    let harness = fixture_with_runners(&HARNESSES);
    harness.edit_config(|config| {
        config["runners"] = json!([
            {"module":"broca"},
            {"module":AGENT,"harness":"claude-code","routes":["anthropic/model-b"]},
            {"module":AGENT,"harness":"pi","routes":[MODEL]}
        ]);
    });
    let daemon = harness.project_daemon().await;
    daemon.set(
        ID,
        runner_layer(
            MASON,
            json!([
                agent("opencode2"),
                {"module":AGENT,"harness":"claude-code","routes":[MODEL]},
                {"module":AGENT,"harness":"pi","routes":["anthropic"]}
            ]),
        ),
    );
    let caller = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    assert_agent(
        &result(caller.call("route.select", &request(MASON)).await),
        "pi",
    );
    let mut excluded = request(MASON);
    excluded["pin"] = json!("anthropic/model-b");
    assert_eq!(
        caller.call("route.select", &excluded).await.0,
        FrameType::Error
    );
    // The bare entry inherits claude-code too, but its route restrictions
    // cannot hide a later entry for the same resolved pair.
    daemon.set(
        ID,
        runner_layer(
            MASON,
            json!([
                {"module":AGENT,"routes":[MODEL]}, agent("claude-code")
            ]),
        ),
    );
    daemon.changed(ID).await;
    assert_agent(
        &result(caller.call("route.select", &excluded).await),
        "claude-code",
    );
}

const OTHER_MODEL: &str = "anthropic/model-b";
const SETTINGS_FILE: &str = ".cortexkit/striatum.jsonc";

fn request_for(consumer: &str, model: &str) -> Value {
    let mut params = request(consumer);
    params["pin"] = json!(model);
    params
}

/// The refusal must name the settings file, in its message and for each entry.
fn assert_project_file_refused(reply: &(FrameType, Value)) {
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    let reply = &reply.1;
    assert_eq!(reply["code"], "no_route", "{reply}");
    assert_eq!(reply["detail"]["reason"], "harness_unavailable", "{reply}");
    assert!(
        reply["message"].as_str().unwrap().contains(SETTINGS_FILE),
        "{reply}"
    );
    for row in reply["detail"]["runners"].as_array().unwrap() {
        assert_eq!(row["filter"], "project_settings", "{reply}");
        assert!(
            row["message"].as_str().unwrap().contains(SETTINGS_FILE),
            "{reply}"
        );
    }
}

/// The view of a project whose settings come from its workspace's file.
fn workspace_view(user: &Value, layer: &Value) -> subc_protocol::config::ConfigView {
    use subc_protocol::config::{ConfigLayer, ConfigLayerSnapshot, Layer};
    let mut view = crate::managed_settings::test_daemon::project_view(user, ID, layer);
    for source in view.sources.values_mut() {
        if *source == Layer::Project {
            *source = Layer::Workspace;
        }
    }
    view.layers.pop();
    let mut snapshot = ConfigLayerSnapshot::file(
        crate::DEFAULT_MODULE_ID,
        ConfigLayer::Workspace,
        "/ignored/workspace/striatum.jsonc",
        Some(serde_json::to_vec(layer).unwrap()),
    );
    snapshot.project_id = Some(ID.into());
    snapshot.workspace_id = Some("example-workspace".into());
    view.layers.push(snapshot);
    view
}

#[tokio::test]
async fn a_project_cannot_widen_a_tasks_own_list() {
    use subc_protocol::config::ConfigGetReply;

    let harness = fixture_with_runners(&HARNESSES);
    let mut user = Value::Null;
    harness.edit_config(|config| {
        config["consumers"][MASON]["runners"] = json!([{"module":"broca","routes":[OTHER_MODEL]}]);
        config["consumers"]["prefrontal.sidekick"]["runners"] = json!([agent("pi")]);
        user = config.clone();
    });
    let daemon = harness.project_daemon().await;
    let caller = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    // Routing fetches a changed view again only for a project it has read.
    daemon.no_overrides(ID);
    result(
        caller
            .call("route.select", &request_for(MASON, OTHER_MODEL))
            .await,
    );
    for workspace in [false, true] {
        let set = |layer: Value| {
            if workspace {
                let view = workspace_view(&user, &layer);
                daemon.deliver(ID, ConfigGetReply::new(Some(view), None));
            } else {
                daemon.set(ID, layer);
            }
        };
        // An entry without routes keeps the person's routes for the task, also
        // next to a runner that the person's list doesn't name.
        for runners in [
            json!([{"module":"broca"}]),
            json!([agent("claude-code"), {"module":"broca","routes":["anthropic"]}]),
        ] {
            set(runner_layer(MASON, runners));
            daemon.changed(ID).await;
            let kept = result(
                caller
                    .call("route.select", &request_for(MASON, OTHER_MODEL))
                    .await,
            );
            assert_eq!(kept["runner"]["module"], "broca", "{kept}");
            let refused = caller
                .call("route.select", &request_for(MASON, MODEL))
                .await;
            assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
        }
        // Nothing is left of these, and no wider list steps in.
        for (consumer, runners) in [
            (MASON, json!([agent("claude-code")])),
            (MASON, json!([{"module":"broca","routes":[MODEL]}])),
            (
                "prefrontal.sidekick.review",
                json!([{"module":"broca"}, agent("claude-code")]),
            ),
        ] {
            set(runner_layer(consumer, runners));
            daemon.changed(ID).await;
            for model in [MODEL, OTHER_MODEL] {
                assert_project_file_refused(
                    &caller
                        .call("route.select", &request_for(consumer, model))
                        .await,
                );
            }
        }
        // The bare entry gets the one harness that the person named.
        set(runner_layer(
            "prefrontal.sidekick.review",
            json!([{"module":AGENT}]),
        ));
        daemon.changed(ID).await;
        assert_agent(
            &result(
                caller
                    .call("route.select", &request("prefrontal.sidekick.review"))
                    .await,
            ),
            "pi",
        );
    }
}

#[tokio::test]
async fn a_project_narrows_a_task_without_its_own_list() {
    let harness = fixture_with_runners(&HARNESSES);
    let daemon = harness.project_daemon().await;
    daemon.set(
        ID,
        runner_layer(
            MASON,
            json!([
                {"module":"broca","routes":[OTHER_MODEL]},
                {"module":AGENT,"harness":"pi","routes":[MODEL]}
            ]),
        ),
    );
    let caller = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    let other = result(
        caller
            .call("route.select", &request_for(MASON, OTHER_MODEL))
            .await,
    );
    assert_eq!(other["runner"]["module"], "broca", "{other}");
    assert_agent(
        &result(caller.call("route.select", &request(MASON)).await),
        "pi",
    );
}

#[tokio::test]
async fn the_declared_runner_keeps_the_routes_of_the_tasks_own_list() {
    for (own, project, serves) in [
        // The person's entry for the declared runner, hidden by the project's list.
        (
            json!([{"module":"broca","routes":[OTHER_MODEL]}]),
            Some(json!([agent("pi")])),
            true,
        ),
        // The person's list names another runner only.
        (json!([{"module":AGENT,"routes":[OTHER_MODEL]}]), None, true),
        (
            json!([{"module":AGENT,"routes":[OTHER_MODEL]}]),
            Some(json!([agent("pi")])),
            true,
        ),
        // An empty list allows no runner at all.
        (json!([]), Some(json!([agent("pi")])), false),
    ] {
        let case = format!("{own} with {project:?}");
        let harness = mason_declared_on_broca();
        harness.edit_config(|config| config["consumers"][MASON]["runners"] = own);
        let daemon = harness.project_daemon().await;
        match project {
            Some(runners) => daemon.set(ID, runner_layer(MASON, runners)),
            None => daemon.no_overrides(ID),
        }
        let caller = harness.bind(reserved("prefrontal"), Some(ID)).await;
        let select = |model: &str| {
            let mut params = mason_request();
            params["pin"] = json!(model);
            params
        };
        let refused = caller.call("route.select", &select(MODEL)).await;
        assert_eq!(refused.0, FrameType::Error, "{case}: {}", refused.1);
        let reply = caller.call("route.select", &select(OTHER_MODEL)).await;
        if serves {
            assert_eq!(result(reply)["runner"]["module"], "broca", "{case}");
        } else {
            assert_eq!(reply.0, FrameType::Error, "{case}: {}", reply.1);
        }
    }
}

#[tokio::test]
async fn project_may_choose_an_auto_enrolled_verified_runner() {
    let harness = fixture_with_runners(&HARNESSES);
    harness.edit_config(|config| config["runners"] = json!([{"module":"broca"}]));
    let config = harness.operator_config();
    super::super::runners::DescribeCache::default().catalog(
        &json!([{"module_id":AGENT,"nonce_verified":true,"first_party":false,"incarnation":"daemon-a","spawn":7,
        "role_declarations":{"routing/v1":{"runner":{
            "harnesses":HARNESSES
        }}}}]),
        &config.v1_runners(),
        &mut harness.credentials().lock().unwrap(),
        crate::now_ms() as i64,
    );
    let daemon = harness.project_daemon().await;
    daemon.set(ID, runner_layer(MASON, json!([agent("pi")])));
    let caller = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    assert_agent(
        &result(caller.call("route.select", &request(MASON)).await),
        "pi",
    );
}

#[tokio::test]
async fn workspace_project_refreshes_stay_within_the_daemon_get_limit() {
    use crate::managed_settings::{cached_project_view, project_view};
    use crate::tier_settings::Tier;
    use std::time::Duration;

    let harness = fixture_with_runners(&HARNESSES);
    let daemon = harness.project_daemon().await;
    let path = harness.config_path_for_test();
    let warnings = WarningLog::default();
    let _subscriber = tracing::subscriber::set_default(warnings.clone());
    let projects: Vec<_> = (0..20).map(|id| format!("pj-workspace-{id:02}")).collect();
    for project in &projects {
        daemon.set(
            project,
            json!({"consumers": {MASON: {"service_tier": "fast"}}}),
        );
        let view = project_view(&path, project).await.unwrap();
        assert_eq!(view.consumers[MASON].service_tier, Some(Tier::Fast));
        daemon.set(
            project,
            json!({"consumers": {MASON: {"service_tier": "ultrafast"}}}),
        );
    }

    tokio::time::pause();
    daemon.limit_project_gets(8);
    for project in &projects {
        daemon.notify_changed(project);
    }
    // Read only the cache: a live lookup could retry failed refreshes and
    // make a dropped workspace change look as if the notice had applied it.
    let unresolved = || {
        projects
            .iter()
            .filter(|project| {
                cached_project_view(&path, project).unwrap().consumers[MASON].service_tier
                    != Some(Tier::Ultrafast)
            })
            .count()
    };
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        while unresolved() != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let log = warnings.0.lock().unwrap();
    assert_eq!(
        (
            unresolved(),
            daemon.peak_project_gets(),
            daemon.busy_refusals(),
            log.len()
        ),
        (0, 8, 0, 0),
        "unresolved, peak in flight, config_busy refusals, WARN count; logs: {log:?}"
    );
}

#[tokio::test]
async fn busy_project_gets_retry_before_warning() {
    use crate::managed_settings::project_view;
    use std::time::Duration;

    let harness = fixture_with_runners(&HARNESSES);
    let daemon = harness.project_daemon().await;
    let path = harness.config_path_for_test();
    let warnings = WarningLog::default();
    let _subscriber = tracing::subscriber::set_default(warnings.clone());
    tokio::time::pause();

    daemon.no_overrides("recovering");
    daemon.refuse_busy_for("recovering", 2);
    let start = tokio::time::Instant::now();
    assert!(
        project_view(&path, "recovering").await.is_some(),
        "busy replies should be retried"
    );
    assert_eq!(daemon.gets("recovering"), 3);
    assert!(start.elapsed() >= Duration::from_millis(150));
    assert!(warnings.0.lock().unwrap().is_empty());

    daemon.no_overrides("still-busy");
    daemon.refuse_busy_for("still-busy", 3);
    assert!(project_view(&path, "still-busy").await.is_none());
    assert_eq!(daemon.gets("still-busy"), 3);
    let log = warnings.0.lock().unwrap();
    assert_eq!(log.len(), 1, "{log:?}");
    assert!(log[0].contains("project settings unresolved"), "{log:?}");
    assert!(log[0].contains("config_busy"), "{log:?}");
}

#[tokio::test]
async fn slow_or_refused_project_get_waits_for_mason_but_ordinary_routes_use_user_settings() {
    let harness = fixture_with_runners(&HARNESSES);
    let daemon = harness.project_daemon().await;
    daemon.delay("slow");
    daemon.refuse("refused");
    let warnings = WarningLog::default();
    let _subscriber = tracing::subscriber::set_default(warnings.clone());
    for project in ["slow", "refused"] {
        let caller = harness
            .bind(reserved(fixture::CONSUMER), Some(project))
            .await;
        let mut params = request(MASON);
        params["settings"] = json!({"project_id":project});
        let mut ordinary = params.clone();
        ordinary["consumer"] = json!(NONDELEGATED);
        for _ in 0..2 {
            super::project_provider_tests::assert_waiting(
                &harness
                    .finish_dispatched(caller.request_frame("route.select", &params))
                    .await,
            );
            let answer = result(
                harness
                    .finish_dispatched(caller.request_frame("route.select", &ordinary))
                    .await,
            );
            assert_eq!(answer["runner"]["module"], "broca", "{answer}");
            assert_eq!(answer["project_settings"], "unresolved");
        }
        assert_eq!(daemon.gets(project), 1);
        daemon.set(project, runner_layer(MASON, json!([agent("pi")])));
        daemon.changed(project).await;
        assert_agent(&result(caller.call("route.select", &params).await), "pi");
        assert_eq!(daemon.gets(project), 2);
    }
    let log = warnings.0.lock().unwrap().join("\n");
    assert_eq!(
        log.matches("project settings unresolved").count(),
        2,
        "{log}"
    );
    assert!(log.contains("layer_forbidden"), "{log}");
}

#[tokio::test]
async fn unknown_project_waits_for_mason_but_returns_no_layer_for_ordinary_routes() {
    let harness = fixture_with_runners(&HARNESSES);
    let daemon = harness.project_daemon().await;
    let caller = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    let mut params = request(MASON);
    params["settings"] = json!({"project_id":ID});
    let mut ordinary = params.clone();
    ordinary["consumer"] = json!(NONDELEGATED);
    let warnings = WarningLog::default();
    let _subscriber = tracing::subscriber::set_default(warnings.clone());
    for _ in 0..2 {
        super::project_provider_tests::assert_waiting(
            &harness
                .finish_dispatched(caller.request_frame("route.select", &params))
                .await,
        );
        let answer = result(
            harness
                .finish_dispatched(caller.request_frame("route.select", &ordinary))
                .await,
        );
        assert_eq!(answer["runner"]["module"], "broca", "{answer}");
        assert_eq!(answer["project_settings"], "none", "{answer}");
    }
    assert_eq!(daemon.gets(ID), 1);
    let log = warnings.0.lock().unwrap().join("\n");
    assert_eq!(
        log.matches("unknown_project: the service did not list the requested project")
            .count(),
        1,
        "{log}"
    );
    assert!(!log.contains("project settings unresolved"), "{log}");
    daemon.set(ID, runner_layer(MASON, json!([agent("pi")])));
    daemon.changed(ID).await;
    assert_agent(&result(caller.call("route.select", &params).await), "pi");
}

async fn project_daemon_with_wake(harness: &Harness) -> (Daemon, tokio::sync::watch::Receiver<()>) {
    let (wake, changes) = Wake::for_test();
    let user = harness.config.lock().unwrap().clone();
    let (daemon, connection) = Daemon::connect_reporting(
        crate::DEFAULT_MODULE_ID,
        &harness.config_path_for_test(),
        user,
        Advertise::Hello,
        wake,
    )
    .await;
    *harness.settings_connection.lock().unwrap() = Some(connection);
    (daemon, changes)
}

fn settings_request(consumer: &str, project: &str) -> Value {
    let mut params = request(consumer);
    params["settings"] = json!({"project_id":project});
    params
}

#[tokio::test]
async fn settings_recovery_unknown_waits_until_a_fresh_miss_confirms_absence() {
    let harness = fixture_with_runners(&HARNESSES);
    let (daemon, mut changes) = project_daemon_with_wake(&harness).await;
    let project = "example-absent";
    let caller = harness
        .bind(reserved(fixture::CONSUMER), Some(project))
        .await;
    let delegated = settings_request(MASON, project);
    let ordinary = settings_request(NONDELEGATED, project);
    tokio::time::pause();

    super::project_provider_tests::assert_waiting(&caller.call("route.select", &delegated).await);
    let answer = result(caller.call("route.select", &ordinary).await);
    assert_eq!(answer["runner"]["module"], "broca", "{answer}");
    assert_eq!(answer["project_settings"], "none", "{answer}");
    assert_eq!(daemon.gets(project), 1, "both routes read the same miss");
    assert!(
        !changes.has_changed().unwrap(),
        "an unknown project still waits"
    );

    tokio::time::advance(Duration::from_secs(29)).await;
    super::project_provider_tests::assert_waiting(&caller.call("route.select", &delegated).await);
    assert_eq!(daemon.gets(project), 2);
    assert!(!changes.has_changed().unwrap());

    tokio::time::advance(Duration::from_secs(1)).await;
    let absent = result(caller.call("route.select", &delegated).await);
    assert_eq!(absent["runner"]["module"], "broca", "{absent}");
    assert_eq!(absent["project_settings"], "unresolved", "{absent}");
    assert_eq!(daemon.gets(project), 3, "absence required a fresh reply");
    assert!(
        changes.has_changed().unwrap(),
        "absence releases delegated waiters"
    );
    changes.borrow_and_update();
    let answer = result(caller.call("route.select", &ordinary).await);
    assert_eq!(answer["project_settings"], "none", "{answer}");

    daemon.no_overrides(project);
    daemon.changed(project).await;
    let current = result(caller.call("route.select", &delegated).await);
    assert_eq!(current["project_settings"], "none", "{current}");
    assert_eq!(daemon.gets(project), 4);
    assert!(
        changes.has_changed().unwrap(),
        "a current view is distinct from absence"
    );
}

fn recovery_layer(harness: &str) -> Value {
    json!({
        "delegated_providers": ["anthropic"],
        "consumers": {
            MASON: {"runners": [agent(harness)]},
            NONDELEGATED: {"runners": [agent(harness)]},
        },
    })
}

#[tokio::test]
async fn settings_recovery_wakes_for_changed_harness_after_busy_or_timeout() {
    let harness = fixture_with_runners(&HARNESSES);
    let (daemon, mut changes) = project_daemon_with_wake(&harness).await;

    for (project, busy_replies) in [("example-busy", 3), ("example-timeout", 0)] {
        daemon.set(project, recovery_layer("opencode2"));
        let caller = harness
            .bind(reserved(fixture::CONSUMER), Some(project))
            .await;
        let delegated = settings_request(MASON, project);
        let ordinary = settings_request(NONDELEGATED, project);
        let initial = result(caller.call("route.select", &delegated).await);
        assert_agent(&initial, "opencode2");
        assert_eq!(initial["project_settings"], "applied", "{project}");
        assert_eq!(daemon.gets(project), 1);
        assert!(!changes.has_changed().unwrap(), "cold load of {project}");

        if busy_replies != 0 {
            daemon.refuse_busy_for(project, busy_replies);
        } else {
            daemon.delay(project);
        }
        daemon.notify_changed(project);
        // Wait for the daemon to receive the refresh's first get. A route that
        // races ahead could return the cache without observing the outage.
        tokio::time::timeout(Duration::from_secs(2), async {
            while daemon.gets(project) == 1 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the project refresh did not start");
        for request in [&delegated, &ordinary] {
            let retained = result(caller.call("route.select", request).await);
            assert_agent(&retained, "opencode2");
            assert_eq!(retained["project_settings"], "applied", "{project}");
        }
        let outage_gets = 1 + busy_replies.max(1);
        assert_eq!(daemon.gets(project), outage_gets, "{project}");
        assert!(!changes.has_changed().unwrap(), "outage in {project}");

        daemon.set(project, recovery_layer("claude-code"));
        daemon.changed(project).await;
        for request in [&delegated, &ordinary] {
            let restored = result(caller.call("route.select", request).await);
            assert_agent(&restored, "claude-code");
            assert_eq!(restored["project_settings"], "applied", "{project}");
        }
        assert_eq!(daemon.gets(project), outage_gets + 1, "{project}");
        assert!(
            changes.has_changed().unwrap(),
            "changed harness in {project} needs a wake even with the same provider list"
        );
        changes.borrow_and_update();

        let mut old_harness = delegated;
        old_harness["harness"] = json!("opencode2");
        let refused = caller.call("route.select", &old_harness).await;
        assert_eq!(refused.0, FrameType::Error, "{refused:?}");
        assert_eq!(refused.1["detail"]["reason"], "harness_unavailable");
    }
    assert_eq!(daemon.busy_refusals(), 3);
}

async fn recover_after_warm_project_miss(restored_harness: &str) -> bool {
    let harness = fixture_with_runners(&HARNESSES);
    let (daemon, changes) = project_daemon_with_wake(&harness).await;
    let project = "example-warm-miss";
    daemon.set(project, recovery_layer("opencode2"));
    let caller = harness
        .bind(reserved(fixture::CONSUMER), Some(project))
        .await;
    let delegated = settings_request(MASON, project);
    let ordinary = settings_request(NONDELEGATED, project);
    let initial = result(caller.call("route.select", &delegated).await);
    assert_agent(&initial, "opencode2");
    assert_eq!(initial["project_settings"], "applied");
    assert!(!changes.has_changed().unwrap(), "cold load");

    daemon.remove_project(project);
    daemon.changed(project).await;
    let retained = result(caller.call("route.select", &delegated).await);
    assert_agent(&retained, "opencode2");
    assert_eq!(retained["project_settings"], "applied");
    let miss = result(caller.call("route.select", &ordinary).await);
    assert_eq!(miss["runner"]["module"], "broca");
    assert_eq!(miss["project_settings"], "none");
    assert_eq!(daemon.gets(project), 2);

    daemon.delay(project);
    daemon.notify_changed(project);
    tokio::time::timeout(Duration::from_secs(2), async {
        while daemon.gets(project) == 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the project refresh did not start");
    let outage = result(caller.call("route.select", &ordinary).await);
    assert_eq!(outage["runner"]["module"], "broca");
    assert_eq!(outage["project_settings"], "unresolved");
    let mut needs_new_harness = delegated.clone();
    needs_new_harness["harness"] = json!("claude-code");
    let refused = caller.call("route.select", &needs_new_harness).await;
    assert_eq!(refused.0, FrameType::Error, "{refused:?}");
    assert_eq!(refused.1["detail"]["reason"], "harness_unavailable");
    assert_eq!(daemon.gets(project), 3);
    assert!(!changes.has_changed().unwrap(), "miss and timeout");

    daemon.set(project, recovery_layer(restored_harness));
    daemon.changed(project).await;
    for mut request in [delegated, ordinary] {
        request["harness"] = json!(restored_harness);
        let restored = result(caller.call("route.select", &request).await);
        assert_agent(&restored, restored_harness);
        assert_eq!(restored["project_settings"], "applied");
    }
    assert_eq!(daemon.gets(project), 4);
    changes.has_changed().unwrap()
}

#[tokio::test]
async fn settings_recovery_warm_miss_and_timeout_wakes_for_changed_harness() {
    assert!(
        recover_after_warm_project_miss("claude-code").await,
        "newly serviceable harness did not wake after the warm miss and timeout"
    );
}

#[tokio::test]
async fn settings_recovery_warm_miss_and_timeout_stays_quiet_for_unchanged_harness() {
    assert!(
        !recover_after_warm_project_miss("opencode2").await,
        "restoring the same harness should not wake callers"
    );
}

#[tokio::test]
async fn empty_project_child_preserves_user_runner_pin_and_exclusions() {
    let harness = fixture_with_runners(&HARNESSES);
    let parent = "prefrontal.sidekick";
    let child = "prefrontal.sidekick.explore";
    harness.edit_config(|config| {
        config["consumers"][parent]["runners"] = json!([agent("pi")]);
        config["consumers"][parent]["pin"] = json!({"model":MODEL});
        config["consumers"][parent]["service_tier"] = json!("fast");
        config["models"]["anthropic/model-b"]["not_for"] = json!([parent]);
    });
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"consumers":{child:{}}}));
    let route = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    let mut params = request(child);
    params.as_object_mut().unwrap().remove("pin");
    params["settings"] = json!({"project_id":ID});
    let answer = result(route.call("route.select", &params).await);
    assert_agent(&answer, "pi");
    assert_eq!(
        answer["route"],
        json!({"provider":"anthropic", "model":"model-a"})
    );
    assert!(
        answer["explanation"]
            .as_str()
            .unwrap()
            .contains("consumer's operator pin"),
        "{answer}"
    );
    assert_eq!(answer["project_settings"], "applied");
    let scoped = crate::managed_settings::project_view(&harness.config_path_for_test(), ID)
        .await
        .unwrap();
    let layers = crate::tier_settings::Layers::new(scoped.consumers.clone(), None);
    assert_eq!(
        layers.resolve(
            &harness.operator_config(),
            child,
            "anthropic",
            "model-a",
            None
        ),
        Some(crate::tier_settings::Tier::Fast.value())
    );
    params["pin"] = json!("anthropic/model-b");
    let refused = route.call("route.select", &params).await;
    assert_eq!(refused.1["detail"]["reason"], "excluded", "{refused:?}");
}

/// A project's settings can take seconds to arrive. New settings that are saved
/// meanwhile must not take over in the middle of the request.
#[tokio::test]
async fn a_request_keeps_its_settings_while_its_project_answers() {
    let harness = fixture_with_runners(&HARNESSES);
    harness.edit_config(|config| config["consumers"][MASON]["pin"] = json!({"model":MODEL}));
    let daemon = harness.project_daemon().await;
    daemon.no_overrides(ID);
    // Replies come only after a delay from here on.
    daemon.limit_project_gets(8);
    let caller = harness.bind(reserved(fixture::CONSUMER), Some(ID)).await;
    let mut params = request(MASON);
    params.as_object_mut().unwrap().remove("pin");
    let (reply, ()) = tokio::join!(caller.call("route.select", &params), async {
        while daemon.gets(ID) == 0 {
            tokio::task::yield_now().await;
        }
        harness.replace_settings(|config| {
            config["consumers"][MASON]["pin"] = json!({"model":"anthropic/model-b"});
        });
    });
    assert_eq!(
        result(reply)["route"],
        json!({"provider":"anthropic", "model":"model-a"}),
        "the request began under the pin to model-a"
    );
    assert_eq!(
        result(caller.call("route.select", &params).await)["route"],
        json!({"provider":"anthropic", "model":"model-b"}),
        "the next one runs under the new settings"
    );
}
