use super::*;
use crate::routing_v1::conformance_tests::{upgrade_harness, Route};
use crate::routing_v1::panels_tests::{in_memory_fact, in_memory_panel_harness};

const C: &str = "example-third";
const CONSUMER: &str = "example.audit";
const OWNER: &str = "prefrontal";
const PRINCIPAL: &str = "reserved:prefrontal";

fn fixture() -> Arc<Harness> {
    let harness = in_memory_panel_harness();
    let mut facts = vec![
        in_memory_fact(A, "top", None),
        in_memory_fact(B, "second", None),
        in_memory_fact(C, "third", None),
    ];
    for (fact, (score, family)) in
        facts
            .iter_mut()
            .zip([(2000.0, "claude"), (1700.0, "gpt"), (1400.0, "gemini")])
    {
        fact.scores.elo = score;
        fact.family = Some(family.into());
    }
    harness.install_facts(&facts);
    let runner = &fixture::catalog().runners[0].module;
    harness.publish_runner_serves(
        runner,
        &json!({"generation":"keyless", "entries":[
            {"provider":A,"models":["top"],"login":"none"},
            {"provider":B,"models":["second"],"login":"none"},
            {"provider":C,"models":["third"],"login":"none"}
        ]}),
    );
    harness.edit_config(|config| {
        config["consumers"][CONSUMER] = json!({"owner":OWNER});
        for provider in [A, B, C] {
            config["providers"][provider]["pin_only"] = json!(false);
        }
    });
    harness
}

fn panel_request(estimate: bool) -> Value {
    json!({"consumer":CONSUMER,"class":"audit","seed":"project-seating","estimate":estimate})
}

fn replace(id: &str, slot: u64) -> Value {
    json!({"replace":{"panel_id":id,"slot":slot}})
}

async fn panel(route: &Route, estimate: bool) -> Value {
    answer(
        route
            .call("route.select_panel", &panel_request(estimate))
            .await,
    )
}

fn seats(panel: &Value) -> Vec<&str> {
    panel["seats"]
        .as_array()
        .unwrap()
        .iter()
        .map(|seat| seat["answer"]["route"]["provider"].as_str().unwrap())
        .collect()
}

fn panel_row(harness: &Harness, id: &str) -> String {
    harness.store().v1_panel(id, PRINCIPAL).unwrap().unwrap()
}

fn counts(harness: &Harness) -> (i64, i64) {
    harness
        .store()
        .with_writer_for_test(|conn| {
            let decisions =
                conn.query_row("SELECT count(*) FROM model_route_decisions", [], |row| {
                    row.get(0)
                })?;
            let panels = conn.query_row("SELECT count(*) FROM routing_v1_panel", [], |row| {
                row.get(0)
            })?;
            Ok((decisions, panels))
        })
        .unwrap()
}

#[tokio::test]
async fn stamped_panels_wait_before_seating_when_view_is_missing_or_overlap_leaves_a_hole() {
    let harness = fixture();
    let daemon = harness.project_daemon().await;
    let route = harness.bind(reserved(OWNER), Some(ID)).await;
    let cold = harness.bind(reserved(OWNER), Some("cold-project")).await;
    daemon.refuse("cold-project");
    let before = counts(&harness);
    for estimate in [true, false] {
        assert_waiting(
            &cold
                .call("route.select_panel", &panel_request(estimate))
                .await,
        );
    }
    assert_eq!(counts(&harness), before);

    daemon.set(ID, json!({"delegated_providers":[B]}));
    let stored = panel(&route, false).await;
    assert_eq!(seats(&stored), [B]);
    let id = stored["panel_id"].as_str().unwrap();
    let row = panel_row(&harness, id);
    let before = counts(&harness);
    daemon.deliver(ID, overlap(ID, json!([A, B]), json!([B, C])));
    daemon.refuse_reports(Some("config_busy"));
    daemon.changed(ID).await;
    for estimate in [true, false] {
        assert_waiting(
            &route
                .call("route.select_panel", &panel_request(estimate))
                .await,
        );
    }
    assert_waiting(&route.call("route.select_panel", &replace(id, 1)).await);
    assert_eq!(counts(&harness), before);
    assert_eq!(panel_row(&harness, id), row);

    daemon.set(ID, json!({"delegated_providers":[B,C]}));
    daemon.changed(ID).await;
    assert_eq!(seats(&panel(&route, true).await), [B, C]);
    assert_eq!(
        answer(route.call("route.select_panel", &replace(id, 1)).await)["seat"]["answer"]["route"]
            ["provider"],
        C
    );
}

#[tokio::test]
async fn stamped_panels_use_exact_provider_ids_without_lowering_the_panel_floor() {
    let harness = fixture();
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[B]}));
    let route = harness.bind(reserved(OWNER), Some(ID)).await;
    let mut select = request(CONSUMER);
    select["pin"] = json!("example-cloud/top");
    assert_eq!(
        answer(route.call("route.select", &select).await)["route"]["provider"],
        A
    );
    assert_eq!(seats(&panel(&route, true).await), [B]);
    let stored = panel(&route, false).await;
    assert_eq!(seats(&stored), [B]);
    let denied = stored["shortfall"]["detail"]["causes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|cause| cause["model"] == "example-cloud/top")
        .unwrap();
    assert_eq!(denied["reason"], "project_settings");
    assert_eq!(
        denied["detail"]["detail"]["causes"][0]["values"]["provider"]["id"],
        A
    );
    assert!(denied.get("reset_at_ms").is_none());
    assert_eq!(daemon.gets(ID), 1);

    harness.replace_settings(|config| config["panels"]["audit"]["floor"] = json!(99));
    let floor = panel(&route, true).await;
    assert!(seats(&floor).is_empty(), "{floor}");
    daemon.set(ID, json!({"delegated_providers":[]}));
    daemon.changed(ID).await;
    assert!(seats(&panel(&route, false).await).is_empty());

    daemon.set(ID, json!({"delegated_providers":true}));
    daemon.changed(ID).await;
    let unusable = panel(&route, false).await;
    assert!(seats(&unusable).is_empty());
    let replaced = answer(
        route
            .call(
                "route.select_panel",
                &replace(stored["panel_id"].as_str().unwrap(), 1),
            )
            .await,
    );
    assert_eq!(replaced["cause"], "no_candidate");
    for detail in [&unusable["shortfall"]["detail"], &replaced["detail"]] {
        assert!(detail["message"]
            .as_str()
            .unwrap()
            .contains("delegated_providers"));
        let causes = detail["causes"].as_array().unwrap();
        assert!(!causes.is_empty());
        for cause in causes {
            assert_eq!(cause["reason"], "project_settings", "{cause}");
            assert_eq!(
                cause["detail"]["detail"]["causes"][0]["code"], "project_provider_rule_unusable",
                "{cause}"
            );
        }
    }
}

#[tokio::test]
async fn replacement_checks_new_and_legacy_project_bindings_after_reload() {
    let harness = fixture();
    let daemon = harness.project_daemon().await;
    let stamped = harness.bind(reserved(OWNER), Some(ID)).await;
    let unscoped = harness.bind(reserved(OWNER), None).await;
    let other = harness.bind(reserved(OWNER), Some("other-project")).await;
    daemon.set(ID, json!({"delegated_providers":[A]}));
    daemon.set("other-project", json!({"delegated_providers":[B]}));
    let recorded = panel(&stamped, false).await;
    let ordinary = panel(&unscoped, false).await;
    let other_panel = panel(&other, false).await;
    let id = recorded["panel_id"].as_str().unwrap();
    let ordinary_id = ordinary["panel_id"].as_str().unwrap();
    assert_eq!(seats(&recorded), [A]);
    assert_eq!(seats(&ordinary), [A, B]);
    assert_eq!(seats(&other_panel), [B]);

    let mut legacy: Value = serde_json::from_str(&panel_row(&harness, id)).unwrap();
    legacy.as_object_mut().unwrap().remove("binding").unwrap();
    let legacy_id = "legacy-stamped-panel";
    harness
        .store()
        .v1_create_panel(
            legacy_id,
            PRINCIPAL,
            &legacy.to_string(),
            super::super::super::now_ms() as i64,
        )
        .unwrap();
    let mut mixed = legacy.clone();
    mixed["answer"]["seats"]
        .as_array_mut()
        .unwrap()
        .push(other_panel["seats"][0].clone());
    mixed["answer"]["seats"][1]["slot"] = json!(1);
    let mixed_id = "legacy-mixed-panel";
    harness
        .store()
        .v1_create_panel(
            mixed_id,
            PRINCIPAL,
            &mixed.to_string(),
            super::super::super::now_ms() as i64,
        )
        .unwrap();
    let mut unproved = legacy.clone();
    unproved["answer"]["seats"][0]["answer"]["decision_id"] =
        json!(striatum_store::new_decision_id());
    let unproved_id = "legacy-unproved-panel";
    harness
        .store()
        .v1_create_panel(
            unproved_id,
            PRINCIPAL,
            &unproved.to_string(),
            super::super::super::now_ms() as i64,
        )
        .unwrap();

    drop((stamped, unscoped, other, daemon));
    let harness = upgrade_harness(harness);
    harness.edit_config(|_| {});
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[C]}));
    daemon.set("other-project", json!({"delegated_providers":[B]}));
    let stamped = harness.bind(reserved(OWNER), Some(ID)).await;
    let ordinary = harness.bind(reserved(OWNER), None).await;
    let other = harness.bind(reserved(OWNER), Some("other-project")).await;
    let before = counts(&harness);
    for (panel_id, caller) in [
        (id, &ordinary),
        (id, &other),
        (ordinary_id, &stamped),
        (legacy_id, &ordinary),
        (legacy_id, &other),
        (mixed_id, &stamped),
        (mixed_id, &ordinary),
    ] {
        let row = panel_row(&harness, panel_id);
        let reply = caller
            .call("route.select_panel", &replace(panel_id, 1))
            .await;
        assert_eq!(reply.0, FrameType::Error, "{reply:?}");
        assert_eq!(reply.1["code"], "unknown_decision", "{reply:?}");
        assert_eq!(panel_row(&harness, panel_id), row);
    }
    assert_eq!(counts(&harness), before);
    assert_eq!(daemon.gets(ID), 0);

    for (panel_id, caller, provider) in [
        (id, &stamped, C),
        (ordinary_id, &ordinary, C),
        (legacy_id, &stamped, C),
        (unproved_id, &other, B),
    ] {
        let replacement = answer(
            caller
                .call("route.select_panel", &replace(panel_id, 1))
                .await,
        );
        assert_eq!(
            replacement["seat"]["answer"]["route"]["provider"], provider,
            "{replacement}"
        );
    }
}
