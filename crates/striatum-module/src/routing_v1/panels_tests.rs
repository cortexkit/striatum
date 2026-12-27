use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use cortexkit_role_routing::{budget, panel::*};
use cortexkit_role_routing_conformance::fixture;
use serde_json::{json, Value};
use striatum_core::RouteStateStore;
use subc_protocol::FrameType;

use super::conformance_tests::{
    install_catalog, install_head_snapshot, install_panel_families, reserved, upgrade_harness,
    Harness, Route,
};

#[path = "panels_tests/tests.rs"]
mod shortfall_diagnostics;

pub(super) fn in_memory_fact(
    provider: &str,
    model: &str,
    variant: Option<&str>,
) -> striatum_core::ModelFact {
    let mut template = fixture::catalog().models.remove(0);
    template.provider = provider.into();
    template.model = model.into();
    template.tool_calls = true;
    let mut fact = super::conformance_tests::catalog_fact(&template, 0);
    fact.variant = variant.map(str::to_owned);
    fact.family = Some(model.into());
    fact.context_window = Some(200_000.0);
    fact.max_output_tokens = Some(32_000);
    fact
}

pub(super) fn in_memory_panel_harness() -> Arc<Harness> {
    let h = Harness::new("in-memory-panel");
    let mut catalog = fixture::catalog();
    catalog.models.clear();
    catalog.accounts.clear();
    catalog.runners.truncate(1);
    let runner = &mut catalog.runners[0];
    runner.route_keys.clear();
    runner.harnesses = None;
    runner.default_harness = None;
    runner.starts_sessions = true;
    install_catalog(&h, &catalog);
    super::conformance_tests::publish_runner_serves(
        &mut h.credentials().lock().unwrap(),
        &catalog.runners[0].module,
        &json!({"generation":"in-memory-panel","entries":[
            {"provider":"p","models":["team", "team/small", "team:small"],"login":"none"}
        ]}),
    );
    h.edit_config(|c| {
        c["panels"]["audit"] = json!({"top_k":2,"by":"iq","extra":0,"floor":0});
        c["consumers"][fixture::SUMMARY] = json!({"owner":"prefrontal"});
        c["providers"]["p"]["pin_only"] = json!(false);
    });
    h
}

pub(super) fn mixed_login_panel_harness() -> Arc<Harness> {
    let h = Harness::new("mixed-login-panel");
    let mut catalog = fixture::catalog();
    let mut base = catalog.models[0].clone();
    base.provider = "p".into();
    base.model = "team".into();
    base.priced_per_token = true;
    let mut path = base.clone();
    path.model = "team/small".into();
    catalog.models = vec![base, path];
    catalog.accounts.truncate(1);
    let key = &mut catalog.accounts[0];
    key.provider = "p".into();
    key.account_id = "panel-account".into();
    key.credential_id = "panel-key".into();
    key.method = "apikey".into();
    key.serves = vec!["p".into()];
    catalog.runners.truncate(2);
    for (runner, (module, route)) in catalog
        .runners
        .iter_mut()
        .zip([("panel-keyed", "p/team"), ("panel-keyless", "p/team/small")])
    {
        runner.module = module.into();
        runner.route_keys = vec![route.into()];
        runner.harnesses = None;
        runner.default_harness = None;
        runner.starts_sessions = true;
    }
    install_catalog(&h, &catalog);
    let credentials = h.credentials();
    credentials
        .lock()
        .unwrap()
        .runner_declarations
        .get_mut("panel-keyed")
        .unwrap()
        .follows_account_choice = true;
    h.publish_runner_serves(
        "panel-keyless",
        &json!({"generation":"keyless-panel","entries":[
            {"provider":"p","models":["team/small"],"login":"none"}
        ]}),
    );
    h.edit_config(|c| {
        c["panels"]["audit"] = json!({"top_k":1,"by":"iq","extra":0,"floor":0});
        c["consumers"][fixture::SUMMARY] = json!({"owner":"prefrontal"});
        c["providers"]["p"]["pin_only"] = json!(false);
    });
    h
}

async fn configured() -> (Arc<Harness>, Route, Value) {
    let h = Harness::new("public-panels");
    let mut catalog = fixture::catalog();
    let original = catalog.models[0].clone();
    catalog.models = ["claude", "gpt", "gemini", "grok", "qwen"]
        .iter()
        .enumerate()
        .map(|(i, family)| {
            let mut model = original.clone();
            model.model = format!("panel-{i}");
            model.family = Some((*family).into());
            model.iq = 90;
            model.context_window = 200_000;
            model.max_output_tokens = 32_000;
            model
        })
        .collect();
    let routes: Vec<_> = catalog.models.iter().map(|m| m.route_key()).collect();
    for runner in &mut catalog.runners {
        runner.route_keys = routes.clone();
    }
    install_catalog(&h, &catalog);
    install_panel_families(&h, &catalog);
    h.edit_config(|c| {
        c["panels"]["audit"] = json!({"top_k":2,"by":"iq","extra":0,"floor":0});
        c["consumers"][fixture::SUMMARY] = json!({"owner":"prefrontal"});
    });
    let route = h.bind(reserved("prefrontal"), None).await;
    let request = json!({"class":"audit","consumer":fixture::SUMMARY,"available_routes":routes,"temperatures":[0.2,0.9],"seed":"fixed"});
    (h, route, request)
}

async fn panel(route: &Route, request: &Value) -> SelectPanelAnswer {
    let reply = route.call("route.select_panel", request).await;
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    let answer = serde_json::from_value(reply.1["result"].clone()).unwrap();
    let request =
        parse_select_panel_request_serving(request, super::describe::CAPABILITIES).unwrap();
    check_panel_answer(&request, &answer).unwrap();
    answer
}

/// It takes a while to work out which models each runner can serve with the
/// logins of this computer. Requests do it from a snapshot of the logins, so that
/// nobody waits for their lock meanwhile.
#[tokio::test]
async fn the_logins_stay_free_while_a_request_works_out_the_runners_reach() {
    use crate::test_thread_state::{LifecycleProbe, LIFECYCLE_PROBE};
    let (harness, route, panel) = configured().await;
    install_head_snapshot(&harness);
    let select = json!({"consumer":fixture::SUMMARY, "requirements":{"iq":30}});
    let picker = json!({"runner_module":fixture::RUNNER_ONE});
    for (method, params) in [
        ("route.select", select),
        ("route.select_panel", panel),
        ("route.head_choices", picker),
        ("role.describe", json!({})),
    ] {
        let probe = Arc::new(LifecycleProbe {
            reach_logins: Some(harness.credentials()),
            ..Default::default()
        });
        LIFECYCLE_PROBE.with(|slot| slot.replace(Some(probe.clone())));
        let reply = route.call(method, &params).await;
        assert_eq!(reply.0, FrameType::Response, "{method}: {}", reply.1);
        let free = probe.reach_lock_free.lock().unwrap();
        assert!(!free.is_empty(), "{method} works out the reach");
        assert!(free.iter().all(|free| *free), "{method}: {free:?}");
    }
}

#[tokio::test]
async fn panel_ranks_only_models_reached_by_the_consumer_runners() {
    let h = Harness::new("panel-consumer-runners");
    let mut catalog = fixture::catalog();
    let original = catalog.models[0].clone();
    catalog.models = [("strong", "claude", 100), ("allowed", "gpt", 80)]
        .map(|(model, family, iq)| {
            let mut fact = original.clone();
            fact.model = model.into();
            fact.family = Some(family.into());
            fact.iq = iq;
            fact
        })
        .into();
    let [strong, allowed] = [0, 1].map(|i| catalog.models[i].route_key());
    catalog.runners[0].route_keys = vec![strong.clone()];
    catalog.runners[1].route_keys = vec![allowed.clone()];
    let runner = catalog.runners[1].module.clone();
    install_catalog(&h, &catalog);
    install_panel_families(&h, &catalog);
    h.edit_config(|c| {
        c["panels"]["audit"] = json!({"top_k":1,"by":"iq","extra":0,"floor":100});
        c["consumers"][fixture::SUMMARY] =
            json!({"owner":"prefrontal","runners":[{"module":runner,"routes":[allowed]}]});
    });
    let route = h.bind(reserved("prefrontal"), None).await;
    let answer = panel(
        &route,
        &json!({"class":"audit","consumer":fixture::SUMMARY,
        "available_routes":[strong, allowed]}),
    )
    .await;
    assert_eq!(answer.seats.len(), 1, "{answer:?}");
    assert_eq!(answer.seats[0].answer.route.route_key(), allowed);
    assert_eq!(answer.seats[0].answer.runner.module, runner);
}

#[tokio::test]
async fn decommissioned_panel_candidate_is_not_seated_or_named_in_shortfall() {
    let (harness, route, mut request) = configured().await;
    harness.edit_config(|config| {
        config["panels"]["audit"] = json!({"top_k":5,"by":"iq","extra":0,"floor":0})
    });
    request.as_object_mut().unwrap().remove("temperatures");
    assert_eq!(panel(&route, &request).await.seats.len(), 5);
    let snapshot = crate::fusiform_catalog::decode_catalog_get(&serde_json::to_vec(&json!({
        "catalog_version":93,"resolved_at_ms":123,"models":{
            "example-provider/panel-0":{"existence":"present","quality.decommissioned":true,"capability.tool_call":true}
        }
    })).unwrap()).unwrap();
    crate::fusiform_catalog::apply_mapped_catalog(
        &harness.store(),
        &snapshot,
        None,
        Some("example-provider"),
    )
    .unwrap();
    let answer = panel(&route, &request).await;
    assert_eq!(answer.seats.len(), 4, "{answer:?}");
    assert!(answer
        .seats
        .iter()
        .all(|seat| seat.answer.route.model != "panel-0"));
    let shortfall = serde_json::to_value(answer.shortfall.expect("missing fifth family")).unwrap();
    assert!(!shortfall.to_string().contains("panel-0"), "{shortfall}");
}

#[tokio::test]
async fn catalog_retirement_excludes_overridden_panel_candidate() {
    let (harness, route, mut request) = configured().await;
    harness.edit_config(|config| {
        config["panels"]["audit"] = json!({"top_k":5,"by":"iq","extra":0,"floor":0});
    });
    request.as_object_mut().unwrap().remove("temperatures");
    // The fixture installs stored overrides for all five panel routes.
    let apply = |version, existence| {
        let snapshot = crate::fusiform_catalog::decode_catalog_get(
            &serde_json::to_vec(&json!({
                "catalog_version":version, "resolved_at_ms":version,
                "models":{"example-provider/panel-0":{
                    "existence":existence, "model.lineage":"claude", "capability.tool_call":true,
                    "limit.context":200000, "limit.output":32000
                }}
            }))
            .unwrap(),
        )
        .unwrap();
        crate::fusiform_catalog::apply_mapped_catalog(
            harness.store(),
            &snapshot,
            Some(&harness.credentials()),
            Some("example-provider"),
        )
        .unwrap();
    };
    apply(91, "present");
    assert!(panel(&route, &request)
        .await
        .seats
        .iter()
        .any(|seat| seat.answer.route.model == "panel-0"));

    apply(92, "absent");

    let answer = panel(&route, &request).await;
    assert_eq!(answer.seats.len(), 4, "{answer:?}");
    assert!(answer
        .seats
        .iter()
        .all(|seat| seat.answer.route.model != "panel-0"));
}

#[tokio::test]
async fn new_panel_inserts_final_state_without_update() {
    let (h, route, request) = configured().await;
    let connection = rusqlite::Connection::open(h.store_path()).unwrap();
    connection
        .execute_batch(
            "CREATE TABLE panel_writes(kind TEXT NOT NULL);
         CREATE TRIGGER panel_insert AFTER INSERT ON routing_v1_panel BEGIN
           INSERT INTO panel_writes VALUES ('insert'); END;
         CREATE TRIGGER panel_update AFTER UPDATE ON routing_v1_panel BEGIN
           INSERT INTO panel_writes VALUES ('update'); END;",
        )
        .unwrap();
    let answer = panel(&route, &request).await;
    let writes: Vec<String> = connection
        .prepare("SELECT kind FROM panel_writes ORDER BY rowid")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(writes, ["insert"]);
    let retained: Value = serde_json::from_str(
        &h.store()
            .v1_panel(&answer.panel_id, "reserved:prefrontal")
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(retained["answer"], serde_json::to_value(&answer).unwrap());
}

#[tokio::test]
async fn same_panel_replacements_serialize_and_consume_each_others_history() {
    let (h, route, body) = configured().await;
    let answer = panel(&route, &body).await;
    let lock = super::panels::replacement_lock(&answer.panel_id).unwrap();
    let guard = lock.lock().await;
    let request = PanelReplacementRequest::new(&answer.panel_id, 0);
    let params = serde_json::to_value(&request).unwrap();
    let calls = async {
        tokio::join!(
            route.call("route.select_panel", &params),
            route.call("route.select_panel", &params)
        )
    };
    tokio::pin!(calls);
    // Both handlers must reach the same held lock before either can read the
    // standing seats. Their strong references keep the weak registry entry live.
    tokio::select! {
        biased;
        _ = &mut calls => panic!("replacements completed while their panel lock was held"),
        result = tokio::time::timeout(Duration::from_secs(5), async {
            while Arc::strong_count(&lock) < 3 { tokio::task::yield_now().await; }
        }) => result.expect("both replacements should queue on their panel lock"),
    }
    drop(guard);
    let (first, second) = tokio::time::timeout(Duration::from_secs(5), calls)
        .await
        .unwrap();
    let mut replacements: Vec<PanelReplacement> = [first, second]
        .into_iter()
        .map(|reply| {
            assert_eq!(reply.0, FrameType::Response, "{reply:?}");
            serde_json::from_value(reply.1["result"].clone()).unwrap()
        })
        .collect();
    let first_seat = replacements[0].seat.as_ref().unwrap();
    let second_seat = replacements[1].seat.as_ref().unwrap();
    assert_ne!(
        first_seat.answer.route.route_key(),
        second_seat.answer.route.route_key()
    );
    assert_ne!(
        first_seat.answer.decision_id,
        second_seat.answer.decision_id
    );
    let retained: Value = serde_json::from_str(
        &h.store()
            .v1_panel(&answer.panel_id, "reserved:prefrontal")
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let standing = retained["answer"]["seats"][0]["answer"]["decision_id"]
        .as_str()
        .unwrap();
    // Handler scheduling may choose either request first; the final standing
    // decision identifies the replacement that must validate against new history.
    replacements.sort_by_key(|replacement| {
        replacement.seat.as_ref().unwrap().answer.decision_id == standing
    });
    let mut state = PanelState::new(
        parse_select_panel_request_serving(&body, super::describe::CAPABILITIES).unwrap(),
        answer,
    );
    for replacement in replacements {
        check_panel_replacement(&state, &request, &replacement).unwrap();
        assert!(retained["history"]
            .as_array()
            .unwrap()
            .contains(&json!(replacement
                .seat
                .as_ref()
                .unwrap()
                .answer
                .route
                .route_key())));
        state.apply(&replacement);
    }
}

#[tokio::test]
async fn unrelated_panel_replacement_and_creation_do_not_wait_for_a_held_panel_lock() {
    let (_h, route, request) = configured().await;
    let a = panel(&route, &request).await;
    let b = panel(&route, &request).await;
    let lock = super::panels::replacement_lock(&b.panel_id).unwrap();
    let _guard = lock.lock().await;
    let reply = tokio::time::timeout(
        Duration::from_secs(5),
        route.call(
            "route.select_panel",
            &json!({"replace":{"panel_id":a.panel_id,"slot":0}}),
        ),
    )
    .await
    .expect("panel A must not wait for panel B");
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    let replacement: PanelReplacement = serde_json::from_value(reply.1["result"].clone()).unwrap();
    assert!(replacement.seat.is_some());
    tokio::time::timeout(Duration::from_secs(5), panel(&route, &request))
        .await
        .expect("creation must not wait for a replacement lock");
}

#[tokio::test]
async fn panel_seats_are_independent_retained_decisions_and_replace_without_cycles_after_restart() {
    let (h, route, request) = configured().await;
    let answer = panel(&route, &request).await;
    assert_eq!(answer.seats.len(), 2);
    let ids: Vec<_> = answer
        .seats
        .iter()
        .map(|s| s.answer.decision_id.clone())
        .collect();
    assert_ne!(ids[0], ids[1]);
    let quote = route
        .call("route.budget_quote", &json!({"decisions":ids}))
        .await;
    assert_eq!(quote.0, FrameType::Response, "{quote:?}");
    let expected = budget::quote(
        &answer
            .seats
            .iter()
            .map(|s| budget::BudgetSeat::from_select_answer(&s.answer))
            .collect::<Vec<_>>(),
        None,
    )
    .unwrap();
    assert_eq!(quote.1["result"], serde_json::to_value(expected).unwrap());
    for seat in &answer.seats {
        assert_eq!(
            route
                .call(
                    "route.explain",
                    &json!({"decision_id":seat.answer.decision_id})
                )
                .await
                .1["result"]["runner"],
            serde_json::to_value(&seat.answer.runner).unwrap()
        );
        assert_eq!(
            route
                .call(
                    "route.report",
                    &json!({"decision_id":seat.answer.decision_id,"outcome":"cancelled"})
                )
                .await
                .0,
            FrameType::Response
        );
    }
    let foreign = h.bind(reserved("foreign"), None).await;
    assert_eq!(
        foreign
            .call(
                "route.select_panel",
                &json!({"replace":{"panel_id":answer.panel_id,"slot":0}})
            )
            .await
            .1["code"],
        "unknown_decision"
    );
    drop(foreign);
    drop(route);
    let h = upgrade_harness(h);
    let route = h.bind(reserved("prefrontal"), None).await;
    let parsed =
        parse_select_panel_request_serving(&request, super::describe::CAPABILITIES).unwrap();
    let mut state = PanelState::new(parsed, answer.clone());
    let mut seen: BTreeSet<_> = ids.into_iter().collect();
    for _ in 0..3 {
        let request = PanelReplacementRequest::new(&answer.panel_id, 0);
        let reply = route
            .call(
                "route.select_panel",
                &serde_json::to_value(&request).unwrap(),
            )
            .await;
        assert_eq!(reply.0, FrameType::Response, "{reply:?}");
        let replacement: PanelReplacement =
            serde_json::from_value(reply.1["result"].clone()).unwrap();
        check_panel_replacement(&state, &request, &replacement).unwrap();
        assert!(seen.insert(
            replacement
                .seat
                .as_ref()
                .unwrap()
                .answer
                .decision_id
                .clone()
        ));
        state.apply(&replacement);
    }
    let before = state.clone();
    let request = PanelReplacementRequest::new(&answer.panel_id, 0);
    let reply = route
        .call(
            "route.select_panel",
            &serde_json::to_value(&request).unwrap(),
        )
        .await;
    let replacement: PanelReplacement = serde_json::from_value(reply.1["result"].clone()).unwrap();
    assert_eq!(replacement.cause, Some(ReplacementCause::NoCandidate));
    check_panel_replacement(&state, &request, &replacement).unwrap();
    state.apply(&replacement);
    assert_eq!(state, before);
    let invalid = route
        .call(
            "route.select_panel",
            &json!({"replace":{"panel_id":answer.panel_id,"slot":answer.policy.size}}),
        )
        .await;
    assert_eq!(invalid.1["code"], "invalid_request");
    assert_eq!(invalid.1["detail"]["field"], "replace.slot");
    h.store()
        .delete_decisions_older_than(i64::MAX, 100_000)
        .unwrap();
    assert_eq!(
        route
            .call(
                "route.select_panel",
                &serde_json::to_value(request).unwrap()
            )
            .await
            .1["code"],
        "unknown_decision"
    );
}

#[tokio::test]
async fn panel_replacement_package_cause_preserves_the_standing_seat() {
    let (h, route, mut request) = configured().await;
    request["package_tokens"] = json!(70_000);
    let answer = panel(&route, &request).await;
    let previous = &answer.seats[0];
    for fact in h
        .store()
        .get_facts()
        .unwrap()
        .into_iter()
        .filter(|f| f.model_id.starts_with("panel-"))
    {
        if answer
            .seats
            .iter()
            .any(|s| s.answer.route.model == fact.model_id)
        {
            continue;
        }
        let mut fact = fact;
        fact.context_window = Some(50_000.0);
        h.store()
            .upsert_fact(
                &fact,
                striatum_core::route_state_store::FactSource::Override,
            )
            .unwrap();
    }
    let request = PanelReplacementRequest::new(&answer.panel_id, previous.slot);
    let standing = h
        .store()
        .v1_panel(&answer.panel_id, "reserved:prefrontal")
        .unwrap();
    let reply = route
        .call(
            "route.select_panel",
            &serde_json::to_value(&request).unwrap(),
        )
        .await;
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    let replacement: PanelReplacement = serde_json::from_value(reply.1["result"].clone()).unwrap();
    assert_eq!(replacement.cause, Some(ReplacementCause::PackageUnmeetable));
    let detail: PanelShortfallDetail =
        serde_json::from_value(replacement.detail.clone().unwrap()).unwrap();
    assert_eq!(detail.package_tokens, Some(70_000));
    let package = detail
        .causes
        .iter()
        .find(|cause| cause.reason == "package_too_large")
        .unwrap();
    assert_eq!(
        package.typed_detail().unwrap().unwrap().budget_tokens,
        1_000
    );
    assert_eq!(
        h.store()
            .v1_panel(&answer.panel_id, "reserved:prefrontal")
            .unwrap(),
        standing
    );
    let state = PanelState::new(
        parse_select_panel_request_serving(
            &serde_json::to_value(SelectPanelRequest::new(PanelClass::Audit, fixture::SUMMARY))
                .unwrap(),
            super::describe::CAPABILITIES,
        )
        .unwrap(),
        answer,
    );
    check_panel_replacement(&state, &request, &replacement).unwrap();
}

#[tokio::test]
async fn panel_refuses_non_panel_members_and_invalid_boundaries() {
    let (_h, route, request) = configured().await;
    for member in [
        "pin",
        "pin_slot",
        "pin_fallback",
        "prefer",
        "prefer_prompt_cache",
        "affinity",
        "exclude_providers",
        "concurrency_slots",
        "detail",
        "hold_ok",
        "hold_wait_max_s",
    ] {
        let mut body = request.clone();
        body[member] = json!(true);
        let reply = route.call("route.select_panel", &body).await;
        assert_eq!(reply.1["code"], "invalid_request", "{reply:?}");
        assert_eq!(reply.1["detail"]["field"], member, "{reply:?}");
    }
    for (key, value) in [
        ("temperatures", json!([2.1])),
        ("temperatures", json!(vec![0; 9])),
        ("seed", json!("x".repeat(257))),
        ("class", json!("unknown")),
    ] {
        let mut body = request.clone();
        body[key] = value;
        let reply = route.call("route.select_panel", &body).await;
        assert_eq!(reply.1["code"], "invalid_request", "{reply:?}");
        assert_eq!(reply.1["detail"]["field"], key, "{reply:?}");
    }
}

#[tokio::test]
async fn panel_constraints_filter_vision_context_and_excluded_routes() {
    let (h, route, mut request) = configured().await;
    for mut fact in h
        .store()
        .get_facts()
        .unwrap()
        .into_iter()
        .filter(|f| f.model_id.starts_with("panel-"))
    {
        fact.supports_vision = Some(fact.model_id != "panel-0");
        if fact.model_id == "panel-1" {
            fact.context_window = Some(1000.0);
        }
        h.store()
            .upsert_fact(
                &fact,
                striatum_core::route_state_store::FactSource::Override,
            )
            .unwrap();
    }
    let provider = request["available_routes"][0]
        .as_str()
        .unwrap()
        .split_once('/')
        .unwrap()
        .0
        .to_owned();
    request["requirements"] = json!({"context_window":100_000,"modalities":["image"]});
    request["exclude"] = json!([format!("{provider}/panel-2")]);
    let answer = panel(&route, &request).await;
    assert_eq!(answer.seats.len(), 2);
    assert!(answer
        .seats
        .iter()
        .all(|seat| ["panel-3", "panel-4"].contains(&seat.answer.route.model.as_str())));
}

#[tokio::test]
async fn a_model_kept_from_panels_is_never_seated() {
    let (h, route, mut request) = configured().await;
    request.as_object_mut().unwrap().remove("temperatures");
    let kept_out = request["available_routes"][0].as_str().unwrap().to_owned();
    assert!(serde_json::to_string(&panel(&route, &request).await)
        .unwrap()
        .contains("panel-0"));
    h.edit_config(|config| {
        config["panels"]["audit"] = json!({"top_k":5,"by":"iq","extra":0,"floor":0});
        config["models"][&kept_out] = json!({"not_for":["prefrontal.athena"]});
    });
    let answer = panel(&route, &request).await;
    assert_eq!(answer.seats.len(), 4, "{answer:?}");
    let shown = serde_json::to_string(&answer.seats).unwrap();
    assert!(!shown.contains("panel-0"), "{shown}");
}

#[tokio::test]
async fn panel_package_ceiling_matches_budget_quote_for_placeholder_output() {
    for (output, expected_ceiling) in [(16_000, 16_768), (65_536, 8_768)] {
        let (h, route, mut request) = configured().await;
        h.edit_config(|c| {
            c["panels"]["audit"] = json!({"top_k":1,"by":"iq","extra":0,"floor":0});
        });
        let only_route = request["available_routes"][0].clone();
        request["available_routes"] = json!([only_route]);
        request.as_object_mut().unwrap().remove("temperatures");
        let mut fact = h
            .store()
            .get_facts()
            .unwrap()
            .into_iter()
            .find(|f| f.model_id == "panel-0")
            .unwrap();
        fact.context_window = Some(65_536.0);
        fact.max_output_tokens = Some(output);
        h.store()
            .upsert_fact(
                &fact,
                striatum_core::route_state_store::FactSource::Override,
            )
            .unwrap();

        request["package_tokens"] = json!(expected_ceiling);
        let answer = panel(&route, &request).await;
        assert_eq!(answer.seats.len(), 1, "output {output}: {answer:?}");
        let seat = &answer.seats[0].answer;
        assert_eq!(seat.context_window, 65_536);
        let expected_output = if output == 65_536 { 32_000 } else { 16_000 };
        assert_eq!(seat.max_output_tokens, expected_output);
        let limits = seat.limits.as_ref().unwrap();
        let expected_source = if output == 65_536 {
            "fallback"
        } else {
            "catalog"
        };
        assert_eq!(
            limits.source.output_tokens.as_ref().unwrap().from.as_str(),
            expected_source
        );
        let quote = budget::quote(&[budget::BudgetSeat::from_select_answer(seat)], None).unwrap();
        assert_eq!(quote.package.tokens, expected_ceiling);

        request["package_tokens"] = json!(expected_ceiling + 1);
        let answer = panel(&route, &request).await;
        assert!(answer.seats.is_empty(), "output {output}: {answer:?}");
        let shortfall = answer.shortfall.unwrap();
        assert_eq!(shortfall.code, ShortfallCode::PackageUnmeetable);
        let detail = shortfall.typed_detail().unwrap().unwrap();
        let cause = detail
            .causes
            .iter()
            .find(|cause| cause.model == only_route.as_str().unwrap())
            .unwrap();
        assert_eq!(
            cause.typed_detail().unwrap().unwrap().budget_tokens,
            quote.package.tokens
        );
    }
}

#[tokio::test]
async fn panel_athena_and_spec_match_frozen_seats_variants_and_budgets() {
    let frozen: Value =
        serde_json::from_str(include_str!("../../fixtures/replay/panels.golden.json")).unwrap();
    let _clock = crate::InjectedClock::set(frozen["clock_ms"].as_u64().unwrap());
    let _inputs =
        striatum_store::replay::Inputs::new(frozen["clock_ms"].as_i64().unwrap()).install();
    let h = Harness::new("public-panel-goldens");
    let facts: Vec<striatum_core::ModelFact> =
        serde_json::from_value(frozen["catalog"].clone()).unwrap();
    let mut catalog = fixture::catalog();
    let original = catalog.models[0].clone();
    catalog.models = facts
        .iter()
        .map(|fact| {
            let mut model = original.clone();
            model.provider = fact.provider_id.clone();
            model.model = fact.model_id.clone();
            model.family = fact.family.clone();
            model
        })
        .collect();
    catalog.runners.truncate(1);
    catalog.runners[0].module = "broca".into();
    catalog.runners[0].route_keys = catalog.models.iter().map(|m| m.route_key()).collect();
    install_catalog(&h, &catalog);
    h.install_facts(&facts);
    for fact in &facts {
        let route = format!("{}/{}", fact.provider_id, fact.model_id);
        let policy = frozen["policy"]["model_routing"]["variants"]["athena"][&route].as_str();
        let default = fact
            .prompt_defaults
            .as_ref()
            .and_then(|d| d.variant.as_deref());
        if let Some(variant) = policy.or(default) {
            super::efforts::seed_for_test(
                h.store_path(),
                &route,
                super::efforts::test_graded(variant, &[variant]),
            );
        }
    }
    h.edit_config(|c| {
        c["demand_exponent"] = json!(1.0);
        c["consumers"]["athena"] = json!({"owner":"prefrontal"});
    });
    let route = h.bind(reserved("prefrontal"), None).await;
    for case in frozen["panels"].as_array().unwrap() {
        let old = &case["request"];
        let request = json!({"class":old["panelSpec"]["class"].as_str().unwrap().to_ascii_lowercase(),"consumer":"athena","available_routes":old["availableModels"],"seed":old["seed"],"task_ref":old["taskId"],"runners":["broca"]});
        let answer = panel(&route, &request).await;
        let expected = case["reply"]["result"]["members"].as_array().unwrap();
        assert_eq!(answer.seats.len(), expected.len(), "{}", case["name"]);
        assert_eq!(
            answer.policy.top,
            case["reply"]["result"]["policy"]["topK"].as_u64().unwrap()
        );
        assert_eq!(
            answer.policy.extra,
            case["reply"]["result"]["policy"]["extra"].as_u64().unwrap()
        );
        for (seat, member) in answer.seats.iter().zip(expected) {
            assert_eq!(
                seat.answer.route.route_key(),
                member["routeKey"].as_str().unwrap(),
                "{}",
                case["name"]
            );
            assert_eq!(
                seat.answer.route.variant.as_deref(),
                member["promptParams"]["variant"].as_str()
            );
            assert_eq!(
                seat.answer.runner.module,
                member["harness"].as_str().unwrap()
            );
            assert_eq!(seat.family.as_deref(), member["family"].as_str());
            assert_eq!(
                seat.answer.service_tier_chosen.as_deref(),
                member["promptParams"]["service_tier_chosen"].as_str()
            );
            let quote = budget::quote(
                &[budget::BudgetSeat::from_select_answer(&seat.answer)],
                None,
            )
            .unwrap();
            let expected_budget = case["budgets"]
                .as_array()
                .unwrap()
                .iter()
                .find(|b| b["routeKey"] == member["routeKey"])
                .unwrap();
            assert_eq!(
                quote.package.tokens,
                expected_budget["tokens"].as_u64().unwrap()
            );
        }
    }
}
