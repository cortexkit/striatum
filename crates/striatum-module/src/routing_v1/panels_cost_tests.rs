use super::*;
use crate::routing_v1::{
    conformance_tests::{
        install_catalog, install_panel_families, reserved, upgrade_harness, Harness, Route,
    },
    describe, select,
};
use cortexkit_role_routing::capabilities::COST_NOTHING_EXTRA;
use cortexkit_role_routing_conformance::fixture;
use striatum_store::CostRestriction;
use subc_protocol::FrameType;

const NOW: u64 = 1_800_000_000_000;
const RESET: u64 = NOW + 600_000;

const PAUSED_MODEL: &str = "fixture-paused";
const MARKED_MODEL: &str = "fixture-marked";
const ORIGINAL_MODEL: &str = "fixture-original";
const SPARE_PLAN: &str = "fixture-spare-plan";

fn availability_panel() -> Arc<Harness> {
    let harness = Harness::new("covered-panel-availability");
    let mut catalog = fixture::catalog();
    let template = catalog
        .models
        .iter()
        .find(|model| model.provider == fixture::SUBSCRIPTION_PROVIDER)
        .unwrap()
        .clone();
    catalog.models = [
        (fixture::SUBSCRIPTION_PROVIDER, PAUSED_MODEL, "claude", 95),
        (SPARE_PLAN, MARKED_MODEL, "gpt", 90),
        (SPARE_PLAN, ORIGINAL_MODEL, "gemini", 99),
    ]
    .map(|(provider, id, family, iq)| {
        let mut model = template.clone();
        model.provider = provider.into();
        model.model = id.into();
        model.family = Some(family.into());
        model.iq = iq;
        model
    })
    .into();
    let login = catalog
        .accounts
        .iter()
        .find(|account| account.provider == fixture::SUBSCRIPTION_PROVIDER)
        .unwrap()
        .clone();
    let mut spare_login = login.clone();
    spare_login.provider = SPARE_PLAN.into();
    spare_login.serves = vec![SPARE_PLAN.into()];
    spare_login.account_id = "spare-plan-account".into();
    spare_login.credential_id = "spare-plan-login".into();
    catalog.accounts = vec![login, spare_login];
    catalog
        .runners
        .retain(|runner| runner.route_keys.contains(&template.route_key()));
    for runner in &mut catalog.runners {
        runner.route_keys = catalog
            .models
            .iter()
            .map(|model| model.route_key())
            .collect();
    }
    install_catalog(&harness, &catalog);
    install_panel_families(&harness, &catalog);
    harness.edit_config(|config| {
        config["panels"]["audit"] = json!({"top_k":1,"by":"iq","extra":0,"floor":0});
        config["consumers"][fixture::SUMMARY] = json!({"owner":"prefrontal","workload":"reason"});
        for provider in [fixture::SUBSCRIPTION_PROVIDER, SPARE_PLAN] {
            config["providers"][provider]["pin_only"] = json!(false);
        }
    });
    harness
}

fn configured(size: usize) -> Arc<Harness> {
    configured_with_families(size, ["alpha", "beta", "gamma", "delta"])
}

fn configured_with_families(size: usize, families: [&str; 4]) -> Arc<Harness> {
    let harness = Harness::new("covered-panel");
    install_fixture(&harness, families, &[]);
    harness.edit_config(|config| {
        config["panels"]["audit"] = json!({"top_k":size,"by":"iq","extra":0,"floor":0});
        config["consumers"][fixture::SUMMARY] = json!({"owner":"prefrontal"});
        config["providers"][fixture::PRICED_PROVIDER]["pin_only"] = json!(false);
    });
    harness
}

fn install_fixture(harness: &Harness, families: [&str; 4], additional_models: &[(&str, &str)]) {
    let mut catalog = fixture::catalog();
    for (model, family) in catalog.models.iter_mut().zip(families) {
        model.family = Some(family.into());
        // Ordinary ranking prefers the paid candidates, so the cost control
        // cannot pass merely because the covered ones ranked first anyway.
        model.iq = if model.priced_per_token { 99 } else { 90 };
    }
    for account in &mut catalog.accounts {
        account.account_id.clone_from(&account.credential_id);
    }
    let template = catalog
        .models
        .iter()
        .find(|model| model.provider == fixture::SUBSCRIPTION_PROVIDER)
        .unwrap()
        .clone();
    for &(id, family) in additional_models {
        let mut model = template.clone();
        model.model = id.into();
        model.family = Some(family.into());
        for runner in &mut catalog.runners {
            if runner.route_keys.contains(&template.route_key()) {
                runner.route_keys.push(model.route_key());
            }
        }
        catalog.models.push(model);
    }
    install_catalog(harness, &catalog);
    install_panel_families(harness, &catalog);
}

fn request(estimate: bool) -> Value {
    let mut request = json!({"class":"audit","consumer":fixture::SUMMARY,"seed":"fixed"});
    if estimate {
        request["estimate"] = json!(true);
    }
    request
}

async fn panel(caller: &Route, request: &Value) -> Value {
    result(caller, "route.select_panel", request).await
}

async fn result(caller: &Route, method: &str, request: &Value) -> Value {
    let (kind, body) = caller.call(method, request).await;
    assert_eq!(kind, FrameType::Response, "{method}: {body}");
    body["result"].clone()
}

async fn refused_cost(caller: &Route, request: &Value) {
    let (kind, body) = caller.call("route.select_panel", request).await;
    assert_eq!(kind, FrameType::Error, "{body}");
    assert_eq!(body["code"], "invalid_request", "{body}");
    assert_eq!(body["detail"]["field"], "cost", "{body}");
}

#[tokio::test]
async fn cost_members_are_validated_in_live_panels_and_estimates() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = configured(2);
    let caller = harness.bind(reserved("prefrontal"), None).await;
    for estimate in [false, true] {
        let ordinary = request(estimate);
        describe::without_capability(COST_NOTHING_EXTRA, async {
            for cost in [Value::Null, json!("nothing_extra")] {
                let mut body = ordinary.clone();
                body["cost"] = cost;
                refused_cost(&caller, &body).await;
            }
        })
        .await;
        describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
            for cost in [json!("other"), json!(false)] {
                let mut body = ordinary.clone();
                body["cost"] = cost;
                refused_cost(&caller, &body).await;
            }
            let mut body = ordinary.clone();
            body["cost"] = Value::Null;
            let mut answer = panel(&caller, &body).await;
            let mut without = panel(&caller, &ordinary).await;
            // Live panels create new opaque IDs, but null otherwise has the
            // same answer as absence, including the absence of all cost echoes.
            for answer in [&mut answer, &mut without] {
                answer.as_object_mut().unwrap().remove("panel_id");
                let seats = answer["seats"].as_array_mut().unwrap();
                assert_eq!(seats.len(), 2);
                for seat in seats {
                    seat["answer"]
                        .as_object_mut()
                        .unwrap()
                        .remove("decision_id");
                    assert!(seat["answer"].get("cost").is_none(), "{seat}");
                }
                assert!(answer.get("cost").is_none(), "{answer}");
            }
            assert_eq!(answer, without);
        })
        .await;
    }
}

#[tokio::test]
async fn covered_panels_and_estimates_keep_width_and_store_only_live_decisions() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = configured(3);
    let caller = harness.bind(reserved("prefrontal"), None).await;
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let ordinary = panel(&caller, &request(false)).await;
        assert_eq!(ordinary["seats"].as_array().unwrap().len(), 3, "{ordinary}");
        assert!(ordinary["seats"]
            .as_array()
            .unwrap()
            .iter()
            .any(|seat| seat["answer"]["route"]["provider"] == fixture::PRICED_PROVIDER));

        for size in [2, 3] {
            harness.edit_config(|config| config["panels"]["audit"]["top_k"] = json!(size));
            for estimate in [true, false] {
                let mut body = request(estimate);
                body["cost"] = json!("nothing_extra");
                let typed =
                    parse_select_panel_request_serving(&body, &describe::capabilities()).unwrap();
                let answer = panel(&caller, &body).await;
                let seats = answer["seats"].as_array().unwrap();
                assert_eq!(answer["policy"]["size"], size, "{answer}");
                assert_eq!(seats.len(), 2, "{answer}");
                assert_eq!(answer.get("shortfall").is_some(), size == 3, "{answer}");
                assert_ne!(seats[0]["family"], seats[1]["family"], "{answer}");
                for seat in seats {
                    assert_eq!(
                        seat["answer"]["route"]["provider"],
                        fixture::SUBSCRIPTION_PROVIDER,
                        "{seat}"
                    );
                    if !estimate {
                        let id = seat["answer"]["decision_id"].as_str().unwrap();
                        let bound = harness.store().bound_decision(id).unwrap().unwrap();
                        let ledger = harness.store().unbound_decision(id).unwrap().unwrap();
                        assert_eq!(
                            bound.facts.cost_restriction,
                            Some(CostRestriction::NothingExtra)
                        );
                        assert_eq!(
                            ledger.facts.cost_restriction,
                            Some(CostRestriction::NothingExtra)
                        );
                        assert!(!bound.facts.login_not_required);
                    }
                }
                if estimate {
                    let estimate: SelectPanelEstimate = serde_json::from_value(answer).unwrap();
                    check_panel_estimate_cost(&typed, &estimate).unwrap();
                } else {
                    let answer: SelectPanelAnswer = serde_json::from_value(answer).unwrap();
                    check_panel_answer(&typed, &answer).unwrap();
                    let raw = harness
                        .store()
                        .v1_panel(&answer.panel_id, "reserved:prefrontal")
                        .unwrap()
                        .unwrap();
                    let stored: StoredPanel = serde_json::from_str(&raw).unwrap();
                    assert_eq!(stored.request.cost, typed.cost);
                }
            }
        }
    })
    .await;
}

#[tokio::test]
async fn empty_covered_panels_and_estimates_have_shortfalls_and_only_covered_resets() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = configured(2);
    let caller = harness.bind(reserved("prefrontal"), None).await;
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        for missing in [true, false] {
            if !missing {
                select::key_readings(
                    &harness,
                    fixture::SUBSCRIPTION_PROVIDER,
                    &[
                        ("credential-1", NOW, 100, Some(RESET)),
                        ("credential-2", NOW, 100, Some(RESET)),
                    ],
                );
            }
            for estimate in [false, true] {
                let mut body = request(estimate);
                body["cost"] = json!("nothing_extra");
                if missing {
                    body["available_routes"] = json!([
                        format!("{}/model-a", fixture::PRICED_PROVIDER),
                        format!("{}/model-b", fixture::PRICED_PROVIDER),
                    ]);
                }
                let answer = panel(&caller, &body).await;
                assert_eq!(answer["cost"], "nothing_extra", "{answer}");
                assert_eq!(answer["policy"]["size"], 2, "{answer}");
                assert_eq!(answer["seats"], json!([]), "{answer}");
                let causes = answer["shortfall"]["detail"]["causes"].as_array().unwrap();
                let relevant = if missing {
                    "none_without_extra_cost"
                } else {
                    "quota_or_cooldown"
                };
                assert!(
                    causes
                        .iter()
                        .any(|cause| cause["detail"]["detail"]["reason"] == relevant),
                    "{answer}"
                );
                let resets: Vec<_> = causes
                    .iter()
                    .filter_map(|cause| cause["reset_at_ms"].as_u64())
                    .collect();
                if missing {
                    assert!(resets.is_empty(), "{answer}");
                } else {
                    assert_eq!(resets, [RESET, RESET], "{answer}");
                }
            }
        }
    })
    .await;
}

#[tokio::test]
async fn unread_logins_do_not_look_like_a_shortfall() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = configured(2);
    let ready = harness.credentials();
    let mut unread = crate::BrocaCredentials::default();
    {
        let ready = ready.lock().unwrap();
        unread.runner_declarations = ready.runner_declarations.clone();
        unread.runner_serves = ready.runner_serves.clone();
        unread.publish_billing_catalog(ready.billing_catalog.clone());
    }
    harness.set_credentials(unread);
    let caller = harness.bind(reserved("prefrontal"), None).await;
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        for estimate in [false, true] {
            let mut body = request(estimate);
            body["cost"] = json!("nothing_extra");
            let (kind, reply) = caller.call("route.select_panel", &body).await;
            assert_eq!(kind, FrameType::Error, "{reply}");
            assert_eq!(reply["code"], "routing_not_ready", "{reply}");
        }
    })
    .await;
}

#[tokio::test]
async fn removing_paid_candidates_does_not_lower_the_quality_floor() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = configured(2);
    harness.edit_config(|config| config["panels"]["audit"]["floor"] = json!(100));
    let caller = harness.bind(reserved("prefrontal"), None).await;
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        for estimate in [true, false] {
            let mut body = request(estimate);
            let ordinary = panel(&caller, &body).await;
            assert_eq!(ordinary["seats"].as_array().unwrap().len(), 2, "{ordinary}");
            body["cost"] = json!("nothing_extra");
            let answer = panel(&caller, &body).await;
            assert_eq!(answer["seats"], json!([]), "{answer}");
            assert_eq!(answer["shortfall"]["code"], "floor_unmeetable", "{answer}");
            assert_eq!(answer["policy"]["size"], 2, "{answer}");
            assert_eq!(answer["policy"]["floor"], 100, "{answer}");
        }
    })
    .await;
}

fn stored_panel(harness: &Harness, id: &str) -> String {
    harness
        .store()
        .v1_panel(id, "reserved:prefrontal")
        .unwrap()
        .unwrap()
}

fn replacement(panel_id: &str, slot: u64) -> Value {
    json!({"replace":{"panel_id":panel_id,"slot":slot}})
}

fn availability_request(estimate: bool, restricted: bool, include_original: bool) -> Value {
    let mut body = request(estimate);
    let mut routes = vec![
        format!("{}/{PAUSED_MODEL}", fixture::SUBSCRIPTION_PROVIDER),
        format!("{SPARE_PLAN}/{MARKED_MODEL}"),
    ];
    if include_original {
        routes.push(format!("{SPARE_PLAN}/{ORIGINAL_MODEL}"));
    }
    body["available_routes"] = json!(routes);
    if restricted {
        body["cost"] = json!("nothing_extra");
    }
    body
}

fn mark_spare(harness: &Harness) {
    let mut efforts = striatum_store::CatalogEfforts::default();
    efforts
        .workloads
        .entry("reason".into())
        .or_default()
        .excluded = true;
    crate::routing_v1::efforts::seed_for_test(
        harness.store_path(),
        &format!("{SPARE_PLAN}/{MARKED_MODEL}"),
        efforts,
    );
}

const PAUSE_END: u64 = NOW + 30_000;

async fn pause_unmarked_login(harness: &Arc<Harness>, caller: &Route) {
    let choice = result(
        caller,
        "route.select",
        &json!({"consumer":fixture::SUMMARY,"requirements":{"iq":0},"cost":"nothing_extra",
            "pin":format!("{}/{PAUSED_MODEL}", fixture::SUBSCRIPTION_PROVIDER)}),
    )
    .await;
    assert_eq!(choice["route"]["model"], PAUSED_MODEL, "{choice}");
    let (runner, _) = admit(harness, &choice, "panel-pause-source").await;
    result(
        &runner,
        "route.account_observe",
        &json!({"event_id":"panel-pause","kind":"transient_backoff",
            "admission_id":"panel-pause-source","retry_at_ms":PAUSE_END}),
    )
    .await;
}

async fn keeps_workload_mark_during_a_covered_login_pause(estimate: bool) {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = availability_panel();
    mark_spare(&harness);
    let caller = harness.bind(reserved("prefrontal"), None).await;
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        pause_unmarked_login(&harness, &caller).await;
        let ordinary = panel(&caller, &availability_request(estimate, false, false)).await;
        assert_eq!(ordinary["seats"], json!([]), "ordinary: {ordinary}");
        let causes = ordinary["shortfall"]["detail"]["causes"]
            .as_array()
            .unwrap();
        assert!(
            causes.iter().any(|cause| {
                cause["model"] == format!("{}/{PAUSED_MODEL}", fixture::SUBSCRIPTION_PROVIDER)
                    && cause["reason"] == "quota_exhausted"
                    && cause["reset_at_ms"] == PAUSE_END
            }),
            "ordinary: {ordinary}"
        );
        assert!(
            causes.iter().any(|cause| {
                cause["model"] == format!("{SPARE_PLAN}/{MARKED_MODEL}")
                    && cause["reason"] == "workload_excluded"
            }),
            "ordinary: {ordinary}"
        );

        let mut restricted = availability_request(estimate, true, false);
        restricted["exclude"] =
            json!([format!("{}/{PAUSED_MODEL}", fixture::SUBSCRIPTION_PROVIDER)]);
        let only_spare = panel(&caller, &restricted).await;
        assert_eq!(
            only_spare["seats"][0]["answer"]["route"]["model"], MARKED_MODEL,
            "{only_spare}"
        );
        restricted.as_object_mut().unwrap().remove("exclude");
        let covered = panel(&caller, &restricted).await;
        assert_eq!(covered["cost"], "nothing_extra", "{covered}");
        assert_eq!(
            covered["seats"], ordinary["seats"],
            "covered: {covered}; ordinary: {ordinary}"
        );
    })
    .await;
}

#[tokio::test]
async fn covered_live_panel_keeps_workload_mark_during_a_login_pause() {
    keeps_workload_mark_during_a_covered_login_pause(false).await;
}

#[tokio::test]
async fn covered_panel_estimate_keeps_workload_mark_during_a_login_pause() {
    keeps_workload_mark_during_a_covered_login_pause(true).await;
}

#[tokio::test]
async fn covered_panel_replacement_keeps_workload_mark_during_a_login_pause() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = availability_panel();
    mark_spare(&harness);
    let caller = harness.bind(reserved("prefrontal"), None).await;
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let mut panels = Vec::new();
        for restricted in [false, true] {
            let original = panel(&caller, &availability_request(false, restricted, true)).await;
            assert_eq!(
                original["seats"][0]["answer"]["route"]["model"], ORIGINAL_MODEL,
                "{original}"
            );
            panels.push(original["panel_id"].as_str().unwrap().to_owned());
        }
        pause_unmarked_login(&harness, &caller).await;
        let before = stored_panel(&harness, &panels[0]);
        let ordinary = panel(&caller, &replacement(&panels[0], 0)).await;
        assert_eq!(ordinary["cause"], "no_candidate", "ordinary: {ordinary}");
        assert!(ordinary.get("seat").is_none(), "ordinary: {ordinary}");
        assert_eq!(stored_panel(&harness, &panels[0]), before);

        let before = stored_panel(&harness, &panels[1]);
        let covered = panel(&caller, &replacement(&panels[1], 0)).await;
        assert_eq!(
            covered["cause"], ordinary["cause"],
            "covered: {covered}; ordinary: {ordinary}"
        );
        assert!(covered.get("seat").is_none(), "covered: {covered}");
        assert_eq!(stored_panel(&harness, &panels[1]), before);
    })
    .await;
}

#[tokio::test]
async fn replacement_rejects_any_cost_member_without_changing_the_panel() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = configured(1);
    let caller = harness.bind(reserved("prefrontal"), None).await;
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        for restricted in [false, true] {
            let mut original = request(false);
            if restricted {
                original["cost"] = json!("nothing_extra");
            }
            let answer = panel(&caller, &original).await;
            let id = answer["panel_id"].as_str().unwrap();
            let before = stored_panel(&harness, id);
            let request = replacement(id, 0);
            for cost in [Value::Null, json!("nothing_extra"), json!(false)] {
                let mut invalid = request.clone();
                invalid["cost"] = cost;
                refused_cost(&caller, &invalid).await;
                assert_eq!(stored_panel(&harness, id), before);
            }
            if !restricted {
                let updated = panel(&caller, &request).await;
                let selection = &updated["seat"]["answer"];
                assert_eq!(selection["route"]["provider"], fixture::PRICED_PROVIDER);
                assert!(selection.get("cost").is_none(), "{updated}");
                let decision = selection["decision_id"].as_str().unwrap();
                let bound = harness.store().bound_decision(decision).unwrap().unwrap();
                assert_eq!(bound.facts.cost_restriction, None);
            }
        }
    })
    .await;
}

async fn admit(harness: &Arc<Harness>, answer: &Value, id: &str) -> (Route, Value) {
    let runner = harness
        .bind(reserved(answer["runner"]["module"].as_str().unwrap()), None)
        .await;
    let admission = result(
        &runner,
        "route.account_for",
        &json!({"provider":answer["route"]["provider"],"model":answer["route"]["model"],
            "decision_id":answer["decision_id"],"admission_id":id,"conversation_key":id}),
    )
    .await;
    assert_restricted_grant(&admission);
    (runner, admission)
}

fn assert_restricted_grant(admission: &Value) {
    assert!(matches!(
        admission["account"]["credential_id"].as_str(),
        Some("credential-1" | "credential-2")
    ));
    assert!(!admission["paid_credits"].as_bool().unwrap_or(false));
    assert!(admission.get("cost").is_none(), "{admission}");
    assert!(admission["pin"]["id"]
        .as_str()
        .unwrap()
        .starts_with("cost_nothing_extra:pin_"));
}

fn assert_covered_replacement(harness: &Harness, answer: &Value, slot: u64) {
    assert!(answer.get("cause").is_none(), "{answer}");
    assert!(answer.get("cost").is_none(), "{answer}");
    assert_eq!(answer["seat"]["slot"], slot, "{answer}");
    let seat = &answer["seat"]["answer"];
    assert_eq!(seat["route"]["provider"], fixture::SUBSCRIPTION_PROVIDER);
    assert!(seat.get("cost").is_none(), "{seat}");
    let id = seat["decision_id"].as_str().unwrap();
    let bound = harness.store().bound_decision(id).unwrap().unwrap();
    let ledger = harness.store().unbound_decision(id).unwrap().unwrap();
    for facts in [bound.facts, ledger.facts] {
        assert_eq!(facts.cost_restriction, Some(CostRestriction::NothingExtra));
        assert!(!facts.login_not_required);
    }
    let stored = harness.store().v1_selection_json(id).unwrap().unwrap();
    assert_eq!(&serde_json::from_str::<Value>(&stored).unwrap(), seat);
}

#[tokio::test]
async fn replacements_and_refills_inherit_the_original_cost_after_reopening() {
    let _clock = crate::InjectedClock::set(NOW);
    let families = ["claude", "gpt", "gemini", "grok"];
    let mut harness = configured_with_families(3, families);
    let mut caller = harness.bind(reserved("prefrontal"), None).await;
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let mut original = request(false);
        original["cost"] = json!("nothing_extra");
        let answer = panel(&caller, &original).await;
        let id = answer["panel_id"].as_str().unwrap();
        let seats = answer["seats"].as_array().unwrap();
        assert_eq!(seats.len(), 2, "{answer}");
        assert!(answer.get("shortfall").is_some(), "{answer}");
        let standing = &seats[1];
        assert_eq!(standing["slot"], 1, "{standing}");
        let (runner, _) = admit(&harness, &standing["answer"], "standing-seat").await;
        result(
            &runner,
            "route.account_observe",
            &json!({"kind":"admission_started","event_id":"standing-started",
                "admission_id":"standing-seat","run_id":"standing-run"}),
        )
        .await;
        drop(runner);
        let principal = format!(
            "reserved:{}",
            standing["answer"]["runner"]["module"].as_str().unwrap()
        );
        let standing_admission = |harness: &Harness| {
            crate::account_state::open_preflight_admission(
                harness.store(),
                &principal,
                "standing-seat",
                NOW as i64,
            )
            .unwrap()
            .unwrap()
        };
        let started = standing_admission(&harness);
        assert_eq!(started.state, "started");

        // The panel has two original seats and three newly offered alternatives:
        // two replace the same slot and the third fills the original vacancy.
        let models = [
            ("fixture-first", "qwen"),
            ("fixture-second", "kimi"),
            ("fixture-refill", "mistral"),
        ];
        install_fixture(&harness, families, &models);
        let mut first_selection = Value::Null;
        let mut seen = BTreeSet::new();
        for (stage, slot) in [0, 0, 2].into_iter().enumerate() {
            drop(caller);
            harness = upgrade_harness(harness);
            caller = harness.bind(reserved("prefrontal"), None).await;
            if stage == 1 {
                // Only the retained decision ID carries the cost rule into admission.
                admit(&harness, &first_selection, "replacement-seat").await;
                select::key_readings(
                    &harness,
                    fixture::SUBSCRIPTION_PROVIDER,
                    &[
                        ("credential-1", NOW, 100, Some(RESET)),
                        ("credential-2", NOW, 100, Some(RESET)),
                    ],
                );
                let before = stored_panel(&harness, id);
                let exhausted = panel(&caller, &replacement(id, 2)).await;
                assert_eq!(exhausted["cause"], "no_candidate", "{exhausted}");
                assert!(exhausted.get("seat").is_none(), "{exhausted}");
                assert!(exhausted.get("cost").is_none(), "{exhausted}");
                assert_eq!(stored_panel(&harness, id), before);
                install_fixture(&harness, families, &models);
            }
            let ordinary = panel(&caller, &request(false)).await;
            assert!(ordinary["seats"]
                .as_array()
                .unwrap()
                .iter()
                .any(|seat| seat["answer"]["route"]["provider"] == fixture::PRICED_PROVIDER));

            let updated = panel(&caller, &replacement(id, slot)).await;
            assert_covered_replacement(&harness, &updated, slot);
            let selection = &updated["seat"]["answer"];
            let model = selection["route"]["model"].as_str().unwrap();
            assert!(models.iter().any(|(id, _)| *id == model), "{updated}");
            assert!(seen.insert(model.to_owned()), "{updated}");
            if stage == 0 {
                first_selection = selection.clone();
            }
            let stored: Value = serde_json::from_str(&stored_panel(&harness, id)).unwrap();
            assert_eq!(stored["request"]["cost"], "nothing_extra");
            assert_eq!(&stored["answer"]["seats"][1], standing);
            assert_eq!(standing_admission(&harness), started);
        }
    })
    .await;
}

async fn replacement_renewal_after_restart(close_first: bool) {
    let _clock = crate::InjectedClock::set(NOW);
    let families = ["claude", "gpt", "gemini", "grok"];
    let harness = configured_with_families(1, families);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let caller = harness.bind(reserved("prefrontal"), None).await;
        let mut original = request(false);
        original["cost"] = json!("nothing_extra");
        let selected = panel(&caller, &original).await;
        assert_eq!(selected["cost"], "nothing_extra", "{selected}");
        let id = selected["panel_id"].as_str().unwrap();
        install_fixture(&harness, families, &[("fixture-replacement", "qwen")]);
        let replaced = panel(&caller, &replacement(id, 0)).await;
        assert_covered_replacement(&harness, &replaced, 0);
        let seat = &replaced["seat"]["answer"];
        drop(caller);

        let harness = upgrade_harness(harness);
        let (runner, first) = admit(&harness, seat, "replacement-first").await;
        let runner_module = seat["runner"]["module"].as_str().unwrap();
        if close_first {
            for kind in ["admission_started", "run_finished"] {
                result(
                    &runner,
                    "route.account_observe",
                    &json!({"kind":kind,"event_id":kind,"admission_id":"replacement-first",
                        "run_id":"replacement-run"}),
                )
                .await;
            }
        }
        drop(runner);

        let harness = upgrade_harness(harness);
        let open = crate::account_state::open_preflight_admission(
            harness.store(),
            &format!("reserved:{runner_module}"),
            "replacement-first",
            NOW as i64,
        )
        .unwrap();
        assert_eq!(open.is_none(), close_first);
        let runner = harness.bind(reserved(runner_module), None).await;
        let renew = json!({"mode":"renew", "provider":seat["route"]["provider"],
            "model":seat["route"]["model"], "admission_id":"replacement-renewal",
            "conversation_key":"replacement-first", "hold_wait_max_s":0,
            "expected_pin":{"id":first["pin"]["id"],"generation":first["pin"]["generation"]}});

        // A retained pin still has to pass the cost check; ending the run
        // does not turn its expected pin into permission to ignore allowance.
        select::key_readings(
            &harness,
            fixture::SUBSCRIPTION_PROVIDER,
            &[
                ("credential-1", NOW, 100, Some(RESET)),
                ("credential-2", NOW, 100, Some(RESET)),
            ],
        );
        let (kind, body) = runner.call("route.account_for", &renew).await;
        assert_eq!(kind, FrameType::Error, "{body}");
        assert_eq!(body["code"], "account_pool_exhausted", "{body}");
        assert_eq!(body["detail"]["reset_at_ms"], RESET, "{body}");

        select::key_readings(
            &harness,
            fixture::SUBSCRIPTION_PROVIDER,
            &[
                ("credential-1", NOW, 20, Some(RESET)),
                ("credential-2", NOW, 20, Some(RESET)),
            ],
        );
        let renewed = result(&runner, "route.account_for", &renew).await;
        assert_restricted_grant(&renewed);
        assert_eq!(renewed["account"], first["account"], "{renewed}");
    })
    .await;
}

#[tokio::test]
async fn restricted_replacement_renews_by_expected_pin_after_restart() {
    replacement_renewal_after_restart(false).await;
}

#[tokio::test]
async fn restricted_replacement_renews_by_expected_pin_after_close_and_restart() {
    replacement_renewal_after_restart(true).await;
}

#[test]
fn costs_extra_passes_the_slot_to_a_spare_without_promising_a_return() {
    use cortexkit_role_routing::{errors::PinUnavailableReason, select::RouteRef};

    let route = RouteRef {
        provider: "example".into(),
        model: "first".into(),
        variant: None,
    };
    let refusal = Refusal::pin_unavailable(
        &route.pin(),
        PinUnavailableReason::parse("costs_extra"),
        None,
    );
    let rejected = seat_rejection(&route, &refusal).unwrap();
    assert!(rejected.refillable);
    assert!(!rejected.returns_soon);
    assert!(!rejected.out_of_quota);
}
