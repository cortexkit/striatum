//! Tasks that small decision models answer: their recorded jobs, who gets which
//! difficulty, and the simulation of one job.

use super::super::super::conformance_tests::{publish_fixture_models, reserved};
use super::draft_effects_tests::{click, MASON, NOW};
use super::*;

const SIMULATE: &str = "route.settings_simulate";
pub(super) const CLASSIFY: &str = "broca.classifier";
pub(super) const MAIL: &str = "broca.classifier.mail";
/// By input price, with grades of 40, 70 and 100.
pub(super) const QUICK: &str = "example-judge/quick";
pub(super) const STEADY: &str = "example-scales/steady";
pub(super) const CAREFUL: &str = "example-judge/careful";
const DECISIONS: [(&str, i64, u8); 3] = [(QUICK, 50, 40), (STEADY, 200, 70), (CAREFUL, 400, 100)];
const CHAT: &str = "example-chat/atlas";

/// A computer with a chat model and three decision models, each paid by use.
/// Returns the person's route and that of the module that classifies.
pub(super) async fn decision_computer() -> (Arc<Harness>, Route, Route) {
    let harness = Harness::new("settings-decision-tasks");
    let fact = |id: &str| {
        let (provider, model) = id.split_once('/').unwrap();
        super::live_page_tests::fact(provider, model, 1.0)
    };
    let mut facts = vec![fact(CHAT)];
    let price = |nanos: i64| json!({"state": "priced", "currency": "USD", "units": nanos * 1_000_000, "exponent": 9});
    let mut models = json!({CHAT: {
        "existence": "present", "model.name": "Example Atlas", "capability.tool_call": true,
        "limit.context": 200_000, "limit.output": 32_000,
    }});
    let mut served = Vec::new();
    for (id, input, grade) in DECISIONS {
        let mut decision = fact(id);
        decision.model_type = Some("decision".into());
        decision.model_kind = Some("decision".into());
        decision.input_rate = Some(input as f64 / 1_000.0);
        facts.push(decision);
        let name = id.split_once('/').unwrap().1;
        models[id] = json!({
            "existence": "present", "model.kind": "decision", "model.type": "decision",
            "model.name": format!("Example {name}"), "limit.context": 32_000,
            "rate.input": price(input), "rate.output": {"state": "stated_zero"},
            "quality.grade.decision": grade,
        });
        served.push(json!({
            "model": id, "max_questions": 8, "max_items": 1, "egress_host": "example.test",
            "price": {"input_per_mtok_usd": input as f64 / 1_000.0, "output_per_mtok_usd": 0},
        }));
    }
    harness.install_facts(&facts);
    // As in the live catalog, decision models have no chat score.
    for fact in &mut facts[1..] {
        let key = striatum_core::fact_to_route(fact).route_key;
        harness.store().delete_fact(&key).unwrap();
        fact.score_provenance = striatum_core::ScoreProvenance::Unscored;
        harness
            .store()
            .upsert_fact(fact, striatum_core::FactSource::Unscored)
            .unwrap();
    }
    declare(&[
        (
            "broca",
            json!([
                {"name": CLASSIFY, "title": "Classification", "description": "Answers questions about a set of items"},
                {"name": MAIL, "title": "Mail rules", "description": "Sorts incoming mail"},
            ]),
        ),
        (
            "prefrontal",
            json!([{"name": MASON, "iq": 30, "eq": 20, "title": "Delegated work", "description": "Work handed off by a Fonso"}]),
        ),
    ]);
    {
        let credentials = harness.credentials();
        let mut credentials = credentials.lock().unwrap();
        let catalog = json!({
            "catalog_version": 9, "resolved_at_ms": NOW, "models": models,
            "quality_scores": {"graded_by": "operator", "graded_at_ms": 1},
        });
        credentials.catalog_snapshot = Some(
            crate::fusiform_catalog::decode_catalog_get(serde_json::to_vec(&catalog).unwrap())
                .unwrap(),
        );
        credentials.classifier_models.insert(
            "broca".into(),
            serde_json::from_value(json!(served)).unwrap(),
        );
        publish_fixture_models(&mut credentials, "broca", &facts[..1], false);
        credentials.stamp_trust(Some("example-decision-catalog"));
    }
    settings(&harness, |config| {
        config["runners"] = json!([{"module": "broca"}]);
        config["consumers"] = json!({});
        config["providers"] = json!({"example-chat": {"pin_only": false}});
    });
    let person = direct(&harness).await;
    let module = harness.bind(reserved("broca"), None).await;
    (harness, person, module)
}

/// Let the module ask for a decision model, as for a real job. The ledger dates
/// the job by the computer's clock, and the page counts back from the test's.
pub(super) async fn classify(
    harness: &Harness,
    module: &Route,
    task: &str,
    requirements: Value,
) -> Value {
    let params = json!({"consumer": task, "requirements": requirements});
    let (frame, reply) = module.call("route.select", &params).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    harness
        .store()
        .with_writer_for_test(|conn| {
            conn.execute(
                "UPDATE model_route_decisions SET created_at = ?1 WHERE id = ?2",
                rusqlite::params![
                    crate::now_ms() as i64,
                    reply["result"]["decision_id"].as_str().unwrap()
                ],
            )
        })
        .unwrap();
    let route = &reply["result"]["route"];
    json!(format!(
        "{}/{}",
        route["provider"].as_str().unwrap(),
        route["model"].as_str().unwrap()
    ))
}

/// A decision from before the difficulty of these jobs was recorded.
pub(super) fn old_decision(harness: &Harness, id: &str, task: &str) {
    harness
        .store()
        .with_writer_for_test(|conn| {
            conn.execute(
                "INSERT INTO model_route_decisions (id, target_agent, consumer, requirements_json,
                 explanation_json, score_json, rejected_json, anchor_version, created_at)
                 VALUES (?1, ?2, ?2, '{\"iq\":0.0,\"eq\":0.0,\"hold_wait_max_s\":30}', '[]', '{}',
                 '[]', 1, ?3)",
                rusqlite::params![id, task, crate::now_ms() as i64],
            )
        })
        .unwrap();
}

async fn simulate(route: &Route, page: &Value, task: &str, iq: u8, extra: Value) -> Value {
    let mut params =
        json!({"base": page["base"], "edits": page["edits"], "task": task, "iq": iq, "eq": 20});
    for (name, value) in extra.as_object().unwrap() {
        params[name] = value.clone();
    }
    let (frame, reply) = route.call(SIMULATE, &params).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    reply["result"].clone()
}

#[tokio::test]
async fn classification_shows_its_jobs_at_their_real_difficulty() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, person, module) = decision_computer().await;
    for at in 0..5 {
        old_decision(&harness, &format!("old-{at}"), MAIL);
    }
    let page = call(&person, json!({})).await;
    let mail = task(&page, MAIL);
    assert_eq!(mail["jobs"]["total"], 0, "a false 0 isn't an easy job");
    assert_eq!((&mail["mix"], &mail["demand"]), (&json!([]), &json!([])));

    for (iq, eq, model) in [
        (0, 30, QUICK),
        (12, 30, QUICK),
        (12, 30, QUICK),
        (55, 30, STEADY),
        (90, 10, CAREFUL),
    ] {
        let got = classify(
            &harness,
            &module,
            MAIL,
            json!({"iq": iq, "eq": eq, "questions": 2}),
        )
        .await;
        assert_eq!(got, model, "iq {iq}");
    }
    classify(
        &harness,
        &module,
        "broca.classifier.unlisted",
        json!({"iq": 80}),
    )
    .await;
    let page = call(&person, json!({})).await;
    let mail = task(&page, MAIL);
    assert_eq!(mail["jobs"], json!({"days": 14, "total": 5}));
    assert_eq!(mail["typical_eq"], 30);
    assert_eq!(mail["refused"], json!({"jobs": 0, "percent": 0.0}));
    let share = |model, jobs, percent| json!({"model": model, "jobs": jobs, "percent": percent});
    assert_eq!(
        mail["mix"],
        json!([
            share(QUICK, 3, 60.0),
            share(CAREFUL, 1, 20.0),
            share(STEADY, 1, 20.0)
        ])
    );
    let step = |from: u8, jobs, model| json!({"from_iq": from, "to_iq": from + 4, "jobs": jobs, "model": model});
    assert_eq!(
        mail["demand"],
        json!([
            step(0, 1, QUICK),
            step(10, 2, QUICK),
            step(55, 1, STEADY),
            step(90, 1, CAREFUL)
        ])
    );
    let range = |from, to, model| json!({"from_iq": from, "to_iq": to, "model": model});
    let ranges = json!([
        range(0, 40, QUICK),
        range(41, 70, STEADY),
        range(71, 100, CAREFUL)
    ]);
    let work = by_difficulty(&task(&page, MASON)["ranges"]);
    assert_eq!(work[0], CHAT, "a chat model that other work can use");
    for (id, jobs) in [(CLASSIFY, 1), (MAIL, 5)] {
        let row = task(&page, id);
        assert_eq!(row["jobs"]["total"], jobs, "{id}");
        assert_eq!(row["ranges"], ranges, "{id}");
        assert_eq!(
            by_difficulty(&row["ranges"]),
            what_if(&harness, id, 30).await
        );
        let mut named = BTreeSet::new();
        models_named(row, &mut named);
        for model in named {
            assert!(DECISIONS.iter().any(|(id, ..)| *id == model), "{model}");
        }
        // A grade for decisions is on another scale than the scores beside it.
        for (model, ..) in DECISIONS {
            assert_eq!(cell(&page, model, id)["reach"], Value::Null, "{model}");
            assert_eq!(cell(&page, model, id)["fixed"], Value::Null, "{model}");
        }
    }
    assert!(
        page["notices"]
            .as_array()
            .unwrap()
            .iter()
            .all(|notice| notice["task"] == MASON),
        "{}",
        page["notices"]
    );
}

#[tokio::test]
async fn a_simulated_classification_equals_the_real_pick_and_says_why() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, person, module) = decision_computer().await;
    let page = call(&person, json!({})).await;
    for iq in [0, 1, 40, 41, 55, 70, 71, 100] {
        let reply = simulate(&person, &page, MAIL, iq, json!({})).await;
        let real = classify(&harness, &module, MAIL, json!({"iq": iq})).await;
        assert_eq!(reply["pick"]["model"], real, "iq {iq}");
        assert_eq!(reply["pick"]["why"], "cheapest_good_enough");
        assert_eq!(reply["pick"]["billing"], "pay_per_token");
        assert_eq!(reply["applies"], json!({"iq": true, "eq": false}));
        let rows: Vec<_> = reply["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                assert_eq!(row["eq"], json!({"ok": true, "reach": 100}));
                assert_eq!(row["quota"], json!({"ok": true, "reason": null}));
                assert_eq!(row["stronger_than_needed"], false);
                (
                    row["model"].as_str().unwrap().to_owned(),
                    row["iq"].clone(),
                    row["cost_share"].as_f64().unwrap(),
                )
            })
            .collect();
        let expected: Vec<_> = DECISIONS
            .iter()
            .map(|(model, price, reach)| {
                (
                    (*model).to_owned(),
                    json!({"ok": *reach >= iq, "reach": reach}),
                    *price as f64 / 400.0,
                )
            })
            .collect();
        assert_eq!(rows, expected, "iq {iq}");
        // The map holds every fifth difficulty.
        let map = &reply["map"];
        let at = map["cells"][0][usize::from(iq / 5)].as_u64().unwrap();
        if iq % 5 == 0 {
            assert_eq!(map["models"][at as usize], real, "iq {iq}");
        }
    }

    let easy = simulate(&person, &page, MAIL, 10, json!({})).await;
    assert_eq!(easy["next"], json!([{"model": STEADY}, {"model": CAREFUL}]));
    assert_eq!(easy["if_plan_runs_out"]["model"], STEADY);
    let without = json!({"out_of_quota": ["example-judge"]});
    let without = simulate(&person, &page, MAIL, 10, without).await;
    assert_eq!(without["pick"]["model"], STEADY);
    assert_eq!(without["if_plan_runs_out"], Value::Null);
    let quick = find_candidate(&without, QUICK);
    assert_eq!(quick["quota"], json!({"ok": false, "reason": "simulated"}));
    let nobody = json!({"out_of_quota": ["example-judge", "example-scales"]});
    let nobody = simulate(&person, &page, MAIL, 10, nobody).await;
    assert_eq!(nobody["pick"], Value::Null);
    assert_eq!(nobody["refused"]["code"], "out_of_quota");

    // A model that the person's order names is used at every difficulty.
    settings(&harness, |config| {
        config["consumers"][MAIL] = json!({"mode": "ladder", "ladder": [QUICK]});
    });
    let page = call(&person, json!({})).await;
    let ordered = simulate(&person, &page, MAIL, 95, json!({})).await;
    assert_eq!(
        ordered["pick"]["model"],
        classify(&harness, &module, MAIL, json!({"iq": 95})).await
    );
    assert_eq!(ordered["pick"]["why"], "first_in_order");
    assert_eq!(
        find_candidate(&ordered, QUICK)["iq"],
        json!({"ok": true, "reach": 100})
    );
    assert_eq!(
        find_candidate(&ordered, STEADY)["iq"],
        json!({"ok": false, "reach": 70})
    );
}

fn find_candidate<'a>(reply: &'a Value, model: &str) -> &'a Value {
    reply["candidates"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["model"] == model)
        .unwrap_or_else(|| panic!("{model} is no candidate: {reply}"))
}

#[tokio::test]
async fn a_draft_names_the_classification_jobs_it_moves() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, person, module) = decision_computer().await;
    for iq in [5, 60] {
        classify(&harness, &module, MAIL, json!({"iq": iq})).await;
    }
    let page = call(&person, json!({})).await;
    let change = json!({"kind": "rule", "task": MAIL, "target": QUICK, "state": "never"});
    let draft = call(&person, click(&page, change)).await;
    let changed = find(&draft["changes"]["tasks"], MAIL);
    assert_eq!(changed["before"]["mix"][0]["jobs"], 1);
    assert_eq!(
        changed["after"]["mix"],
        json!([{"model": STEADY, "jobs": 2, "percent": 100.0}])
    );
    assert_eq!(draft["changes"]["complete"], true);
    assert_eq!(draft["changes"]["tasks"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn a_cell_says_that_classification_uses_a_paid_decision_model_by_itself() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, person, module) = decision_computer().await;
    let page = call(&person, json!({})).await;
    let state = |page: &Value, model: &str, task: &str| cell(page, model, task)["state"].clone();
    for (model, ..) in DECISIONS {
        assert_eq!(state(&page, model, MAIL), "automatic", "{model}");
        assert_eq!(state(&page, model, MASON), "named", "{model}");
    }
    let easy = json!({"iq": 5});
    assert_eq!(classify(&harness, &module, MAIL, easy.clone()).await, QUICK);

    let choose =
        |state: &str| json!({"kind": "rule", "task": MAIL, "target": QUICK, "state": state});
    let draft = call(&person, click(&page, choose("named"))).await;
    assert_eq!(state(&draft, QUICK, MAIL), "named");
    assert_eq!(state(&draft, QUICK, CLASSIFY), "automatic");
    let back = call(&person, click(&draft, choose("automatic"))).await;
    assert_eq!(back["edits"], json!([]), "nothing is left to save");

    // The rule that the click writes is the one that selection follows.
    settings(&harness, |config| {
        config["models"] = json!({QUICK: {"pin_only_for": [MAIL]}});
    });
    let page = call(&person, json!({})).await;
    assert_eq!(state(&page, QUICK, MAIL), "named");
    assert_eq!(classify(&harness, &module, MAIL, easy).await, STEADY);
}
