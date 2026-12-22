//! `route.settings_simulate` through the real frame handler, on settings the
//! real settings session applied, compared with `route.what_if`.

use std::sync::Arc;
use std::time::Duration;

use cortexkit_role_routing_conformance::fixture;
use serde_json::{json, Value};
use striatum_core::RouteStateStore;
use subc_protocol::FrameType;

use super::conformance_tests::{install_head_snapshot, reserved, Harness, Route};
use super::dispatch_tests::configured;
use super::request_cpu_bench::FIXTURE_NOW;
use super::settings_simulate::{Request, Simulation};
use super::task_preview_tests::{exhaust, register_consumers, steps, varied_production, vary};
use super::what_if_tests::{panel_harness, rows};
use crate::account_selection::Sweep;
use crate::catalog_trust::{
    tests::{sample, RECOVERED, VERIFIED},
    CatalogTrust,
};
use crate::settings_page::{open_draft, panel_classes};

pub(super) const OP: &str = "route.settings_simulate";
const PAID: &str = "example-provider";
const PLAN: &str = "example-subscription";
const STRONG: &str = "example-subscription/model-c";
const WEAK: &str = "example-provider/model-a";
/// Low, middle and high demands on both axes, some between the map's steps.
const DEMANDS: [(u8, u8); 6] = [(0, 0), (23, 0), (40, 20), (70, 50), (88, 95), (100, 100)];

/// Let the settings session apply the harness's settings as the daemon's saved
/// user file, and return the base of a draft on them.
pub(super) async fn save(harness: &Harness) -> Value {
    let daemon = harness.project_daemon().await;
    daemon
        .reload_user_file(crate::DEFAULT_MODULE_ID)
        .await
        .unwrap();
    let path = harness.config_path_for_test();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            // The session first delivers the settings without the file.
            if let Ok(draft) = open_draft(&json!({}), &path, false) {
                if draft.base().digest.is_some() {
                    return json!(draft.base());
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the saved settings were not applied")
}

/// A page on this computer, and the base its drafts start from.
struct Page {
    harness: Arc<Harness>,
    route: Route,
    base: Value,
}

impl Page {
    async fn open(harness: Arc<Harness>) -> Self {
        install_head_snapshot(&harness);
        let base = save(&harness).await;
        let route = harness.bind(json!({"kind": "direct"}), None).await;
        Self {
            harness,
            route,
            base,
        }
    }

    fn request(&self, task: &str, (iq, eq): (u8, u8), extra: Value) -> Value {
        let mut params = json!({"base": self.base, "edits": [], "task": task, "iq": iq, "eq": eq});
        params
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        params
    }

    async fn simulate(&self, task: &str, demand: (u8, u8), extra: Value) -> Value {
        let (ty, reply) = self
            .route
            .call(OP, &self.request(task, demand, extra))
            .await;
        assert_eq!(ty, FrameType::Response, "{task}: {reply}");
        reply["result"].clone()
    }

    async fn refused(&self, params: &Value) -> Value {
        let (ty, reply) = self.route.call(OP, params).await;
        assert_eq!(ty, FrameType::Error, "{params}: {reply}");
        reply
    }

    /// The `route.what_if` rows of one task and eq.
    async fn what_if(&self, task: &str, iqs: &[u8], eq: u8) -> Vec<Value> {
        let (ty, reply) = self
            .route
            .call(
                "route.what_if",
                &json!({"consumer": task, "iqs": iqs, "eq": eq}),
            )
            .await;
        assert_eq!(ty, FrameType::Response, "{reply}");
        reply["result"]["results"].as_array().unwrap().clone()
    }
}

fn edit(path: &str, value: Value) -> Value {
    json!({"module_id": "striatum", "layer": "user", "path": path, "set": value})
}

/// `route.what_if` names a route by its key, and the page by its model.
fn model_of(harness: &Harness, route_key: &Value) -> Value {
    harness
        .store()
        .get_facts()
        .unwrap()
        .iter()
        .find(|fact| striatum_core::fact_to_route(fact).route_key == *route_key)
        .map(|fact| json!(format!("{}/{}", fact.provider_id, fact.model_id)))
        .unwrap_or_else(|| panic!("{route_key} is not in the catalog"))
}

fn assert_same_pick(harness: &Harness, reply: &Value, row: &Value, case: &str) {
    if row["pick"].is_null() {
        assert!(reply["pick"].is_null(), "{case}: {reply}\n{row}");
        assert!(reply["refused"]["code"].is_string(), "{case}: {reply}");
        return;
    }
    let pick = &reply["pick"];
    assert_eq!(
        pick["model"],
        model_of(harness, &row["pick"]["route"]),
        "{case}"
    );
    assert_eq!(pick["variant"], row["pick"]["variant"], "{case}");
    assert_eq!(pick["billing"], row["pick"]["billing"], "{case}");
    assert!(reply["refused"].is_null(), "{case}: {reply}");
}

/// Every cell of a reply's map against `route.what_if`.
async fn assert_same_map(page: &Page, task: &str, reply: &Value, eqs: &[u8]) {
    let iqs = steps();
    if reply["map"].is_null() {
        // No slider matters, so every demand gets the answer shown.
        for eq in eqs {
            for row in page.what_if(task, &iqs, *eq).await {
                assert_same_pick(&page.harness, reply, &row, &format!("{task} at eq {eq}"));
            }
        }
        return;
    }
    for eq in eqs {
        for (column, row) in page.what_if(task, &iqs, *eq).await.iter().enumerate() {
            let cell = &reply["map"]["cells"][usize::from(*eq) / 5][column];
            let shown = cell.as_u64().map_or(Value::Null, |at| {
                reply["map"]["models"][at as usize].clone()
            });
            let picked = if row["pick"].is_null() {
                Value::Null
            } else {
                model_of(&page.harness, &row["pick"]["route"])
            };
            assert_eq!(shown, picked, "{task} at iq {} eq {eq}", iqs[column]);
        }
    }
}

fn row<'a>(reply: &'a Value, model: &str) -> &'a Value {
    reply["candidates"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["model"] == model)
        .unwrap_or_else(|| panic!("{model} is no candidate: {reply}"))
}

#[test]
fn registered_as_a_local_query() {
    let op = crate::served_operations()
        .into_iter()
        .find(|op| op.name == OP)
        .unwrap();
    assert_eq!(
        op.kind,
        subc_protocol::manifest::ManagementOperationKind::Query
    );
    assert!(crate::handles(OP));
    assert!(super::claims_request(&json!({"method": OP, "params": {}})));
}

#[tokio::test]
async fn every_built_in_task_gets_the_pick_of_what_if() {
    let (harness, _) = configured().await;
    vary(&harness);
    register_consumers(&harness);
    let page = Page::open(harness).await;
    let mut picked = std::collections::BTreeSet::new();
    for task in crate::select_policy::Consumer::ALL.map(|task| task.id()) {
        if !panel_classes(task).is_empty() {
            continue;
        }
        let mut last = Value::Null;
        for (iq, eq) in DEMANDS {
            let reply = page.simulate(task, (iq, eq), json!({})).await;
            let rows = page.what_if(task, &[iq], eq).await;
            let case = format!("{task} at iq {iq} eq {eq}");
            assert_same_pick(&page.harness, &reply, &rows[0], &case);
            assert_eq!(reply["base"], page.base);
            picked.insert(reply["pick"]["model"].to_string());
            last = reply;
        }
        assert_same_map(&page, task, &last, &[0, 35, 100]).await;
    }
    assert!(picked.len() > 1, "demand never mattered: {picked:?}");
}

#[tokio::test]
async fn the_whole_map_equals_what_if_with_and_without_a_draft() {
    let (harness, _) = configured().await;
    vary(&harness);
    let page = Page::open(harness).await;
    let task = fixture::SUMMARY;
    let saved = page.simulate(task, (60, 20), json!({})).await;
    assert_eq!(saved["map"]["iq"], json!(steps()));
    assert_eq!(saved["map"]["eq"], json!(steps()));
    assert_same_map(&page, task, &saved, &steps()).await;

    let taken = saved["pick"]["model"].as_str().unwrap().to_owned();
    let path = format!("/models/{}/not_for", taken.replace('/', "~1"));
    let edits = json!({"edits": [edit(&path, json!([task]))]});
    let mut drafted = Vec::new();
    for demand in DEMANDS {
        drafted.push(page.simulate(task, demand, edits.clone()).await);
    }
    let draft = page.simulate(task, (60, 20), edits).await;
    assert_ne!(draft["pick"]["model"], taken.as_str());
    assert_eq!(draft["base"], page.base, "a draft keeps its base");
    assert!(
        draft["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row["model"] != taken.as_str()),
        "{draft}"
    );
    // Nothing was saved, so other requests still see the old settings.
    let rows = page.what_if(task, &[60], 20).await;
    assert_same_pick(&page.harness, &saved, &rows[0], "after the draft");

    page.harness.edit_config(|config| {
        config["models"][&taken]["not_for"] = json!([task]);
    });
    let page = Page::open(page.harness).await;
    for ((iq, eq), reply) in DEMANDS.into_iter().zip(&drafted) {
        let rows = page.what_if(task, &[iq], eq).await;
        assert_same_pick(&page.harness, reply, &rows[0], &format!("iq {iq} eq {eq}"));
    }
    assert_same_map(&page, task, &draft, &steps()).await;
}

#[tokio::test]
async fn plans_taken_away_count_as_used_up() {
    let _clock = crate::InjectedClock::set(FIXTURE_NOW);
    let (harness, _) = configured().await;
    vary(&harness);
    let page = Page::open(harness).await;
    let task = fixture::SUMMARY;
    let full = page.simulate(task, (30, 0), json!({})).await;
    let plan = full["pick"]["plan"].as_str().unwrap().to_owned();
    let without = page
        .simulate(task, (30, 0), json!({"out_of_quota": [plan]}))
        .await;
    assert_ne!(without["pick"]["plan"], plan.as_str());
    for part in ["model", "variant", "plan"] {
        assert_eq!(full["if_plan_runs_out"][part], without["pick"][part]);
    }
    let gone = row(&without, full["pick"]["model"].as_str().unwrap());
    assert_eq!(
        gone["quota"],
        json!({"ok": false, "reason": "simulated"}),
        "{without}"
    );
    assert_eq!(gone["iq"]["ok"], true, "it stays good enough");
    let kept = row(&without, without["pick"]["model"].as_str().unwrap());
    assert_eq!(kept["quota"], json!({"ok": true, "reason": null}));

    let nothing = page
        .simulate(task, (30, 0), json!({"out_of_quota": [PAID, PLAN]}))
        .await;
    assert_eq!(nothing["pick"], Value::Null);
    assert_eq!(nothing["refused"], json!({"code": "out_of_quota"}));
    assert_eq!(nothing["if_plan_runs_out"], Value::Null);
    assert_eq!(nothing["next"], json!([]));
    assert!(!nothing["candidates"].as_array().unwrap().is_empty());

    // The assumption equals accounts that are really used up, and assuming it of
    // those changes nothing.
    exhaust(&page.harness, &plan, FIXTURE_NOW as i64);
    let rows = page.what_if(task, &[30], 0).await;
    assert_same_pick(&page.harness, &without, &rows[0], "really used up");
    let real = page.simulate(task, (30, 0), json!({})).await;
    assert_eq!(real["pick"], without["pick"]);
    assert_eq!(
        row(&real, full["pick"]["model"].as_str().unwrap())["quota"],
        json!({"ok": false, "reason": "quota_exhausted"})
    );
    let again = page
        .simulate(task, (30, 0), json!({"out_of_quota": [plan]}))
        .await;
    assert_eq!(again["pick"], real["pick"]);
    assert_eq!(again["map"], real["map"]);
}

/// One strong and one weak model, with a policy for the task.
async fn strong_and_weak(policy: Value) -> Page {
    let (harness, _) = configured().await;
    for mut fact in harness.store().get_facts().unwrap() {
        let key = format!("{}/{}", fact.provider_id, fact.model_id);
        fact.scores.elo = if key == STRONG { 2_000.0 } else { 1_300.0 };
        fact.scores.eq = 1_500.0;
        harness
            .store()
            .upsert_fact(&fact, striatum_core::FactSource::Override)
            .unwrap();
    }
    harness.edit_config(|config| {
        config["consumers"][fixture::SUMMARY] = policy;
        config["consumers"][fixture::SUMMARY]["owner"] =
            json!(fixture::CONSUMER.trim_start_matches("reserved:"));
    });
    Page::open(harness).await
}

#[tokio::test]
async fn an_order_ignores_the_sliders_until_an_entry_misses_the_bar() {
    let page = strong_and_weak(json!({
        "mode": "ladder", "ladder": [STRONG, WEAK, "absent/model"], "below_bar": "refuse",
    }))
    .await;
    let task = fixture::SUMMARY;
    let ready = page.simulate(task, (100, 0), json!({})).await;
    assert_eq!(ready["applies"], json!({"iq": false, "eq": false}));
    assert_eq!(ready["map"], Value::Null, "the map would show one model");
    assert_eq!(ready["pick"]["model"], STRONG);
    assert_eq!(ready["pick"]["why"], "first_in_order");
    assert_eq!(ready["next"], json!([{"model": WEAK}]));
    assert_eq!(ready["if_plan_runs_out"], Value::Null, "the job stops");
    let mut listed: Vec<_> = ready["candidates"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["model"].as_str().unwrap())
        .collect();
    listed.sort_unstable();
    assert_eq!(listed, [WEAK, STRONG], "only the order's own models");

    // The strong entry still sets the bar while it is out of quota.
    let out = json!({"out_of_quota": [PLAN]});
    let low = page.simulate(task, (0, 0), out.clone()).await;
    let high = page.simulate(task, (100, 0), out.clone()).await;
    assert_eq!(low["applies"], json!({"iq": true, "eq": false}));
    assert_eq!(low["map"], high["map"]);
    assert_eq!(low["map"]["models"], json!([WEAK]));
    assert_eq!(low["map"]["cells"][0][0], 0);
    assert_eq!(low["map"]["cells"][0][20], Value::Null);
    assert_eq!(low["pick"]["model"], WEAK);
    assert_eq!(low["pick"]["why"], "first_in_order");
    assert_eq!(high["refused"], json!({"code": "out_of_quota"}));
    let weak = row(&high, WEAK);
    assert_eq!(weak["iq"]["ok"], false, "{high}");
    assert!(weak["iq"]["reach"].as_u64().unwrap() < 100);
    assert_eq!(weak["quota"]["ok"], true);

    // An order may name a model that automatic picks leave alone, and that model
    // sets the order's bar all the same.
    let mut named = out;
    named["edits"] = json!([edit(
        &format!("/models/{}/pin_only", STRONG.replace('/', "~1")),
        json!(true)
    )]);
    let named = page.simulate(task, (100, 0), named).await;
    assert_eq!(named["refused"], high["refused"]);
    assert_eq!(row(&named, WEAK)["iq"], weak["iq"]);
}

#[tokio::test]
async fn the_reasons_for_a_pick_and_for_none_follow_the_settings() {
    let task = fixture::SUMMARY;
    let out = json!({"out_of_quota": [PLAN]});

    let page = strong_and_weak(json!({"below_bar": "best_effort"})).await;
    let good = page.simulate(task, (100, 0), json!({})).await;
    assert_eq!(good["pick"]["model"], STRONG);
    assert_eq!(good["pick"]["why"], "cheapest_good_enough");
    let weaker = page.simulate(task, (100, 0), out.clone()).await;
    assert_eq!(weaker["pick"]["why"], "closest_below_bar", "{weaker}");
    assert_ne!(weaker["pick"]["model"], STRONG);

    let page = strong_and_weak(json!({"below_bar": "refuse"})).await;
    let refused = page.simulate(task, (100, 0), out).await;
    assert_eq!(refused["refused"], json!({"code": "out_of_quota"}));
    let forbidden = page
        .simulate(
            task,
            (50, 0),
            json!({"edits": [
                edit(&format!("/providers/{PAID}/not_for"), json!([task])),
                edit(&format!("/providers/{PLAN}/not_for"), json!([task])),
            ]}),
        )
        .await;
    assert_eq!(forbidden["refused"], json!({"code": "no_model_allowed"}));
    assert_eq!(forbidden["candidates"], json!([]));

    // Each model sets the bar on one axis and misses it on the other.
    let (harness, _) = configured().await;
    for (at, mut fact) in harness.store().get_facts().unwrap().into_iter().enumerate() {
        let (elo, eq) = if at == 0 {
            (2_000.0, 900.0)
        } else {
            (900.0, 2_000.0)
        };
        (fact.scores.elo, fact.scores.eq) = (elo, eq);
        harness
            .store()
            .upsert_fact(&fact, striatum_core::FactSource::Override)
            .unwrap();
    }
    harness.edit_config(|config| {
        config["consumers"][task]["below_bar"] = json!("refuse");
    });
    let page = Page::open(harness).await;
    let weak = page.simulate(task, (100, 100), json!({})).await;
    assert_eq!(weak["refused"], json!({"code": "nothing_good_enough"}));
    assert_eq!(weak["candidates"][0]["quota"]["ok"], true);

    // A fixed model is picked whatever the job asks for, and nothing follows it.
    let page = strong_and_weak(json!({"pin": {"model": WEAK}})).await;
    let fixed = page.simulate(task, (100, 0), json!({})).await;
    assert_eq!(fixed["pick"]["model"], WEAK);
    assert_eq!(fixed["pick"]["why"], "first_in_order");
    assert_eq!(fixed["applies"], json!({"iq": false, "eq": false}));
    assert_eq!(fixed["candidates"].as_array().unwrap().len(), 1);
    let used_up = page
        .simulate(task, (100, 0), json!({"out_of_quota": [PAID]}))
        .await;
    assert_eq!(used_up["refused"], json!({"code": "out_of_quota"}));
}

#[tokio::test]
async fn candidates_compare_quality_and_price_for_the_demand_asked() {
    let (harness, _) = configured().await;
    vary(&harness);
    let page = Page::open(harness).await;
    let task = fixture::SUMMARY;
    for (iq, eq) in DEMANDS {
        let reply = page.simulate(task, (iq, eq), json!({})).await;
        let mut shares = Vec::new();
        for row in reply["candidates"].as_array().unwrap() {
            for (axis, asked) in [("iq", iq), ("eq", eq)] {
                let reach = row[axis]["reach"].as_u64().unwrap();
                assert_eq!(row[axis]["ok"], reach >= u64::from(asked), "{row}");
            }
            shares.extend(row["cost_share"].as_f64());
        }
        assert!(shares.is_sorted(), "cheapest first: {shares:?}");
        assert_eq!(shares.last(), Some(&1.0), "relative to the dearest");
        if iq == 0 {
            assert!(
                reply["candidates"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|row| row["stronger_than_needed"] == false),
                "without a demand on iq nothing is too strong"
            );
        }
    }
    let low = page.simulate(task, (23, 0), json!({})).await;
    let high = page.simulate(task, (100, 0), json!({})).await;
    let strong = |reply: &Value| {
        reply["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["stronger_than_needed"] == true)
            .count()
    };
    assert!(strong(&low) > 0, "{low}");
    assert_eq!(strong(&high), 0, "{high}");

    // Settings can fix the demand; then the slider changes nothing.
    let fixed = page
        .simulate(
            task,
            (100, 0),
            json!({"edits": [
                edit(&format!("/consumers/{task}/iq"), json!(23)),
                edit(&format!("/consumers/{task}/eq"), json!(0)),
            ]}),
        )
        .await;
    assert_eq!(fixed["applies"], json!({"iq": false, "eq": false}));
    assert_eq!(fixed["pick"], low["pick"]);
    assert_eq!(fixed["candidates"], low["candidates"]);
}

#[tokio::test]
async fn a_panel_task_answers_with_the_seats_of_what_if() {
    let (harness, _, _) = panel_harness().await;
    let task = "prefrontal.athena";
    harness.edit_config(|config| {
        config["consumers"][task] = json!({"owner": "prefrontal"});
    });
    let page = Page::open(harness).await;
    let before = rows(&page.harness);
    let reply = page
        .simulate(task, (100, 100), json!({"class": "audit"}))
        .await;
    assert_eq!(before, rows(&page.harness), "a simulated panel wrote a row");
    let (_, what_if) = page
        .route
        .call(
            "route.what_if",
            &json!({"consumer": task, "panel": {"class": "audit"}}),
        )
        .await;
    let expected: Vec<_> = what_if["result"]["panels"][0]["seats"]
        .as_array()
        .unwrap()
        .iter()
        .map(|seat| {
            json!({"model": model_of(&page.harness, &seat["route"]), "variant": seat["variant"]})
        })
        .collect();
    assert_eq!(expected.len(), 3);
    assert_eq!(reply["seats"], json!(expected));
    assert_eq!(reply["applies"], json!({"iq": false, "eq": false}));
    for part in ["pick", "refused", "if_plan_runs_out", "map"] {
        assert_eq!(reply[part], Value::Null, "{part}");
    }

    let plans: Vec<_> = expected
        .iter()
        .map(|seat| seat["model"].as_str().unwrap().split_once('/').unwrap().0)
        .collect();
    let empty = page
        .simulate(
            task,
            (0, 0),
            json!({"class": "audit", "out_of_quota": plans}),
        )
        .await;
    assert_eq!(empty["seats"], json!([]));
    assert_eq!(empty["refused"], json!({"code": "out_of_quota"}));
    for plan in std::collections::BTreeSet::from_iter(plans) {
        exhaust(&page.harness, plan, crate::now_ms() as i64);
    }
    let real = page.simulate(task, (0, 0), json!({"class": "audit"})).await;
    assert_eq!(real["seats"], json!([]), "as when it is really used up");
    assert_eq!(real["refused"], empty["refused"]);

    for (class, field) in [
        (json!({}), "class"),
        (json!({"class": "lab"}), "class"),
        (json!({"class": "unheard-of"}), "class"),
        (json!({"class": 3}), "class"),
    ] {
        let reply = page.refused(&page.request(task, (0, 0), class)).await;
        assert_eq!(reply["code"], "invalid_request");
        assert_eq!(reply["detail"]["field"], field);
    }
}

#[tokio::test]
async fn requests_it_cannot_answer_name_the_field() {
    let (harness, _) = configured().await;
    harness.edit_config(|config| {
        config["consumers"]["broca.classifier"] = json!({"owner": "broca"});
        config["consumers"]["head"] = json!({"owner": "prefrontal"});
    });
    super::consumers::replace_catalog(&json!([{
        "module_id": "example-studio", "nonce_verified": true,
        "role_declarations": {"routing/v1": {"consumers": [
            {"name": "example-studio.paint", "kind": "image"}
        ]}}
    }]));
    let page = Page::open(harness).await;
    let task = fixture::SUMMARY;
    let ask = |extra: Value| page.request(task, (50, 50), extra);
    let mut without_base = ask(json!({}));
    without_base.as_object_mut().unwrap().remove("base");
    for (params, field) in [
        (ask(json!({"task": "head"})), "task"),
        (ask(json!({"task": "nobody"})), "task"),
        (ask(json!({"task": "example-studio.paint"})), "task"),
        (ask(json!({"task": "broca.classifier"})), "task"),
        (ask(json!({"task": "broca.classifier.tone"})), "task"),
        (ask(json!({"task": null})), "task"),
        (ask(json!({"class": "audit"})), "class"),
        (ask(json!({"iq": 101})), "iq"),
        (ask(json!({"iq": 12.5})), "iq"),
        (ask(json!({"eq": null})), "eq"),
        (ask(json!({"out_of_quota": "openai"})), "out_of_quota"),
        (ask(json!({"change": {}})), "change"),
        (without_base, "base"),
        (ask(json!({"base": {"generation": 0}, "extra": 1})), "extra"),
        (ask(json!({"base": 7})), "base"),
        (ask(json!({"edits": {}})), "edits"),
        (ask(json!({"edits": [{"path": "/models"}]})), "edits"),
    ] {
        let reply = page.refused(&params).await;
        assert_eq!(reply["code"], "invalid_request", "{params}: {reply}");
        assert_eq!(reply["detail"]["field"], field, "{params}: {reply}");
    }
    for (task, why) in [
        ("head", "a chat"),
        ("example-studio.paint", "language model"),
        ("broca.classifier", "classifier"),
    ] {
        let reply = page.refused(&ask(json!({ "task": task }))).await;
        assert!(reply["message"].as_str().unwrap().contains(why), "{reply}");
    }
}

#[tokio::test]
async fn a_draft_on_other_settings_or_with_unusable_edits_is_refused() {
    let (harness, _) = configured().await;
    let page = Page::open(harness).await;
    let task = fixture::SUMMARY;
    page.harness.edit_config(|config| {
        config["quality_at_100"] = json!(1500);
    });
    let newer = Page::open(Arc::clone(&page.harness)).await;
    assert_ne!(newer.base, page.base);
    let stale = newer
        .refused(&page.request(task, (50, 50), json!({})))
        .await;
    assert_eq!(stale["code"], "settings_changed");
    assert_eq!(stale["detail"]["base"], newer.base);

    let mut project = edit("/quality_at_100", json!(1400));
    project["project_id"] = json!("one");
    let mut other = edit("/quality_at_100", json!(1400));
    other["module_id"] = json!("prefrontal");
    for (edits, reason, path) in [
        (json!([project]), "wrong_scope", "/quality_at_100"),
        (json!([other]), "wrong_module", "/quality_at_100"),
        (
            json!([edit("/models", json!({})), edit("/models/a~1b", json!({}))]),
            "overlapping_paths",
            "/models/a~1b",
        ),
        (
            json!([edit("/quality_at_100", json!("high"))]),
            "settings_refused",
            "/quality_at_100",
        ),
    ] {
        let reply = newer
            .refused(&newer.request(task, (50, 50), json!({"edits": edits})))
            .await;
        assert_eq!(reply["code"], "invalid_edits", "{reply}");
        assert_eq!(reply["detail"]["reason"], reason, "{reply}");
        assert_eq!(reply["detail"]["path"], path, "{reply}");
    }
}

#[tokio::test]
async fn without_a_usable_catalog_nothing_is_picked_or_compared() {
    let (harness, _) = configured().await;
    let page = Page::open(harness).await;
    let task = fixture::SUMMARY;
    let folder = page.harness.store_path().with_file_name("data");
    let trust = CatalogTrust::in_test_folder(&folder.join("cortexkit"));
    {
        let shared = page.harness.credentials();
        let mut credentials = shared.lock().unwrap();
        credentials.stamp_trust(Some(VERIFIED));
        credentials.catalog_trust = trust.clone();
    }
    trust.put(Some(sample!("verified-file")));
    let ready = page.simulate(task, (30, 0), json!({})).await;
    assert_eq!(
        ready["catalog"],
        json!({"state": "ready", "id": VERIFIED, "version": "1"})
    );
    assert!(ready["pick"].is_object(), "{ready}");

    let unavailable = |reply: &Value, state: &str, id: &str| {
        assert_eq!(
            reply["catalog"],
            json!({"state": state, "id": id, "version": "1"})
        );
        assert_eq!(
            reply["refused"],
            json!({ "code": format!("catalog_{state}") })
        );
        for part in ["pick", "if_plan_runs_out", "seats", "map"] {
            assert_eq!(reply[part], Value::Null, "{part}");
        }
        assert_eq!(reply["candidates"], json!([]));
        assert_eq!(reply["next"], json!([]));
        assert_eq!(reply["applies"], json!({"iq": false, "eq": false}));
        assert_eq!(reply["base"], page.base);
    };
    for (file, state) in [
        (sample!("withdrawn-file"), "withdrawn"),
        (b"{".as_slice(), "withdrawn"),
        // Verified again under another id: routing still has to read that list.
        (sample!("recovered-file"), "not_loaded"),
        (sample!("first-release-pending-file"), "not_loaded"),
    ] {
        trust.put(Some(file));
        let reply = page.simulate(task, (30, 0), json!({})).await;
        unavailable(&reply, state, VERIFIED);
        // A request that can't be answered is refused all the same.
        let head = page.refused(&page.request("head", (0, 0), json!({}))).await;
        assert_eq!(head["detail"]["field"], "task");
    }

    trust.put(Some(sample!("recovered-file")));
    let shared = page.harness.credentials();
    shared.lock().unwrap().stamp_trust(Some(RECOVERED));
    let again = page.simulate(task, (30, 0), json!({})).await;
    assert_eq!(again["catalog"]["state"], "ready");
    assert_eq!(again["catalog"]["id"], RECOVERED);
    shared.lock().unwrap().catalog_snapshot = None;
    let empty = page.simulate(task, (30, 0), json!({})).await;
    assert_eq!(
        empty["catalog"],
        json!({"state": "not_loaded", "id": null, "version": null})
    );
    assert_eq!(empty["refused"], json!({"code": "catalog_not_loaded"}));
}

#[tokio::test]
async fn only_the_person_at_this_computer_may_simulate() {
    let (harness, owner) = configured().await;
    let page = Page::open(harness).await;
    let params = page.request(fixture::SUMMARY, (50, 50), json!({}));
    let agent = page
        .harness
        .bind(json!({"kind": "direct"}), Some("example-project"))
        .await;
    let unverified = page.harness.bind(json!({"kind": "unverified"}), None).await;
    // Connected Devices speaks for paired desktops and phones.
    let paired = page.harness.bind(reserved("callosum"), None).await;
    for route in [owner, agent, unverified, paired] {
        let (ty, reply) = route.call(OP, &params).await;
        assert_eq!(ty, FrameType::Error, "{reply}");
        assert_eq!(reply["code"], "not_permitted");
    }
    assert_eq!(page.route.call(OP, &params).await.0, FrameType::Response);
}

#[tokio::test]
async fn a_simulation_records_nothing() {
    let (harness, _) = configured().await;
    vary(&harness);
    let page = Page::open(harness).await;
    let store = page.harness.store();
    store.flush_routing_calls().unwrap();
    let before = rows(&page.harness);
    let state = crate::account_state::snapshot(store).unwrap();
    for extra in [json!({}), json!({"out_of_quota": [PAID, PLAN]})] {
        page.simulate(fixture::SUMMARY, (50, 0), extra).await;
    }
    assert_eq!(
        store.flush_routing_calls().unwrap(),
        0,
        "the call was counted"
    );
    assert_eq!(rows(&page.harness), before, "a simulation wrote a row");
    assert_eq!(*state, *crate::account_state::snapshot(store).unwrap());
}

/// The size of a real catalog, against `route.what_if` at a few demands.
#[tokio::test]
async fn a_production_sized_catalog_gets_the_picks_of_what_if() {
    let _clock = crate::InjectedClock::set(FIXTURE_NOW);
    let page = Page::open(varied_production().harness).await;
    let task = fixture::SUMMARY;
    let mut size = 0;
    for (iq, eq) in [(20, 0), (70, 40)] {
        let reply = page.simulate(task, (iq, eq), json!({})).await;
        let rows = page.what_if(task, &[iq], eq).await;
        assert_same_pick(&page.harness, &reply, &rows[0], &format!("{iq}/{eq}"));
        size = size.max(reply.to_string().len());
    }
    assert!(size < 1_000_000, "{size} bytes");
}

/// The answers a simulation shares between its previews and panel seats change
/// nothing, for tasks that differ in how they pay and how fast they run.
#[tokio::test]
async fn sharing_account_answers_changes_no_simulation() {
    let _clock = crate::InjectedClock::set(FIXTURE_NOW);
    let fixture = varied_production();
    let harness = &fixture.harness;
    super::settings_page::tests::differing_tasks(harness);
    let page = Page::open(Arc::clone(harness)).await;
    let path = harness.config_path_for_test();
    let credentials = harness.credentials();
    let deps = super::Deps {
        quota_cache: harness.quota_cache_for_test(),
        store: harness.store(),
        routing_config_path: &path,
        operator_config_path: &path,
        broca_credentials: &credentials,
    };
    let caller = page.route.caller_for_test();
    let reserved = edit(
        "/providers/cpu-provider-0/accounts",
        json!({"weekly_reserve_percent": 100}),
    );
    let mut answers = std::collections::BTreeSet::new();
    for task in [
        fixture::SUMMARY,
        "tasks.metered",
        "tasks.fast",
        "tasks.list",
        "prefrontal.athena",
    ] {
        for extra in [
            json!({}),
            json!({"out_of_quota": ["cpu-provider-0", "cpu-provider-1"]}),
            json!({"edits": [reserved]}),
        ] {
            let mut params = page.request(task, (70, 20), extra);
            if task == "prefrontal.athena" {
                params["class"] = json!("audit");
            }
            let draft = open_draft(&params, &path, true).unwrap();
            let request = Request::parse(&params).unwrap();
            let accounts = Sweep::capture(deps.store).unwrap();
            let mut replies = Vec::new();
            for accounts in [accounts.fork().sharing_answers(), accounts] {
                let simulation =
                    Simulation::new(&request, draft.config(), accounts, &caller, &deps).unwrap();
                replies.push(json!(simulation.run().await.unwrap()));
            }
            assert_eq!(replies[0], replies[1], "{params}");
            assert!(!replies[0].is_null(), "{params}");
            answers.insert(replies[0].to_string());
        }
    }
    assert!(answers.len() > 10, "the cases hardly differ");
}
