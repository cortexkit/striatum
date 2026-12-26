//! `route.settings_page` through the real frame handler, settings and store.

use std::sync::atomic::{AtomicU64, Ordering};

use cortexkit_role_routing_conformance::fixture::{self, SUMMARY};
use striatum_core::RouteStateStore;
use subc_protocol::FrameType;

use super::super::conformance_tests::{Harness, Route};
use super::super::dispatch_tests::{configured, configured_with};
use super::super::task_preview_tests::{exhaust, vary};
use super::super::what_if_tests::rows;
use super::*;
use crate::settings_page::held;
use crate::settings_page::test_support_tests::{set_edit, view, MODULE};

const OP: &str = "route.settings_page";
const PAID: &str = "example-provider";
const PLAN: &str = "example-subscription";

mod account_states_tests;
mod blocking_threads_tests;
mod decision_task_tests;
mod draft_effects_tests;
mod live_page_tests;
mod paid_choice_tests;
mod plan_quota_tests;
mod sharing_tests;
mod timing_tests;
mod vectors_tests;

/// Deliver the harness's settings as the daemon does, so a draft can start
/// from them.
fn hold(harness: &Harness) {
    static GENERATION: AtomicU64 = AtomicU64::new(1);
    let path = harness.config_path_for_test();
    let text = std::fs::read_to_string(&path).unwrap();
    let generation = GENERATION.fetch_add(1, Ordering::Relaxed);
    crate::settings_page::hold(&path, MODULE, &view(generation, Some(&text), None));
}

/// Import a catalog that names every model but one, and that no longer offers
/// the `retired` ones. Scores and prices then vary as in the preview tests.
fn install_catalog_snapshot(harness: &Harness, retired: &[&str]) {
    let models: serde_json::Map<_, _> = harness
        .store()
        .get_facts()
        .unwrap()
        .iter()
        .map(|fact| {
            let mut row = json!({
                "existence": if retired.contains(&fact.model_id.as_str()) { "absent" } else { "present" },
                "capability.tool_call": true, "limit.context": 200_000, "limit.output": 32_000,
                "capability.reasoning_options": [{"type": "effort", "values": ["low", "high"]}],
                "model.name": format!("Example {}", fact.model_id),
            });
            if fact.model_id == "model-d" {
                row.as_object_mut().unwrap().remove("model.name");
            }
            (format!("{}/{}", fact.provider_id, fact.model_id), row)
        })
        .collect();
    let snapshot = crate::fusiform_catalog::decode_catalog_get(
        serde_json::to_vec(
            &json!({"catalog_version": 1040, "resolved_at_ms": 5, "models": models}),
        )
        .unwrap(),
    )
    .unwrap();
    let credentials = harness.credentials();
    crate::fusiform_catalog::apply_mapped_catalog(
        harness.store(),
        &snapshot,
        Some(&credentials),
        None,
    )
    .unwrap();
    credentials
        .lock()
        .unwrap()
        .stamp_trust(Some("example-catalog"));
    vary(harness);
}

async fn direct(harness: &Arc<Harness>) -> Route {
    harness.bind(json!({"kind": "direct"}), None).await
}

/// The fixture's four models with different scores and prices, under edited
/// settings, and the route of the module that asks for picks.
async fn opened(edit: impl FnOnce(&mut Value)) -> (Arc<Harness>, Route) {
    let (harness, owner) = configured().await;
    install_catalog_snapshot(&harness, &[]);
    settings(&harness, edit);
    (harness, owner)
}

fn settings(harness: &Harness, edit: impl FnOnce(&mut Value)) {
    harness.edit_config(edit);
    hold(harness);
}

async fn call(route: &Route, params: Value) -> Value {
    let (ty, reply) = route.call(OP, &params).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    reply["result"].clone()
}

async fn page(harness: &Arc<Harness>) -> Value {
    call(&direct(harness).await, json!({})).await
}

async fn refusal(route: &Route, params: Value) -> Value {
    let (ty, reply) = route.call(OP, &params).await;
    assert_eq!(ty, FrameType::Error, "{reply}");
    reply
}

fn find<'a>(rows: &'a Value, id: &str) -> &'a Value {
    fn within<'a>(rows: &'a Value, id: &str) -> Option<&'a Value> {
        rows.as_array()?.iter().find_map(|row| {
            if row["id"] == id {
                return Some(row);
            }
            within(row.get("children")?, id)
        })
    }
    within(rows, id).unwrap_or_else(|| panic!("{id} is not listed: {rows}"))
}

fn task<'a>(page: &'a Value, id: &str) -> &'a Value {
    find(&page["tasks"], id)
}

fn cell<'a>(page: &'a Value, model: &str, task: &str) -> &'a Value {
    &find(&page["models"], model)["tasks"][task]
}

fn owned() -> Value {
    json!({"owner": fixture::CONSUMER.trim_start_matches("reserved:")})
}

/// Ask for a pick as the task's module does.
async fn select(owner: &Route, iq: u8, eq: u8, extra: Value) -> FrameType {
    let mut params = json!({"consumer": SUMMARY, "requirements": {"iq": iq, "eq": eq}});
    for (name, value) in extra.as_object().unwrap() {
        params[name] = value.clone();
    }
    owner.call("route.select", &params).await.0
}

fn sum(rows: &Value) -> u64 {
    rows.as_array()
        .unwrap()
        .iter()
        .map(|row| row["jobs"].as_u64().unwrap())
        .sum()
}

/// Every place of the reply that names a model.
fn models_named(value: &Value, found: &mut BTreeSet<String>) {
    match value {
        Value::Object(members) => {
            if let Some(model) = members.get("model").and_then(Value::as_str) {
                found.insert(model.to_owned());
            }
            members
                .values()
                .for_each(|value| models_named(value, found));
        }
        Value::Array(values) => values.iter().for_each(|value| models_named(value, found)),
        _ => {}
    }
}

/// The model at each whole difficulty.
fn by_difficulty(ranges: &Value) -> Vec<Value> {
    let mut models = Vec::new();
    for range in ranges.as_array().unwrap() {
        let (from, to) = (&range["from_iq"], &range["to_iq"]);
        assert_eq!(from.as_u64().unwrap() as usize, models.len(), "a gap");
        for _ in from.as_u64().unwrap()..=to.as_u64().unwrap() {
            models.push(range["model"].clone());
        }
    }
    assert_eq!(models.len(), 101);
    models
}

/// The same from `route.what_if` under the harness's saved settings.
async fn what_if(harness: &Arc<Harness>, task: &str, eq: u64) -> Vec<Value> {
    let iqs: Vec<u8> = (0..=100).collect();
    let (ty, reply) = direct(harness)
        .await
        .call(
            "route.what_if",
            &json!({"consumer": task, "iqs": iqs, "eq": eq}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    reply["result"]["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["pick"]["route"].clone())
        .collect()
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
    assert!(super::super::claims_request(
        &json!({"method": OP, "params": {}})
    ));
}

#[tokio::test]
async fn only_the_person_at_this_computer_may_open_the_page() {
    let (harness, owner) = opened(|_| {}).await;
    let scoped = harness
        .bind(json!({"kind": "direct"}), Some("example-project"))
        .await;
    let paired = harness
        .bind(json!({"kind": "reserved", "module_id": "callosum"}), None)
        .await;
    let unverified = harness.bind(json!({"kind": "unverified"}), None).await;
    for route in [owner, scoped, paired, unverified] {
        assert_eq!(refusal(&route, json!({})).await["code"], "not_permitted");
    }
}

#[tokio::test]
async fn requests_are_checked_before_anything_is_shown() {
    let (harness, _) = opened(|_| {}).await;
    let route = direct(&harness).await;
    let base = page(&harness).await["base"].clone();
    for (params, field) in [
        (json!({"extra": 1}), "extra"),
        (
            json!({"edits": [set_edit("/quality_at_100", json!(1900))]}),
            "base",
        ),
        (
            json!({"change": {"kind": "reset", "task": SUMMARY}}),
            "base",
        ),
        (json!({"base": 7, "edits": []}), "base"),
        (json!({"base": base, "edits": {}}), "edits"),
    ] {
        let reply = refusal(&route, params.clone()).await;
        assert_eq!(reply["code"], "invalid_request", "{params}: {reply}");
        assert_eq!(reply["detail"]["field"], field, "{params}: {reply}");
    }
    let reply = refusal(
        &route,
        json!({"base": base, "edits": [], "change": {"kind": "unheard_of"}}),
    )
    .await;
    assert_eq!(reply["code"], "invalid_change");
    assert_eq!(reply["detail"]["reason"], "malformed");

    settings(&harness, |config| {
        config["consumers"][SUMMARY]["below_bar"] = json!("refuse");
    });
    let reply = refusal(&route, json!({"base": base, "edits": []})).await;
    assert_eq!(reply["code"], "settings_changed");
    assert_eq!(reply["detail"]["base"], page(&harness).await["base"]);
}

#[tokio::test]
async fn settings_that_were_never_delivered_are_not_ready() {
    let (harness, _) = configured().await;
    let reply = refusal(&direct(&harness).await, json!({})).await;
    assert_eq!(reply["code"], "routing_not_ready");
    assert_eq!(reply["detail"]["retryable"], true);
}

/// Without the daemon's settings gate no view ever comes, so the page must not
/// ask the person to try again.
#[tokio::test]
async fn settings_that_only_the_file_holds_are_never_going_to_be_ready() {
    let (harness, _) = configured().await;
    crate::settings_page::hold_nothing(&harness.config_path_for_test());
    let person = direct(&harness).await;
    for (operation, params) in [
        ("route.settings_page", json!({})),
        (
            "route.settings_simulate",
            json!({"base": {"generation": 1, "digest": null}, "edits": [],
                "task": SUMMARY, "iq": 50, "eq": 0}),
        ),
    ] {
        let (_, reply) = person.call(operation, &params).await;
        assert_eq!(
            reply["code"], "settings_not_editable",
            "{operation}: {reply}"
        );
        assert_eq!(reply["detail"], json!({"retryable": false}));
        assert!(!reply["message"].as_str().unwrap().contains("again"));
    }
}

#[tokio::test]
async fn a_page_as_saved_names_its_facts_and_writes_nothing() {
    let (harness, _) = opened(|_| {}).await;
    let before = rows(&harness);
    let page = page(&harness).await;
    assert_eq!(rows(&harness), before, "the page wrote a row");
    assert_eq!(page["edits"], json!([]));
    assert_eq!(
        page["catalog"],
        json!({"state": "ready", "id": "example-catalog", "version": "1040"})
    );
    assert!(page.get("changes").is_none());
    assert!(page["notices"].is_array());
    assert!(page["quick_setup"].is_object());
    let model = find(&page["models"], "example-subscription/model-c");
    assert_eq!(model["name"], "Example model-c");
    assert_eq!(model["plan"], PLAN);
    assert_eq!(model["variants"], json!(["low", "high"]));
    let unnamed = find(&page["models"], "example-subscription/model-d");
    assert_eq!(unnamed["name"], Value::Null);

    let scale = &page["quality_scale"];
    assert_eq!(scale["top_score"]["value"], Value::Null);
    let marks = scale["marks"].as_array().unwrap();
    assert_eq!(marks.len(), 4, "{scale}");
    assert_eq!(marks[0]["score"], scale["strongest_score"]);
    assert_eq!(scale["max"], scale["strongest_score"]);
    assert_eq!(scale["top_score"]["max"], scale["max"]);
    let weakest = marks[3]["score"].as_f64().unwrap();
    let min = scale["min"].as_f64().unwrap();
    assert!(min <= weakest && weakest - min < 100.0, "{scale}");
}

#[tokio::test]
async fn a_task_without_jobs_still_says_who_gets_which_difficulty() {
    let (harness, _) = opened(|_| {}).await;
    let page = page(&harness).await;
    let task = task(&page, SUMMARY);
    assert_eq!(task["jobs"], json!({"days": 14, "total": 0}));
    assert_eq!(task["mix"], json!([]));
    assert_eq!(task["demand"], json!([]));
    assert_eq!(task["refused"], json!({"jobs": 0, "percent": 0.0}));
    assert_eq!(task["typical_eq"], 0);
    assert_eq!(
        by_difficulty(&task["ranges"]),
        what_if(&harness, SUMMARY, 0).await
    );
    assert!(task["ranges"].as_array().unwrap().len() > 1, "{task}");
}

#[tokio::test]
async fn a_task_where_nothing_qualifies_refuses_every_job() {
    let (harness, owner) = opened(|_| {}).await;
    for iq in [10, 60] {
        assert_eq!(select(&owner, iq, 0, json!({})).await, FrameType::Response);
    }
    settings(&harness, |config| {
        for provider in [PAID, PLAN] {
            config["providers"][provider]["not_for"] = json!([SUMMARY]);
        }
    });
    let page = page(&harness).await;
    let task = task(&page, SUMMARY);
    assert_eq!(
        task["ranges"],
        json!([{"from_iq": 0, "to_iq": 100, "model": null}])
    );
    assert_eq!(task["mix"], json!([]));
    assert_eq!(task["refused"], json!({"jobs": 2, "percent": 100.0}));
    assert_eq!(
        task["demand"],
        json!([
            {"from_iq": 10, "to_iq": 14, "jobs": 1, "model": null},
            {"from_iq": 60, "to_iq": 64, "jobs": 1, "model": null},
        ])
    );
}

#[tokio::test]
async fn jobs_count_requests_that_left_the_model_to_routing() {
    let (harness, owner) = opened(|config| {
        config["consumers"][SUMMARY]["below_bar"] = json!("refuse");
    })
    .await;
    for (iq, eq) in [(20, 40), (20, 40), (55, 40), (100, 10)] {
        assert_eq!(select(&owner, iq, eq, json!({})).await, FrameType::Response);
    }
    let first = page(&harness).await;
    assert_eq!(task(&first, SUMMARY)["jobs"]["total"], 4);
    assert_eq!(task(&first, SUMMARY)["typical_eq"], 40);
    let read = harness.store().recorded_demand_rows_read_for_test();
    assert_eq!(read, 4);

    // Named and served, named and refused, named by a slot nobody configured.
    for (named, answer) in [
        (
            json!({"pin": "example-provider/model-a"}),
            FrameType::Response,
        ),
        (json!({"pin": "absent/model"}), FrameType::Error),
        (json!({"pin_slot": "unheard_of"}), FrameType::Error),
    ] {
        assert_eq!(select(&owner, 30, 0, named).await, answer);
    }
    // A pin the request allows routing to replace is routing's own choice.
    let replaced = json!({"pin": "absent/model", "pin_fallback": "route"});
    assert_eq!(select(&owner, 99, 40, replaced).await, FrameType::Response);
    let ledger = |harness: &Harness| {
        harness
            .store()
            .with_reader_for_test(|conn| {
                conn.query_row("SELECT count(*) FROM model_route_decisions", [], |row| {
                    row.get::<_, i64>(0)
                })
            })
            .unwrap()
    };
    assert_eq!(ledger(&harness), 8, "the named requests were recorded too");

    let second = page(&harness).await;
    let counted = task(&second, SUMMARY);
    assert_eq!(counted["jobs"]["total"], 5);
    assert_eq!(
        harness.store().recorded_demand_rows_read_for_test() - read,
        1,
        "only the new row that counts was read"
    );
    assert_eq!(counted["demand"][0]["from_iq"], 20, "{}", counted["demand"]);

    // An automatic refusal is a job routing couldn't place.
    settings(&harness, |config| {
        config["providers"][PAID]["not_for"] = json!([SUMMARY]);
        config["providers"][PLAN]["not_for"] = json!([SUMMARY]);
    });
    assert_eq!(select(&owner, 5, 0, json!({})).await, FrameType::Error);
    let third = page(&harness).await;
    assert_eq!(task(&third, SUMMARY)["refused"]["jobs"], 6);
}

#[tokio::test]
async fn mix_and_demand_agree_with_refused() {
    let (harness, owner) = opened(|_| {}).await;
    for iq in (0..=100).step_by(9) {
        for eq in [0, 45, 90] {
            select(&owner, iq, eq, json!({})).await;
        }
    }
    // Leave one model, which can't take the hard requests.
    settings(&harness, |config| {
        config["consumers"][SUMMARY]["below_bar"] = json!("refuse");
        config["models"]["example-subscription/model-c"]["not_for"] = json!([SUMMARY]);
        config["quality_at_100"] = json!(3000);
    });
    let page = page(&harness).await;
    let task = task(&page, SUMMARY);
    let total = task["jobs"]["total"].as_u64().unwrap();
    assert_eq!(total, 36);
    let refused = task["refused"]["jobs"].as_u64().unwrap();
    assert_eq!(sum(&task["mix"]) + refused, total);
    assert_eq!(sum(&task["demand"]), total);
    let steps = task["demand"].as_array().unwrap();
    let of = |model: &Value| {
        steps
            .iter()
            .filter(|step| step["model"] == *model)
            .map(|step| step["jobs"].as_u64().unwrap())
            .sum::<u64>()
    };
    assert_eq!(of(&Value::Null), refused);
    for share in task["mix"].as_array().unwrap() {
        assert_eq!(of(&share["model"]), share["jobs"].as_u64().unwrap());
    }
    assert!(task["mix"].as_array().unwrap().len() > 1, "{task}");
    // Difficulty 99 falls in the last step, which holds 100 as well.
    let last = steps.last().unwrap();
    assert_eq!(
        (&last["from_iq"], &last["to_iq"]),
        (&json!(95), &json!(100))
    );
    let percents: f64 = task["mix"]
        .as_array()
        .unwrap()
        .iter()
        .chain([&task["refused"]])
        .map(|row| row["percent"].as_f64().unwrap())
        .sum();
    assert!((percents - 100.0).abs() < 0.5, "{percents}");
}

#[tokio::test]
async fn unreadable_counts_are_null_and_picks_are_still_served() {
    let (harness, _) = opened(|_| {}).await;
    harness
        .store()
        .with_writer_for_test(|conn| {
            conn.execute_batch("ALTER TABLE model_route_decisions RENAME TO out_of_reach")
        })
        .unwrap();
    let page = page(&harness).await;
    let task = task(&page, SUMMARY);
    for member in ["jobs", "mix", "refused", "demand"] {
        assert_eq!(task[member], Value::Null, "{member}");
    }
    assert!(!task["ranges"].as_array().unwrap().is_empty());
    let draft = call(
        &direct(&harness).await,
        json!({
            "base": page["base"], "edits": [set_edit("/quality_at_100", json!(1250))]
        }),
    )
    .await;
    assert_eq!(draft["changes"]["complete"], false);
    assert_eq!(
        draft["changes"]["unknown"],
        json!(["job_counts_unavailable"])
    );
    assert_eq!(
        draft["changes"]["settings"],
        json!([
            {"kind": "quality_scale", "before": null, "after": 1250.0}
        ])
    );
}

#[tokio::test]
async fn an_order_keeps_entries_that_can_not_run() {
    let ladder = json!([
        "absent-provider/model-x:high",
        "example-provider/model-b",
        "example-subscription/model-c:high",
    ]);
    let (harness, _) = opened(|config| {
        config["consumers"][SUMMARY]["mode"] = json!("ladder");
        config["consumers"][SUMMARY]["ladder"] = ladder.clone();
    })
    .await;
    install_catalog_snapshot(&harness, &["model-b"]);
    let expected = json!([
        {"value": "absent-provider/model-x:high", "model": "absent-provider/model-x",
         "variant": "high", "state": "unavailable", "reason": "no_sign_in"},
        {"value": "example-provider/model-b", "model": "example-provider/model-b",
         "variant": null, "state": "unavailable", "reason": "retired"},
        {"value": "example-subscription/model-c:high", "model": "example-subscription/model-c",
         "variant": "high", "state": "ready", "reason": null},
    ]);
    let saved = page(&harness).await;
    let order = task(&saved, SUMMARY);
    assert_eq!(order["choice"]["value"], "order");
    assert_eq!(order["order"]["source"], json!({"from": "own"}));
    assert_eq!(order["order"]["entries"], expected);
    let absent = find(&saved["models"], "absent-provider/model-x");
    assert_eq!(absent["name"], Value::Null);
    assert_eq!(absent["scores"], Value::Null);
    assert_eq!(absent["tasks"][SUMMARY]["fixed"], "no_sign_in");
    assert_eq!(
        cell(&saved, "example-provider/model-b", SUMMARY)["fixed"],
        "retired"
    );
    let mut named = BTreeSet::new();
    models_named(&saved, &mut named);
    for model in named {
        find(&saved["models"], &model);
    }

    // The list waits, with the same marks, while the task chooses by itself.
    settings(&harness, |config| {
        config["consumers"][SUMMARY]["mode"] = json!("demand");
    });
    let waiting = page(&harness).await;
    let order = task(&waiting, SUMMARY);
    assert_eq!(order["choice"]["value"], "automatic");
    assert_eq!(order["order"]["entries"], expected);
}

#[tokio::test]
async fn a_plan_out_of_quota_is_shown_and_passed_over() {
    let (harness, _) = opened(|config| {
        config["consumers"][SUMMARY]["mode"] = json!("ladder");
        config["consumers"][SUMMARY]["ladder"] =
            json!(["example-subscription/model-c", "example-provider/model-a"]);
    })
    .await;
    let before = page(&harness).await;
    let accounts = &find(&before["plans"], PLAN)["accounts"];
    assert!(!accounts.as_array().unwrap().is_empty());
    for account in accounts.as_array().unwrap() {
        assert_eq!(account["state"], "ready", "{account}");
    }
    exhaust(&harness, PLAN, crate::now_ms() as i64);
    let after = page(&harness).await;
    let plan = find(&after["plans"], PLAN);
    assert_eq!(plan["billing"], "subscription");
    assert_eq!(plan["paid_automatic"], Value::Null);
    for account in plan["accounts"].as_array().unwrap() {
        assert_eq!(account["state"], "out_of_quota", "{account}");
    }
    let task = task(&after, SUMMARY);
    let states: Vec<_> = task["order"]["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["state"].clone())
        .collect();
    assert_eq!(states, [json!("out_of_quota"), json!("ready")]);
    assert_eq!(
        task["ranges"],
        json!([{"from_iq": 0, "to_iq": 100, "model": "example-provider/model-a"}])
    );
    assert_eq!(
        cell(&after, "example-subscription/model-c", SUMMARY)["fixed"],
        Value::Null,
        "being out of quota passes"
    );
    let paid = find(&after["plans"], PAID);
    assert_eq!(paid["billing"], "pay_per_token");
    assert_eq!(paid["paid_automatic"]["value"], true);
}

#[tokio::test]
async fn a_key_that_a_subscription_covers_is_a_plan() {
    let (harness, _) = opened(|_| {}).await;
    {
        let credentials = harness.credentials();
        let mut credentials = credentials.lock().unwrap();
        let mut rows = credentials.listed_credentials().to_vec();
        for row in &mut rows {
            if row.provider_ids.iter().any(|provider| provider == PAID) {
                assert_eq!(row.auth_method.as_deref(), Some("apikey"));
                row.charge_basis = cortexkit_claustrum_client::ChargeBasis::SubscriptionIncluded;
            }
        }
        let (_, at) = credentials.listing_version().unwrap();
        credentials.apply_listing(
            &cortexkit_claustrum_client::ScopedCredentialListing {
                view: "covered".into(),
                credentials: rows,
                ..Default::default()
            },
            at,
        );
    }
    let page = page(&harness).await;
    let plan = find(&page["plans"], PAID);
    assert_eq!(plan["billing"], "subscription");
    assert_eq!(plan["paid_automatic"], Value::Null);
    // Selection bills the same way.
    let (_, reply) = direct(&harness)
        .await
        .call("route.what_if", &json!({"consumer": SUMMARY, "iqs": [0]}))
        .await;
    let billed: Vec<_> = reply["result"]["results"][0]["adequate"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|route| route["route"].as_str().unwrap().starts_with(PAID))
        .map(|route| &route["billing"])
        .collect();
    assert!(!billed.is_empty(), "{reply}");
    assert!(billed.iter().all(|billing| **billing == plan["billing"]));
}

#[tokio::test]
async fn a_cell_says_which_rule_decides_it_and_agrees_with_the_picks() {
    const BUILD: &str = "example_group.build";
    let (harness, _) = opened(|config| {
        config["consumers"][BUILD] = owned();
        config["providers"][PLAN]["not_for"] = json!([SUMMARY]);
        config["models"]["example-provider/model-a"]["pin_only_for"] = json!([SUMMARY]);
        config["models"]["example-provider/model-b"]["not_for"] = json!(["example_group"]);
    })
    .await;
    let page = page(&harness).await;
    let state = |model: &str, task: &str| {
        let cell = cell(&page, model, task);
        (cell["state"].clone(), cell["source"].clone())
    };
    assert_eq!(
        state("example-provider/model-a", SUMMARY),
        (json!("named"), json!({"from": "own"}))
    );
    assert_eq!(
        state("example-subscription/model-c", SUMMARY),
        (json!("never"), json!({"from": "plan", "id": PLAN}))
    );
    assert_eq!(
        state("example-provider/model-b", BUILD),
        (
            json!("never"),
            json!({"from": "task", "id": "example_group"})
        )
    );
    assert_eq!(
        find(&page["plans"], PLAN)["tasks"][SUMMARY]["source"],
        json!({"from": "own"})
    );
    // Every difficulty of a task goes to a model whose cell says automatic, and
    // the weakest reach there is at least that difficulty.
    for task_id in [SUMMARY, BUILD] {
        for (iq, model) in by_difficulty(&task(&page, task_id)["ranges"])
            .iter()
            .enumerate()
        {
            let Some(model) = model.as_str() else {
                continue;
            };
            let cell = cell(&page, model, task_id);
            assert_eq!(cell["state"], "automatic", "{task_id} {iq}");
            assert_eq!(cell["fixed"], Value::Null, "{task_id} {iq}");
        }
    }
}

#[tokio::test]
async fn a_withdrawn_catalog_leaves_the_settings_and_no_pick_or_score() {
    let ladder = json!(["example-subscription/model-c", "absent-provider/model-x"]);
    let (harness, owner) = opened(|config| {
        config["consumers"]["prefrontal.athena"] = owned();
        config["consumers"][SUMMARY]["mode"] = json!("ladder");
        config["consumers"][SUMMARY]["ladder"] = ladder.clone();
        config["providers"][PLAN]["keep_free_percent"] = json!(15);
        config["models"]["example-provider/model-a"]["not_for"] = json!([SUMMARY]);
    })
    .await;
    select(&owner, 40, 0, json!({})).await;
    harness
        .credentials()
        .lock()
        .unwrap()
        .catalog_trust
        .restore(true);
    let route = direct(&harness).await;
    let page = call(&route, json!({})).await;
    assert_eq!(
        page["catalog"],
        json!({"state": "withdrawn", "id": "example-catalog", "version": "1040"})
    );
    let summary = task(&page, SUMMARY);
    assert_eq!(summary["choice"]["value"], "order");
    assert_eq!(summary["jobs"]["total"], 1);
    for member in ["mix", "refused", "demand"] {
        assert_eq!(summary[member], Value::Null, "{member}");
    }
    assert_eq!(summary["ranges"], json!([]));
    let entries = summary["order"]["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[1]["reason"], "no_sign_in");
    for panel in task(&page, "prefrontal.athena")["panels"]
        .as_array()
        .unwrap()
    {
        assert_eq!(panel["seats"], json!([]));
        assert_eq!(panel["missing"], "catalog_withdrawn");
        assert!(panel["wanted"]["value"].is_number());
    }
    assert_eq!(
        find(&page["plans"], PLAN)["keep_free_percent"]["value"],
        15.0
    );
    assert_eq!(
        cell(&page, "example-provider/model-a", SUMMARY)["state"],
        "never"
    );
    for model in page["models"].as_array().unwrap() {
        assert_eq!(model["scores"], Value::Null);
        for cell in model["tasks"].as_object().unwrap().values() {
            assert_eq!(cell["reach"], Value::Null);
        }
    }
    let scale = &page["quality_scale"];
    assert_eq!(scale["strongest_score"], Value::Null);
    assert_eq!(scale["marks"], json!([]));
    assert_eq!(scale["top_score"]["locked"], "catalog_unavailable");

    // Rules can still be edited.
    let edited = call(
        &route,
        json!({"base": page["base"], "edits": [], "change":
            {"kind": "keep_free", "plan": PLAN, "percent": 40}}),
    )
    .await;
    assert_eq!(edited["edits"].as_array().unwrap().len(), 1);
    assert_eq!(
        find(&edited["plans"], PLAN)["keep_free_percent"]["value"],
        40.0
    );
}

#[tokio::test]
async fn a_catalog_that_never_loaded_shows_no_pick_either() {
    let (harness, _) = opened(|_| {}).await;
    harness.credentials().lock().unwrap().catalog_snapshot = None;
    let page = page(&harness).await;
    assert_eq!(
        page["catalog"],
        json!({"state": "not_loaded", "id": null, "version": null})
    );
    assert_eq!(task(&page, SUMMARY)["ranges"], json!([]));
}

/// Declare consumers as an installed module does.
fn declare(modules: &[(&str, Value)]) {
    let entries: Vec<Value> = modules
        .iter()
        .map(|(module, consumers)| {
            json!({
                "module_id": module, "nonce_verified": true,
                "role_declarations": {"routing/v1": {"consumers": consumers}},
            })
        })
        .collect();
    super::super::consumers::replace_catalog(&json!(entries));
}

#[tokio::test]
async fn tasks_come_from_the_declarations_by_module_with_children_inside() {
    let (harness, _) = configured_with(|_| {
        declare(&[
            (
                "zeta",
                json!([{"name": "zeta.untitled", "iq": 10}, {"name": "zeta.picture", "iq": 0, "kind": "image"},
                    {"name": "zeta.find", "iq": 0, "kind": "search"}]),
            ),
            (
                "prefrontal",
                json!([
                    {"name": "prefrontal.athena", "iq": 50, "title": "Research",
                     "description": "Several models answer"},
                    {"name": "prefrontal.athena.synthesizer", "iq": 50, "title": "Summary"},
                    {"name": "prefrontal.mason", "iq": 50, "eq": 35, "title": "Delegated work",
                     "ladder": ["example-subscription/model-c"]},
                ]),
            ),
            ("broca", json!([{"name": "broca.classifier", "iq": 0}])),
        ]);
    })
    .await;
    install_catalog_snapshot(&harness, &[]);
    settings(&harness, |config| {
        config["consumers"] = json!({"loose": {}});
    });
    let page = page(&harness).await;
    let ids: Vec<_> = page["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|task| task["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids,
        [
            "head",
            "broca.classifier",
            "prefrontal.athena",
            "prefrontal.mason",
            "zeta.untitled",
            "loose"
        ]
    );
    let head = task(&page, "head");
    assert_eq!(head["title"], "Fonso chats");
    assert_eq!(
        head["description"],
        "The conversations you have with Fonsos"
    );
    assert_eq!(head["module"], "striatum");
    assert_eq!(head["choice"]["value"], "chat");
    assert_eq!(head["choice"]["locked"], "chosen_in_chat");
    assert_eq!(
        cell(&page, "example-subscription/model-c", "head")["state"],
        "named"
    );
    let untitled = task(&page, "zeta.untitled");
    assert_eq!(
        (
            &untitled["title"],
            &untitled["description"],
            &untitled["module"]
        ),
        (&Value::Null, &Value::Null, &json!("zeta"))
    );
    assert_eq!(task(&page, "loose")["module"], Value::Null);
    let mason = task(&page, "prefrontal.mason");
    assert_eq!(mason["title"], "Delegated work");
    assert_eq!(mason["typical_eq"], 35, "what the task declares");
    assert_eq!(mason["choice"]["value"], "order");
    assert_eq!(mason["order"]["entries"][0]["state"], "ready");
    let athena = task(&page, "prefrontal.athena");
    assert_eq!(athena["description"], "Several models answer");
    assert_eq!(athena["choice"]["value"], "panel");
    assert_eq!(athena["children"][0]["id"], "prefrontal.athena.synthesizer");
    assert!(athena["children"][0]["jobs"].is_object());
    // Chats and panels have no jobs to replay.
    for quiet in [head, athena] {
        for member in ["jobs", "mix", "refused", "demand"] {
            assert_eq!(quiet[member], Value::Null, "{member} of {}", quiet["id"]);
        }
        assert_eq!(quiet["ranges"], json!([]), "{}", quiet["id"]);
    }
    // Nothing here serves a decision model, so no difficulty has one.
    let decisions = task(&page, "broca.classifier");
    assert_eq!(decisions["jobs"]["total"], 0);
    assert_eq!(decisions["mix"], json!([]));
    assert_eq!(decisions["demand"], json!([]));
    assert!(by_difficulty(&decisions["ranges"])
        .iter()
        .all(Value::is_null));
}

#[tokio::test]
async fn panels_seat_the_models_route_what_if_seats() {
    const ATHENA: &str = "prefrontal.athena";
    let (harness, _) = opened(|config| {
        config["consumers"][ATHENA] = owned();
    })
    .await;
    let page = page(&harness).await;
    let panels = task(&page, ATHENA)["panels"].as_array().unwrap().clone();
    let classes: Vec<_> = panels.iter().map(|panel| panel["class"].clone()).collect();
    assert_eq!(classes.len(), 6);
    let (ty, reply) = direct(&harness)
        .await
        .call(
            "route.what_if",
            &json!({"consumer": ATHENA, "panel": {"class": classes}}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    let mut seated = 0;
    for (panel, expected) in panels
        .iter()
        .zip(reply["result"]["panels"].as_array().unwrap())
    {
        let seats: Vec<_> = expected["seats"]
            .as_array()
            .unwrap()
            .iter()
            .map(|seat| {
                let variant = &seat["variant"];
                json!({"model": seat["route"].as_str().unwrap().splitn(3, '/').take(2)
                    .collect::<Vec<_>>().join("/"), "variant": variant})
            })
            .collect();
        seated += seats.len();
        assert_eq!(panel["seats"], json!(seats), "{expected}");
        let missing = match &expected["shortfall"] {
            Value::Null => &expected["refusal"]["detail"]["reason"],
            shortfall => &shortfall["code"],
        };
        assert_eq!(panel["missing"], *missing, "{expected}");
    }
    assert!(seated > 0, "{reply}");
}

#[tokio::test]
async fn a_draft_shows_the_picks_its_settings_would_give() {
    let (harness, owner) = opened(|config| {
        config["consumers"]["prefrontal.athena"] = owned();
    })
    .await;
    for iq in [15, 70, 95] {
        select(&owner, iq, 30, json!({})).await;
    }
    let route = direct(&harness).await;
    let saved = page(&harness).await;
    let strongest = saved["quality_scale"]["strongest_score"].as_f64().unwrap();
    let edits = json!([set_edit("/quality_at_100", json!(strongest - 300.0))]);
    let picked = by_difficulty(&task(&saved, SUMMARY)["ranges"])[100].clone();
    let draft = call(
        &route,
        json!({"base": saved["base"], "edits": edits, "change": {
            "kind": "rule", "target": picked, "task": SUMMARY, "state": "never"}}),
    )
    .await;
    assert_eq!(draft["base"], saved["base"]);
    let edits = draft["edits"].as_array().unwrap();
    assert_eq!(edits.len(), 2, "{edits:?}");
    assert_eq!(
        cell(&draft, picked.as_str().unwrap(), SUMMARY)["state"],
        "never"
    );
    assert_eq!(
        draft["quality_scale"]["top_score"]["value"],
        json!(strongest - 300.0)
    );
    let shown = by_difficulty(&task(&draft, SUMMARY)["ranges"]);
    assert_ne!(shown, by_difficulty(&task(&saved, SUMMARY)["ranges"]));
    let before = find(&draft["changes"]["tasks"], SUMMARY);
    for member in ["mix", "refused", "ranges"] {
        assert_eq!(
            before["before"][member],
            task(&saved, SUMMARY)[member],
            "{member}"
        );
        assert_eq!(
            before["after"][member],
            task(&draft, SUMMARY)[member],
            "{member}"
        );
    }

    // Apply the returned edit pointers to the user file, as config.plan does.
    let mut text = std::fs::read_to_string(harness.config_path_for_test()).unwrap();
    for edit in serde_json::from_value::<Vec<Edit>>(draft["edits"].clone()).unwrap() {
        let keys: Vec<String> = edit
            .path
            .strip_prefix('/')
            .unwrap()
            .split('/')
            .map(|part| part.replace("~1", "/").replace("~0", "~"))
            .collect();
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
        match edit.set {
            Some(value) => subc_jsonc::set_member(&mut text, &keys, &value).unwrap(),
            None => {
                subc_jsonc::remove_member(&mut text, &keys).unwrap();
            }
        }
    }
    settings(&harness, |config| {
        *config = serde_json::from_str(&text).unwrap()
    });
    let after = page(&harness).await;
    let typical = task(&draft, SUMMARY)["typical_eq"].as_u64().unwrap();
    assert_eq!(typical, 30);
    assert_eq!(shown, what_if(&harness, SUMMARY, typical).await);
    for member in ["tasks", "plans", "models", "quality_scale"] {
        assert_eq!(after[member], draft[member], "{member}");
    }
}

/// Every task's preview and the rows made from it, for one draft.
async fn evaluated(
    draft: &Draft,
    accounts: &crate::account_selection::Sweep,
    caller: &Caller,
    deps: &Deps<'_>,
) -> Vec<String> {
    let shown = Shown::read(draft, accounts, deps, PageState::Ready).unwrap();
    let shown = Arc::new(shown);
    let answers = tasks::evaluate(&shown, None, caller, &OwnedDeps::from(deps))
        .await
        .unwrap();
    let view = View::new(draft, &shown.known.subjects);
    let mut found: Vec<_> = answers
        .iter()
        .map(|(task, answer)| format!("{task}: {:?}", answer.preview))
        .collect();
    let models = models::rows(&shown, &view, &answers);
    found.push(serde_json::to_string(&models).unwrap());
    found.push(serde_json::to_string(&tasks::rows(&shown, &view, &answers)).unwrap());
    found
}

/// Tasks that differ in how they pay and at which speed they run.
pub(in crate::routing_v1) fn differing_tasks(harness: &Harness) {
    harness.edit_config(|config| {
        config["consumers"]["tasks.metered"] = owned();
        config["consumers"]["tasks.metered"]["pay_per_token"] = json!(true);
        config["consumers"]["tasks.fast"] = owned();
        config["consumers"]["tasks.fast"]["service_tier"] = json!("fast");
        config["consumers"]["tasks.list"] = owned();
        config["consumers"]["tasks.list"]["mode"] = json!("ladder");
        config["consumers"]["tasks.list"]["ladder"] =
            json!(["cpu-provider-1/model-3", "cpu-provider-0/model-1"]);
        config["consumers"]["prefrontal.athena"] = owned();
        config["providers"]["cpu-provider-2"]["pin_only"] = json!(false);
    });
}

/// The production-size fixture, under the saved and under edited settings.
#[tokio::test]
async fn sharing_account_answers_changes_no_page() {
    use super::super::request_cpu_bench::FIXTURE_NOW;
    let _clock = crate::InjectedClock::set(FIXTURE_NOW);
    let fixture = super::super::task_preview_tests::varied_production();
    let harness = &fixture.harness;
    differing_tasks(harness);
    hold(harness);
    let path = harness.config_path_for_test();
    let credentials = harness.credentials();
    let deps = Deps {
        quota_cache: harness.quota_cache_for_test(),
        store: harness.store(),
        routing_config_path: &path,
        operator_config_path: &path,
        broca_credentials: &credentials,
    };
    let caller = direct(harness).await.caller_for_test();
    let saved = open_draft(&json!({}), &path, false).unwrap();
    // The reserve decides which accounts are free, so the drafts need answers of
    // their own from the same captured accounts.
    let edits = [set_edit(
        "/providers/cpu-provider-0/accounts",
        json!({"weekly_reserve_percent": 100}),
    )];
    let edited = json!({"base": saved.base(), "edits": edits});
    let edited = open_draft(&edited, &path, true).unwrap();
    let capture = || crate::account_selection::Sweep::capture(deps.store).unwrap();
    let shared = capture().sharing_answers();
    let mut pages = Vec::new();
    for draft in [&saved, &edited, &saved] {
        let page = evaluated(draft, &shared, &caller, &deps).await;
        assert_eq!(page, evaluated(draft, &capture(), &caller, &deps).await);
        pages.push(page);
    }
    assert_ne!(pages[0], pages[1], "the edit changes who can be picked");
    assert_eq!(pages[0], pages[2]);
    let picks = |task: &str| {
        let start = format!("{task}: ");
        pages[0]
            .iter()
            .find_map(|page| page.strip_prefix(&start))
            .unwrap()
            .to_owned()
    };
    assert_ne!(picks("tasks.metered"), picks(SUMMARY));
}

#[tokio::test]
async fn a_second_evaluation_waits_for_the_first() {
    let (harness, _) = opened(|_| {}).await;
    let route = direct(&harness).await;
    let turn = super::turn().await;
    let request = json!({});
    let mut waiting = std::pin::pin!(route.call(OP, &request));
    let early = tokio::time::timeout(std::time::Duration::from_millis(300), &mut waiting).await;
    assert!(early.is_err(), "the page didn't wait");
    // Requests for work don't.
    let (_, summary) = direct(&harness)
        .await
        .call("route.ladder_choices", &json!({"consumer": SUMMARY}))
        .await;
    assert!(summary["result"]["models"].is_array(), "{summary}");
    let base = held(&harness.config_path_for_test()).unwrap();
    let base = Draft::unedited(&base).base().clone();
    let job = json!({"base": base, "edits": [], "task": SUMMARY, "iq": 40, "eq": 20});
    let other = direct(&harness).await;
    let mut simulation = std::pin::pin!(other.call("route.settings_simulate", &job));
    let early = tokio::time::timeout(std::time::Duration::from_millis(300), &mut simulation).await;
    assert!(early.is_err(), "the simulation didn't wait");
    drop(turn);
    assert_eq!(waiting.await.0, FrameType::Response);
    assert_eq!(simulation.await.0, FrameType::Response);
}
