//! What a classification request asked for reaches the ledger and its price
//! estimate, and never the choice of its model.

use striatum_core::task_profile::{ProfileLevel, TaskProfile, TokenVector};
use striatum_core::{fact_route_key, ModelFact, UsageObservation};

use super::*;
use crate::routing_v1::select::profiles_from;
use crate::select::TaskProfileLookup;
use crate::task_profile_refresh::{build_snapshot, ProfileSnapshot};

const CHILD: &str = "broca.classifier.mail";
const DAY_MS: i64 = 24 * 60 * 60 * 1_000;

/// The recorded requirements of every decision, oldest first.
fn recorded(harness: &Harness) -> Vec<Value> {
    let connection = rusqlite::Connection::open(harness.store_path()).unwrap();
    let mut statement = connection
        .prepare("SELECT requirements_json FROM model_route_decisions ORDER BY rowid")
        .unwrap();
    let rows = statement
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap();
    rows.map(|row| serde_json::from_str(&row.unwrap()).unwrap())
        .collect()
}

#[tokio::test]
async fn every_decision_keeps_the_difficulty_and_questions_it_was_asked_with() {
    let harness = rig(decision_grades, |_| {});
    let route = harness.bind(reserved("broca"), None).await;
    let ask = |consumer: &str, requirements: Value| json!({"consumer": consumer, "requirements": requirements});
    let mut asked = Vec::new();
    for consumer in [CONSUMER, CHILD] {
        for (requirements, expected) in [
            (
                json!({"iq": 40, "eq": 25, "questions": 3}),
                (40.0, 25.0, json!(3)),
            ),
            (json!({"iq": 80}), (80.0, 0.0, Value::Null)),
            (json!({"iq": 0, "questions": 1}), (0.0, 0.0, json!(1))),
        ] {
            result(
                route
                    .call("route.select", &ask(consumer, requirements))
                    .await,
            );
            asked.push(expected);
        }
    }
    // Refused by selection, then refused for a model the request named.
    let mut nobody = ask(CONSUMER, json!({"iq": 70, "eq": 10, "questions": 2}));
    nobody["exclude"] = json!([JEV, CLEF, FLASH]);
    let mut pinned = ask(CONSUMER, json!({"iq": 65, "eq": 5}));
    pinned["pin"] = json!("typesafe/unheard-of");
    for (params, expected) in [
        (nobody, (70.0, 10.0, json!(2))),
        (pinned, (65.0, 5.0, Value::Null)),
    ] {
        let (frame, reply) = route.call("route.select", &params).await;
        assert_eq!(frame, FrameType::Error, "{reply}");
        asked.push(expected);
    }
    let recorded = recorded(&harness);
    assert_eq!(recorded.len(), asked.len(), "{recorded:?}");
    for (row, (iq, eq, questions)) in recorded.iter().zip(asked) {
        assert_eq!(row["iq"].as_f64(), Some(iq), "{row}");
        assert_eq!(row["eq"].as_f64(), Some(eq), "{row}");
        assert_eq!(row.get("questions"), Some(&questions), "{row}");
    }
}

fn profile(tokens: TokenVector) -> TaskProfile {
    TaskProfile {
        tokens,
        level: ProfileLevel::OwnCell,
        task_count: 20,
        own_task_count: 20,
        own_weight: 1.0,
        keeps_tokenizer: true,
    }
}

/// Finished tasks used mostly input below difficulty 10 and mostly output above.
fn varied(_: &str, iq: f64, facts: &[ModelFact]) -> TaskProfileLookup {
    let tokens = if iq < 10.0 {
        TokenVector {
            fresh_input: 1_000_000.0,
            ..Default::default()
        }
    } else {
        TokenVector {
            output_excluding_reasoning: 1_000_000.0,
            ..Default::default()
        }
    };
    TaskProfileLookup {
        profiles: facts
            .iter()
            .map(|fact| (fact_route_key(fact), profile(tokens)))
            .collect(),
        providers_without_cache_write_reports: Default::default(),
    }
}

/// The models before and after the difficulty was recorded are the same ones:
/// this test passes on both versions.
#[tokio::test]
async fn difficulty_reaches_the_choice_only_through_the_grades() {
    const LONG: &str = "cloudflare-workers-ai/@cf/cloudflare/clef/long";
    let rate =
        |units: i64| json!({"state": "priced", "currency": "USD", "units": units, "exponent": 9});
    let harness = rig(
        |catalog| {
            decision_grades(catalog);
            // Clef is cheaper by input and Long by output. An order entry for
            // Clef stands for both, because Long's id continues Clef's.
            let mut long = catalog["models"][CLEF].clone();
            long["rate.input"] = rate(5_000_000_000);
            long["rate.output"] = rate(1_000_000_000);
            catalog["models"][LONG] = long;
            catalog["models"][CLEF]["rate.output"] = rate(9_000_000_000);
        },
        |description| {
            let models = description["result"]["models"].as_array_mut().unwrap();
            let mut long = models
                .iter()
                .find(|model| model["model"] == CLEF)
                .unwrap()
                .clone();
            long["model"] = json!(LONG);
            models.push(long);
        },
    );
    let route = harness.bind(reserved("broca"), None).await;
    let picks = async |iqs: &[u8]| {
        let mut picks = Vec::new();
        for iq in iqs {
            let params = request(json!({"iq": iq}));
            picks.push(route_key(
                &route.select_with_profiles(&params, &varied).await.unwrap(),
            ));
        }
        picks
    };
    let iqs = [0, 1, 9, 10, 25, 40, 41, 60, 85, 100];
    let by_grade = [FLASH, JEV, JEV, JEV, JEV, JEV, CLEF, CLEF, CLEF, CLEF];
    assert_eq!(picks(&iqs).await, by_grade);
    for order in [vec![CLEF], vec![FLASH, CLEF]] {
        harness.edit_config(|config| {
            config["consumers"][CONSUMER]["ladder"] = json!(order);
        });
        assert_eq!(picks(&iqs).await, [order[0]; 10], "{order:?}");
    }
}

/// `count` finished tasks of [`CONSUMER`] on Flash with these input tokens.
fn finished(harness: &Harness, name: &str, requirements: Value, count: usize, tokens: f64) {
    let provider = FLASH.split_once('/').unwrap();
    for at in 0..count {
        let id = format!("{name}-{at}");
        harness
            .store()
            .record_decision_with_task_ref(
                &striatum_core::DecisionInput {
                    decision_id: Some(id.clone()),
                    decision_kind: "single".into(),
                    consumer: Some(CONSUMER.into()),
                    target_agent: CONSUMER.into(),
                    selected_model_id: Some(provider.1.into()),
                    requirements_json: requirements.to_string(),
                    score_json: "{}".into(),
                    rejected_json: "[]".into(),
                    ..Default::default()
                },
                Some("broca"),
                None,
                Some(&id),
            )
            .unwrap();
        harness
            .store()
            .record_usage_delivery_for_decision(
                &UsageObservation {
                    id: id.clone(),
                    route_key: FLASH.into(),
                    capacity_key: FLASH.into(),
                    provider_id: provider.0.into(),
                    input_tokens: Some(tokens),
                    cached_read_tokens: Some(0.0),
                    cache_write_tokens: Some(0.0),
                    output_tokens: 0.0,
                    reasoning_tokens: Some(0.0),
                    duration_ms: 1.0,
                    workload_class: None,
                    account_key: None,
                    observed_at: (crate::now_ms() as i64 - 2 * DAY_MS) as f64,
                },
                &id,
            )
            .unwrap();
    }
}

#[tokio::test]
async fn an_estimate_reads_finished_tasks_of_the_difficulty_asked_for() {
    let harness = rig(|_| {}, |_| {});
    let route = harness.bind(reserved("broca"), None).await;
    let snapshot = || -> std::sync::Arc<ProfileSnapshot> {
        let now = crate::now_ms() as i64;
        let rows = harness.store().closed_task_usage(now).unwrap();
        build_snapshot(&rows, &harness.store().get_facts().unwrap()).into()
    };
    let estimates = async |iqs: &[u8]| {
        let snapshot = snapshot();
        let lookup =
            move |task: &str, iq, facts: &[ModelFact]| profiles_from(&snapshot, task, iq, facts);
        let mut tokens = Vec::new();
        for iq in iqs {
            let params = request(json!({"iq": iq}));
            let answer = route.select_with_profiles(&params, &lookup).await.unwrap();
            assert_eq!(route_key(&answer), FLASH);
            let price = &answer["price"];
            let rate = price["rates_per_mtok"]["input"].as_f64().unwrap();
            tokens.push(
                price["estimated_task_usd"]
                    .as_f64()
                    .map(|usd| (usd / rate * 1_000_000.0).round()),
            );
        }
        tokens
    };
    assert_eq!(estimates(&[0, 45]).await, [None, None]);

    // On the first day there are only tasks recorded with difficulty 0, whatever
    // was asked. A request of any difficulty falls back to the mean of them all.
    finished(&harness, "old", json!({"iq": 0.0, "eq": 0.0}), 20, 1_000.0);
    assert_eq!(estimates(&[0, 45, 100]).await, [Some(1_000.0); 3]);

    // As soon as one level has enough tasks of its own, it uses only those.
    let asked = |iq: f64| json!({"iq": iq, "eq": 0.0, "questions": null});
    finished(&harness, "middle", asked(45.0), 20, 4_000.0);
    assert_eq!(
        estimates(&[0, 40, 45, 49, 80]).await,
        [
            Some(1_000.0),
            Some(4_000.0),
            Some(4_000.0),
            Some(4_000.0),
            // The two costliest of the 40 tasks are trimmed.
            Some((20.0 * 1_000.0 + 18.0 * 4_000.0_f64) / 38.0).map(f64::round),
        ]
    );

    // The preview of the same request prices it by the same tasks.
    let snapshot = snapshot();
    let lookup =
        move |task: &str, iq, facts: &[ModelFact]| profiles_from(&snapshot, task, iq, facts);
    let operator = harness.bind(json!({"kind": "direct"}), None).await;
    let preview = operator
        .what_if_with_profiles(&json!({"consumer": CONSUMER, "iqs": [0, 45]}), &lookup)
        .await
        .unwrap();
    let cost = |at: usize| preview["results"][at]["pick"]["cost_usd"].as_f64().unwrap();
    assert!((cost(1) / cost(0) - 4.0).abs() < 1e-9, "{preview}");
}

/// A page asks for every difficulty, and models with the same grade share the
/// work: only a different order of models is decided anew.
#[tokio::test]
async fn a_task_preview_decides_each_order_of_models_once() {
    use crate::routing_v1::task_preview::DemandPoint;

    let harness = rig(decision_grades, |_| {});
    let operator = harness.bind(json!({"kind": "direct"}), None).await;
    let points: Vec<_> = (0..=100)
        .map(|iq| DemandPoint {
            iq: f64::from(iq),
            eq: Some(20.0),
        })
        .collect();
    let answer = operator.task_preview(CONSUMER, &points, &[], None).await;
    // All three models, both graded ones, then the better one alone.
    assert_eq!(answer.scorings, 3);
    let model = |iq: usize| {
        let route = &answer.at(iq).as_ref().unwrap().route;
        format!("{}/{}", route.provider, route.model)
    };
    assert_eq!(
        [0, 1, 40, 41, 100].map(model),
        [FLASH, JEV, JEV, CLEF, CLEF]
    );
    assert!(answer.candidates.is_empty(), "the page shows none");
}
