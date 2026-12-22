//! The task preview must agree with `route.what_if`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use cortexkit_role_routing_conformance::fixture;
use serde_json::{json, Value};
use striatum_core::{RouteStateStore, ScoreProvenance};
use subc_protocol::FrameType;

use super::conformance_tests::{Harness, Route};
use super::dispatch_tests::configured;
use super::request_cpu_bench::{production_fixture, RequestFixture, FIXTURE_NOW};
use super::select::ProfileLookup;
use super::task_preview::{preview, DemandPoint, PointOutcome, Readiness, RefusedBy, TaskRequest};
use super::what_if_tests::rows;
use super::{Caller, Deps};

/// Demands compared so far, by the address of the store they ran against.
static COMPARED: Mutex<BTreeMap<usize, usize>> = Mutex::new(BTreeMap::new());

/// Set by benchmarks, so that a timed `route.what_if` does only its own work.
pub(super) static PAUSED: AtomicBool = AtomicBool::new(false);

fn compared(store: &crate::SharedStore) -> usize {
    let key = Arc::as_ptr(store) as usize;
    COMPARED.lock().unwrap().get(&key).copied().unwrap_or(0)
}

/// The parts of a `route.what_if` row that a preview answers.
fn row_outcome(row: &Value) -> Value {
    match row["pick"].as_object() {
        Some(pick) => json!({
            "route": pick["route"], "variant": pick["variant"], "billing": pick["billing"],
        }),
        None => json!({
            "code": row["refusal"]["code"], "reason": row["refusal"]["detail"]["reason"],
        }),
    }
}

fn outcome(outcome: &PointOutcome) -> Value {
    match outcome {
        Ok(picked) => json!({
            "route": picked.route.route_key, "variant": picked.route.variant,
            "billing": picked.route.billing,
        }),
        Err(refusal) => json!({"code": refusal.code, "reason": refusal.reason}),
    }
}

/// Answer the demands of a finished `route.what_if` sweep again through the
/// preview, in one call, and compare every row.
pub(super) async fn assert_agrees(
    request: TaskRequest<'_>,
    eq: Option<f64>,
    rows: &[Value],
    caller: &Caller,
    deps: &Deps<'_>,
    profile_lookup: &ProfileLookup,
) {
    if rows.is_empty()
        || PAUSED.load(Ordering::Relaxed)
        || crate::account_selection::Sweep::hooked(deps.routing_config_path)
    {
        return;
    }
    let points: Vec<_> = rows
        .iter()
        .map(|row| DemandPoint {
            iq: row["iq"].as_f64().unwrap(),
            eq,
        })
        .collect();
    let consumer = request.consumer;
    let answer = Box::pin(preview(
        TaskRequest {
            points: &points,
            ..request
        },
        caller,
        deps,
        profile_lookup,
    ))
    .await
    .unwrap();
    for (at, row) in rows.iter().enumerate() {
        assert_eq!(
            outcome(answer.at(at)),
            row_outcome(row),
            "{consumer} at iq {} eq {eq:?}",
            points[at].iq
        );
        if let Some(quality) = answer.quality {
            let (top, scale) = (quality.strongest, quality.scale);
            assert_eq!(row["top_routable"], json!({"elo": top.elo, "eq": top.eq}));
            // A row names the scale only while `quality_at_100` is set.
            let shown = row.get("quality_scale").unwrap_or(&row["top_routable"]);
            assert_eq!(*shown, json!(scale), "{consumer}");
        }
        *COMPARED
            .lock()
            .unwrap()
            .entry(Arc::as_ptr(deps.store) as usize)
            .or_default() += 1;
    }
}

const PROVIDER_A: &str = "example-provider";
const PROVIDER_B: &str = "example-subscription";

pub(super) fn steps() -> Vec<u8> {
    (0..=100).step_by(5).collect()
}

async fn operator(harness: &Arc<Harness>) -> Route {
    harness.bind(json!({"kind": "direct"}), None).await
}

/// Run `route.what_if` for one consumer over every fifth iq and these eqs. The
/// sweep itself compares each row with the preview; this returns the rows.
async fn compare(
    harness: &Arc<Harness>,
    params: &Value,
    eqs: &[Option<u8>],
    profiles: &ProfileLookup,
) -> Vec<Value> {
    let operator = operator(harness).await;
    let before = compared(harness.store());
    let mut rows = Vec::new();
    for eq in eqs {
        let mut params = params.clone();
        params["iqs"] = json!(steps());
        if let Some(eq) = eq {
            params["eq"] = json!(eq);
        }
        let reply = operator
            .what_if_with_profiles(&params, profiles)
            .await
            .unwrap();
        rows.extend(reply["results"].as_array().unwrap().clone());
    }
    assert_eq!(
        compared(harness.store()) - before,
        rows.len(),
        "every row was compared"
    );
    rows
}

/// [`compare`] over the demands every special case is checked on.
pub(super) async fn agree_over_grid(harness: &Arc<Harness>, params: Value) -> Vec<Value> {
    agree_with_profiles(harness, params, &super::select::live_profile_lookup).await
}

pub(super) async fn agree_with_profiles(
    harness: &Arc<Harness>,
    params: Value,
    profiles: &ProfileLookup,
) -> Vec<Value> {
    let eqs = [None, Some(0), Some(50), Some(100)];
    compare(harness, &params, &eqs, profiles).await
}

/// [`compare`] over the 21 by 21 map.
async fn agree_over_map(harness: &Arc<Harness>, consumer: &str) -> Vec<Value> {
    let eqs: Vec<_> = steps().into_iter().map(Some).collect();
    let params = json!({"consumer": consumer});
    compare(harness, &params, &eqs, &super::select::live_profile_lookup).await
}

pub(super) fn distinct(rows: &[Value]) -> usize {
    rows.iter()
        .map(|row| row_outcome(row).to_string())
        .collect::<BTreeSet<_>>()
        .len()
}

/// Register each built-in task, and a child of it with its own eq.
pub(super) fn register_consumers(harness: &Harness) {
    harness.edit_config(|config| {
        for (at, consumer) in crate::select_policy::Consumer::ALL.into_iter().enumerate() {
            config["consumers"][consumer.id()] = json!({"owner": "prefrontal"});
            config["consumers"][format!("{}.child", consumer.id())] = json!({"eq": 15 * at});
        }
    });
}

fn consumers(harness: &Harness) -> Vec<String> {
    super::consumers::effective(&harness.operator_config()).names()
}

/// Spread grades and prices so that demand decides, with some models ungraded
/// and some without a price.
pub(super) fn vary(harness: &Harness) {
    for (at, mut fact) in harness.store().get_facts().unwrap().into_iter().enumerate() {
        fact.scores.elo = 1_200.0 + ((at * 131) % 900) as f64;
        fact.scores.eq = 1_100.0 + ((at * 257) % 900) as f64;
        fact.scores.speed = 40.0 + ((at * 17) % 160) as f64;
        fact.cost_per_m_tok_out = (at % 11 != 3).then_some(0.5 + ((at * 7) % 40) as f64);
        let mut source = striatum_core::FactSource::Override;
        if at % 13 == 5 {
            let key = striatum_core::fact_to_route(&fact).route_key;
            harness.store().delete_fact(&key).unwrap();
            fact.score_provenance = ScoreProvenance::Unscored;
            source = striatum_core::FactSource::Unscored;
        }
        harness.store().upsert_fact(&fact, source).unwrap();
    }
}

/// The production-size fixture with varied models and an entry in the settings
/// for each kind of rule.
pub(super) fn varied_production() -> RequestFixture {
    let fixture = production_fixture();
    vary(&fixture.harness);
    fixture.edit_config(|config| {
        for (at, rule) in [
            json!({"not_for": [fixture::SUMMARY]}),
            json!({"pin_only": true}),
            json!({"pin_only_for": [fixture::SUMMARY]}),
            json!({"only_for": ["someone-else"]}),
        ]
        .into_iter()
        .cycle()
        .take(60)
        .enumerate()
        {
            config["models"][format!("cpu-provider-{}/model-{}", at % 10, at)] = rule;
        }
    });
    fixture
}

#[tokio::test]
async fn every_registered_consumer_agrees_over_the_demand_grid() {
    let (harness, _) = configured().await;
    vary(&harness);
    register_consumers(&harness);
    let names = consumers(&harness);
    assert!(names.len() > 10, "{names:?}");
    let mut varied = 0;
    for consumer in names {
        let rows = agree_over_grid(&harness, json!({"consumer": consumer})).await;
        varied += usize::from(distinct(&rows) > 1);
    }
    assert!(varied > 0, "demand never changed a pick");
}

#[tokio::test]
async fn production_sized_catalog_agrees_over_the_demand_grid() {
    let _clock = crate::InjectedClock::set(FIXTURE_NOW);
    let fixture = varied_production();
    // Two eqs keep a debug build under a minute. The ignored sweep below covers
    // every consumer and the whole map.
    let rows = compare(
        &fixture.harness,
        &json!({"consumer": fixture::SUMMARY}),
        &[None, Some(50)],
        &super::select::live_profile_lookup,
    )
    .await;
    assert!(distinct(&rows) > 3, "{}", distinct(&rows));
}

/// Every consumer on the production-size fixture, one of them over the whole
/// 21 by 21 map. A debug build needs many minutes for it.
#[tokio::test]
#[ignore = "release equality sweep: cargo test --release production_sized_consumers_agree -- --ignored"]
async fn production_sized_consumers_agree_with_every_what_if_row() {
    let _clock = crate::InjectedClock::set(FIXTURE_NOW);
    let fixture = varied_production();
    let rows = agree_over_map(&fixture.harness, fixture::SUMMARY).await;
    println!(
        "full map: {} rows, {} distinct answers",
        rows.len(),
        distinct(&rows)
    );
    register_consumers(&fixture.harness);
    for consumer in consumers(&fixture.harness) {
        let rows = agree_over_grid(&fixture.harness, json!({"consumer": consumer})).await;
        println!(
            "{consumer}: {} rows, {} distinct answers",
            rows.len(),
            distinct(&rows)
        );
    }
}

#[tokio::test]
async fn the_whole_map_agrees_for_one_consumer() {
    let (harness, _) = configured().await;
    vary(&harness);
    let rows = agree_over_map(&harness, fixture::SUMMARY).await;
    assert_eq!(rows.len(), 441);
    assert!(distinct(&rows) > 1);
}

#[tokio::test]
async fn consumer_policies_agree_over_the_demand_grid() {
    let (harness, _) = configured().await;
    vary(&harness);
    let routes: Vec<String> = harness
        .store()
        .get_facts()
        .unwrap()
        .iter()
        .map(|fact| format!("{}/{}", fact.provider_id, fact.model_id))
        .collect();
    let mut ladder = vec!["absent/model".to_owned()];
    ladder.extend(routes.iter().cloned());
    let mut refused = 0;
    for policy in [
        json!({"iq": 62.5}),
        json!({"eq": 70}),
        json!({"iq": 80, "eq": 20}),
        json!({"below_bar": "refuse"}),
        json!({"below_bar": "refuse", "eq": 95}),
        json!({"mode": "ladder", "ladder": ladder}),
        json!({"mode": "ladder", "ladder": ladder, "below_bar": "refuse"}),
        json!({"mode": "ladder", "ladder": ["absent/model"]}),
        json!({"pin": {"model": routes[0]}}),
        json!({"pin": {"model": "absent/model"}}),
        json!({"context_tokens": 150_000}),
        json!({"context_tokens": 90_000_000}),
        json!({"max_output_tokens": 1_000_000_000}),
        json!({"pay_per_token": true}),
        json!({"service_tier": "fast"}),
        json!({"tool_capabilities": ["absent-tool"]}),
        json!({"runner": "absent-runner"}),
        json!({"runners": []}),
    ] {
        harness.edit_config(|config| {
            let mut policy = policy.clone();
            policy["owner"] = json!(fixture::CONSUMER.trim_start_matches("reserved:"));
            config["consumers"][fixture::SUMMARY] = policy;
        });
        for pricing in [json!({}), json!({"overqualification": "cost_scaled"})] {
            let rows = agree_over_grid(
                &harness,
                json!({"consumer": fixture::SUMMARY, "pricing_patch": pricing}),
            )
            .await;
            refused += rows.iter().filter(|row| row["pick"].is_null()).count();
        }
    }
    assert!(refused > 0, "no policy refused a demand");
}

/// Block every account of a provider the way a confirmed usage limit does.
pub(super) fn exhaust(harness: &Harness, provider: &str, now: i64) {
    use striatum_core::accounts::{ConfirmationSource, Fence, ResetTime};
    let accounts: BTreeSet<String> = harness
        .credentials()
        .lock()
        .unwrap()
        .listed_credentials()
        .iter()
        .filter(|row| {
            row.provider_ids.iter().any(|id| id == provider)
                || row.serves.iter().any(|id| id == provider)
        })
        .filter_map(|row| row.account_id.clone())
        .collect();
    assert!(!accounts.is_empty());
    harness
        .store()
        .account_transaction(|tx| {
            for account_id in &accounts {
                let fence = Fence {
                    account_id: account_id.clone(),
                    pool: None,
                    recovery_set: Vec::new(),
                    observed_at_ms: now,
                    reset: ResetTime::Missing,
                    retry_hint_ms: None,
                    source: ConfirmationSource::BrocaAccountLimit,
                };
                tx.insert_fence(&striatum_store::AccountFenceRow {
                    fence_id: format!("exhausted-{provider}-{account_id}"),
                    provider: provider.into(),
                    account_id: account_id.clone(),
                    scope_json: "null".into(),
                    fence_json: serde_json::to_string(&fence).unwrap(),
                    source: "broca_account_limit".into(),
                    observed_at: now,
                    principal: "fixture".into(),
                    admission_id: None,
                    observation_id: None,
                    created_at: now,
                    cleared_at: None,
                    cleared_reason: None,
                })?;
            }
            Ok(())
        })
        .unwrap();
    harness.store().reload_account_state_for_test().unwrap();
}

#[tokio::test]
async fn out_of_quota_equals_accounts_that_are_really_exhausted() {
    const NOW: i64 = 1_800_000_000_000;
    let _clock = crate::InjectedClock::set(NOW as u64);
    let points: Vec<_> = steps()
        .into_iter()
        .flat_map(|iq| {
            [None, Some(0.0), Some(50.0), Some(100.0)].map(|eq| DemandPoint {
                iq: f64::from(iq),
                eq,
            })
        })
        .collect();
    for policy in [
        json!({}),
        json!({"below_bar": "refuse"}),
        json!({"mode": "ladder", "ladder": [
            "example-subscription/model-c", "example-provider/model-a", "example-subscription/model-d",
        ]}),
    ] {
        for out in [&[PROVIDER_B][..], &[PROVIDER_A], &[PROVIDER_A, PROVIDER_B]] {
            let (harness, _) = configured().await;
            vary(&harness);
            harness.edit_config(|config| {
                let mut policy = policy.clone();
                policy["owner"] = json!(fixture::CONSUMER.trim_start_matches("reserved:"));
                config["consumers"][fixture::SUMMARY] = policy;
            });
            let operator = operator(&harness).await;
            let before = rows(&harness);
            let state = crate::account_state::snapshot(harness.store()).unwrap();
            let assumed = operator
                .task_preview(fixture::SUMMARY, &points, out, None)
                .await;
            assert_eq!(rows(&harness), before, "the preview wrote a row");
            assert_eq!(
                *state,
                *crate::account_state::snapshot(harness.store()).unwrap(),
                "the preview published account state"
            );
            let untouched = operator
                .task_preview(fixture::SUMMARY, &points, &[], None)
                .await;
            for provider in out {
                exhaust(&harness, provider, NOW);
            }
            // The rows of this sweep are compared with a preview as well.
            let real = agree_over_grid(&harness, json!({"consumer": fixture::SUMMARY})).await;
            // `points` lists every eq of an iq together; the sweeps go by eq.
            for (at, point) in points.iter().enumerate() {
                let row = &real[(at % 4) * steps().len() + at / 4];
                assert_eq!(row["iq"].as_f64(), Some(point.iq));
                assert_eq!(
                    outcome(assumed.at(at)),
                    row_outcome(row),
                    "{policy} without {out:?} at {point:?}"
                );
            }
            assert!(
                (0..points.len()).any(|at| assumed.at(at) != untouched.at(at)),
                "assuming {out:?} out of quota changed nothing"
            );
            // A provider that is really out stays as it is.
            let again = operator
                .task_preview(fixture::SUMMARY, &points, out, None)
                .await;
            for at in 0..points.len() {
                assert_eq!(again.at(at), assumed.at(at));
            }
        }
    }
}

#[tokio::test]
async fn a_map_prepares_the_task_once() {
    let _clock = crate::InjectedClock::set(FIXTURE_NOW);
    let fixture = varied_production();
    let harness = &fixture.harness;
    let operator = operator(harness).await;
    let points = map();
    assert_eq!(points.len(), 441);
    super::select::take_input_builds(harness);
    let before = rows(harness);
    let answer = operator
        .task_preview(fixture::SUMMARY, &points, &[], None)
        .await;
    assert_eq!(rows(harness), before);
    assert_eq!(answer.points.len(), 441);
    assert_eq!(
        super::select::take_input_builds(harness),
        [1, 1, 1],
        "facts, prices and accounts are read once for the whole map"
    );
    assert_eq!(answer.scorings, 1, "one candidate set is prepared");
    // Demands that settings make equal share one decision.
    harness.edit_config(|config| {
        config["consumers"][fixture::SUMMARY]["iq"] = json!(50);
        config["consumers"][fixture::SUMMARY]["eq"] = json!(50);
    });
    let fixed = operator
        .task_preview(fixture::SUMMARY, &points, &[], None)
        .await;
    assert_eq!(fixed.outcomes.len(), 1);
}

/// A ladder entry is held to the same bar as any other model. A stronger entry
/// that is out of quota still sets that bar, so with `below_bar: refuse` the
/// entries after it are refused once the demand is too high for them.
#[tokio::test]
async fn a_ladder_pick_can_depend_on_the_demand() {
    let (harness, _) = configured().await;
    let (strong, weak) = ("example-subscription/model-c", "example-provider/model-a");
    for mut fact in harness.store().get_facts().unwrap() {
        let key = format!("{}/{}", fact.provider_id, fact.model_id);
        fact.scores.elo = if key == strong { 2_000.0 } else { 1_300.0 };
        fact.scores.eq = 1_500.0;
        harness
            .store()
            .upsert_fact(&fact, striatum_core::FactSource::Override)
            .unwrap();
    }
    harness.edit_config(|config| {
        config["consumers"][fixture::SUMMARY] = json!({
            "owner": fixture::CONSUMER.trim_start_matches("reserved:"),
            "mode": "ladder", "ladder": [strong, weak, "absent/model"], "below_bar": "refuse",
        });
    });
    let operator = operator(&harness).await;
    let points = [0.0, 100.0].map(|iq| DemandPoint { iq, eq: Some(0.0) });
    let route = |outcome: &PointOutcome| {
        outcome
            .as_ref()
            .map(|picked| picked.route.route_key.clone())
            .map_err(|refusal| refusal.reason.clone())
    };
    let states = |answer: &super::task_preview::TaskPreview| {
        answer
            .ladder
            .as_ref()
            .unwrap()
            .iter()
            .map(|entry| entry.state.clone())
            .collect::<Vec<_>>()
    };
    let missing = Readiness::Unavailable("unknown_model".into());

    let ready = operator
        .task_preview(fixture::SUMMARY, &points, &[], None)
        .await;
    assert_eq!(
        states(&ready),
        [Readiness::Ready, Readiness::Ready, missing.clone()]
    );
    for at in 0..points.len() {
        assert_eq!(route(ready.at(at)), Ok(strong.into()));
        let following = &ready.at(at).as_ref().unwrap().following;
        assert_eq!(following.len(), 1, "{following:?}");
        assert_eq!(following[0].route_key, weak);
    }

    let out = operator
        .task_preview(fixture::SUMMARY, &points, &[PROVIDER_B], None)
        .await;
    assert_eq!(
        states(&out),
        [
            Readiness::OutOfQuota { until_ms: None },
            Readiness::Ready,
            missing
        ]
    );
    assert_eq!(route(out.at(0)), Ok(weak.into()));
    assert_eq!(route(out.at(1)), Err(Some("accounts_blocked".into())));
    assert!(ready.same_pick(0, 1), "with quota, iq does not matter");
    assert!(!out.same_pick(0, 1), "without it, iq decides");
    exhaust(&harness, PROVIDER_B, crate::now_ms() as i64);
    let rows = agree_over_grid(&harness, json!({"consumer": fixture::SUMMARY})).await;
    assert_eq!(rows[0]["pick"]["route"], weak);
    assert_eq!(
        rows[20]["refusal"]["detail"]["reason"], "accounts_blocked",
        "{}",
        rows[20]
    );
}

/// The 21 by 21 map the settings page draws.
pub(super) fn map() -> Vec<DemandPoint> {
    steps()
        .into_iter()
        .flat_map(|eq| {
            steps().into_iter().map(move |iq| DemandPoint {
                iq: f64::from(iq),
                eq: Some(f64::from(eq)),
            })
        })
        .collect()
}

/// The candidates' columns against the parts of a `route.what_if` row that say
/// the same thing.
#[tokio::test]
async fn candidates_explain_the_picks() {
    let _clock = crate::InjectedClock::set(FIXTURE_NOW);
    let fixture = varied_production();
    let operator = operator(&fixture.harness).await;
    let points: Vec<_> = (0..=100)
        .map(|iq| DemandPoint {
            iq: f64::from(iq),
            eq: Some(0.0),
        })
        .collect();
    let at = DemandPoint {
        iq: 40.0,
        eq: Some(0.0),
    };
    let answer = operator
        .task_preview(fixture::SUMMARY, &points, &[], Some(at))
        .await;
    let (ty, reply) = operator
        .call(
            "route.what_if",
            &json!({"consumer": fixture::SUMMARY, "iqs": [40], "eq": 0}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    let row = &reply["result"]["results"][0];
    let adequate: BTreeMap<_, _> = row["adequate"]
        .as_array()
        .unwrap()
        .iter()
        .map(|route| (route["route"].as_str().unwrap(), route))
        .collect();
    let excluded: BTreeMap<_, _> = row["excluded"]
        .as_array()
        .unwrap()
        .iter()
        .map(|route| (route["route"].as_str().unwrap(), route))
        .collect();
    assert_eq!(answer.candidates.len(), 800);
    let mut seen = BTreeSet::new();
    for candidate in &answer.candidates {
        let key = candidate.route_key.as_str();
        if let Some(route) = adequate.get(key) {
            seen.insert("adequate");
            assert_eq!(candidate.refused_by, None, "{key}");
            assert_eq!(candidate.readiness, Readiness::Ready, "{key}");
            assert!(candidate.reach.unwrap().iq >= 40, "{key}");
            assert_eq!(json!(candidate.billing), route["billing"], "{key}");
            // What-if reports an unknown price at the highest cost.
            if let Some(cost) = candidate.cost {
                seen.insert("priced");
                assert_eq!(json!(cost.normalized), route["normalized_cost"], "{key}");
            }
        } else if let Some(route) = excluded.get(key) {
            match route["reason"].as_str().unwrap() {
                "below_floor" => {
                    seen.insert("below_floor");
                    assert!(candidate.reach.unwrap().iq < 40, "{key}");
                }
                "unscored_awaiting_placement" => {
                    seen.insert("unscored");
                    assert_eq!(candidate.reach, None, "{key}");
                }
                _ if !route["setting"].is_null() => {
                    seen.insert("setting");
                    let setting = route["setting"].as_str().unwrap().to_owned();
                    assert_eq!(
                        candidate.refused_by,
                        Some(RefusedBy::Setting(setting)),
                        "{key}"
                    );
                }
                _ => {
                    seen.insert("unavailable");
                    assert_ne!(candidate.readiness, Readiness::Ready, "{key}: {route}");
                }
            }
        }
    }
    assert_eq!(
        seen,
        BTreeSet::from(["adequate", "below_floor", "priced", "setting", "unscored"]),
    );
}
