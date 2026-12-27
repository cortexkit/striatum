use super::*;
use crate::task_profile_refresh::{cache, publish_snapshot_for_test, refresh_cache};
use striatum_core::{DecisionInput, ModelFact, UsageObservation};

const NOW: u64 = 1_800_000_000_000;
const STEP_WITH_RESERVE: u64 = 1_605_120_000;
const STEP_WITH_HISTORY: u64 = 255_120_000;

struct ClearProfiles;

impl Drop for ClearProfiles {
    fn drop(&mut self) {
        publish_snapshot_for_test(Default::default());
    }
}

fn seed_closed_history(harness: &Harness) {
    // Close the tasks well before either refresh so the same usage is eligible in both.
    let observed_at = (NOW - 2 * 86_400_000) as f64;
    for index in 0..20 {
        let id = format!("fixture-profile-task-{index}");
        let store = harness.store();
        store
            .record_decision_with_task_ref(
                &DecisionInput {
                    decision_id: Some(id.clone()),
                    consumer: Some(fixture::SUMMARY.into()),
                    target_agent: fixture::SUMMARY.into(),
                    selected_route_key: Some(fixture::HOLD_FIRST.into()),
                    selected_provider_id: Some(fixture::SUBSCRIPTION_PROVIDER.into()),
                    selected_model_id: Some("model-c".into()),
                    requirements_json: json!({"iq":50}).to_string(),
                    ..Default::default()
                },
                None,
                None,
                Some(&id),
            )
            .unwrap();
        store
            .seed_report_usage(
                &UsageObservation {
                    id: id.clone(),
                    route_key: fixture::HOLD_FIRST.into(),
                    capacity_key: fixture::HOLD_FIRST.into(),
                    provider_id: fixture::SUBSCRIPTION_PROVIDER.into(),
                    input_tokens: Some(2_000.0),
                    cached_read_tokens: Some(0.0),
                    cache_write_tokens: Some(0.0),
                    output_tokens: 10_000.0,
                    reasoning_tokens: Some(0.0),
                    account_key: None,
                    observed_at,
                },
                &id,
            )
            .unwrap();
    }
    assert_eq!(
        harness.store().closed_task_usage(NOW as i64).unwrap().len(),
        20
    );
}

fn publish_history(harness: &Harness, fact: &ModelFact) {
    refresh_cache(
        cache(),
        harness.store(),
        &harness.config_path_for_test(),
        NOW as i64,
        Some(&harness.credentials()),
    )
    .unwrap();
    assert_eq!(cache().snapshot().typical_output(fact), Some(10_000.0));
}

async fn capture_verdict(runner: &Route, owner: &Provider, params: &Value, nth: usize) -> Value {
    let detail = refused(runner, Reassign, params).await;
    if nth == 0 {
        assert_eq!(detail["card_id"], "fixture-card");
    }
    let asked = calls(owner);
    assert_eq!(asked.len(), nth + 1, "{asked:?}");
    let body = &asked[nth];
    assert_eq!(body["method"], "budget.verdict");
    assert!(is_strict(body));
    assert_eq!(body["params"]["request_id"], params["admission_id"]);
    body.clone()
}

#[tokio::test]
async fn strict_budget_verdicts_across_task_profile_restart() {
    let _clock = crate::InjectedClock::set(NOW);
    let _profiles = ClearProfiles;
    let prices = [("rate.input", 5.0), ("rate.output", 25.0)];
    for (id, linked, whole_run) in [
        ("fixture-profile-direct", false, false),
        ("fixture-profile-linked-step", true, false),
        ("fixture-profile-linked-run", true, true),
    ] {
        publish_snapshot_for_test(Default::default());
        let subject = setup_with_rates(true, [Some(5.0), Some(25.0)], &prices)
            .await
            .0;
        let harness = subject.harness();
        let modules = if linked && !whole_run {
            owner_with(&[BUDGET_STRICT_PLACEMENT_CAPABILITY])
        } else {
            strict_owner()
        };
        // Keep the original question pending at shutdown. Later replies open no
        // card or hold, so the handler must quote again rather than replay one.
        let owner = Provider::register(
            &harness,
            modules.clone(),
            vec![Some(card()), Some(refuse()), Some(refuse()), Some(refuse())],
        )
        .await;
        let runner = strict_runner(&subject).await;
        let params = if linked {
            linked_run_request(&harness, id).await
        } else {
            request(id)
        };
        seed_closed_history(&harness);
        let fact = harness
            .store()
            .get_facts()
            .unwrap()
            .into_iter()
            .find(|fact| {
                fact.provider_id == fixture::SUBSCRIPTION_PROVIDER && fact.model_id == "model-c"
            })
            .unwrap();

        publish_history(&harness, &fact);
        let warm = capture_verdict(&runner, &owner, &params, 0).await;

        // Keep persisted history and the loaded login prices fixed. A restart
        // loses Routing's pending request and its process-local task profiles.
        restart_with(&subject, &owner, &modules);
        publish_snapshot_for_test(Default::default());
        assert_eq!(cache().snapshot().typical_output(&fact), None);
        let cold = capture_verdict(&runner, &owner, &params, 1).await;

        publish_history(&harness, &fact);
        let first = capture_verdict(&runner, &owner, &params, 2).await;
        publish_history(&harness, &fact);
        let repeated = capture_verdict(&runner, &owner, &params, 3).await;

        let [warm, cold, first, repeated] = [warm, cold, first, repeated].map(|mut body| {
            if linked {
                assert_eq!(body["params"]["decision_id"], params["decision_id"]);
            } else {
                // Only the linked form has a selection id to reuse on a fresh ask.
                let id = body["params"]
                    .as_object_mut()
                    .unwrap()
                    .remove("decision_id");
                assert!(id.and_then(|id| id.as_str().map(str::to_owned)).is_some());
            }
            body
        });
        assert_eq!(first, warm, "{id}: first publication");
        assert_eq!(repeated, first, "{id}: identical publication");
        if whole_run {
            assert_eq!(warm["params"]["est_covers"], "run");
            assert_eq!(warm["params"]["est_cost_nanos"], RUN_PRICE_NANOS);
            assert_eq!(cold, warm, "{id}: whole-run quote");
        } else {
            assert!(warm["params"].get("est_covers").is_none());
            // Both quotes price 1,024 prompt tokens. Only output changes:
            // 64,000 tokens without profiles, 10,000 with history.
            assert_eq!(warm["params"]["est_cost_nanos"], STEP_WITH_HISTORY);
            let mut expected = warm;
            expected["params"]["est_cost_nanos"] = json!(STEP_WITH_RESERVE);
            assert_eq!(cold, expected, "{id}: only the step estimate changes");
        }
        no_admission(&subject, id);
    }
}
