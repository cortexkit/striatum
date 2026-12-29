use super::*;
use crate::retention::{run_retention_pass, PassBudget, RetentionPassReport, RetentionWindows};

const WEEK_MS: i64 = 7 * 24 * 60 * 60_000;
const SELECTION_TTL_MS: i64 = 10 * 60_000;

fn sweep(harness: &Harness, now: i64) -> RetentionPassReport {
    run_retention_pass(
        harness.store(),
        &RetentionWindows {
            model_route_decisions_full_detail_sample_one_in: 0,
            ..Default::default()
        },
        now,
        &PassBudget {
            pause: std::time::Duration::ZERO,
            ..Default::default()
        },
    )
}

fn admission(decision_id: &str, id: &str, legacy: bool) -> Value {
    let mut request = json!({"provider":PLAN, "model":"model", "initial_input_bytes":4096,
        "admission_id":id, "conversation_key":id});
    if legacy {
        request["caller"] = json!({"runner":classes::RUNNER});
        request["model_decision_id"] = json!(decision_id);
    } else {
        request["decision_id"] = json!(decision_id);
    }
    request
}

async fn select_id(harness: &Harness, selector: &Route, nonpayable: bool) -> String {
    let selected = result(selector.call("route.select", &demand()).await);
    assert_eq!(selected["route"]["provider"], PLAN, "{selected}");
    assert_eq!(limit_bit(harness, &selected), nonpayable);
    selected["decision_id"].as_str().unwrap().to_owned()
}

fn retained_marker(harness: &Harness, id: &str) -> Value {
    harness
        .store()
        .with_writer_for_test(|conn| {
            conn.query_row(
                "SELECT requirements_json FROM model_route_decisions WHERE id = ?1",
                [id],
                |row| row.get::<_, String>(0),
            )
        })
        .map(|json| serde_json::from_str::<Value>(&json).unwrap()["model_chosen_by"].clone())
        .unwrap()
}

#[tokio::test]
async fn project_review_retention_prunes_bindings_without_reactivating_ledger_rows() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let (harness, mut credentials) = classes::setup(PLAN, false);
    delegate(&harness);
    harness.edit_config(|config| {
        config["providers"][PLAN]["accounts"] = json!({"metered_fallback":true});
    });
    classes::oauth_reading(10.0);
    let daemon = harness.project_daemon().await;
    daemon.set(ID, json!({"delegated_providers":[PLAN]}));
    let ordinary = harness.bind(reserved(classes::OWNER), None).await;
    let restricted = harness.bind(reserved(classes::OWNER), Some(ID)).await;
    let runner = harness.bind(reserved(classes::RUNNER), None).await;
    let old = [
        select_id(&harness, &ordinary, false).await,
        select_id(&harness, &restricted, true).await,
    ];
    let _clock = crate::InjectedClock::set(classes::NOW + 1);
    let kept = [
        select_id(&harness, &ordinary, false).await,
        select_id(&harness, &restricted, true).await,
    ];
    let store = harness.store();
    for (ids, created_at) in [
        (&old, classes::NOW as i64),
        (&kept, classes::NOW as i64 + 1),
    ] {
        for id in ids {
            let binding = store.bound_decision(id).unwrap().unwrap().binding;
            assert_eq!(binding.created_at_ms, created_at);
            assert_eq!(binding.expires_at_ms, created_at + SELECTION_TTL_MS);
            assert_eq!(retained_marker(&harness, id), "routing");
        }
    }

    // Pass a separate clock to maintenance so the runner can still use the
    // same vault listing and quota readings after the age boundary is tested.
    let boundary = classes::NOW as i64 + SELECTION_TTL_MS + WEEK_MS;
    let at = sweep(&harness, boundary);
    assert_eq!(at.v1_decisions, 0, "{at:?}");
    let past = sweep(&harness, boundary + 1);
    assert_eq!(past.v1_decisions, 2, "{past:?}");
    assert_eq!(past.route_decisions + at.route_decisions, 0);
    for id in &old {
        assert!(store.bound_decision(id).unwrap().is_none());
        assert_eq!(retained_marker(&harness, id), "routing");
        assert!(
            store
                .unbound_decision(id)
                .unwrap()
                .unwrap()
                .recorded_with_binding
        );
    }
    assert!(
        !store
            .bound_decision(&kept[0])
            .unwrap()
            .unwrap()
            .facts
            .project_nonpayable
    );
    assert!(
        store
            .bound_decision(&kept[1])
            .unwrap()
            .unwrap()
            .facts
            .project_nonpayable
    );
    eprintln!("retention at cutoff: 0 bindings pruned; one millisecond past: 2 bindings pruned, 4 ledger rows retained with routing provenance");

    let keys = credentials
        .listed_credentials()
        .iter()
        .filter(|row| row.id == "apikey:test")
        .cloned()
        .collect();
    credentials.apply_listing(
        &cortexkit_claustrum_client::ScopedCredentialListing {
            view: "fixture-metered-only".into(),
            credentials: keys,
            ..Default::default()
        },
        classes::NOW + 1,
    );
    harness.set_credentials(credentials);
    let budget = Provider::register(
        &harness,
        running_owner(),
        vec![Some(allow()), Some(allow())],
    )
    .await;
    for legacy in [true, false] {
        let shape = if legacy { "legacy" } else { "plain" };
        for (case, decision_id, expected) in [
            ("pruned-ordinary", &old[0], "unknown_decision"),
            ("pruned-restricted", &old[1], "unknown_decision"),
            ("retained-restricted", &kept[1], "account_unservable"),
        ] {
            let id = format!("{shape}-{case}");
            let mut request = admission(decision_id, &id, legacy);
            if legacy {
                request["project_nonpayable"] = json!(false);
            }
            let (frame, refusal) = runner.call("route.account_for", &request).await;
            assert_eq!(frame, FrameType::Error, "{id}: {refusal}");
            assert_eq!(refusal["code"], expected, "{id}: {refusal}");
            if case == "retained-restricted" {
                assert_eq!(
                    refusal["detail"]["reason"], "no_eligible_account",
                    "{id}: {refusal}"
                );
            }
            assert!(budget.calls.lock().unwrap().is_empty());
            eprintln!("{id}: {expected}");
        }
    }
    for legacy in [true, false] {
        let id = if legacy {
            "legacy-retained-ordinary"
        } else {
            "plain-retained-ordinary"
        };
        let mut request = admission(&kept[0], id, legacy);
        request["project_nonpayable"] = json!(true);
        if !legacy {
            let (frame, refusal) = runner.call("route.account_for", &request).await;
            assert_eq!(frame, FrameType::Error, "{refusal}");
            assert_eq!(refusal["code"], "invalid_request", "{refusal}");
            assert_eq!(
                refusal["detail"]["field"], "project_nonpayable",
                "{refusal}"
            );
            request
                .as_object_mut()
                .unwrap()
                .remove("project_nonpayable");
            eprintln!("plain: project_nonpayable is unsupported (invalid_request)");
        }
        let admitted = result(runner.call("route.account_for", &request).await);
        assert_eq!(
            admitted["account"]["credential_id"], "apikey:test",
            "{admitted}"
        );
        eprintln!("{id}: admitted the test metered key");
    }
    assert_eq!(budget.calls.lock().unwrap().len(), 2);
}
