use cortexkit_claustrum_client::{
    ListedCredential, ListedCredentialCondition, ListedGrant, ScopedCredentialListing,
};
use striatum_core::ModelFact;

use super::*;

#[tokio::test]
async fn a_local_preview_can_place_work_on_either_caller_runner() {
    use crate::routing_v1::conformance_tests::{publish_fixture_models, reserved};
    use crate::routing_v1::describe::with_candidate_capabilities;

    const MODULE: &str = "example-notes";
    const TASK: &str = "example-notes.summary";
    const RUNNER: &str = "example-runner";
    with_candidate_capabilities(&["consumer_declarations"], async {
        let (harness, _) = opened(|config| {
            config["consumers"][TASK] = json!({"owner": MODULE});
            config["runners"] = json!([
                {"module": RUNNER, "routes": ["example-provider/model-a"]},
                {"module": "broca", "routes": ["example-provider/model-b"]}
            ]);
        })
        .await;
        let facts = harness.store().get_facts().unwrap();
        for runner in [RUNNER, "broca"] {
            publish_fixture_models(
                &mut harness.credentials().lock().unwrap(),
                runner,
                &facts,
                false,
            );
        }
        declare(&[(
            MODULE,
            json!([{"name": TASK, "placement": "caller_runner", "iq": 30, "selectors": [RUNNER, "broca"]}]),
        )]);

        let params = json!({"consumer": TASK, "requirements": {"iq": 30}});
        // Put real work in the ledger so a false refusal would raise a notice.
        let (frame, reply) = harness
            .bind(reserved(RUNNER), None)
            .await
            .call("route.select", &params)
            .await;
        assert_eq!(frame, FrameType::Response, "{reply}");
        assert_eq!(reply["result"]["runner"]["module"], RUNNER, "{reply}");

        let local = direct(&harness).await;
        let shown = call(&local, json!({})).await;
        let row = task(&shown, TASK);
        assert_eq!(row["jobs"]["total"], 1, "{row}");
        assert_eq!(row["refused"]["jobs"], 0, "{row}");
        let models = by_difficulty(&row["ranges"]);
        assert!(models[30].is_string(), "{row}");
        assert!(
            !shown["notices"]
                .as_array()
                .unwrap()
                .iter()
                .any(|notice| notice["task"] == TASK),
            "{}",
            shown["notices"]
        );
        for runner in [None, Some("broca")] {
            let mut query = json!({"consumer": TASK, "iqs": [30]});
            if let Some(runner) = runner {
                query["runner"] = json!(runner);
            }
            let (frame, reply) = local.call("route.what_if", &query).await;
            assert_eq!(frame, FrameType::Response, "{reply}");
            let pick = &reply["result"]["results"][0]["pick"];
            let expected = if runner.is_none() {
                models[30].clone()
            } else {
                json!("example-provider/model-b")
            };
            assert_eq!(pick["route"], expected, "{reply}");
        }
        let (frame, refusal) = harness
            .bind(reserved(MODULE), None)
            .await
            .call("route.select", &params)
            .await;
        assert_eq!(frame, FrameType::Error, "{refusal}");
        assert_eq!(refusal["code"], "no_route", "{refusal}");
        assert_eq!(
            refusal["detail"]["reason"], "caller_runner_unresolved",
            "{refusal}"
        );
    })
    .await;
}

pub(super) fn fact(provider: &str, model: &str, rate: f64) -> ModelFact {
    let mut fact = crate::tests::fact(provider, model);
    fact.scores.elo = 1600.0;
    fact.input_rate = Some(rate);
    fact.cost_per_m_tok_out = Some(rate);
    fact
}

pub(super) fn ready_catalog(harness: &Harness, facts: &[ModelFact]) {
    let models: serde_json::Map<_, _> = facts
        .iter()
        .map(|fact| {
            let mut row =
                json!({"existence": "present", "limit.context": 200_000, "limit.output": 32_000});
            if let Some(kind) = &fact.model_type {
                row["model.kind"] = json!(kind);
            }
            (format!("{}/{}", fact.provider_id, fact.model_id), row)
        })
        .collect();
    let credentials = harness.credentials();
    let mut credentials = credentials.lock().unwrap();
    credentials.catalog_snapshot = Some(
        crate::fusiform_catalog::decode_catalog_get(
            &serde_json::to_vec(
                &json!({"catalog_version": 42, "resolved_at_ms": 5, "models": models}),
            )
            .unwrap(),
        )
        .unwrap(),
    );
    credentials.stamp_trust(Some("example-live-page-catalog"));
}

#[tokio::test]
async fn plan_billing_decides_paid_automatic_and_quick_setup() {
    const MIXED: &str = "example-mixed";
    const DECISION: &str = "example-decision";
    const CLASSIFY: &str = "broca.classifier.example";
    const FREE: &str = "example-free";
    const COVERED: &str = "example-covered";
    let harness = Harness::new("settings-plan-billing");
    harness.edit_config(|config| {
        config["runners"] = json!([{"module": "broca"}]);
        config["models"]["example-covered/included"]["subscription"] = json!(true);
    });
    let mut decision = fact(DECISION, "short-answer", 1.0);
    decision.model_type = Some("decision".into());
    let mut included = fact(COVERED, "included", 1.0);
    included.auth_methods = Some(vec!["oauth".into()]);
    let facts = [
        fact(MIXED, "free", 0.0),
        fact(MIXED, "paid", 1.0),
        decision,
        fact(FREE, "free", 0.0),
        included,
        fact(COVERED, "metered", 1.0),
    ];
    harness.install_facts(&facts);
    ready_catalog(&harness, &facts);
    {
        let credentials = harness.credentials();
        credentials.lock().unwrap().classifier_models.insert(
            "broca".into(),
            serde_json::from_value(json!([{
                "model": "example-decision/short-answer", "max_questions": 8, "max_items": 1,
                "price": {"input_per_mtok_usd": 1.0, "output_per_mtok_usd": 1.0},
                "egress_host": "example.test"
            }]))
            .unwrap(),
        );
    }
    declare(&[
        ("broca", json!([{"name": CLASSIFY, "iq": 0}])),
        (
            "example-billing",
            json!([{"name": "example-billing.chat", "iq": 0}]),
        ),
    ]);
    hold(&harness);
    let shown = page(&harness).await;
    let quick = shown["quick_setup"]["plans"].as_array().unwrap();
    for (provider, billing) in [
        (MIXED, "pay_per_token"),
        (DECISION, "pay_per_token"),
        (FREE, "free"),
        (COVERED, "subscription"),
    ] {
        let plan = find(&shown["plans"], provider);
        let metered = billing == "pay_per_token";
        assert_eq!(plan["billing"], billing, "{plan}");
        assert_eq!(plan["paid_automatic"].is_object(), metered, "{plan}");
        assert_eq!(
            quick.iter().any(|entry| entry["id"] == provider),
            !metered,
            "{quick:?}"
        );
    }
    assert_eq!(
        cell(&shown, "example-decision/short-answer", CLASSIFY)["fixed"],
        Value::Null
    );
    assert_eq!(
        find(&shown["plans"], COVERED)["accounts"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn ready_accounts_show_headroom_without_hiding_usage_for_other_states() {
    const PROVIDER: &str = "example-pools";
    let now = crate::now_ms() as i64;
    let _clock = crate::InjectedClock::set(now as u64);
    let harness = Harness::new("settings-window-choice");
    harness.edit_config(|config| {
        config["runners"] = json!([{"module": "example-pool-runner", "via_vault": true}]);
        config["providers"][PROVIDER]["subscription"] = json!(true);
    });
    let mut facts = [
        fact(PROVIDER, "antigravity-gemini-sample", 1.0),
        fact(PROVIDER, "antigravity-claude-sample", 1.0),
    ];
    for fact in &mut facts {
        fact.auth_methods = Some(vec!["oauth".into()]);
    }
    harness.install_facts(&facts);
    ready_catalog(&harness, &facts);

    let accounts = [
        ("example-open", 50.0, None),
        ("example-spent", 100.0, None),
        ("example-blocked", 50.0, Some("needs_reauth")),
    ];
    let listing = ScopedCredentialListing {
        view: "example-pool-view".into(),
        credentials: accounts
            .iter()
            .map(|(id, _, condition)| ListedCredential {
                id: format!("example-key-{id}"),
                account_id: Some((*id).into()),
                state: "active".into(),
                categories: vec!["llm-provider".into()],
                provider_ids: vec![PROVIDER.into()],
                serves: vec![PROVIDER.into()],
                refresh_adapter: Some("antigravity".into()),
                credential_type: "oauth".into(),
                auth_method: Some("oauth".into()),
                condition: condition.map(|reason| ListedCredentialCondition {
                    reason: reason.into(),
                    since_ms: now as u64,
                }),
                ..Default::default()
            })
            .collect(),
        grant_tuples: vec![ListedGrant {
            selector_kind: "category".into(),
            selector: "llm-provider".into(),
            operation: "list".into(),
        }],
        ..Default::default()
    };
    harness
        .credentials()
        .lock()
        .unwrap()
        .apply_listing(&listing, now as u64);
    let mut state = crate::account_quota::AccountQuotaState::default();
    crate::account_quota::apply_roster_listing(&mut state, &listing, now);
    let gemini_reset = now + 86_400_000;
    let third_party_reset = now + 172_800_000;
    let entries: Vec<_> = accounts
        .iter()
        .map(|(id, gemini_used, _)| {
            let window = |id, used, reset| {
                json!({"id": id, "window": {"usedPercent": used,
            "windowMinutes": 10_080, "resetsAt": crate::account_selection::rfc3339(reset)}})
            };
            json!({"provider": "antigravity", "apiProvider": PROVIDER, "account": id,
            "source": "vault", "fetchedAt": crate::account_selection::rfc3339(now - 30_000),
            "usage": {"extraRateWindows": [window("gemini-weekly", *gemini_used, gemini_reset),
                window("3p-weekly", 100.0, third_party_reset)]}})
        })
        .collect();
    crate::account_quota::apply_provider_reply(
        &mut state,
        "antigravity",
        &serde_json::to_vec(&json!({"result": entries, "completeProviders": ["antigravity"]}))
            .unwrap(),
        now,
    )
    .unwrap();
    *crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap() = state;
    hold(&harness);

    let shown = page(&harness).await;
    let accounts = find(&shown["plans"], PROVIDER)["accounts"]
        .as_array()
        .unwrap();
    for (id, state, used, window, reset) in [
        ("example-open", "ready", 50.0, "gemini-weekly", gemini_reset),
        (
            "example-spent",
            "out_of_quota",
            100.0,
            "3p-weekly",
            third_party_reset,
        ),
        (
            "example-blocked",
            "needs_reauth",
            100.0,
            "3p-weekly",
            third_party_reset,
        ),
    ] {
        let account = accounts
            .iter()
            .find(|row| row["account_id"] == id)
            .unwrap_or_else(|| panic!("{id} not in {accounts:?}"));
        assert_eq!(account["state"], state, "{account}");
        assert_eq!(account["used_percent"], used, "{account}");
        assert_eq!(account["window"], window, "{account}");
        // The quota window is transmitted at whole-second precision.
        assert_eq!(account["resets_at_ms"], reset / 1_000 * 1_000, "{account}");
    }
}

#[tokio::test(start_paused = true)]
async fn recorded_counts_stay_current_without_an_open_page() {
    use tokio::time::{sleep, Duration};

    let (harness, owner) = opened(|_| {}).await;
    assert_eq!(select(&owner, 12, 0, json!({})).await, FrameType::Response);
    let store = harness.store();
    let warm = tokio::spawn(jobs::keep_recorded_demands_warm(Arc::clone(store)));
    sleep(Duration::from_secs(59)).await;
    assert_eq!(store.recorded_demand_rows_read_for_test(), 0);
    sleep(Duration::from_secs(2)).await;
    assert_eq!(store.recorded_demand_rows_read_for_test(), 1);

    // The next round reads a later request, so the page has nothing to read.
    assert_eq!(select(&owner, 24, 0, json!({})).await, FrameType::Response);
    sleep(Duration::from_secs(5 * 60)).await;
    assert_eq!(store.recorded_demand_rows_read_for_test(), 2);
    assert_eq!(task(&page(&harness).await, SUMMARY)["jobs"]["total"], 2);
    assert_eq!(store.recorded_demand_rows_read_for_test(), 2);
    assert!(!warm.is_finished());

    // A page opened before the first round reads by itself, and only once.
    let (early, owner) = opened(|_| {}).await;
    assert_eq!(select(&owner, 36, 0, json!({})).await, FrameType::Response);
    let store = early.store();
    let warm = tokio::spawn(jobs::keep_recorded_demands_warm(Arc::clone(store)));
    assert_eq!(task(&page(&early).await, SUMMARY)["jobs"]["total"], 1);
    assert_eq!(store.recorded_demand_rows_read_for_test(), 1);
    sleep(Duration::from_secs(61)).await;
    assert_eq!(store.recorded_demand_rows_read_for_test(), 1);
    assert!(!warm.is_finished());
}
