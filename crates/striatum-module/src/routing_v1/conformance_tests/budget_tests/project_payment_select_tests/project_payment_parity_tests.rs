use super::*;

const OMITTED: &str = "fixture-payment-omitted";
const ALL: &str = "fixture-payment-all";
const SEED: &str = "example-keyless";
const SEED_PIN: &str = "example-keyless/free";
const PANEL: &str = "route.select_panel";
const SELECT: &str = "route.select";

fn review_fixture(zero_key: bool) -> Arc<Harness> {
    let harness = two_providers(zero_key);
    let credentials = harness.credentials().lock().unwrap().clone();
    let mut seed = crate::routing_v1::panels_tests::in_memory_fact(SEED, "free", None);
    seed.scores.elo = 3000.0;
    harness.install_facts(&[seed.clone()]);
    classes::catalog_fact(&harness, &seed);
    harness.set_credentials(credentials);
    harness.publish_runner_serves(
        classes::RUNNER,
        &json!({"generation":"payment-review", "entries":[
            {"provider":PLAN,"models":["model"]}, {"provider":KEY,"models":["model"]},
            {"provider":SEED,"models":["free"],"login":"none"}
        ]}),
    );
    harness.edit_config(|config| {
        config["panels"]["audit"] = json!({"top_k":1,"by":"iq","extra":0,"floor":0});
        config["providers"][KEY]["pin_only"] = json!(false);
    });
    harness
}

async fn project_routes(harness: &Arc<Harness>) -> [Route; 2] {
    let daemon = harness.project_daemon().await;
    daemon.no_overrides(OMITTED);
    daemon.set(ALL, json!({"delegated_providers":[PLAN, KEY, SEED]}));
    [
        harness.bind(reserved(classes::OWNER), Some(OMITTED)).await,
        harness.bind(reserved(classes::OWNER), Some(ALL)).await,
    ]
}

fn panel_request(routes: &[&str]) -> Value {
    json!({"class":"audit","consumer":CONSUMER,"seed":"payment-review","available_routes":routes})
}

fn only_seat(panel: &Value) -> &Value {
    let seats = panel["seats"].as_array().unwrap();
    assert_eq!(seats.len(), 1, "{panel}");
    &seats[0]["answer"]
}

async fn admit(runner: &Route, selected: &Value, id: &str) -> (FrameType, Value) {
    let route = &selected["route"];
    assert!(selected["decision_id"].is_string(), "{selected}");
    runner
        .call(
            "route.account_for",
            &json!({"provider":route["provider"], "model":route["model"],
                "decision_id":selected["decision_id"], "admission_id":id,
                "conversation_key":id, "initial_input_bytes":4096}),
        )
        .await
}

#[tokio::test]
async fn project_payment_parity_zero_rate_keys_are_not_covered_or_permission_to_pay() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let harness = review_fixture(true);
    let [ordinary, project] = project_routes(&harness).await;
    let runner = harness.bind(reserved(classes::RUNNER), None).await;
    let budget = Provider::register(&harness, running_owner(), vec![]).await;
    let mut single = demand();
    single["pin"] = json!(KEY_PIN);
    single["settings"] = json!({"project_id":OMITTED});

    let mut estimate = panel_request(&[KEY_PIN]);
    estimate["estimate"] = json!(true);
    for (caller, count) in [(&ordinary, 1), (&project, 0)] {
        let panel = result(caller.call(PANEL, &estimate).await);
        assert_eq!(panel["seats"].as_array().unwrap().len(), count, "{panel}");
    }

    let selected = result(ordinary.call(SELECT, &single).await);
    assert_eq!(selected["project_settings"], "none", "{selected}");
    let panel = result(ordinary.call(PANEL, &panel_request(&[KEY_PIN])).await);
    let request = panel_request(&[SEED_PIN, KEY_PIN]);
    let original = result(ordinary.call(PANEL, &request).await);
    assert_eq!(
        only_seat(&original)["route"]["provider"],
        SEED,
        "{original}"
    );
    let replacement = result(
        ordinary
            .call(
                PANEL,
                &json!({
                    "replace":{"panel_id":original["panel_id"],"slot":0}
                }),
            )
            .await,
    );
    for (id, answer) in [
        ("zero-single", &selected),
        ("zero-panel", only_seat(&panel)),
        ("zero-replacement", &replacement["seat"]["answer"]),
    ] {
        assert_eq!(answer["route"]["provider"], KEY, "{answer}");
        assert!(!limit_bit(&harness, answer));
        let account = result(admit(&runner, answer, id).await);
        assert_eq!(
            account["account"]["credential_id"], "apikey:test",
            "{account}"
        );
        assert!(account.get("budget_hold").is_none(), "{account}");
    }

    single["settings"] = json!({"project_id":ALL});
    charge_refusal(project.call(SELECT, &single).await, "pin_unavailable", None);
    let panel = result(project.call(PANEL, &panel_request(&[KEY_PIN])).await);
    assert_eq!(panel["seats"], json!([]), "{panel}");
    let causes = panel["shortfall"]["detail"]["causes"].as_array().unwrap();
    let key = causes
        .iter()
        .find(|cause| cause["model"] == KEY_PIN)
        .unwrap();
    assert_eq!(key["reason"], "project_settings", "{panel}");
    let original = result(project.call(PANEL, &request).await);
    assert_eq!(
        only_seat(&original)["route"]["provider"],
        SEED,
        "{original}"
    );
    let panel_id = original["panel_id"].as_str().unwrap();
    let principal = format!("reserved:{}", classes::OWNER);
    let before = harness.store().v1_panel(panel_id, &principal).unwrap();
    let replacement = result(
        project
            .call(PANEL, &json!({"replace":{"panel_id":panel_id,"slot":0}}))
            .await,
    );
    assert_eq!(replacement["cause"], "no_candidate", "{replacement}");
    assert_eq!(
        harness.store().v1_panel(panel_id, &principal).unwrap(),
        before
    );
    assert!(budget.calls.lock().unwrap().is_empty());
}

fn pinned(pin: &str) -> Value {
    let mut request = demand();
    request["pin"] = json!(pin);
    request
}

async fn replace_with(caller: &Route, candidate: &str) -> Value {
    let original = result(
        caller
            .call(PANEL, &panel_request(&[SEED_PIN, candidate]))
            .await,
    );
    assert_eq!(
        only_seat(&original)["route"]["provider"],
        SEED,
        "{original}"
    );
    result(
        caller
            .call(
                PANEL,
                &json!({
                    "replace":{"panel_id":original["panel_id"],"slot":0}
                }),
            )
            .await,
    )
}

async fn choices(caller: &Route, candidate: &str, single: &Value) -> [(&'static str, Value); 3] {
    let single = result(caller.call(SELECT, single).await);
    let panel = result(caller.call(PANEL, &panel_request(&[candidate])).await);
    let replacement = replace_with(caller, candidate).await;
    assert!(replacement["seat"].is_object(), "{replacement}");
    [
        ("single", single),
        ("panel", only_seat(&panel).clone()),
        ("replacement", replacement["seat"]["answer"].clone()),
    ]
}

fn credit_reading(harness: &Harness, granted: i64, purchased: Option<i64>) {
    let remaining = |minor| json!({"minor":minor,"exponent":2,"unit":"USD"});
    let mut bought = json!({"id":"purchased","label":"Purchased credits", "funding":"purchased","basis":"reported"});
    if let Some(balance) = purchased {
        bought["remaining"] = remaining(balance);
    }
    let reading = json!({"provider":"fixture-credit-source","apiProvider":KEY,
    "account":"apikey-account","credentialRef":"apikey:test","source":"apikey",
    "fetchedAt":crate::account_selection::rfc3339(classes::NOW as i64),"spend":[
        {"id":"granted","label":"Granted balance","funding":"granted","basis":"reported",
            "remaining":remaining(granted)}, bought
    ]});
    harness.set_quota_cache_for_test(crate::QuotaCache {
        windows: vec![serde_json::from_value(reading.clone()).unwrap()],
        refreshed_at_ms: classes::NOW,
        available: true,
        ..Default::default()
    });
    crate::account_quota::apply_provider_reply(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        "fixture-credit-source",
        &serde_json::to_vec(
            &json!({"result":[reading],"completeProviders":["fixture-credit-source"]}),
        )
        .unwrap(),
        classes::NOW as i64,
    )
    .unwrap();
}

#[tokio::test]
async fn project_payment_parity_purchased_credit_and_unread_balances_remain_withheld() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    for (balance, message) in [
        (Some(1300), "Only bought credit"),
        (None, "no reading of the balances"),
    ] {
        let harness = review_fixture(false);
        harness.edit_config(|config| config["purchased_credit_for"][KEY] = json!([]));
        credit_reading(&harness, 1000, Some(1300));
        let [ordinary, project] = project_routes(&harness).await;
        let runner = harness.bind(reserved(classes::RUNNER), None).await;
        let single = pinned(KEY_PIN);
        let ordinary_choices = choices(&ordinary, KEY_PIN, &single).await;
        let project_choices = choices(&project, KEY_PIN, &single).await;
        for (_, answer) in ordinary_choices.iter().chain(&project_choices) {
            assert_eq!(answer["route"]["provider"], KEY, "{answer}");
            assert!(!limit_bit(&harness, answer));
        }

        // A decision made on the granted balance must not unlock bought credit
        // if the grant is used up before the runner asks for an account.
        credit_reading(&harness, 0, balance);
        let budget = Provider::register(&harness, running_owner(), vec![]).await;
        for (scope, caller, selected) in [
            (OMITTED, &ordinary, ordinary_choices),
            (ALL, &project, project_choices),
        ] {
            let (kind, refusal) = caller.call(SELECT, &single).await;
            assert_eq!(kind, FrameType::Error, "{scope}: {refusal}");
            assert_eq!(refusal["code"], "pin_unavailable", "{scope}: {refusal}");
            assert!(
                refusal["message"].as_str().unwrap().contains(message),
                "{scope}: {refusal}"
            );
            let panel = result(caller.call(PANEL, &panel_request(&[KEY_PIN])).await);
            assert_eq!(panel["seats"], json!([]), "{scope}: {panel}");
            let replacement = replace_with(caller, KEY_PIN).await;
            assert_eq!(
                replacement["cause"], "no_candidate",
                "{scope}: {replacement}"
            );
            for (shape, answer) in selected {
                let id = format!("{scope}-{shape}-credit");
                let (kind, refused) = admit(&runner, &answer, &id).await;
                assert_eq!(kind, FrameType::Error, "{id}: {refused}");
                assert_eq!(refused["code"], "account_pool_exhausted", "{id}: {refused}");
                assert_eq!(
                    refused["detail"]["exclusions"][0]["reason"], "bought_credit_withheld",
                    "{id}: {refused}"
                );
            }
        }
        assert!(budget.calls.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn project_payment_parity_listed_task_can_spend_bought_credit_with_an_explicit_pin() {
    let _clock = crate::InjectedClock::set(classes::NOW);
    let harness = review_fixture(false);
    harness.edit_config(|config| config["purchased_credit_for"][KEY] = json!([CONSUMER]));
    credit_reading(&harness, 0, Some(1300));
    let [ordinary, project] = project_routes(&harness).await;
    let runner = harness.bind(reserved(classes::RUNNER), None).await;
    let budget = Provider::register(&harness, running_owner(), paid_verdicts(2)).await;
    for (scope, caller) in [(OMITTED, &ordinary), (ALL, &project)] {
        let selected = result(caller.call(SELECT, &pinned(KEY_PIN)).await);
        assert_eq!(selected["route"]["provider"], KEY, "{scope}: {selected}");
        assert!(!limit_bit(&harness, &selected), "{scope}: {selected}");
        let admitted = result(admit(&runner, &selected, &format!("{scope}-bought")).await);
        assert_eq!(
            admitted["account"]["credential_id"], "apikey:test",
            "{scope}: {admitted}"
        );
        assert!(
            admitted["budget_hold"]["hold_id"].is_string(),
            "{scope}: {admitted}"
        );
        let panel = result(caller.call(PANEL, &panel_request(&[KEY_PIN])).await);
        assert_eq!(panel["seats"], json!([]), "{scope}: {panel}");
        let replacement = replace_with(caller, KEY_PIN).await;
        assert_eq!(
            replacement["cause"], "no_candidate",
            "{scope}: {replacement}"
        );
    }
    let calls = budget.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert!(
        calls
            .iter()
            .all(|call| call["method"] == "budget.verdict" && call["params"]["card"] == "never"),
        "{calls:?}"
    );
}

fn paid_verdicts(count: usize) -> Vec<Option<Value>> {
    (0..count)
        .map(|index| {
            let mut answer = allow();
            answer["hold_id"] = json!(format!("fixture-payment-{index}"));
            Some(answer)
        })
        .collect()
}

#[tokio::test]
async fn project_payment_parity_metered_fallback_only_changes_unrestricted_admission() {
    use cortexkit_claustrum_client::ScopedCredentialListing;

    let _clock = crate::InjectedClock::set(classes::NOW);
    let harness = review_fixture(false);
    let mut credentials = harness.credentials().lock().unwrap().clone();
    let mut listing = credentials.listed_credentials().to_vec();
    let mut fallback = listing
        .iter()
        .find(|row| row.id == "apikey:test")
        .unwrap()
        .clone();
    fallback.id = "apikey:review-fallback".into();
    fallback.account_id = Some("review-fallback-account".into());
    fallback.provider_ids = vec![PLAN.into()];
    fallback.serves = vec![PLAN.into()];
    listing.push(fallback);
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "payment-review-with-fallback".into(),
            credentials: listing,
            ..Default::default()
        },
        classes::NOW,
    );
    harness.set_credentials(credentials);
    harness.edit_config(|config| {
        config["providers"][PLAN]["accounts"]["metered_fallback"] = json!(true);
    });
    let [ordinary, project] = project_routes(&harness).await;
    let runner = harness.bind(reserved(classes::RUNNER), None).await;
    let single = pinned(PLAN_PIN);
    let unrestricted = choices(&ordinary, PLAN_PIN, &single).await;
    let restricted = choices(&project, PLAN_PIN, &single).await;
    for (choices, limited) in [(&unrestricted, false), (&restricted, true)] {
        for (shape, answer) in choices {
            assert_eq!(answer["route"]["provider"], PLAN, "{shape}: {answer}");
            assert_eq!(limit_bit(&harness, answer), limited, "{shape}: {answer}");
        }
    }

    // Let the same plan exhaust between route selection and account admission.
    classes::oauth_reading(100.0);
    let budget = Provider::register(&harness, running_owner(), paid_verdicts(3)).await;
    for (shape, answer) in restricted {
        let id = format!("restricted-{shape}");
        let (kind, refusal) = admit(&runner, &answer, &id).await;
        assert_eq!(kind, FrameType::Error, "{shape}: {refusal}");
        assert_eq!(
            refusal["code"], "account_pool_reserve_limited",
            "{shape}: {refusal}"
        );
        assert!(
            refusal["detail"]["retry_after_s"].is_number(),
            "{shape}: {refusal}"
        );
        assert!(harness
            .store()
            .v1_admission(&format!("reserved:{}", classes::RUNNER), &id)
            .unwrap()
            .is_none());
    }
    assert!(budget.calls.lock().unwrap().is_empty());
    for (shape, answer) in unrestricted {
        let account = result(admit(&runner, &answer, &format!("ordinary-{shape}")).await);
        assert_eq!(
            account["account"]["credential_id"], "apikey:review-fallback",
            "{shape}: {account}"
        );
        assert!(
            account["budget_hold"]["hold_id"].is_string(),
            "{shape}: {account}"
        );
    }
    assert_eq!(budget.calls.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn project_payment_parity_a_pin_only_variant_does_not_bar_its_automatic_base() {
    use striatum_core::route_state_store::{FactSource, RouteStateStore};

    let _clock = crate::InjectedClock::set(classes::NOW);
    let harness = review_fixture(false);
    let mut high = classes::account_fact(KEY);
    high.auth_methods = Some(vec!["apikey".into()]);
    high.variant = Some("high".into());
    high.scores.elo = 2900.0;
    harness
        .store()
        .upsert_fact(&high, FactSource::Override)
        .unwrap();
    harness.edit_config(|config| {
        config["models"]["example-metered/model/high"]["pin_only"] = json!(true);
    });
    let [ordinary, project] = project_routes(&harness).await;
    let runner = harness.bind(reserved(classes::RUNNER), None).await;
    let budget = Provider::register(&harness, running_owner(), paid_verdicts(8)).await;
    let mut single = demand();
    single["available_routes"] = json!([KEY_PIN]);
    for (scope, caller) in [(OMITTED, &ordinary), (ALL, &project)] {
        for (shape, answer) in choices(caller, KEY_PIN, &single).await {
            let id = format!("{scope}-{shape}-variant");
            assert_eq!(answer["route"]["provider"], KEY, "{id}: {answer}");
            assert!(answer["route"]["variant"].is_null(), "{id}: {answer}");
            assert!(!limit_bit(&harness, &answer), "{id}: {answer}");
            let account = result(admit(&runner, &answer, &id).await);
            assert_eq!(
                account["account"]["credential_id"], "apikey:test",
                "{id}: {account}"
            );
            assert!(
                account["budget_hold"]["hold_id"].is_string(),
                "{id}: {account}"
            );
        }

        let variant_pin = format!("{KEY_PIN}:high");
        let selected = result(caller.call(SELECT, &pinned(&variant_pin)).await);
        assert_eq!(selected["route"]["variant"], "high", "{scope}: {selected}");
        assert!(!limit_bit(&harness, &selected), "{scope}: {selected}");
        let account = result(admit(&runner, &selected, &format!("{scope}-pinned-variant")).await);
        assert_eq!(
            account["account"]["credential_id"], "apikey:test",
            "{scope}: {account}"
        );
        assert!(
            account["budget_hold"]["hold_id"].is_string(),
            "{scope}: {account}"
        );

        let (kind, refusal) = caller.call(PANEL, &panel_request(&[&variant_pin])).await;
        assert_eq!(kind, FrameType::Error, "{scope}: {refusal}");
        assert_eq!(refusal["code"], "invalid_request", "{scope}: {refusal}");
        assert_eq!(
            refusal["detail"]["field"], "available_routes",
            "{scope}: {refusal}"
        );
    }
    assert_eq!(budget.calls.lock().unwrap().len(), 8);
}
