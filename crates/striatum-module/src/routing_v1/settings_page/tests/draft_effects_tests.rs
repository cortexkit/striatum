use super::super::super::conformance_tests::install_catalog;
use super::*;

pub(super) const NOW: u64 = 1_800_000_000_000;
pub(super) const MASON: &str = "prefrontal.mason";
pub(super) const ORDER: &str = "prefrontal.sidekick";
pub(super) const PANEL: &str = "prefrontal.athena";
pub(super) const OPENAI: &str = "openai";
pub(super) const COVERED: &str = "opencode-go";
pub(super) const METERED: &str = "example-ai";
pub(super) const SOL: &str = "openai/gpt-6.2-sol";
pub(super) const COMPASS: &str = "opencode-go/compass";
pub(super) const SCOUT: &str = "opencode-go/scout";

pub(super) async fn example(second_login: bool, single_plan: bool) -> (Arc<Harness>, Route) {
    let harness = Harness::new("settings-example");
    let mut catalog = fixture::catalog();
    let model = catalog.models[0].clone();
    catalog.models = [
        (OPENAI, "gpt-6.2-sol", 100, false),
        (COVERED, "compass", 100, false),
        (COVERED, "scout", 55, false),
        (METERED, "nova", 100, true),
    ]
    .into_iter()
    .map(|(provider, name, iq, paid)| {
        let mut row = model.clone();
        row.provider = provider.into();
        row.model = name.into();
        row.iq = iq;
        row.priced_per_token = paid;
        row
    })
    .collect();
    if single_plan {
        catalog.models.retain(|model| model.provider == OPENAI);
    }
    catalog.runners.truncate(1);
    catalog.runners[0].route_keys = catalog
        .models
        .iter()
        .map(|model| model.route_key())
        .collect();
    catalog.runners[0].starts_sessions = true;
    let account = catalog
        .accounts
        .iter()
        .find(|row| row.method != "apikey")
        .unwrap()
        .clone();
    let mut identities = vec![(OPENAI, "personal", "oauth")];
    if second_login {
        identities.push((OPENAI, "studio", "oauth"));
    }
    if !single_plan {
        identities.extend([
            (COVERED, "covered", "apikey"),
            (METERED, "metered", "apikey"),
        ]);
    }
    catalog.accounts = identities
        .into_iter()
        .map(|(provider, id, method)| {
            let mut row = account.clone();
            row.provider = provider.into();
            row.serves = vec![provider.into()];
            row.account_id = id.into();
            row.credential_id = format!("key-{id}");
            row.method = method.into();
            row
        })
        .collect();
    install_catalog(&harness, &catalog);
    declare(&[(
        "prefrontal",
        json!([
            {"name": MASON, "iq": 30, "eq": 20, "title": "Delegated work", "description": "Work handed off by a Fonso"},
            {"name": "prefrontal.mason.review", "iq": 30, "title": "Review work", "description": "Check delegated work"},
            {"name": ORDER, "iq": 20, "title": "Background tasks", "description": "Small jobs run in order"},
            {"name": PANEL, "iq": 50, "title": "Review panels", "description": "Independent seats for a review"},
        ]),
    )]);
    settings(&harness, |config| {
        config["consumers"] = json!({
            ORDER: {"mode": "ladder", "ladder": [SOL, SCOUT]},
            MASON: {"below_bar": "refuse"},
        });
        if let Some(provider) = config["providers"]
            .get_mut(METERED)
            .and_then(Value::as_object_mut)
        {
            provider.remove("pin_only");
        }
    });
    {
        let credentials = harness.credentials();
        let mut credentials = credentials.lock().unwrap();
        let mut rows = credentials.listed_credentials().to_vec();
        for row in &mut rows {
            row.email = None;
            row.org_name = row.account_id.clone();
            if row.provider_ids.iter().any(|id| id == COVERED) {
                row.charge_basis = cortexkit_claustrum_client::ChargeBasis::SubscriptionIncluded;
            }
        }
        credentials.apply_listing(
            &cortexkit_claustrum_client::ScopedCredentialListing {
                view: "example-vault".into(),
                credentials: rows,
                ..Default::default()
            },
            NOW,
        );
        let models: serde_json::Map<_, _> = catalog.models.iter().zip(["GPT-6.2 Sol", "Compass", "Scout", "Nova"])
            .map(|(model, name)| (model.route_key(), json!({
                "existence": "present", "model.name": name,
                "capability.tool_call": true, "limit.context": 200_000, "limit.output": 32_000
            }))).collect();
        credentials.catalog_snapshot = Some(
            crate::fusiform_catalog::decode_catalog_get(
                serde_json::to_vec(
                    &json!({"catalog_version": 42, "resolved_at_ms": NOW, "models": models}),
                )
                .unwrap(),
            )
            .unwrap(),
        );
        credentials.stamp_trust(Some("example-settings-catalog"));
    }
    // Keep metered jobs costly but give Nova the only score that can clear the
    // highest difficulties after that key is allowed to run automatically.
    if let Some(mut fact) = harness
        .store()
        .get_facts()
        .unwrap()
        .into_iter()
        .find(|fact| fact.provider_id == METERED)
    {
        fact.scores.elo = 2_500.0;
        harness
            .store()
            .upsert_fact(&fact, striatum_core::FactSource::Override)
            .unwrap();
    }
    harness.store().with_writer_for_test(|conn| {
        for (n, iq) in [10, 20, 50, 95, 98, 100, 100, 100].into_iter().enumerate() {
            conn.execute(
                "INSERT INTO model_route_decisions (id, target_agent, consumer, requirements_json,
                 explanation_json, score_json, rejected_json, anchor_version, created_at)
                 VALUES (?1, ?2, ?2, ?3, '[]', '{}', '[]', 1, ?4)",
                rusqlite::params![format!("work-{n}"), MASON, json!({"iq":iq,"eq":20}).to_string(), NOW as i64],
            )?;
        }
        Ok(())
    }).unwrap();
    let route = direct(&harness).await;
    (harness, route)
}

pub(super) fn click(page: &Value, change: Value) -> Value {
    json!({"base": page["base"], "edits": page["edits"], "change": change})
}

pub(super) fn block(model: &str) -> Value {
    json!({"kind": "rule", "task": MASON, "target": model, "state": "never"})
}

pub(super) fn notice<'a>(page: &'a Value, code: &str) -> Option<&'a Value> {
    page["notices"]
        .as_array()
        .unwrap()
        .iter()
        .find(|notice| notice["task"] == MASON && notice["code"] == code)
}

async fn at_top(route: &Route, draft: &Value) -> Value {
    let (frame, simulation) = route
        .call(
            "route.settings_simulate",
            &json!({
                "base": draft["base"], "edits": draft["edits"], "task": MASON, "iq": 100, "eq": 20,
            }),
        )
        .await;
    assert_eq!(frame, FrameType::Response, "{simulation}");
    simulation["result"].clone()
}

async fn ready_at_top(route: &Route, draft: &Value) -> BTreeSet<String> {
    at_top(route, draft).await["candidates"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|candidate| {
            candidate["quota"]["ok"] == true
                && candidate["iq"]["ok"] == true
                && candidate["eq"]["ok"] == true
        })
        .map(|candidate| candidate["model"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn suggestion_matches_the_page_and_other_ready_accounts_clear_the_notice() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, route) = example(false, false).await;
    let before = rows(&harness);
    let path = harness.config_path_for_test();
    let config_bytes = std::fs::read(&path).unwrap();
    let page = call(&route, json!({})).await;
    let draft = call(&route, click(&page, block(COMPASS))).await;
    let risk = match notice(&draft, "one_account_left") {
        Some(notice) => notice,
        None => {
            let simulation = at_top(&route, &draft).await;
            panic!("expected one account left, got {}; range {}; plans {}; candidate facts {} (pick: {}, refused: {})",
                draft["notices"], task(&draft, MASON)["ranges"], draft["plans"],
                simulation["candidates"], simulation["pick"], simulation["refused"]);
        }
    };
    assert_eq!(risk["account"]["plan"], OPENAI);
    assert_eq!(risk["account"]["account_id"], "personal");
    assert!(draft["changes"]["warnings"]
        .as_array()
        .unwrap()
        .iter()
        .any(|warning| warning["code"] == "one_account_left"));
    let suggestion = &risk["suggestion"];
    assert!(suggestion["change"].is_object(), "{risk}");
    let applied = call(&route, click(&draft, suggestion["change"].clone())).await;
    let after = notice(&applied, "one_account_left").or_else(|| notice(&applied, "no_model_left"));
    assert_eq!(
        after.map_or(json!(0.0), |notice| notice["percent"].clone()),
        suggestion["percent_after"]
    );
    let best_effort = call(
        &route,
        click(
            &draft,
            json!({"kind":"below_bar","task":MASON,"action":"best_effort"}),
        ),
    )
    .await;
    assert!(notice(&best_effort, "one_account_left").is_none());

    let metered = call(
        &route,
        click(
            &draft,
            json!({
                "kind": "paid_automatic", "plan": METERED, "on": true,
            }),
        ),
    )
    .await;
    let nova = format!("{METERED}/nova");
    assert_eq!(
        ready_at_top(&route, &metered).await,
        BTreeSet::from([nova.clone()])
    );
    assert!(notice(&metered, "one_account_left").is_none());
    let both = call(
        &route,
        click(
            &metered,
            json!({"kind": "quality_scale", "top_score": 2000}),
        ),
    )
    .await;
    assert_eq!(
        ready_at_top(&route, &both).await,
        BTreeSet::from([SOL.to_owned(), nova])
    );
    assert!(notice(&both, "one_account_left").is_none());
    assert_eq!(
        rows(&harness),
        before,
        "opening and editing the page recorded or wrote something"
    );
    assert_eq!(std::fs::read(&path).unwrap(), config_bytes);

    let (_, route) = example(true, false).await;
    let page = call(&route, json!({})).await;
    let draft = call(&route, click(&page, block(COMPASS))).await;
    assert_eq!(
        find(&draft["plans"], OPENAI)["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["state"] == "ready")
            .count(),
        2
    );
    assert!(notice(&draft, "one_account_left").is_none());
    let (_, route) = example(false, true).await;
    let page = call(&route, json!({})).await;
    assert_eq!(page["plans"].as_array().unwrap().len(), 1);
    assert!(notice(&page, "one_account_left").is_none());
}

#[tokio::test]
async fn paid_warnings_count_only_newly_metered_jobs_and_undo_removes_changes() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, route) = example(false, false).await;
    let opened = call(&route, json!({})).await;
    let enable = json!({"kind":"paid_automatic", "plan":METERED, "on":true});
    let draft = call(&route, click(&opened, enable)).await;
    let uses_paid = |page: &Value| {
        page["changes"]["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|warning| warning["code"] == "uses_paid_key" && warning["task"] == MASON)
    };
    assert!(uses_paid(&draft), "{}", draft["changes"]);
    let undone = call(
        &route,
        click(
            &draft,
            json!({"kind":"paid_automatic", "plan":METERED, "on":false}),
        ),
    )
    .await;
    assert_eq!(undone["edits"], json!([]));
    assert!(undone.get("changes").is_none());

    settings(&harness, |config| {
        config["providers"][METERED]["pin_only"] = json!(false);
    });
    let route = direct(&harness).await;
    let saved = call(&route, json!({})).await;
    let edited = call(
        &route,
        click(
            &saved,
            json!({"kind":"strategy", "plan":OPENAI, "strategy":"round_robin"}),
        ),
    )
    .await;
    assert!(!uses_paid(&edited));
}

#[tokio::test]
async fn comparison_keeps_quota_but_rejects_an_old_capture_after_inputs_change() {
    let _clock = crate::InjectedClock::set(NOW);
    for changed in ["base", "catalog", "vault", "tasks", "time"] {
        let (harness, route) = example(false, false).await;
        let mut opened = call(&route, json!({})).await;
        let change = json!({"kind":"keep_free", "plan":OPENAI, "percent":21});
        let first = call(&route, click(&opened, change.clone())).await;
        capture::clear();
        assert_eq!(
            call(&route, click(&opened, change.clone())).await,
            first,
            "cold/warm comparison"
        );
        assert_eq!(opened, call(&route, json!({})).await);

        exhaust(&harness, OPENAI, NOW as i64);
        assert_eq!(
            call(&route, click(&opened, change.clone())).await,
            first,
            "quota alone must not change a comparison"
        );

        match changed {
            "base" => {
                hold(&harness);
                let held = held(&harness.config_path_for_test()).unwrap();
                opened["base"] = json!(Draft::unedited(&held).base());
            }
            "catalog" => harness
                .credentials()
                .lock()
                .unwrap()
                .stamp_trust(Some("new-catalog")),
            "vault" => {
                let credentials = harness.credentials();
                let mut credentials = credentials.lock().unwrap();
                let listed = credentials.listed_credentials().to_vec();
                credentials.apply_listing(
                    &cortexkit_claustrum_client::ScopedCredentialListing {
                        view: "new-listing".into(),
                        credentials: listed,
                        ..Default::default()
                    },
                    NOW,
                );
            }
            "tasks" => declare(&[(
                "prefrontal",
                json!([
                    {"name": MASON, "iq": 30, "eq": 20}, {"name": "prefrontal.new_task", "iq": 30}
                ]),
            )]),
            "time" => capture::age_past_deadline(),
            _ => unreachable!(),
        }
        let fresh = call(&route, click(&opened, change)).await;
        assert_eq!(
            find(&fresh["plans"], OPENAI)["accounts"][0]["state"],
            "out_of_quota",
            "{changed}"
        );
    }
}
