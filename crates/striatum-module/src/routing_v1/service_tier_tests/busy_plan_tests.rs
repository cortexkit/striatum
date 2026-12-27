use super::*;

const KEY_PROVIDER: &str = "example-metered";
const KEY_MODEL: &str = "standard-only";

const FREE_MODEL: &str = "standard-free";

fn with_standard_key(plans: &[&str], key_is_stronger: bool) -> Arc<Harness> {
    with_routes(plans, |facts| {
        if key_is_stronger {
            facts[1].scores.eq = 2_500.0;
        }
    })
}

/// A model of the metered provider that costs nothing, offered at Standard only.
fn add_free_model(facts: &mut Vec<striatum_core::ModelFact>) {
    let mut free = facts[1].clone();
    free.model_id = FREE_MODEL.into();
    for rate in free.billing_plane.as_mut().unwrap().rates.values_mut() {
        *rate = BillingRate::Priced { rate: 0.0 };
    }
    facts.push(free);
}

/// The plan's model and a metered one. `edit` changes them or adds others;
/// further models of the plan get the same service tiers.
fn with_routes(
    plans: &[&str],
    edit: impl FnOnce(&mut Vec<striatum_core::ModelFact>),
) -> Arc<Harness> {
    let (harness, mut credentials) = setup(plans, true, true);
    let mut listing = credentials.listed_credentials().to_vec();
    listing.push(ListedCredential {
        id: "apikey:example-metered".into(),
        account_id: Some("metered-account".into()),
        state: "active".into(),
        categories: vec!["llm-provider".into()],
        provider_ids: vec![KEY_PROVIDER.into()],
        serves: vec![KEY_PROVIDER.into()],
        credential_type: "apikey".into(),
        auth_method: Some("apikey".into()),
        ..Default::default()
    });
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "plan-and-key".into(),
            credentials: listing,
            ..Default::default()
        },
        NOW,
    );
    let mut facts = harness.store().get_facts().unwrap();
    let mut key = crate::tests::fact(KEY_PROVIDER, KEY_MODEL);
    key.auth_methods = Some(vec!["apikey".into()]);
    key.billing_plane = Some(BillingPlane {
        provider_id: KEY_PROVIDER.into(),
        auth_method: "apikey".into(),
        kind: "upstream".into(),
        selection_reason: "metered key".into(),
        rates: [
            ("rate.input".into(), BillingRate::Priced { rate: 2.0 }),
            ("rate.output".into(), BillingRate::Priced { rate: 10.0 }),
        ]
        .into_iter()
        .collect(),
    });
    facts.push(key);
    edit(&mut facts);
    harness.install_facts(&facts);
    let served_by = |provider: &str| -> Vec<String> {
        facts
            .iter()
            .filter(|fact| fact.provider_id == provider)
            .map(|fact| fact.model_id.clone())
            .collect()
    };
    let of_plan = served_by("openai");
    let wires: std::collections::BTreeMap<String, String> = of_plan
        .iter()
        .map(|model| (format!("openai/{model}"), "openai.responses".into()))
        .collect();
    credentials.wire_apis = wires.into();
    credentials.refresh_serving_methods(&Default::default(), &facts, NOW as i64, &[]);
    let mut catalog = served()["catalog.get — provider default endpoint"]["response"].clone();
    for model in &of_plan {
        catalog["models"][format!("openai/{model}")] =
            catalog["models"][format!("openai/{MODEL}")].clone();
    }
    credentials.publish_billing_catalog(
        crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&facts)
            .with_test_catalog(&serde_json::to_vec(&catalog).unwrap())
            .with_wire_apis(&credentials.wire_apis),
    );
    super::super::conformance_tests::publish_runner_serves(
        &mut credentials,
        RUNNER,
        &json!({
            "generation":"plan-and-key", "entries":[
                {"provider":"openai", "models":of_plan},
                {"provider":KEY_PROVIDER,"models":served_by(KEY_PROVIDER)},
            ],
        }),
    );
    harness.set_credentials(credentials);
    harness.edit_config(|config| {
        config["paid_keys"] = json!("after_plans");
        config["providers"][KEY_PROVIDER]["pin_only"] = json!(false);
        config["concurrency"] = json!({"providers":{"openai":{"limit":1}}});
    });
    harness
}

#[tokio::test]
async fn tier_fallback_does_not_change_payer_for_a_busy_plan() {
    let _clock = crate::InjectedClock::set(NOW);
    for (plans, plan_is_weak, lower_plan) in [
        (&["pro_200"][..], false, false),
        (&["pro_200"][..], true, false),
        (&["pro_200", "unknown-plan"][..], false, true),
    ] {
        let harness = with_standard_key(plans, plan_is_weak);
        let owner = harness.bind(reserved("tier-owner"), None).await;
        let runner = harness.bind(reserved(RUNNER), None).await;
        let mut automatic = select("fast");
        if plan_is_weak {
            automatic["requirements"]["eq"] = json!(100);
        }
        // While it has room, the plan takes the job either way. Its adequacy
        // says whether it is good enough or only the closest at Fast.
        let mut with_room = automatic.clone();
        with_room["detail"] = json!(true);
        let (frame, idle) = owner.call("route.select", &with_room).await;
        assert_eq!(frame, FrameType::Response, "{idle}");
        assert_eq!(idle["result"]["route"]["provider"], "openai", "{idle}");
        assert_eq!(idle["result"]["service_tier_chosen"], "fast", "{idle}");
        let adequacy = idle["result"]["detail"]["score"]["adequacy"]
            .as_f64()
            .unwrap();
        if plan_is_weak {
            // An EQ of 1,700 against the key's 2,500, which counts for the
            // scale although nothing offers the key at Fast.
            assert!((0.753..0.754).contains(&adequacy), "{adequacy}");
            assert!(adequacy < striatum_core::routing_config::ADEQUACY_FLOOR);
        } else {
            assert!(adequacy >= striatum_core::routing_config::ADEQUACY_FLOOR);
        }

        let (frame, first) = owner.call("route.select", &select_sol("fast")).await;
        assert_eq!(frame, FrameType::Response, "{first}");
        assert_eq!(first["result"]["service_tier_chosen"], "fast", "{first}");
        let mut start = account_request("fills-fast-slot", None);
        start["decision_id"] = first["result"]["decision_id"].clone();
        let (frame, admitted) = runner.call("route.account_for", &start).await;
        assert_eq!(frame, FrameType::Response, "{admitted}");
        assert_eq!(admitted["result"]["account"]["credential_id"], "oauth:0");

        if plan_is_weak {
            // The higher collaboration score of the Standard-only key lets
            // it take work at Standard that the plan would take at Fast.
            let mut standard_only = automatic.clone();
            standard_only["service_tier"] = json!("standard");
            let (frame, standard) = owner.call("route.select", &standard_only).await;
            assert_eq!(frame, FrameType::Response, "{standard}");
            assert_eq!(
                standard["result"]["route"]["provider"], KEY_PROVIDER,
                "{standard}"
            );
        }
        let (frame, selected) = owner.call("route.select", &automatic).await;
        if lower_plan {
            assert_eq!(frame, FrameType::Response, "{selected}");
            assert_eq!(
                selected["result"]["route"]["provider"], "openai",
                "{selected}"
            );
            assert_eq!(
                selected["result"]["service_tier_chosen"], "standard",
                "{selected}"
            );
        } else if plan_is_weak {
            assert_eq!(frame, FrameType::Response, "{selected}");
            let reply = &selected["result"];
            assert_eq!(reply["route"]["provider"], KEY_PROVIDER, "{selected}");
            assert_eq!(reply["service_tier_chosen"], "standard", "{selected}");
            assert_eq!(reply["price"]["basis"], "metered", "{selected}");
        } else {
            assert_eq!(frame, FrameType::Error, "{selected}");
            assert_eq!(
                selected["detail"]["reason"], "concurrency_full",
                "{selected}"
            );
            assert_eq!(selected["detail"]["reset_at_ms"], NOW + 30_000);
        }

        let mut excluded = select("fast");
        excluded["exclude"] = json!([format!("openai/{MODEL}")]);
        let (frame, paid) = owner.call("route.select", &excluded).await;
        assert_eq!(frame, FrameType::Response, "{paid}");
        assert_eq!(paid["result"]["route"]["provider"], KEY_PROVIDER, "{paid}");
        assert_eq!(paid["result"]["service_tier_chosen"], "standard", "{paid}");
    }
}

#[tokio::test]
async fn tier_fallback_queues_caller_slots_without_committing_a_probe() {
    let _clock = crate::InjectedClock::set(NOW);
    let plan = format!("openai/{MODEL}");
    let key = format!("{KEY_PROVIDER}/{KEY_MODEL}");
    for (plan_tier, chosen) in [("pro_200", "fast"), ("unknown-plan", "standard")] {
        let harness = with_standard_key(&[plan_tier], false);
        let owner = harness.bind(reserved("tier-owner"), None).await;
        let connection = rusqlite::Connection::open(harness.store_path()).unwrap();
        let count = |selected_only| -> u32 {
            connection.query_row(
                "SELECT count(*) FROM model_route_decisions WHERE NOT ?1 OR selected_route_key IS NOT NULL",
                [selected_only], |row| row.get(0),
            ).unwrap()
        };

        // The key really is selectable at Standard without naming it.
        let mut without_plan = select("standard");
        without_plan["exclude"] = json!([plan]);
        let (frame, paid) = owner.call("route.select", &without_plan).await;
        assert_eq!(frame, FrameType::Response, "{paid}");
        assert_eq!(paid["result"]["route"]["provider"], KEY_PROVIDER, "{paid}");
        assert_eq!(paid["result"]["price"]["basis"], "metered", "{paid}");

        for prefer in [false, true] {
            let before = count(false);
            let selections_before = count(true);
            let mut request = select("fast");
            request["detail"] = json!(true);
            request["concurrency_slots"] = json!([{"key":plan,"running":1,"limit":1,"queued":2}]);
            if prefer {
                request["prefer"] = json!([key]);
            }
            let (frame, queued) = owner.call("route.select", &request).await;
            assert_eq!(frame, FrameType::Response, "{queued}");
            let reply = &queued["result"];
            assert_eq!(reply["route"]["provider"], "openai", "{queued}");
            assert_eq!(reply["route"]["model"], MODEL, "{queued}");
            assert_eq!(reply["service_tier_chosen"], chosen, "{queued}");
            assert_eq!(
                reply["detail"]["score"]["objective"]["subscriptionCovered"], true,
                "{queued}"
            );
            assert!(
                reply["detail"]["explanation"]
                    .to_string()
                    .contains(&format!("queued on {plan} (1/1)")),
                "{queued}"
            );
            assert_eq!(count(true), selections_before + 1, "{queued}");

            let fallback = stored_tier_fallback(&harness, &queued);
            if chosen == "fast" {
                assert_eq!(count(false), before + 1, "{queued}");
                assert!(fallback.is_null(), "{fallback}");
            } else {
                assert_eq!(fallback["requested"], "fast", "{fallback}");
                assert_eq!(fallback["chosen"], "standard", "{fallback}");
                let attempts = fallback["attempts"].as_array().unwrap();
                assert_eq!(attempts.len(), 1, "{fallback}");
                assert_eq!(attempts[0]["tier"], "fast", "{fallback}");
            }
        }
    }
}

type Caller = super::super::conformance_tests::Route;

/// Start a run that takes the plan's only place.
async fn fill_plan(harness: &Arc<Harness>, owner: &Caller) {
    let runner = harness.bind(reserved(RUNNER), None).await;
    let (frame, first) = owner.call("route.select", &select_sol("standard")).await;
    assert_eq!(frame, FrameType::Response, "{first}");
    let mut start = account_request("fills-the-plan", None);
    start["decision_id"] = first["result"]["decision_id"].clone();
    let (frame, admitted) = runner.call("route.account_for", &start).await;
    assert_eq!(frame, FrameType::Response, "{admitted}");
}

/// The model and the service tier, or the reason of the refusal.
async fn answer(owner: &Caller, request: &Value) -> (String, String) {
    let (frame, reply) = owner.call("route.select", request).await;
    if frame == FrameType::Error {
        return (
            "refused".into(),
            reply["detail"]["reason"].as_str().unwrap().into(),
        );
    }
    let text = |value: &Value| value.as_str().unwrap_or("none").to_owned();
    (
        text(&reply["result"]["route"]["model"]),
        text(&reply["result"]["service_tier_chosen"]),
    )
}

fn is(model: &str, tier: &str) -> (String, String) {
    (model.into(), tier.into())
}

#[tokio::test]
async fn a_preferred_key_does_not_pass_a_busy_plan_when_a_free_model_wins() {
    let _clock = crate::InjectedClock::set(NOW);
    let key = format!("{KEY_PROVIDER}/{KEY_MODEL}");
    let mut preferred = select("standard");
    preferred["prefer"] = json!([key]);
    let slot = json!([{"key":format!("openai/{MODEL}"),"running":1,"limit":1}]);
    for (enforced, priority) in [
        (true, "worker"),
        (true, "interactive"),
        (false, "worker"),
        (false, "interactive"),
    ] {
        let case = format!("enforced={enforced}, priority={priority}");
        let harness = with_routes(&["pro_200"], add_free_model);
        harness.edit_config(|config| {
            config["concurrency"]["enforcement_enabled"] = json!(enforced);
            config["consumer_priorities"] = json!({"mason": priority});
        });
        let owner = harness.bind(reserved("tier-owner"), None).await;
        let free = is(FREE_MODEL, "standard");
        let paid = is(KEY_MODEL, "standard");
        assert_eq!(answer(&owner, &select("standard")).await, free, "{case}");
        // `prefer` may pass over a plan that has room.
        assert_eq!(answer(&owner, &preferred).await, paid, "{case}");

        let mut full_slot = preferred.clone();
        full_slot["concurrency_slots"] = slot.clone();
        assert_eq!(answer(&owner, &full_slot).await, free, "slot, {case}");

        fill_plan(&harness, &owner).await;
        assert_eq!(answer(&owner, &preferred).await, free, "{case}");
        let mut pinned = select("standard");
        pinned["pin"] = json!(key);
        assert_eq!(answer(&owner, &pinned).await, paid, "{case}");
        harness.edit_config(|config| config["paid_keys"] = json!("by_price"));
        assert_eq!(answer(&owner, &preferred).await, paid, "by price, {case}");
    }
}

#[tokio::test]
async fn a_full_plan_below_the_quality_floor_leaves_the_job_to_a_key_at_a_lower_tier() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut demanding = select("fast");
    demanding["requirements"] = json!({"iq":100,"eq":100});
    for plan_is_good in [false, true] {
        // Each model of the plan is the best one in one respect, so neither
        // clears the floor in both, although both are close.
        let harness = with_routes(&["pro_200"], |facts| {
            let mut other = facts[0].clone();
            other.model_id = "gpt-6.1-sol-other".into();
            facts[0].scores.elo = 2_000.0;
            facts[0].scores.eq = if plan_is_good { 2_000.0 } else { 1_700.0 };
            other.scores.elo = 1_700.0;
            other.scores.eq = 2_000.0;
            facts[1].scores.elo = 2_000.0;
            facts[1].scores.eq = 2_000.0;
            facts.push(other);
        });
        let owner = harness.bind(reserved("tier-owner"), None).await;
        let (model, tier) = answer(&owner, &demanding).await;
        assert!(
            model.starts_with(MODEL) && tier == "fast",
            "{model}, {tier}"
        );
        fill_plan(&harness, &owner).await;
        let expected = if plan_is_good {
            is("refused", "concurrency_full")
        } else {
            is(KEY_MODEL, "standard")
        };
        assert_eq!(answer(&owner, &demanding).await, expected);
    }
}

#[tokio::test]
async fn a_conversation_on_a_key_keeps_it_while_a_plan_is_busy_at_a_higher_tier() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = with_standard_key(&["pro_200"], false);
    let owner = harness.bind(reserved("tier-owner"), None).await;
    let first = json!({"consumer":"mason","requirements":{"iq":30},"affinity":"chat-on-key",
        "pin":format!("{KEY_PROVIDER}/{KEY_MODEL}")});
    assert_eq!(answer(&owner, &first).await, is(KEY_MODEL, "none"));
    fill_plan(&harness, &owner).await;

    // Another conversation has no model yet, so it waits for the plan.
    let mut request = select("fast");
    request["affinity"] = json!("new-chat");
    let waits = is("refused", "concurrency_full");
    assert_eq!(answer(&owner, &request).await, waits);
    request["prefer"] = json!([format!("{KEY_PROVIDER}/{KEY_MODEL}")]);
    assert_eq!(answer(&owner, &request).await, waits);

    let mut request = select("fast");
    request["affinity"] = json!("chat-on-key");
    let (frame, kept) = owner.call("route.select", &request).await;
    assert_eq!(frame, FrameType::Response, "{kept}");
    assert_eq!(kept["result"]["route"]["model"], KEY_MODEL, "{kept}");
    assert_eq!(kept["result"]["service_tier_chosen"], "standard", "{kept}");
    let fallback = stored_tier_fallback(&harness, &kept);
    assert_eq!(fallback["attempts"][0]["tier"], "fast", "{fallback}");
}

#[tokio::test]
async fn a_queue_at_a_lower_tier_does_not_replace_the_wait_at_the_highest() {
    let _clock = crate::InjectedClock::set(NOW);
    let harness = with_routes(&["pro_200"], add_free_model);
    let owner = harness.bind(reserved("tier-owner"), None).await;
    let slot = |key: String| json!({"key":key,"running":1,"limit":1});
    let plan = slot(format!("openai/{MODEL}"));
    let free = slot(format!("{KEY_PROVIDER}/{FREE_MODEL}"));

    let mut request = select("fast");
    request["concurrency_slots"] = json!([plan]);
    assert_eq!(answer(&owner, &request).await, is(FREE_MODEL, "standard"));
    request["concurrency_slots"] = json!([plan, free]);
    assert_eq!(answer(&owner, &request).await, is(MODEL, "fast"));

    fill_plan(&harness, &owner).await;
    request["concurrency_slots"] = json!([free]);
    let waits = is("refused", "concurrency_full");
    assert_eq!(answer(&owner, &request).await, waits);
}
