use super::*;

const PROVIDER: &str = "anthropic-platform";

fn work(id: &str, conversation: &str, restricted: bool) -> Value {
    let mut request = admission(PROVIDER, id, false);
    request["conversation_key"] = json!(conversation);
    if restricted {
        request["cost"] = json!("nothing_extra");
    }
    request
}

fn pin_ref(answer: &Value) -> Value {
    json!({"id": answer["pin"]["id"], "generation": answer["pin"]["generation"]})
}

fn allowance_that_outlasts_grants(harness: &Harness, plan: &str) {
    // Let only the admission age out: allowance must remain current on both
    // sides of the reservation and lease deadlines.
    readings_with_primary_reset(harness, [(PROVIDER, plan, NOW, 20, Some(RESET))], RESET);
}

async fn observe(runner: &Route, id: &str, kind: &str) -> Vec<Value> {
    let (frame, body) = runner
        .call(
            "route.account_observe",
            &json!({"kind":kind,"event_id":format!("{id}-{kind}"),"admission_id":id,"run_id":id}),
        )
        .await;
    assert_eq!(frame, FrameType::Response, "{body}");
    body["result"]["observation"]["effects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|effect| serde_json::from_str(effect.as_str().unwrap()).unwrap())
        .collect()
}

async fn assert_wait(runner: &Route, request: &Value, now: u64, until: u64) {
    let detail = deny(runner, request, "account_selection_unavailable").await;
    assert_eq!(
        detail["retry_after_s"],
        (until - now).div_ceil(1_000),
        "{detail}"
    );
    assert!(detail.get("reset_at_ms").is_none(), "{detail}");
}

fn assert_new_pin(old: &Value, new: &Value) {
    assert_ne!(new["pin"]["id"], old["pin"]["id"], "{old} -> {new}");
    assert_eq!(
        new["pin"]["generation"].as_u64().unwrap(),
        old["pin"]["generation"].as_u64().unwrap() + 1,
        "{old} -> {new}"
    );
}

#[tokio::test]
async fn covered_pin_roll_uses_the_retained_generation_high_water_mark() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _) = key_fixture("apikey");
    let runner = harness.bind(reserved(RUNNER), None).await;
    let plan = credential("apikey", COVERED);
    allowance_that_outlasts_grants(&harness, &plan);

    let original = work("original", "roll-past-retained-pin", false);
    let old = ask(&runner, &original).await;
    assert_grant(&old, &plan, None, false);
    assert_eq!(old["pin"]["generation"], 1);
    crate::account_writer::execute(
        harness.store(),
        striatum_store::AccountCommandKind::Repair,
        |tx| {
            let row = tx
                .open_admission(&format!("reserved:{RUNNER}"), "original")?
                .unwrap();
            // Model a retained pin that did not become the conversation's affinity.
            tx.insert_pin(&striatum_store::AccountPinRow {
                pin_id: "pin-retained-outside-affinity".into(),
                principal: row.principal,
                conversation_hash: row.conversation_hash,
                provider: row.provider,
                pin_generation: 2,
                affinity_model: row.model,
                account_id: row.account_id,
                credential_id: row.credential_id,
                pin_mode: "run_frozen".into(),
                previous_pin_id: Some(row.pin_id),
                decision_id: row.decision_id,
                created_at: NOW as i64,
            })
        },
    )
    .unwrap();
    observe(&runner, "original", "run_finished").await;
    let next = work("covered", "roll-past-retained-pin", true);
    let covered = ask(&runner, &next).await;
    assert_grant(&covered, &plan, Some("nothing_extra"), true);
    assert_eq!(covered["pin"]["generation"], 3);
    assert_eq!(ask(&runner, &next).await, covered);
    assert_eq!(ask(&runner, &original).await, old);
    crate::account_state::assert_published_equals_fresh_load(
        harness.store(),
        "cost-stamped pin roll",
    );
}

#[tokio::test]
async fn changing_rules_rolls_same_login_only_after_old_grants_end() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, _) = key_fixture("apikey");
        let runner = harness.bind(reserved(RUNNER), None).await;
        let plan = credential("apikey", COVERED);
        allowance_that_outlasts_grants(&harness, &plan);

        for restricted in [false, true] {
            for terminal in ["finished", "reservation-lapsed", "lease-lapsed"] {
                let id = format!("old-{restricted}-{terminal}");
                let first = work(&id, &id, restricted);
                let old = ask(&runner, &first).await;
                assert_grant(
                    &old,
                    &plan,
                    restricted.then_some("nothing_extra"),
                    restricted,
                );
                let reservation = old["pin"]["admission_valid_until_ms"].as_u64().unwrap();
                let lease = old["pin"]["lease_valid_until_ms"].as_u64().unwrap();
                assert!(NOW < reservation && reservation < lease && lease < RESET);
                let changed = work(&format!("next-{id}"), &id, !restricted);
                assert_wait(&runner, &changed, NOW, reservation).await;
                assert_eq!(ask(&runner, &first).await, old);

                if terminal != "reservation-lapsed" {
                    observe(&runner, &id, "admission_started").await;
                    let now = NOW + 1_001;
                    let _clock = crate::InjectedClock::set(now);
                    assert_wait(&runner, &changed, now, lease).await;
                    assert_eq!(ask(&runner, &first).await, old);
                    if terminal == "finished" {
                        observe(&runner, &id, "run_finished").await;
                    }
                }

                let _clock = crate::InjectedClock::set(match terminal {
                    "finished" => NOW + 1_001,
                    "reservation-lapsed" => reservation,
                    _ => lease,
                });
                let new = ask(&runner, &changed).await;
                assert_grant(
                    &new,
                    &plan,
                    (!restricted).then_some("nothing_extra"),
                    !restricted,
                );
                assert_new_pin(&old, &new);

                if terminal == "reservation-lapsed" {
                    let start = observe(&runner, &id, "admission_started").await;
                    assert!(
                        start.contains(&json!({"effect":"admission_started","late":true})),
                        "{start:?}"
                    );
                    let finish = observe(&runner, &id, "run_finished").await;
                    assert!(
                        finish.contains(&json!({"effect":"lease_ended","lease_ended":false})),
                        "{finish:?}"
                    );
                    let mut next = work(&format!("same-rule-{id}"), &id, false);
                    next["expected_pin"] = pin_ref(&new);
                    let kept = ask(&runner, &next).await;
                    assert_grant(&kept, &plan, None, !restricted);
                    assert_eq!(pin_ref(&kept), pin_ref(&new));
                }
            }
        }
    })
    .await;
}

#[tokio::test]
async fn an_earlier_active_lease_conflicts_even_when_the_newest_grant_does_not() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, _) = key_fixture("apikey");
        let runner = harness.bind(reserved(RUNNER), None).await;
        let plan = credential("apikey", COVERED);
        allowance_that_outlasts_grants(&harness, &plan);

        for restricted in [false, true] {
            let id = format!("earlier-{restricted}");
            let old = ask(&runner, &work(&id, &id, restricted)).await;
            observe(&runner, &id, "admission_started").await;
            let new = work(&format!("transition-{id}"), &id, !restricted);
            let finished = format!("finished-{id}");
            let grant = ask(&runner, &work(&finished, &id, restricted)).await;
            assert_eq!(pin_ref(&grant), pin_ref(&old));
            observe(&runner, &finished, "run_finished").await;
            let lease = old["pin"]["lease_valid_until_ms"].as_u64().unwrap();
            assert_wait(&runner, &new, NOW, lease).await;

            let grant = ask(&runner, &work(&format!("lapsed-{id}"), &id, restricted)).await;
            assert_eq!(pin_ref(&grant), pin_ref(&old));
            assert_wait(&runner, &new, NOW, lease).await;
            let lapsed = grant["pin"]["admission_valid_until_ms"].as_u64().unwrap();
            let _clock = crate::InjectedClock::set(lapsed);
            assert_wait(&runner, &new, lapsed, lease).await;

            let _clock = crate::InjectedClock::set(lease);
            assert_new_pin(&old, &ask(&runner, &new).await);
        }
    })
    .await;
}

#[tokio::test]
async fn renewal_reassignment_and_fork_roll_the_pin_after_the_source_grant_finishes() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, mut shape) = key_fixture("apikey");
        let runner = harness.bind(reserved(RUNNER), None).await;
        let consumer = harness.bind(reserved("example-consumer"), None).await;
        let plan = credential("apikey", COVERED);
        key_readings(&harness, PROVIDER, &[(&plan, NOW, 20, Some(RESET))]);
        shape["cost"] = json!("nothing_extra");
        let selection = selected(&consumer, &shape).await;

        for mode in ["renew", "reassign", "fork"] {
            let id = format!("original-{mode}");
            let old = ask(&runner, &work(&id, &id, false)).await;
            observe(&runner, &id, "admission_started").await;
            let mut changed = work(&format!("next-{mode}"), &id, false);
            if mode == "fork" {
                changed["fork_of"] = json!({"admission_id":id});
            } else {
                changed["mode"] = json!(mode);
                changed["expected_pin"] = pin_ref(&old);
            }
            changed["decision_id"] = selection["decision_id"].clone();
            let lease = old["pin"]["lease_valid_until_ms"].as_u64().unwrap();
            assert_wait(&runner, &changed, NOW, lease).await;
            observe(&runner, &id, "run_finished").await;
            let new = ask(&runner, &changed).await;
            assert_grant(&new, &plan, None, true);
            assert_new_pin(&old, &new);
        }
    })
    .await;
}

#[tokio::test]
async fn a_paid_grant_does_not_block_a_restricted_move_but_cannot_be_renewed_as_restricted() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, mut shape) = key_fixture("apikey");
        let runner = harness.bind(reserved(RUNNER), None).await;
        let consumer = harness.bind(reserved("example-consumer"), None).await;
        let plan = credential("apikey", COVERED);
        let paid = credential("apikey", METERED);
        shape["cost"] = json!("nothing_extra");

        for state in ["reserved", "started"] {
            let id = format!("paid-{state}");
            key_readings(
                &harness,
                PROVIDER,
                &[(&plan, NOW, 100, Some(RESET)), (&paid, NOW, 5, Some(RESET))],
            );
            let first = work(&id, &id, false);
            let old = ask(&runner, &first).await;
            assert_grant(&old, &paid, None, false);
            if state == "started" {
                observe(&runner, &id, "admission_started").await;
            }

            key_readings(
                &harness,
                PROVIDER,
                &[(&plan, NOW, 20, Some(RESET)), (&paid, NOW, 5, Some(RESET))],
            );
            let selection = selected(&consumer, &shape).await;
            let mut renew = work(&format!("renew-{id}"), &id, false);
            renew["mode"] = json!("renew");
            renew["expected_pin"] = pin_ref(&old);
            renew["decision_id"] = selection["decision_id"].clone();
            let refused = deny(&runner, &renew, "account_unservable").await;
            assert_eq!(refused["reason"], "none_without_extra_cost", "{refused}");

            let restricted_id = format!("covered-{id}");
            let new = ask(&runner, &work(&restricted_id, &id, true)).await;
            assert_grant(&new, &plan, Some("nothing_extra"), true);
            assert_new_pin(&old, &new);
            assert_eq!(ask(&runner, &first).await, old);

            // The paid grant is still active on the older generation. Only
            // grants on the current generation can delay a change to it.
            observe(&runner, &restricted_id, "run_finished").await;
            let ordinary = ask(&runner, &work(&format!("ordinary-{id}"), &id, false)).await;
            assert_grant(&ordinary, &plan, None, false);
            assert_new_pin(&new, &ordinary);
        }
    })
    .await;
}

async fn displaced_run(second_covered: bool) -> (Arc<Harness>, Route, Value, Value, Value) {
    let (harness, _) = key_fixture("apikey");
    let runner = harness.bind(reserved(RUNNER), None).await;
    let plan = credential("apikey", COVERED);
    let paid = credential("apikey", METERED);
    let chat = "active-run-chat";
    key_readings(
        &harness,
        PROVIDER,
        &[(&plan, NOW, 100, Some(RESET)), (&paid, NOW, 5, Some(RESET))],
    );
    let first = work("active-run", chat, false);
    let old = ask(&runner, &first).await;
    assert_grant(&old, &paid, None, false);
    observe(&runner, "active-run", "admission_started").await;

    let mut side = work("side-work", chat, second_covered);
    if !second_covered {
        side["mode"] = json!("reassign");
        side["expected_pin"] = pin_ref(&old);
        side["candidates"] = json!({"view_digest":"fixture-plan-only", "accounts":[
            {"account_id":plan, "credential_id":plan}
        ]});
    }
    key_readings(
        &harness,
        PROVIDER,
        &[(&plan, NOW, 20, Some(RESET)), (&paid, NOW, 5, Some(RESET))],
    );
    let new = ask(&runner, &side).await;
    assert_grant(
        &new,
        &plan,
        second_covered.then_some("nothing_extra"),
        second_covered,
    );
    assert_new_pin(&old, &new);
    assert_eq!(ask(&runner, &first).await, old);

    let mut renew = work("renew-active-run", chat, false);
    renew["mode"] = json!("renew");
    renew["expected_pin"] = pin_ref(&old);
    (harness, runner, renew, old, new)
}

#[tokio::test]
async fn running_pin_renews_after_covered_side_work_without_taking_back_affinity() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, runner, renew, old, new) = displaced_run(true).await;
        let mut reassign = renew.clone();
        reassign["mode"] = json!("reassign");
        reassign["admission_id"] = json!("reassign-active-run");
        let conflict = deny(&runner, &reassign, "pin_generation_conflict").await;
        assert!(conflict["retry_after_s"].is_null() && conflict["reset_at_ms"].is_null());

        let _later = crate::InjectedClock::set(NOW + 1_001);
        let kept = ask(&runner, &renew).await;
        assert_grant(&kept, &credential("apikey", METERED), None, false);
        assert_eq!(pin_ref(&kept), pin_ref(&old));
        assert!(
            kept["pin"]["lease_valid_until_ms"].as_u64().unwrap()
                > old["pin"]["lease_valid_until_ms"].as_u64().unwrap(),
            "{old} -> {kept}"
        );
        assert_eq!(ask(&runner, &renew).await, kept);

        let mut current = work("still-covered", "active-run-chat", true);
        current["expected_pin"] = pin_ref(&new);
        assert_eq!(pin_ref(&ask(&runner, &current).await), pin_ref(&new));

        let reopened = super::rule_sources::reopen(&harness);
        let runner = reopened.bind(reserved(RUNNER), None).await;
        assert_eq!(ask(&runner, &renew).await, kept);
        let owner = crate::account_state::open_preflight_admission(
            reopened.store(),
            &format!("reserved:{RUNNER}"),
            "active-run",
            crate::now_ms() as i64,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            owner.lease_valid_until as u64,
            kept["pin"]["lease_valid_until_ms"].as_u64().unwrap()
        );
        observe(&runner, "active-run", "run_finished").await;
        let mut too_late = renew.clone();
        too_late["admission_id"] = json!("renew-finished-run");
        deny(&runner, &too_late, "pin_generation_conflict").await;
    })
    .await;
}

#[tokio::test]
async fn ordinary_work_on_two_logins_does_not_renew_a_displaced_pin() {
    let _clock = crate::InjectedClock::set(NOW);
    let (_harness, runner, mut request, _, _) = displaced_run(false).await;
    deny(&runner, &request, "pin_generation_conflict").await;
    request["mode"] = json!("reassign");
    deny(&runner, &request, "pin_generation_conflict").await;
}

#[tokio::test]
async fn a_displaced_pin_cannot_renew_after_affinity_returns_to_its_rule() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, runner, renew, old, side) = displaced_plan_run(false).await;
        let plan = credential("apikey", COVERED);
        let mut next = work("third-admission", "two-plan-chat", false);
        offer_only(&mut next, &plan);
        let current = ask(&runner, &next).await;
        assert_grant(&current, &plan, None, false);
        assert_new_pin(&side, &current);
        assert_ne!(pin_ref(&current), pin_ref(&old));
        deny(&runner, &renew, "pin_generation_conflict").await;
        let original = crate::account_state::open_preflight_admission(
            harness.store(),
            &format!("reserved:{RUNNER}"),
            "running-plan",
            NOW as i64,
        )
        .unwrap()
        .unwrap();
        assert_eq!(original.state, "started");
        assert_eq!(
            original.lease_valid_until as u64,
            old["pin"]["lease_valid_until_ms"].as_u64().unwrap()
        );
        observe(&runner, "running-plan", "run_finished").await;
        next["admission_id"] = json!("still-on-third-pin");
        next["expected_pin"] = pin_ref(&current);
        assert_eq!(pin_ref(&ask(&runner, &next).await), pin_ref(&current));
    })
    .await;
}

fn offer_only(request: &mut Value, plan: &str) {
    request["candidates"] = json!({"view_digest":"fixture-plan-only", "accounts":[
        {"account_id":plan, "credential_id":plan}
    ]});
}

async fn displaced_plan_run(covered: bool) -> (Arc<Harness>, Route, Value, Value, Value) {
    let (harness, _) = key_fixture("apikey");
    let runner = harness.bind(reserved(RUNNER), None).await;
    let plan = credential("apikey", COVERED);
    let spare = credential("apikey", "fixture-spare-plan");
    super::continuations::publish(
        &harness,
        &[
            (&plan, ChargeBasis::SubscriptionIncluded, 20, Some(RESET)),
            (&spare, ChargeBasis::SubscriptionIncluded, 20, Some(RESET)),
        ],
    );
    let chat = "two-plan-chat";
    let mut first = work("running-plan", chat, covered);
    offer_only(&mut first, &plan);
    let old = ask(&runner, &first).await;
    assert_grant(&old, &plan, covered.then_some("nothing_extra"), covered);
    observe(&runner, "running-plan", "admission_started").await;

    let mut side = work("side-on-other-plan", chat, !covered);
    offer_only(&mut side, &spare);
    let new = ask(&runner, &side).await;
    assert_grant(
        &new,
        &spare,
        (!covered).then_some("nothing_extra"),
        !covered,
    );
    assert_new_pin(&old, &new);

    let mut renew = work("renew-displaced-plan", chat, false);
    renew["mode"] = json!("renew");
    renew["expected_pin"] = pin_ref(&old);
    (harness, runner, renew, old, new)
}

#[tokio::test]
async fn displaced_covered_renewal_keeps_its_own_plan_and_allowance() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, runner, mut renew, first, _) = displaced_plan_run(true).await;
        let plan = credential("apikey", COVERED);
        let renewed = ask(&runner, &renew).await;
        assert_grant(&renewed, &plan, None, true);
        assert_eq!(pin_ref(&renewed), pin_ref(&first));

        let spare = credential("apikey", "fixture-spare-plan");
        key_readings(
            &harness,
            PROVIDER,
            &[
                (&plan, NOW, 100, Some(RESET)),
                (&spare, NOW, 20, Some(RESET)),
            ],
        );
        assert_eq!(ask(&runner, &renew).await, renewed);
        renew["admission_id"] = json!("uncovered-renewal");
        let detail = deny(&runner, &renew, "account_pool_exhausted").await;
        assert_eq!(detail["reset_at_ms"], RESET, "{detail}");
    })
    .await;
}
