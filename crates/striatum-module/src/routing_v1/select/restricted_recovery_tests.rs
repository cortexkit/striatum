use super::*;

#[path = "return_times_tests.rs"]
mod return_times_tests;

const PROVIDER: &str = "anthropic-platform";
const FIRST_RESET: u64 = RESET - 120_000;
const PAID_RESET: u64 = FIRST_RESET - 120_000;

fn relist(harness: &Harness, view: &str, edit: impl FnOnce(&mut Vec<ListedCredential>)) {
    let credentials = harness.credentials();
    let mut credentials = credentials.lock().unwrap();
    let mut rows = credentials.listed_credentials().to_vec();
    edit(&mut rows);
    let listing = ScopedCredentialListing {
        view: view.into(),
        credentials: rows,
        grant_tuples: crate::broca_credentials::every_permission(),
        ..Default::default()
    };
    credentials.apply_listing(&listing, NOW);
    drop(credentials);
    crate::account_quota::apply_roster_listing(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        &listing,
        NOW as i64,
    );
}

fn add_covered(rows: &mut Vec<ListedCredential>, plan: &str, other: &str) {
    let mut row = rows.iter().find(|row| row.id == plan).unwrap().clone();
    row.id = other.into();
    row.account_id = Some(other.into());
    rows.push(row);
}

fn restricted(request: &Value) -> Value {
    let mut request = request.clone();
    request["cost"] = json!("nothing_extra");
    request
}

fn offer_only(request: &mut Value, ids: &[&str]) {
    request["candidates"] = json!({
        "view_digest":"fixture-offered",
        "accounts":ids.iter().map(|id| json!({"account_id":id,"credential_id":id})).collect::<Vec<_>>(),
    });
}

#[tokio::test]
async fn mixed_quota_and_reserve_keep_the_first_covered_return() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, selection) = key_fixture("apikey");
        let first = credential("apikey", COVERED);
        let reserve = credential("apikey", "fixture-plan-reserve");
        relist(&harness, "fixture-two-plans", |rows| {
            rows.retain(|row| row.id == first);
            add_covered(rows, &first, &reserve);
        });
        harness.edit_config(|config| {
            config["providers"][PROVIDER]["accounts"]["weekly_reserve_percent"] = json!(10);
        });
        key_readings(
            &harness,
            PROVIDER,
            &[
                (&first, NOW, 100, Some(FIRST_RESET)),
                (&reserve, NOW, 95, Some(RESET)),
            ],
        );
        let caller = harness.bind(reserved("example-consumer"), None).await;
        let runner = harness.bind(reserved(RUNNER), None).await;
        let mut reserve_control = admission(PROVIDER, "reserve-alone", false);
        offer_only(&mut reserve_control, &[&reserve]);
        let reserve_only = runner.call("route.account_for", &reserve_control).await;
        let ordinary = runner
            .call("route.account_for", &admission(PROVIDER, "ordinary-mixed", false))
            .await;
        let select = caller.call("route.select", &restricted(&selection)).await;
        let admit = runner
            .call(
                "route.account_for",
                &restricted(&admission(PROVIDER, "covered-mixed", false)),
            )
            .await;

        assert_eq!(reserve_only.0, FrameType::Error, "{reserve_only:?}");
        assert_eq!(reserve_only.1["code"], "account_pool_reserve_limited", "{reserve_only:?}");
        assert_eq!(reserve_only.1["detail"]["reset_at_ms"], RESET, "{reserve_only:?}");
        assert_eq!(ordinary.0, FrameType::Error, "{ordinary:?}");
        assert_eq!(ordinary.1["detail"]["reset_at_ms"], FIRST_RESET, "{ordinary:?}");
        assert!(
            select.0 == FrameType::Error
                && select.1["code"] == "no_route"
                && select.1["detail"]["reason"] == "quota_or_cooldown"
                && select.1["detail"]["reset_at_ms"] == FIRST_RESET
                && admit.0 == FrameType::Error
                && admit.1["code"] == ordinary.1["code"]
                && admit.1["detail"]["reset_at_ms"] == FIRST_RESET,
            "covered select: {select:?}; covered admission: {admit:?}; ordinary mixed: {ordinary:?}; reserve only: {reserve_only:?}"
        );
    })
    .await;
}

#[tokio::test]
async fn an_untimed_covered_login_does_not_hide_a_dated_covered_sibling() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, selection) = key_fixture("apikey");
        let untimed = credential("apikey", COVERED);
        let timed = credential("apikey", "fixture-plan-dated");
        let paid = credential("apikey", METERED);
        relist(&harness, "fixture-timed-plans", |rows| {
            add_covered(rows, &untimed, &timed);
        });
        let caller = harness.bind(reserved("example-consumer"), None).await;
        let runner = harness.bind(reserved(RUNNER), None).await;
        let mut ordinary = admission(PROVIDER, "ordinary-paid", false);
        offer_only(&mut ordinary, &[&untimed, &timed, &paid]);
        key_readings(
            &harness,
            PROVIDER,
            &[
                (&untimed, NOW, 100, None),
                (&timed, NOW, 100, Some(RESET)),
                (&paid, NOW, 20, Some(PAID_RESET)),
            ],
        );
        assert_grant(&ask(&runner, &ordinary).await, &paid, None, false);
        key_readings(
            &harness,
            PROVIDER,
            &[
                (&untimed, NOW, 100, None),
                (&timed, NOW, 100, Some(RESET)),
                (&paid, NOW, 100, Some(PAID_RESET)),
            ],
        );
        let detail = refused(&caller, &restricted(&selection), "no_route").await;
        assert_eq!(detail["reason"], "quota_or_cooldown", "{detail}");
        assert_eq!(detail["reset_at_ms"], RESET, "{detail}");

        let mut request = restricted(&admission(PROVIDER, "both-plans", false));
        offer_only(&mut request, &[&untimed, &timed, &paid]);
        let detail = deny(&runner, &request, "account_pool_exhausted").await;
        assert_eq!(detail["reset_at_ms"], RESET, "{detail}");

        let mut request = restricted(&admission(PROVIDER, "no-dated-plan", false));
        offer_only(&mut request, &[&untimed, &paid]);
        let detail = deny(&runner, &request, "account_unservable").await;
        assert_eq!(detail["reason"], "none_without_extra_cost", "{detail}");
        assert!(detail.get("reset_at_ms").is_none(), "{detail}");
        assert!(detail.get("retry_after_s").is_none(), "{detail}");

        relist(&harness, "fixture-no-dated-plan", |rows| {
            rows.retain(|row| row.id != timed);
        });
        let detail = refused(&caller, &restricted(&selection), "no_route").await;
        assert_eq!(detail["reason"], "quota_or_cooldown", "{detail}");
        assert!(detail.get("reset_at_ms").is_none(), "{detail}");
        assert!(detail.get("retry_after_s").is_none(), "{detail}");
    })
    .await;
}

#[tokio::test]
async fn a_metered_login_does_not_mask_a_covered_login_that_needs_sign_in() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, selection) = key_fixture("apikey");
        let plan = credential("apikey", COVERED);
        let paid = credential("apikey", METERED);
        relist(&harness, "fixture-signed-out-plan", |rows| {
            rows.retain(|row| row.id == plan || row.id == paid);
            rows.iter_mut().find(|row| row.id == plan).unwrap().state = "needs_reauth".into();
        });
        key_readings(
            &harness,
            PROVIDER,
            &[(&plan, NOW, 20, Some(RESET)), (&paid, NOW, 20, Some(RESET))],
        );
        let caller = harness.bind(reserved("example-consumer"), None).await;
        let runner = harness.bind(reserved(RUNNER), None).await;
        assert!(selected(&caller, &selection).await.get("cost").is_none());
        let ordinary = admission(PROVIDER, "ordinary-signed-out-plan", false);
        assert_grant(&ask(&runner, &ordinary).await, &paid, None, false);

        let select = caller.call("route.select", &restricted(&selection)).await;
        let mut covered = restricted(&admission(PROVIDER, "covered-signed-out-plan", false));
        offer_only(&mut covered, &[&plan, &paid]);
        let admit = runner.call("route.account_for", &covered).await;

        assert!(
            select.0 == FrameType::Error
                && select.1["code"] == "auth_required"
                && select.1["detail"]["reset_at_ms"].is_null()
                && admit.0 == FrameType::Error
                && admit.1["code"] == "auth_required"
                && admit.1["detail"]["reset_at_ms"].is_null(),
            "covered select: {select:?}; covered admission: {admit:?}"
        );
    })
    .await;
}

#[tokio::test]
async fn a_metered_login_that_needs_sign_in_is_not_a_covered_option() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, _) = key_fixture("apikey");
        let paid = credential("apikey", METERED);
        let runner = harness.bind(reserved(RUNNER), None).await;
        for state in ["needs_reauth", "active"] {
            relist(
                &harness,
                &format!("fixture-metered-login-{state}"),
                |rows| {
                    rows.retain(|row| row.id == paid);
                    rows[0].state = state.into();
                    rows[0].condition = (state == "active").then(|| {
                        cortexkit_claustrum_client::ListedCredentialCondition {
                            reason: "needs_reauth".into(),
                            since_ms: NOW as _,
                        }
                    });
                },
            );
            let mut ordinary =
                admission(PROVIDER, &format!("ordinary-metered-auth-{state}"), false);
            offer_only(&mut ordinary, &[&paid]);
            deny(&runner, &ordinary, "auth_required").await;

            let mut covered = restricted(&admission(
                PROVIDER,
                &format!("covered-metered-auth-{state}"),
                false,
            ));
            offer_only(&mut covered, &[&paid]);
            let detail = deny(&runner, &covered, "account_unservable").await;
            assert_eq!(detail["reason"], "none_without_extra_cost", "{detail}");
        }
    })
    .await;
}

async fn observe(runner: &Route, admission_id: &str, observation: Value) {
    let mut request = json!({
        "admission_id":admission_id, "run_id":admission_id, "observed_at_ms":NOW,
        "event_id":format!("{admission_id}-{}", observation["kind"].as_str().unwrap()),
    });
    request
        .as_object_mut()
        .unwrap()
        .extend(observation.as_object().unwrap().clone());
    let (frame, body) = runner.call("route.account_observe", &request).await;
    assert_eq!(frame, FrameType::Response, "{request}: {body}");
    assert_eq!(body["result"]["observation"]["bound"], true, "{body}");
}

#[tokio::test]
async fn a_cost_rule_change_and_a_due_probe_use_the_same_pin_as_the_grant() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        for (old_covered, backed_off) in
            [(true, false), (false, false), (false, true), (true, true)]
        {
            let (harness, _) = key_fixture("apikey");
            let plan = credential("apikey", COVERED);
            key_readings(&harness, PROVIDER, &[(&plan, NOW, 20, Some(RESET))]);
            let runner = harness.bind(reserved(RUNNER), None).await;
            let mut first = admission(PROVIDER, "before-rule-change", false);
            offer_only(&mut first, &[&plan]);
            if old_covered {
                first = restricted(&first);
            }
            let old = ask(&runner, &first).await;
            assert_grant(
                &old,
                &plan,
                old_covered.then_some("nothing_extra"),
                old_covered,
            );
            observe(
                &runner,
                "before-rule-change",
                json!({"kind":"admission_started"}),
            )
            .await;
            observe(
                &runner,
                "before-rule-change",
                json!({"kind":"run_finished"}),
            )
            .await;
            let until = NOW + 30_000;
            if backed_off {
                let coordination = harness.bind(reserved("prefrontal"), None).await;
                let route = format!("{PROVIDER}/claude");
                let (frame, body) = coordination.call("route.record_cooldown", &json!({
                    "routeKey":route, "capacityKey":route, "credentialId":plan,
                    "wallClass":"transient", "cooldownUntil":until, "eventId":"login-backoff",
                })).await;
                assert_eq!(frame, FrameType::Response, "{body}");
            }
            let _later = crate::InjectedClock::set(until + 1);
            let probe_clock = || {
                crate::account_state::published(harness.store(), crate::now_ms() as i64)
                    .unwrap()
                    .fence_rechecks()
                    .unwrap()
                    .into_iter()
                    .find(|clock| {
                        clock.kind == "transient_route"
                            && clock.credential_id.as_deref() == Some(plan.as_str())
                    })
            };
            let before = probe_clock();
            if backed_off {
                let clock = before
                    .as_ref()
                    .expect("an idle pin's login still has a backoff");
                assert!(
                    !clock.quota && clock.next_recheck_at == until as i64,
                    "{clock:?}"
                );
            } else {
                assert!(before.is_none(), "{before:?}");
            }
            let mut next = admission(PROVIDER, "after-rule-change", false);
            next["conversation_key"] = first["conversation_key"].clone();
            if !old_covered {
                next = restricted(&next);
            }
            let new = ask(&runner, &next).await;
            assert_grant(
                &new,
                &plan,
                (!old_covered).then_some("nothing_extra"),
                !old_covered,
            );
            assert_ne!(new["pin"]["id"], old["pin"]["id"], "{old} -> {new}");
            assert_eq!(
                new["pin"]["generation"].as_u64().unwrap(),
                old["pin"]["generation"].as_u64().unwrap() + 1,
                "{old} -> {new}"
            );
            if backed_off {
                assert_ne!(probe_clock(), before, "the grant must claim the due probe");
            }
            assert_eq!(ask(&runner, &next).await, new);
        }
    })
    .await;
}

#[tokio::test]
async fn covered_transient_backoff_keeps_the_ordinary_wait_without_probing() {
    const PAUSE_END: u64 = NOW + 30_000;
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, selection) = key_fixture("apikey");
        let plan = credential("apikey", COVERED);
        let paid = credential("apikey", METERED);
        relist(&harness, "fixture-paused-plan", |rows| {
            rows.retain(|row| row.id == plan || row.id == paid);
        });
        key_readings(
            &harness,
            PROVIDER,
            &[(&plan, NOW, 20, Some(RESET)), (&paid, NOW, 20, Some(RESET))],
        );
        harness.store().record_transient_account_route_fence(&striatum_store::AccountRouteFence {
            provider: PROVIDER.into(),
            credential_id: plan.clone(),
            model: "claude".into(),
            until_ms: PAUSE_END as i64,
            recorded_at: NOW as i64,
            decision_id: String::new(),
        }).unwrap();
        let runner = harness.bind(reserved(RUNNER), None).await;
        let clock = || {
            crate::account_state::published(harness.store(), crate::now_ms() as i64)
                .unwrap()
                .fence_rechecks()
                .unwrap()
                .into_iter()
                .find(|clock| clock.kind == "transient_route" && clock.credential_id.as_deref() == Some(plan.as_str()))
        };
        let before = clock().expect("the paused login has a transient backoff clock");
        assert!(!before.quota, "{before:?}");
        assert_eq!(before.next_recheck_at, PAUSE_END as i64, "{before:?}");
        assert_eq!(before.reset_check_at, None, "{before:?}");
        let caller = harness.bind(reserved("example-consumer"), None).await;
        let selected = refused(&caller, &restricted(&selection), "no_route").await;
        assert_eq!(selected["reason"], "accounts_blocked", "{selected}");
        assert_eq!(selected["reset_at_ms"], PAUSE_END, "{selected}");
        assert!(selected.get("limit_window").is_none(), "{selected}");
        let mut paused = admission(PROVIDER, "ordinary-paused", false);
        offer_only(&mut paused, &[&plan]);
        let ordinary = runner.call("route.account_for", &paused).await;

        let mut covered = restricted(&admission(PROVIDER, "covered-paused", false));
        offer_only(&mut covered, &[&plan, &paid]);
        let restricted = runner.call("route.account_for", &covered).await;
        let during_pause = clock();

        let _later = crate::InjectedClock::set(PAUSE_END + 1);
        covered["admission_id"] = json!("covered-probe-due");
        let due = runner.call("route.account_for", &covered).await;
        let after_due = clock();
        // The first covered admission after the pause can test the login, but
        // claiming it must keep other callers out until another check is due.
        assert!(
            due.0 == FrameType::Response
                && during_pause.as_ref() == Some(&before)
                && after_due.as_ref().is_some_and(|clock| clock.next_recheck_at > PAUSE_END as i64),
            "covered pause: {restricted:?}; ordinary pause: {ordinary:?}; covered probe due: {due:?}; clock before: {before:?}, during: {during_pause:?}, after due: {after_due:?}"
        );
        assert_grant(&due.1["result"], &plan, Some("nothing_extra"), true);
        covered["admission_id"] = json!("covered-probe-contender");
        let held = deny(&runner, &covered, "account_pool_exhausted").await;
        assert_eq!(held["reset_at_ms"], after_due.unwrap().next_recheck_at, "{held}");

        assert_eq!(ordinary.0, FrameType::Error, "{ordinary:?}");
        assert_eq!(ordinary.1["detail"]["retry_after_s"], 30, "{ordinary:?}");
        assert!(
            restricted.0 == FrameType::Error
                && restricted.1["code"] == ordinary.1["code"]
                && restricted.1["detail"]["retry_after_s"] == ordinary.1["detail"]["retry_after_s"]
                && restricted.1["detail"]["reset_at_ms"] == ordinary.1["detail"]["reset_at_ms"]
                && restricted.1["detail"]["limit_window"].is_null(),
            "covered pause: {restricted:?}; ordinary pause: {ordinary:?}; covered probe due: {due:?}"
        );
    })
    .await;
}

#[tokio::test]
async fn covered_probe_at_a_full_login_waits_without_claiming_unless_it_is_a_head_turn() {
    const PAUSE_END: u64 = NOW + 5_000;
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, _) = key_fixture("apikey");
        let plan = credential("apikey", COVERED);
        let paid = credential("apikey", METERED);
        relist(&harness, "fixture-one-full-plan", |rows| {
            rows.retain(|row| row.id == plan || row.id == paid);
        });
        harness.edit_config(|config| {
            config["providers"][PROVIDER]["subscription"] = json!(true);
            config["concurrency"] =
                json!({"enforcement_enabled":true,"providers":{PROVIDER:{"limit":1}}});
        });
        key_readings(
            &harness,
            PROVIDER,
            &[(&plan, NOW, 20, Some(RESET)), (&paid, NOW, 20, Some(RESET))],
        );
        let runner = harness.bind(reserved(RUNNER), None).await;
        let holder = restricted(&admission(PROVIDER, "slot-holder", false));
        assert_grant(
            &ask(&runner, &holder).await,
            &plan,
            Some("nothing_extra"),
            true,
        );
        harness
            .store()
            .record_transient_account_route_fence(&striatum_store::AccountRouteFence {
                provider: PROVIDER.into(),
                credential_id: plan.clone(),
                model: "claude".into(),
                until_ms: PAUSE_END as i64,
                recorded_at: NOW as i64,
                decision_id: String::new(),
            })
            .unwrap();
        let _due = crate::InjectedClock::set(PAUSE_END + 1);
        let probe = || {
            crate::account_state::published(harness.store(), crate::now_ms() as i64)
                .unwrap()
                .fence_rechecks()
                .unwrap()
                .into_iter()
                .find(|fence| {
                    fence.kind == "transient_route" && fence.credential_id.as_deref() == Some(&plan)
                })
                .unwrap()
        };
        let before = probe();
        assert_eq!(before.next_recheck_at, PAUSE_END as i64, "{before:?}");
        let worker = restricted(&admission(PROVIDER, "worker-at-full-plan", false));
        let refusal = deny(&runner, &worker, "no_route").await;
        assert_eq!(refusal["reason"], "concurrency_full", "{refusal}");
        assert_eq!(refusal["reset_at_ms"], PAUSE_END + 1 + 30_000, "{refusal}");
        let state = crate::account_state::snapshot(harness.store()).unwrap();
        let waiters: Vec<_> = state.waiters.live(crate::now_ms() as i64).collect();
        assert_eq!(waiters.len(), 1, "{waiters:?}");
        assert_eq!(waiters[0].1.retry_at_ms, (PAUSE_END + 1 + 30_000) as i64);
        assert_eq!(
            probe(),
            before,
            "a concurrency waiter must not claim the probe"
        );

        let mut head = restricted(&admission(PROVIDER, "head-at-full-plan", false));
        head["head_turn"] = json!(true);
        assert_grant(
            &ask(&runner, &head).await,
            &plan,
            Some("nothing_extra"),
            true,
        );
        assert_ne!(probe(), before, "the admitted head claims the due probe");
    })
    .await;
}

#[tokio::test]
async fn established_covered_chat_keeps_its_pin_during_account_wide_backoff() {
    const PAUSE_END: u64 = NOW + 30_000;
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, _) = key_fixture("apikey");
        let plan = credential("apikey", COVERED);
        let spare = credential("apikey", "fixture-plan-chat-spare");
        relist(&harness, "fixture-chat-backoff", |rows| {
            rows.retain(|row| row.id == plan);
            add_covered(rows, &plan, &spare);
        });
        key_readings(
            &harness,
            PROVIDER,
            &[
                (&plan, NOW, 20, Some(RESET)),
                (&spare, NOW, 20, Some(RESET)),
            ],
        );
        let runner = harness.bind(reserved(RUNNER), None).await;
        let mut grants = Vec::new();
        for id in ["ordinary-chat", "covered-chat"] {
            let mut start = admission(PROVIDER, id, false);
            offer_only(&mut start, &[&plan]);
            let covered = id == "covered-chat";
            if covered {
                start = restricted(&start);
            }
            let grant = ask(&runner, &start).await;
            assert_grant(&grant, &plan, covered.then_some("nothing_extra"), covered);
            observe(&runner, id, json!({"kind":"admission_started"})).await;
            grants.push((id, grant));
        }
        observe(
            &runner,
            "ordinary-chat",
            json!({"kind":"transient_backoff",
            "retry_at_ms":PAUSE_END,"served_account_id":plan}),
        )
        .await;

        let backoff_clock = || {
            crate::account_state::published(harness.store(), NOW as i64)
                .unwrap()
                .fence_rechecks()
                .unwrap()
                .into_iter()
                .find(|clock| {
                    clock.kind == "observation"
                        && clock.account_id.as_deref() == Some(plan.as_str())
                })
                .expect("the bound report paused the account, not just one model")
        };
        let before = backoff_clock();
        assert_eq!(before.reset_check_at, None, "{before:?}");
        for (chat, grant) in grants {
            let id = format!("{chat}-next");
            let mut request = admission(PROVIDER, &id, false);
            request["conversation_key"] = json!(chat);
            request["expected_pin"] = json!({
                "id":grant["pin"]["id"],"generation":grant["pin"]["generation"],
            });
            offer_only(&mut request, &[&plan, &spare]);
            let detail = deny(&runner, &request, "account_hold").await;
            assert_eq!(detail["until_ms"], PAUSE_END, "{detail}");
            assert_eq!(detail["causes"][0]["code"], "account_paused", "{detail}");
            assert_eq!(detail["causes"][0]["values"]["delay"], 30_000, "{detail}");
            assert!(detail.get("reset_at_ms").is_none(), "{detail}");
            let row = harness
                .store()
                .account_decisions("serve", 8)
                .unwrap()
                .into_iter()
                .find(|row| row.admission_id.as_deref() == Some(id.as_str()))
                .unwrap();
            assert_eq!(row.outcome, "hold");
            let record: Value = serde_json::from_str(&row.decision_json).unwrap();
            let hold = &record["outcome"];
            assert_eq!(hold["basis"], "transient_backoff", "{record}");
            assert_eq!(hold["retry_after_s"], 30, "{record}");
            assert_eq!(hold["credential_id"], plan, "{record}");
            assert_eq!(hold["pin_id"], grant["pin"]["id"], "{record}");
            assert_eq!(
                hold["pin_generation"], grant["pin"]["generation"],
                "{record}"
            );
            assert_eq!(backoff_clock(), before);
        }
    })
    .await;
}

fn renew(run: &str, id: &str, grant: &Value) -> Value {
    let mut request = admission(PROVIDER, id, false);
    request["conversation_key"] = json!(run);
    request["mode"] = json!("renew");
    request["expected_pin"] = json!({
        "id":grant["pin"]["id"], "generation":grant["pin"]["generation"],
    });
    request
}

#[tokio::test]
async fn running_renewal_inherits_allowance_without_switching_to_a_spare() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, _) = key_fixture("apikey");
        let plan = credential("apikey", COVERED);
        let spare = credential("apikey", "fixture-plan-idle");
        relist(&harness, "fixture-renewal-plans", |rows| {
            add_covered(rows, &plan, &spare)
        });
        let runner = harness.bind(reserved(RUNNER), None).await;
        let room = (&*spare, NOW, 20, Some(RESET));
        key_readings(&harness, PROVIDER, &[(&plan, NOW, 20, Some(RESET)), room]);

        let mut ordinary_start = admission(PROVIDER, "running-ordinary", false);
        offer_only(&mut ordinary_start, &[&plan]);
        let ordinary = ask(&runner, &ordinary_start).await;
        assert_grant(&ordinary, &plan, None, false);
        observe(
            &runner,
            "running-ordinary",
            json!({"kind":"admission_started"}),
        )
        .await;
        let mut covered_start = restricted(&admission(PROVIDER, "running-covered", false));
        offer_only(&mut covered_start, &[&plan]);
        let covered = ask(&runner, &covered_start).await;
        assert_grant(&covered, &plan, Some("nothing_extra"), true);
        observe(
            &runner,
            "running-covered",
            json!({"kind":"admission_started"}),
        )
        .await;

        key_readings(
            &harness,
            PROVIDER,
            &[(&plan, NOW - 3_600_000, 100, Some(RESET)), room],
        );
        let fresh = ask(
            &runner,
            &restricted(&admission(PROVIDER, "fresh-spare", false)),
        )
        .await;
        assert_grant(&fresh, &spare, Some("nothing_extra"), true);
        let kept = ask(
            &runner,
            &renew("running-ordinary", "ordinary-renewal", &ordinary),
        )
        .await;
        assert_grant(&kept, &plan, None, false);
        assert_eq!(kept["pin"]["id"], ordinary["pin"]["id"], "{kept}");

        let request = renew("running-covered", "covered-renewal", &covered);
        let detail = deny(&runner, &request, "account_pool_exhausted").await;
        assert_eq!(detail["reset_at_ms"], RESET, "{detail}");
        assert_eq!(ask(&runner, &covered_start).await, covered);

        key_readings(&harness, PROVIDER, &[(&plan, NOW, 20, Some(RESET)), room]);
        let kept = ask(&runner, &request).await;
        assert_grant(&kept, &plan, None, true);
        assert_eq!(kept["pin"]["id"], covered["pin"]["id"], "{kept}");
        assert_eq!(
            kept["pin"]["generation"], covered["pin"]["generation"],
            "{kept}"
        );
    })
    .await;
}
