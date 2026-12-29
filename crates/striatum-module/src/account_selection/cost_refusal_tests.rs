use super::*;

fn metered(index: usize) -> ListedCredential {
    ListedCredential {
        id: format!("apikey:fixture:metered-{index}"),
        credential_type: "apikey".into(),
        auth_method: Some("apikey".into()),
        ..subscription(index)
    }
}

fn fixture_with_fallback() -> Fixture {
    let mut fixture = Fixture::new(0);
    let path = fixture._scratch.path().join("with-metered-fallback.jsonc");
    crate::test_config::write(
        &path,
        r#"{"providers":{"fixture-provider":{"subscription":true,"accounts":{"metered_fallback":true}}}}"#,
    )
    .unwrap();
    fixture.config = live_config(&path);
    fixture
}

fn preview(fixture: &Fixture) -> admission::PreflightRefusal {
    let mut ctx = fixture.context(NOW);
    ctx.flags.enabled = true;
    admission::preflight_without_extra_cost(&ctx, &fixture.fact, false, None)
        .err()
        .expect("cost-restricted selection should refuse")
}

fn restricted_with(admission_id: &str, extra: Value) -> AccountForParams {
    let mut request = json!({
        "provider": PROVIDER, "model": MODEL, "caller": {"runner": "fixture-runner"},
        "admission_id": admission_id, "conversation_key": admission_id
    });
    request
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    let mut params = admission::parse_account_for(&request).unwrap();
    params.cost_restriction = Some(admission::cost::CostFact::explicit(
        cortexkit_role_routing::cost::Cost::NothingExtra,
    ));
    params
}

fn offered(logins: &[(usize, ListedCredential)]) -> Value {
    let accounts: Vec<_> = logins
        .iter()
        .map(|(index, login)| json!({"account_id": account(*index), "credential_id": login.id}))
        .collect();
    json!({"candidates":{"view_digest":"runner-view", "accounts":accounts}})
}

fn refusal_detail(reply: OpReply, expected: &str) -> Value {
    match reply {
        OpReply::Error {
            code,
            detail: Some(detail),
            ..
        } if code == expected => detail,
        other => panic!("expected {expected}, got {other:?}"),
    }
}

#[test]
fn cost_refusal_when_only_the_metered_fallback_is_offered() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = fixture_with_fallback();
    fixture.listing.view = "covered-blocked-with-metered-fallback".into();
    fixture.listing.credentials = vec![subscription(1), metered(2)];
    fixture.publish_listing();
    fixture.set_reading(2, |entry| *entry = Value::Null);

    let mut params = restricted_with("ordinary", offered(&[(2, metered(2))]));
    params.cost_restriction = None;
    assert!(matches!(grant(&fixture, params), OpReply::Result(_)));

    let refusal = refusal_detail(
        grant(
            &fixture,
            restricted_with("restricted", offered(&[(2, metered(2))])),
        ),
        "account_unservable",
    );
    assert_eq!(refusal["reason"], "none_without_extra_cost");
    assert!(refusal["reset_at_ms"].is_null());
}

#[test]
fn cost_refusal_time_is_the_first_complete_covered_reset() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = fixture_with_fallback();
    fixture.listing.view = "two-covered-one-metered".into();
    fixture.listing.credentials = vec![subscription(1), subscription(2), metered(3)];
    fixture.publish_listing();
    let (t1, t2, t3) = (RESET, RESET + 10_000, RESET + 20_000);
    fixture.set_reading(1, |entry| {
        entry["usage"]["primary"] =
            json!({"windowMinutes":300,"usedPercent":100,"resetsAt":rfc3339(t1)});
        entry["usage"]["secondary"] = weekly(t3, 100);
    });
    fixture.set_reading(2, |entry| entry["usage"]["secondary"] = weekly(t2, 100));
    fixture.set_reading(3, |entry| {
        entry["credentialRef"] = json!(metered(3).id);
        entry["usage"]["secondary"] = weekly(NOW + 1_000, 100);
    });

    let preflight = preview(&fixture);
    assert_eq!(preflight.code, "quota_exhausted");
    assert_eq!(preflight.reset_at_ms, Some(t2));
    let all = refusal_detail(
        grant(&fixture, restricted_params("all")),
        "account_pool_exhausted",
    );
    assert_eq!(all["reset_at_ms"], t2);

    let only_a = || offered(&[(1, subscription(1))]);
    let a = refusal_detail(
        grant(&fixture, restricted_with("only-a", only_a())),
        "account_pool_exhausted",
    );
    assert_eq!(a["reset_at_ms"], t3);

    fixture.set_reading(1, |entry| {
        entry["usage"]["primary"]
            .as_object_mut()
            .unwrap()
            .remove("resetsAt");
    });
    let unknown = refusal_detail(
        grant(&fixture, restricted_with("unknown-a", only_a())),
        "account_unservable",
    );
    assert_eq!(unknown["reason"], "none_without_extra_cost");
    assert!(unknown["reset_at_ms"].is_null());
}

#[test]
fn covered_return_waits_for_the_last_allowance_or_reserve_block_on_each_login() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = Fixture::new(0);
    let path = fixture._scratch.path().join("with-weekly-reserve.jsonc");
    crate::test_config::write(
        &path,
        r#"{"providers":{"fixture-provider":{"subscription":true,"accounts":{"weekly_reserve_percent":10}}}}"#,
    ).unwrap();
    fixture.config = live_config(&path);
    let first = subscription(1);
    fixture.listing.view = "covered-allowance-and-reserve".into();
    fixture.listing.credentials = vec![first.clone(), subscription(2)];
    fixture.publish_listing();
    let (full_reset, other_reset, reserve_reset) = (RESET, RESET + 10_000, RESET + 20_000);
    fixture.set_reading(1, |entry| {
        entry["usage"]["primary"] =
            json!({"windowMinutes":300,"usedPercent":100,"resetsAt":rfc3339(full_reset)});
        entry["usage"]["secondary"] = weekly(reserve_reset, 95);
    });
    fixture.set_reading(2, |entry| {
        entry["usage"]["secondary"] = weekly(other_reset, 95)
    });

    assert_eq!(preview(&fixture).reset_at_ms, Some(other_reset));
    let only_first = || offered(&[(1, first.clone())]);
    let detail = refusal_detail(
        grant(
            &fixture,
            restricted_with("first-with-reserve", only_first()),
        ),
        "account_pool_exhausted",
    );
    assert_eq!(detail["reset_at_ms"], reserve_reset, "{detail}");

    fixture.set_reading(1, |entry| {
        entry["usage"]["secondary"]
            .as_object_mut()
            .unwrap()
            .remove("resetsAt");
    });
    let detail = refusal_detail(
        grant(
            &fixture,
            restricted_with("first-with-untimed-reserve", only_first()),
        ),
        "account_unservable",
    );
    assert_eq!(detail["reason"], "none_without_extra_cost", "{detail}");
    assert!(detail.get("reset_at_ms").is_none(), "{detail}");
}

#[test]
fn restricted_preflight_marks_only_an_otherwise_usable_covered_backoff_as_returning_soon() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = fixture_with_fallback();
    let plan = subscription(1);
    let paid = metered(2);
    fixture.listing.view = "covered-pause-with-metered-fallback".into();
    fixture.listing.credentials = vec![plan.clone(), paid.clone()];
    fixture.publish_listing();
    fixture.set_reading(1, |entry| entry["usage"]["secondary"] = weekly(RESET, 20));
    fixture.set_reading(2, |entry| *entry = Value::Null);
    let pause = |credential_id| striatum_store::AccountRouteFence {
        provider: PROVIDER.into(),
        credential_id,
        model: MODEL.into(),
        decision_id: String::new(),
        until_ms: NOW + 30_000,
        recorded_at: NOW,
    };
    fixture
        .store
        .record_transient_account_route_fence(&pause(plan.id))
        .unwrap();
    let paused = preview(&fixture);
    assert!(paused.returns_soon);
    assert_eq!(paused.reset_at_ms, None);
    assert_eq!(paused.transient_retry_at_ms, Some(NOW + 30_000));

    fixture.set_reading(1, |entry| entry["usage"]["secondary"] = weekly(RESET, 100));
    let exhausted = preview(&fixture);
    assert!(!exhausted.returns_soon);

    fixture.listing.view = "only-metered-pause".into();
    fixture.listing.credentials = vec![paid.clone()];
    fixture.publish_listing();
    fixture
        .store
        .record_transient_account_route_fence(&pause(paid.id))
        .unwrap();
    assert!(!preview(&fixture).returns_soon);
}

#[test]
fn cost_refusal_does_not_hide_the_covered_login_that_needs_sign_in() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = Fixture::new(0);
    fixture.listing.view = "signed-out-with-fallback".into();
    let mut signed_out = subscription(1);
    signed_out.state = "needs_reauth".into();
    fixture.listing.credentials = vec![signed_out, metered(2)];
    fixture.publish_listing();
    fixture.set_reading(2, |entry| *entry = Value::Null);

    let refusal = preview(&fixture);
    assert_eq!(refusal.code, "auth_required");
    assert_eq!(refusal.reset_at_ms, None);
    assert_eq!(
        grant(&fixture, restricted_params("signed-out")).code(),
        Some("auth_required")
    );

    fixture.listing.view = "conditioned-with-fallback".into();
    let conditioned = &mut fixture.listing.credentials[0];
    conditioned.state = "active".into();
    conditioned.condition = Some(cortexkit_claustrum_client::ListedCredentialCondition {
        reason: "needs_reauth".into(),
        since_ms: NOW as _,
    });
    fixture.publish_listing();
    let refusal = preview(&fixture);
    assert_eq!(refusal.code, "auth_required");
    assert_eq!(refusal.reset_at_ms, None);
    let reply = grant(&fixture, restricted_params("conditioned"));
    assert_eq!(reply.code(), Some("auth_required"), "{reply:?}");
}

#[test]
fn cost_refusal_for_unknown_allowance_has_no_quota_retry_hint() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = Fixture::new(0);
    fixture.listing.view = "unknown-allowance".into();
    fixture.listing.credentials = vec![subscription(1)];
    fixture.publish_listing();
    fixture.set_reading(1, |entry| {
        entry["fetchedAt"] = json!(rfc3339(NOW - 60 * 60_000));
        entry["usage"]["secondary"] = weekly(RESET, 20);
    });

    let refusal = preview(&fixture);
    assert_eq!(refusal.code, "quota_exhausted");
    assert_eq!(refusal.reset_at_ms, None);
    let detail = refusal_detail(
        grant(&fixture, restricted_params("unknown-allowance")),
        "account_unservable",
    );
    assert_eq!(detail["reason"], "none_without_extra_cost");
    assert!(detail["retry_after_s"].is_null());
    assert!(detail["reset_at_ms"].is_null());
}

#[test]
fn cost_refusal_for_a_fork_stays_on_the_metered_parent() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = Fixture::new(0);
    fixture.listing.view = "metered-parent".into();
    fixture.listing.credentials = vec![metered(2)];
    fixture.publish_listing();
    fixture.set_reading(2, |entry| *entry = Value::Null);
    let mut parent = restricted_params("parent");
    parent.cost_restriction = None;
    let OpReply::Result(result) = grant(&fixture, parent) else {
        panic!("the ordinary parent must have a grant to fork");
    };
    assert_eq!(result["account"]["credential_id"], metered(2).id);

    fixture.listing.view = "metered-parent-and-free-alternate".into();
    fixture.listing.credentials.push(subscription(1));
    fixture.publish_listing();
    fixture.set_reading(1, |entry| entry["usage"]["secondary"] = weekly(RESET, 20));
    assert!(matches!(
        grant(&fixture, restricted_with("free", json!({}))),
        OpReply::Result(_)
    ));

    let child = restricted_with("child", json!({"fork_of":{"admission_id":"parent"}}));
    let refusal = refusal_detail(grant(&fixture, child), "account_unservable");
    assert_eq!(refusal["reason"], "none_without_extra_cost");
    assert!(refusal["reset_at_ms"].is_null());
}

#[test]
fn cost_refusal_saved_reset_for_a_fork_asks_about_the_exact_parent_login() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    for shared_account in [false, true] {
        for restricted in [false, true] {
            let mut fixture = Fixture::new(0);
            let parent = subscription(1);
            let mut sibling = subscription(2);
            if shared_account {
                sibling.account_id.clone_from(&parent.account_id);
            }
            fixture.listing.view = "parent-before-fork".into();
            fixture.listing.credentials = vec![parent.clone()];
            fixture.publish_listing();
            fixture.set_reading(1, |entry| entry["usage"]["secondary"] = weekly(RESET, 20));
            let mut open = restricted_params("parent");
            open.cost_restriction = None;
            assert!(matches!(grant(&fixture, open), OpReply::Result(_)));

            fixture.listing.view = "parent-with-sibling".into();
            fixture.listing.credentials.push(sibling.clone());
            fixture.publish_listing();
            let parent_reset = RESET + 20_000;
            fixture.set_reading(1, |entry| {
                entry["usage"]["secondary"] = weekly(parent_reset, 100);
                entry["savedResets"] = json!({"availableCount": 1});
            });
            fixture.set_reading(2, |entry| {
                entry["usage"]["secondary"] = weekly(RESET, 100);
                entry["savedResets"] = json!({"availableCount": 1});
            });
            // Use the codex quota source so saved-reset automation can run.
            for index in [1, 2] {
                let id = account(index);
                let mut quota = fixture.accounts.lock().unwrap();
                let mut reading = quota
                    .readings
                    .readings
                    .remove(&("fixture-usage".into(), id.clone()))
                    .unwrap();
                reading.provider = "codex".into();
                reading.entry["provider"] = json!("codex");
                quota
                    .readings
                    .readings
                    .insert(("codex".into(), id), reading);
            }
            if shared_account {
                let mut quota = fixture.accounts.lock().unwrap();
                let mut reading = quota
                    .readings
                    .readings
                    .remove(&("codex".into(), account(2)))
                    .unwrap();
                reading.provider = "fixture-usage".into();
                reading.account_id = account(1);
                reading.entry["provider"] = json!("fixture-usage");
                reading.entry["account"] = json!(account(1));
                reading.entry["fetchedAt"] = json!(rfc3339(NOW - 1));
                reading.received_at_ms = NOW - 1;
                quota
                    .readings
                    .readings
                    .insert(("fixture-usage".into(), account(1)), reading);
            }
            fixture.wall(1, PoolKey::general(GeneralWindow::SevenDay));
            let resets = fixture.accounts.lock().unwrap().saved_resets.clone();
            resets.observe_usage(&json!({"savedResetUse":{"codex":"when_work_stops"}}));
            let mut questions = resets.asker().unwrap();

            let mut child = restricted_with("child", json!({"fork_of":{"admission_id":"parent"}}));
            if !restricted {
                child.cost_restriction = None;
            }
            // Exercise both ways the writer shares the resolved parent login
            // with a saved-reset retry: with or without a call record.
            if shared_account {
                child.call = Some(crate::account_selection::call_log::AccountCall::legacy(
                    &json!({}),
                    "fixture-runner",
                    None,
                    None,
                    &child.decision,
                ));
            } else {
                child.fork_reset_login = Some(Default::default());
            }
            let reply = grant(&fixture, child.clone());
            if restricted {
                assert_eq!(
                    refusal_detail(reply, "account_pool_exhausted")["reset_at_ms"],
                    parent_reset
                );
            } else {
                assert_eq!(reply.code(), Some("account_hold"), "{reply:?}");
            }
            let ctx = fixture.context(NOW);
            let classes = ctx.classes.as_ref().unwrap();
            assert_eq!(
                classes.account_id(&parent) == classes.account_id(&sibling),
                shared_account
            );
            let next = crate::account_selection::saved_reset::after_refusal(child, &ctx);
            assert!(matches!(
                next,
                crate::account_selection::saved_reset::Next::Wait(_)
            ));
            let mut sent = questions.try_recv().unwrap().question.credential_refs;
            let mut expected = if restricted {
                vec![parent.id]
            } else {
                vec![parent.id, sibling.id]
            };
            sent.sort_unstable();
            expected.sort_unstable();
            assert_eq!(sent, expected);
        }
    }
}
