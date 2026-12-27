//! A provider refuses one model on a login for a limit of the account, while
//! the login's reading still shows room. Nobody gets that login until its next
//! test, so an automatic choice takes another model meanwhile, as it does
//! behind a used-up quota window.

use striatum_core::route_state_store::FactSource;
use striatum_core::RouteStateStore;

use super::*;

/// Longer than a named model waits by itself, and than a quota recheck.
const LONG: u64 = 3_000_000;
const SHORT: u64 = 600_000;
/// A second login of the plan's own account.
const TWIN: Login = ("oauth:twin", "oauth-account", "oauth");

/// Does the same work as `MODEL`.
const NEXT: &str = "hf:zz-org/Example-2";

/// [`world`] with both models able to do the job. Its catalog has a price only
/// for the last model, which therefore is the first choice.
async fn two_models(logins: &[Login]) -> World {
    let world = world(&[NEXT, MODEL], logins).await;
    let store = world.harness.store();
    let facts = store.get_facts().unwrap();
    let find = |id: &str| facts.iter().find(|fact| fact.model_id == id).unwrap();
    for id in [MODEL, NEXT] {
        let mut fact = find(id).clone();
        fact.scores.elo = find(MODEL).scores.elo;
        store.upsert_fact(&fact, FactSource::Override).unwrap();
    }
    world
}

fn job() -> Value {
    json!({"consumer":"mason", "requirements":{"iq":30}})
}

fn route(answer: &Value) -> &Value {
    &answer["route"]["model"]
}

fn offered(mut body: Value, login: Login) -> Value {
    body["candidates"] = json!({"view_digest":"example-vault",
        "accounts":[{"account_id":login.1, "credential_id":login.0}]});
    body
}

fn block_kinds(world: &World) -> Vec<String> {
    let rows = world.harness.store().fence_rechecks().unwrap();
    rows.into_iter().map(|row| row.kind).collect()
}

impl World {
    /// A later clock, with the runner's list of models read again.
    fn wait(&self, ms: u64) -> crate::InjectedClock {
        let clock = crate::InjectedClock::set(NOW + ms);
        self.harness.publish_runner_serves(
            RUNNER,
            &json!({"generation":"later", "entries":[
                {"provider":PROVIDER, "models":[MODEL, NEXT]}]}),
        );
        clock
    }

    /// The provider refuses `MODEL` on `login` until `wait` from now.
    async fn out_of_credit(&self, login: Login, wait: u64) {
        let id = format!("spent-{}", login.0);
        result(self.admit(&offered(request(MODEL, &id), login)).await);
        self.start(&id).await;
        let report = json!({"event_id":format!("{id}-limit"), "admission_id":id,
            "kind":"account_limit_exhausted", "limit_window":"credit",
            "retry_at_ms":crate::now_ms() + wait});
        assert_eq!(self.observe(report).await["bound"], true);
        assert_eq!(block_kinds(self).last().unwrap(), "non_quota_route");
    }

    async fn choose(&self) -> (FrameType, Value) {
        self.owner.call("route.select", &job()).await
    }

    async fn preview(&self) -> Value {
        let ask = json!({"consumer":"mason", "iqs":[30]});
        result(self.operator.call("route.what_if", &ask).await)["results"][0].clone()
    }
}

#[tokio::test]
async fn an_automatic_choice_takes_another_model_until_the_test_is_due() {
    let _clock = crate::InjectedClock::set(NOW);
    let world = two_models(&[PLAN]).await;
    let mut chat = job();
    chat["affinity"] = json!("example-chat");
    let started = result(world.owner.call("route.select", &chat).await);
    assert_eq!(route(&started), MODEL);

    world.out_of_credit(PLAN, LONG).await;
    assert_eq!(route(&result(world.choose().await)), NEXT);
    assert_eq!(world.automatic().await, key(NEXT));
    // As behind a used-up window, the chat's next choice leaves the model too.
    let next = result(world.owner.call("route.select", &chat).await);
    assert_eq!(route(&next), NEXT);

    let _due = world.wait(LONG);
    assert_eq!(world.automatic().await, key(MODEL));
}

#[tokio::test]
async fn without_another_model_the_refusal_names_the_test_and_credit() {
    let _clock = crate::InjectedClock::set(NOW);
    let world = world(&[MODEL], &[PLAN]).await;
    world.out_of_credit(PLAN, LONG).await;
    let expected = json!({"reason":"accounts_blocked", "limit_window":"credit",
        "reset_at_ms":NOW + LONG});
    let refusal = refused(world.choose().await);
    assert_eq!(refusal["code"], "no_route", "{refusal}");
    let refusal = crate::causes::common::tests::paired(
        "credit-recheck",
        refusal,
        json!([{"code":"credit_exhausted","group":"limit","values":{"provider":{"id":PROVIDER}}}]),
        false,
    );
    assert_eq!(refusal["detail"], expected, "{refusal}");
    let preview = world.preview().await;
    assert_eq!(preview["pick"], Value::Null, "{preview}");
    assert_eq!(preview["refusal"]["detail"], expected, "{preview}");
    // The admission names the same moment and the same limit.
    let admission = refused(world.admit(&request(MODEL, "next")).await);
    assert_eq!(admission["detail"]["reset_at_ms"], NOW + LONG);
    assert_eq!(admission["detail"]["limit_window"], "credit");
    assert_eq!(
        admission["detail"]["causes"],
        json!([{"code":"credit_exhausted","group":"limit","values":{"provider":{"id":PROVIDER}}}])
    );
}

/// Two requests when the test is due: one gets the model and the login, the
/// other one gets another model, or a time when there is none.
#[tokio::test]
async fn one_of_two_requests_tests_the_login_when_it_is_due() {
    for another_model in [true, false] {
        let _clock = crate::InjectedClock::set(NOW);
        let world = if another_model {
            two_models(&[PLAN]).await
        } else {
            world(&[MODEL], &[PLAN]).await
        };
        world.out_of_credit(PLAN, LONG).await;
        let _due = world.wait(LONG);
        let (first, second) = tokio::join!(world.choose(), world.choose());
        let tests = |reply: &(FrameType, Value)| {
            reply.0 == FrameType::Response && route(&reply.1["result"]) == MODEL
        };
        assert!(tests(&first) != tests(&second), "{first:?} {second:?}");
        let (test, other) = if tests(&first) {
            (first, second)
        } else {
            (second, first)
        };
        if another_model {
            assert_eq!(route(&result(other)), NEXT);
        } else {
            let refusal = refused(other);
            assert_eq!(refusal["detail"]["reason"], "accounts_blocked");
            let at = refusal["detail"]["reset_at_ms"].as_u64().unwrap();
            assert!(at > NOW + LONG, "{refusal}");
        }

        // While the test is out, no later request gets the model.
        let later = world.choose().await;
        if another_model {
            assert_eq!(route(&result(later)), NEXT);
        } else {
            assert_eq!(refused(later)["detail"]["limit_window"], "credit");
        }

        // The login stays with the request that was chosen for the test.
        refused(world.admit(&request(MODEL, "stranger")).await);
        let mut owner = request(MODEL, "test");
        owner["decision_id"] = result(test)["decision_id"].clone();
        let admitted = result(world.admit(&owner).await);
        assert_eq!(admitted["account"]["credential_id"], PLAN.0);
        world.start("test").await;
        let served = json!({"event_id":"served", "kind":"attempt", "admission_id":"test",
            "run_id":"run-test", "served_account_id":PLAN.1, "credential_id":PLAN.0,
            "attempt_outcome":{"status":"served"}});
        world.observe(served).await;
        assert_eq!(block_kinds(&world), Vec::<String>::new());
        assert_eq!(world.automatic().await, key(MODEL));
    }
}

#[tokio::test]
async fn a_login_that_is_not_blocked_keeps_its_model() {
    for free in [TWIN, SPARE] {
        let _clock = crate::InjectedClock::set(NOW);
        let world = two_models(&[PLAN, free]).await;
        world.out_of_credit(PLAN, LONG).await;
        assert_eq!(world.automatic().await, key(MODEL), "{free:?}");
        let chosen = result(world.choose().await);
        assert_eq!(route(&chosen), MODEL, "{free:?}");
        let mut body = request(MODEL, "next");
        body["decision_id"] = chosen["decision_id"].clone();
        let admitted = result(world.admit(&body).await);
        assert_eq!(admitted["account"]["credential_id"], free.0, "{admitted}");

        // Once all of them are blocked, the first test counts.
        world.out_of_credit(free, SHORT).await;
        assert_eq!(world.automatic().await, key(NEXT), "{free:?}");
        world.harness.edit_config(|config| {
            config["models"][key(NEXT)] = json!({"pin_only":true});
        });
        let refusal = refused(world.choose().await);
        assert_eq!(refusal["detail"]["reset_at_ms"], NOW + SHORT, "{refusal}");
        assert_eq!(refusal["detail"]["limit_window"], "credit", "{refusal}");
    }
}

/// The blocked login still has free quota, but nobody can wait for it: the
/// admission goes on with the other account's bought credit.
#[tokio::test]
async fn another_account_goes_on_with_its_bought_credit() {
    let _clock = crate::InjectedClock::set(NOW);
    let world = world(&[MODEL], &[PLAN, SPARE]).await;
    world.out_of_credit(PLAN, LONG).await;
    world.harness.edit_config(|config| {
        config["providers"][PROVIDER]["accounts"] = json!({"paid_credits":true});
    });
    {
        let mut state = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
        let readings = state.readings.readings.values_mut();
        let spare = readings
            .filter(|reading| reading.entry["account"] == SPARE.1)
            .last()
            .unwrap();
        spare.entry["usage"]["primary"]["usedPercent"] = json!(100.0);
        spare.entry["spend"] = json!([{"id":"credits", "label":"Credits", "funding":"purchased",
            "basis":"reported", "remaining":{"minor":100, "exponent":0, "unit":"credit"}}]);
    }
    let chosen = result(world.choose().await);
    let mut body = request(MODEL, "next");
    body["decision_id"] = chosen["decision_id"].clone();
    let admitted = result(world.admit(&body).await);
    assert_eq!(admitted["account"]["credential_id"], SPARE.0, "{admitted}");
    assert_eq!(admitted["reason"]["code"], "paid_credits", "{admitted}");
}

/// A model that the request names waits for a short block and refuses a long
/// one, whichever limit closes it.
#[tokio::test]
async fn a_named_model_behaves_alike_behind_credit_and_behind_a_used_up_window() {
    for wait in [SHORT, LONG] {
        for window in ["credit", "five_hour"] {
            let _clock = crate::InjectedClock::set(NOW);
            let world = two_models(&[PLAN]).await;
            if window == "credit" {
                world.out_of_credit(PLAN, wait).await;
            } else {
                result(world.admit(&request(MODEL, "first")).await);
                world.start("first").await;
                let report = json!({"event_id":"limit", "admission_id":"first",
                    "kind":"account_limit_exhausted", "limit_window":window,
                    "resets_at_ms":NOW + wait, "resets_at_source":"body"});
                world.observe(report).await;
            }
            let named = world.select(MODEL).await;
            let mut body = pin("mason", MODEL);
            body["pin_fallback"] = json!("route");
            let fallback = world.owner.call("route.select", &body).await;
            if wait == SHORT {
                assert_eq!(route(&result(named)), MODEL, "{window}");
                assert_eq!(result(fallback)["pin_outcome"], "pinned", "{window}");
                continue;
            }
            let refusal = refused(named);
            assert_eq!(refusal["code"], "pin_unavailable", "{window}: {refusal}");
            assert_eq!(refusal["detail"]["reason"], "quota_exhausted", "{window}");
            assert_eq!(refusal["detail"]["limit_window"], window, "{refusal}");
            if window == "credit" {
                assert_eq!(
                    refusal["detail"]["causes"],
                    json!([{"code":"credit_exhausted","group":"limit","values":{"provider":{"id":PROVIDER}}}])
                );
                // Quota is looked at again after 15 minutes, credit when the
                // block's test is due.
                assert_eq!(refusal["detail"]["reset_at_ms"], NOW + LONG, "{refusal}");
                let moved = result(fallback);
                assert_eq!(route(&moved), NEXT, "{moved}");
                assert_eq!(moved["pin_outcome"], "fell_back", "{moved}");
                assert_eq!(moved["detail"]["pin_reason"], "quota_exhausted", "{moved}");
            } else {
                // The window closes the login for the other model as well.
                assert_eq!(
                    refusal["detail"]["causes"],
                    json!([{"code":"quota_exhausted","group":"limit","values":{"provider":{"id":PROVIDER},"when":NOW+LONG}}])
                );
                assert_eq!(refused(fallback)["code"], "no_route");
            }
        }
    }
}

/// Every report that leaves this block keeps the automatic choice away from
/// the login that the admission refuses.
#[tokio::test]
async fn every_report_that_leaves_this_block_moves_the_choice() {
    for writer in [
        "window with room",
        "failed with a reset",
        "typed limit",
        "quota attempt",
        "throttled attempt",
        "older outcome",
        "older cooldown",
    ] {
        let _clock = crate::InjectedClock::set(NOW);
        let mut world = two_models(&[PLAN]).await;
        if writer.starts_with("older") {
            world.harness.edit_config(|config| {
                config["consumers"]["mason"]["owner"] = json!("prefrontal");
            });
            world.owner = world.harness.bind(reserved("prefrontal"), None).await;
        }
        let decision = result(world.select(MODEL).await)["decision_id"].clone();
        let mut body = request(MODEL, "first");
        body["decision_id"] = decision.clone();
        result(world.admit(&body).await);
        world.start("first").await;
        let report = |extra: Value| {
            let mut body = json!({"decision_id":decision, "outcome":"failed",
                "credential_id":PLAN.0});
            body.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            ("route.report", body)
        };
        let (method, body) = match writer {
            "window with room" => {
                // Usage Limits joins the reading with the login.
                let mut logins = world
                    .harness
                    .credentials()
                    .lock()
                    .unwrap()
                    .listed_credentials()
                    .to_vec();
                logins[0].refresh_adapter = Some("test-source".into());
                let listing = ScopedCredentialListing {
                    view: "example-vault".into(),
                    credentials: logins,
                    grant_tuples: vec![cortexkit_claustrum_client::ListedGrant {
                        selector_kind: "category".into(),
                        selector: "llm-provider".into(),
                        operation: "list".into(),
                    }],
                    ..Default::default()
                };
                let mut quota = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
                quota.catalog_providers.insert(PROVIDER.into());
                crate::account_quota::apply_roster_listing(&mut quota, &listing, NOW as i64);
                (
                    "route.account_observe",
                    json!({"event_id":"limit", "admission_id":"first",
                        "kind":"account_limit_exhausted", "limit_window":"five_hour",
                        "resets_at_ms":NOW + LONG, "resets_at_source":"body"}),
                )
            }
            "failed with a reset" => report(json!({"reset_at_ms":NOW + LONG})),
            "typed limit" => report(json!({"runner_code":"account_limit_exhausted"})),
            "quota attempt" => report(json!({"attempt_outcome":{"status":"quota"}})),
            "throttled attempt" => report(json!({"attempt_outcome":{"status":"throttled",
                "retry_after_ms":30_000}})),
            "older outcome" => (
                "route.set_decision_outcome",
                json!({"decisionID":decision, "outcome":"error", "providerOutcome":{
                    "accountRef":PLAN.1, "credentialId":PLAN.0,
                    "providerCode":"account_limit_exhausted", "limitWindow":"credit"}}),
            ),
            _ => (
                "route.record_cooldown",
                json!({"routeKey":key(MODEL), "capacityKey":key(MODEL), "credentialId":PLAN.0,
                    "wallClass":"billing"}),
            ),
        };
        let caller = if method == "route.account_observe" {
            &world.runner
        } else {
            &world.owner
        };
        let reply = caller.call(method, &body).await;
        assert_eq!(reply.0, FrameType::Response, "{writer}: {}", reply.1);
        assert_eq!(block_kinds(&world), ["non_quota_route"], "{writer}");
        refused(world.admit(&request(MODEL, "next")).await);
        assert_eq!(route(&result(world.choose().await)), NEXT, "{writer}");
        assert_eq!(world.automatic().await, key(NEXT), "{writer}");
    }
}

async fn legacy_report_world(logins: &[Login]) -> World {
    let mut world = world(&[MODEL], logins).await;
    world.harness.edit_config(|config| {
        config["consumers"]["mason"]["owner"] = json!("prefrontal");
    });
    world.owner = world.harness.bind(reserved("prefrontal"), None).await;
    world
}

fn write_route_wall(world: &World, route_key: &str, capacity_key: &str, at: i64) {
    world
        .harness
        .store()
        .update_route_state(
            route_key,
            capacity_key,
            &striatum_core::RouteStateUpdate {
                observed_at_ms: Some(at),
                cooldown_until: Some((at + SHORT as i64) as f64),
                ..Default::default()
            },
        )
        .unwrap();
}

fn legacy_completion(decision: &str, credential: &str) -> Value {
    json!({"decisionID":decision, "outcome":"completed", "providerOutcome":{
        "accountRef":PLAN.1, "credentialId":credential
    }})
}

async fn legacy_route_decision(world: &World) -> (String, i64) {
    let selected = result(world.select(MODEL).await);
    let decision = selected["decision_id"].as_str().unwrap();
    let store = world.harness.store();
    let frozen = store.decision_provider_identity(decision).unwrap().unwrap();
    assert_eq!(frozen.credential_id.as_deref(), Some(PLAN.0));
    let at = store
        .get_decision_by_id(decision)
        .unwrap()
        .unwrap()
        .created_at as i64;
    (decision.to_owned(), at)
}

fn legacy_route_origin(
    world: &World,
    model: &str,
    variant: Option<&str>,
) -> Option<striatum_store::FenceRecheck> {
    let origin_key = json!([PROVIDER, model, variant]).to_string();
    world
        .harness
        .store()
        .fence_rechecks()
        .unwrap()
        .into_iter()
        .find(|row| row.kind == "route" && row.origin_key == origin_key)
}

async fn report_legacy_completion(world: &World, decision: &str, credential: &str) {
    let reply = world
        .owner
        .call(
            "route.set_decision_outcome",
            &legacy_completion(decision, credential),
        )
        .await;
    assert_eq!(result(reply)["ok"], true);
}

fn legacy_audit(world: &World, decision: &str) -> (Option<String>, Option<i64>, Option<String>) {
    world
        .harness
        .store()
        .with_reader_for_test(|conn| {
            conn.query_row(
                "SELECT outcome,outcome_at,outcome_error FROM model_route_decisions WHERE id=?1",
                [decision],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
        })
        .unwrap()
}

#[tokio::test]
async fn older_completion_heals_older_evidence_for_the_frozen_route() {
    let _clock = crate::InjectedClock::set(NOW);
    let world = legacy_report_world(&[PLAN]).await;
    let (decision, at) = legacy_route_decision(&world).await;
    let _report_clock = crate::InjectedClock::set((at + 2) as u64);
    let route_key = key(MODEL);
    write_route_wall(&world, &route_key, &route_key, at - 1);
    let (sibling_model, sibling_variant) = MODEL.split_once('/').unwrap();
    write_route_wall(&world, &route_key, &key(sibling_model), at - 1);
    let selected_wall = || legacy_route_origin(&world, MODEL, None);
    let sibling_wall = || legacy_route_origin(&world, sibling_model, Some(sibling_variant));
    let selected_before = selected_wall().unwrap();
    let sibling_before = sibling_wall().unwrap();

    let refused = refused(
        world
            .runner
            .call(
                "route.set_decision_outcome",
                &legacy_completion(&decision, PLAN.0),
            )
            .await,
    );
    assert_eq!(refused["code"], "not_permitted");
    assert_eq!(selected_wall(), Some(selected_before));

    report_legacy_completion(&world, &decision, PLAN.0).await;
    assert!(
        selected_wall().is_none(),
        "matching completion left the exact typed route wall"
    );
    assert_eq!(sibling_wall(), Some(sibling_before));
}

#[tokio::test]
async fn older_completion_uses_the_matching_admissions_clock() {
    let _clock = crate::InjectedClock::set(NOW);
    let world = legacy_report_world(&[PLAN]).await;
    let (decision, _) = legacy_route_decision(&world).await;
    let store = world.harness.store();
    // The store stamps the ledger with its own clock, not the injected clock
    // that the account dispatcher uses to stamp the admission.
    store
        .with_writer_for_test(|conn| {
            conn.execute(
                "UPDATE model_route_decisions SET created_at=?1 WHERE id=?2",
                rusqlite::params![NOW as i64, decision],
            )
        })
        .unwrap();
    let _admission_clock = crate::InjectedClock::set(NOW + 2);
    let mut body = request(MODEL, "served");
    body["decision_id"] = json!(decision);
    result(world.admit(&body).await);
    let admission = world.admission("served");
    assert_eq!(admission.credential_id, PLAN.0);
    assert_eq!(admission.committed_at, NOW as i64 + 2);

    let route_key = key(MODEL);
    write_route_wall(&world, &route_key, &route_key, NOW as i64 + 1);
    assert!(legacy_route_origin(&world, MODEL, None).is_some());
    report_legacy_completion(&world, &decision, PLAN.0).await;
    assert!(legacy_route_origin(&world, MODEL, None).is_none());
}

#[tokio::test]
async fn older_completion_keeps_newer_evidence_and_cannot_heal_a_credential_mismatch() {
    let _clock = crate::InjectedClock::set(NOW);
    let world = legacy_report_world(&[PLAN]).await;
    let (decision, at) = legacy_route_decision(&world).await;
    let (fresh_decision, fresh_at) = legacy_route_decision(&world).await;
    assert_ne!(decision, fresh_decision);
    let report_at = at.max(fresh_at) + 2;
    let _report_clock = crate::InjectedClock::set(report_at as u64);
    let route_key = key(MODEL);
    let wall = || legacy_route_origin(&world, MODEL, None);
    write_route_wall(&world, &route_key, &route_key, at - 1);
    let before = wall().unwrap();
    report_legacy_completion(&world, &decision, SPARE.0).await;
    assert_eq!(wall(), Some(before));
    assert_eq!(
        legacy_audit(&world, &decision),
        (Some("completed".into()), Some(report_at), None)
    );

    write_route_wall(&world, &route_key, &route_key, fresh_at + 1);
    let newer = wall().unwrap();
    assert_eq!(newer.evidence_at, fresh_at + 1);
    report_legacy_completion(&world, &fresh_decision, PLAN.0).await;
    assert_eq!(wall(), Some(newer));
}

#[tokio::test]
async fn older_completion_does_not_override_active_or_stale_route_probes() {
    for (stale, concurrent) in [(false, false), (true, false), (true, true)] {
        let _clock = crate::InjectedClock::set(NOW);
        let world = legacy_report_world(&[PLAN]).await;
        let (decision, at) = legacy_route_decision(&world).await;
        let store = world.harness.store();
        let route_key = key(MODEL);
        let wall = || legacy_route_origin(&world, MODEL, None);
        write_route_wall(&world, &route_key, &route_key, at - 2);
        let original = wall().unwrap();
        let claim_at = original.due_at();
        let owner: &str = if stale { &decision } else { "another-probe" };
        let owners = || {
            store
                .account_read(|tx| tx.probe_authorization_owners())
                .unwrap()
        };
        store
            .account_transaction(|tx| {
                assert!(tx.grant_fence_rechecks(&[original], claim_at, Some(owner))?);
                Ok(())
            })
            .unwrap();
        assert_eq!(wall().unwrap().claim_owner.as_deref(), Some(owner));
        if stale {
            // Replace the evidence the decision was authorized to test, but
            // still leave it older than the decision's ordinary recovery bound.
            write_route_wall(&world, &route_key, &route_key, at - 1);
            let replacement = wall().unwrap();
            assert_eq!(replacement.evidence_at, at - 1);
            assert!(replacement.claim_owner.is_none());
        }
        assert_eq!(owners(), [owner]);
        let before = wall().unwrap();
        let _report_clock = crate::InjectedClock::set((claim_at + 1) as u64);
        // Retiring the stale proof must not turn a replay into ordinary
        // evidence that this route was served.
        let (deliveries, expected_owners) = if stale {
            (2, &[][..])
        } else {
            (1, std::slice::from_ref(&owner))
        };
        let assert_preserved = |delivery: &str| {
            assert_eq!(
                owners(),
                expected_owners,
                "stale probe: {stale}, delivery {delivery}"
            );
            assert_eq!(
                wall().as_ref(),
                Some(&before),
                "stale probe: {stale}, delivery {delivery}"
            );
        };
        if concurrent {
            let other = world.harness.bind(reserved("prefrontal"), None).await;
            let body = legacy_completion(&decision, PLAN.0);
            let (first, second) = tokio::join!(
                world.owner.call("route.set_decision_outcome", &body),
                other.call("route.set_decision_outcome", &body),
            );
            assert_eq!(result(first)["ok"], true);
            assert_eq!(result(second)["ok"], true);
            assert_preserved("concurrent pair");
        } else {
            for delivery in 1..=deliveries {
                report_legacy_completion(&world, &decision, PLAN.0).await;
                assert_preserved(&delivery.to_string());
            }
        }
    }
}

#[tokio::test]
async fn older_completion_rolls_back_its_audit_when_route_recovery_fails() {
    let _clock = crate::InjectedClock::set(NOW);
    let world = legacy_report_world(&[PLAN]).await;
    let (decision, at) = legacy_route_decision(&world).await;
    let report_at = at + 2;
    let _report_clock = crate::InjectedClock::set(report_at as u64);
    let route_key = key(MODEL);
    write_route_wall(&world, &route_key, &route_key, at - 1);
    let wall = || legacy_route_origin(&world, MODEL, None);
    let before = wall().unwrap();
    let store = world.harness.store();
    // Fail the route write only if it can see the real audit fields inside
    // the same transaction. An audit written after recovery cannot trip this.
    store
        .with_writer_for_test(|conn| {
            conn.execute_batch(&format!(
                "CREATE TRIGGER reject_verified_recovery AFTER UPDATE OF source_present ON block
                 WHEN OLD.kind='route' AND OLD.source_present=1 AND NEW.source_present=0
                 AND EXISTS (SELECT 1 FROM model_route_decisions
                     WHERE selected_provider_id=OLD.provider AND selected_model_id=OLD.model
                     AND outcome='completed' AND outcome_at={report_at}
                     AND outcome_error='verified completion note')
                 BEGIN SELECT RAISE(ABORT, 'fixture recovery write rejected'); END;"
            ))
        })
        .unwrap();
    let mut body = legacy_completion(&decision, PLAN.0);
    body["lastError"] = json!("verified completion note");
    let failed = refused(world.owner.call("route.set_decision_outcome", &body).await);
    assert_eq!(failed["code"], "internal_error");
    assert_eq!(legacy_audit(&world, &decision), (None, None, None));
    assert_eq!(wall(), Some(before));

    store
        .with_writer_for_test(|conn| conn.execute_batch("DROP TRIGGER reject_verified_recovery"))
        .unwrap();
    assert_eq!(
        result(world.owner.call("route.set_decision_outcome", &body).await)["ok"],
        true
    );
    assert_eq!(
        legacy_audit(&world, &decision),
        (
            Some("completed".into()),
            Some(report_at),
            Some("verified completion note".into())
        )
    );
    assert!(wall().is_none());
}

#[tokio::test]
async fn older_refusal_reports_keep_recording_credential_evidence_after_a_terminal_outcome() {
    let _clock = crate::InjectedClock::set(NOW);
    let world = legacy_report_world(&[PLAN, TWIN]).await;
    let selected = result(world.select(MODEL).await);
    let decision = selected["decision_id"].as_str().unwrap();
    let store = world.harness.store();
    assert!(store
        .decision_provider_identity(decision)
        .unwrap()
        .and_then(|identity| identity.credential_id)
        .is_none());
    let terminal = json!({"decisionID":decision, "outcome":"cancelled"});
    assert_eq!(
        result(
            world
                .owner
                .call("route.set_decision_outcome", &terminal)
                .await
        )["ok"],
        true
    );
    assert_eq!(
        legacy_audit(&world, decision).0.as_deref(),
        Some("cancelled")
    );

    for (offset, login, retry) in [(1, PLAN, 30), (2, TWIN, 60), (3, PLAN, 90)] {
        let report_at = NOW + offset;
        let _report_clock = crate::InjectedClock::set(report_at);
        let note = format!("credit refusal {offset}");
        let body = json!({"decisionID":decision,"outcome":"interrupted","lastError":note,
            "retryAfterSecs":retry,"providerOutcome":{"accountRef":login.1,
            "credentialId":login.0,"providerCode":"account_limit_exhausted","limitWindow":"credit"}});
        assert_eq!(
            result(world.owner.call("route.set_decision_outcome", &body).await)["ok"],
            true
        );
        let fence = store
            .non_quota_account_route_fences(report_at as i64)
            .unwrap()
            .into_iter()
            .find(|fence| fence.credential_id == login.0 && fence.model == MODEL)
            .unwrap();
        assert_eq!(fence.until_ms, report_at as i64 + retry * 1_000);
        assert_eq!(
            legacy_audit(&world, decision),
            (
                Some("interrupted".into()),
                Some(report_at as i64),
                Some(note)
            )
        );
    }
    assert_eq!(
        store
            .non_quota_account_route_fences(NOW as i64 + 3)
            .unwrap()
            .len(),
        2
    );
}

pub(super) mod panel {
    use cortexkit_role_routing_conformance::fixture;

    use super::super::super::conformance_tests::{install_catalog, install_panel_families};
    use super::*;

    /// A panel of two seats, and the routes of its three models, the best one
    /// first.
    pub(in super::super) fn of_two_seats(
        name: &str,
        ids: [&str; 3],
    ) -> (std::sync::Arc<Harness>, Vec<String>) {
        let harness = Harness::new(name);
        let mut catalog = fixture::catalog();
        let original = catalog
            .models
            .iter()
            .find(|model| model.provider == fixture::SUBSCRIPTION_PROVIDER)
            .unwrap()
            .clone();
        catalog.models = ["claude", "gpt", "gemini"]
            .iter()
            .enumerate()
            .map(|(rank, family)| {
                let mut model = original.clone();
                model.model = ids[rank].into();
                model.family = Some((*family).into());
                model.iq = 90 - rank as u8;
                model
            })
            .collect();
        catalog.accounts.truncate(1);
        let routes: Vec<_> = catalog
            .models
            .iter()
            .map(|model| model.route_key())
            .collect();
        for runner in &mut catalog.runners {
            runner.route_keys = routes.clone();
        }
        install_catalog(&harness, &catalog);
        install_panel_families(&harness, &catalog);
        harness.edit_config(|config| {
            config["panels"]["audit"] = json!({"top_k":2, "by":"iq", "extra":0, "floor":0});
            config["consumers"][fixture::SUMMARY] = json!({"owner":"prefrontal"});
        });
        (harness, routes)
    }

    /// A panel seat and its preview take the next model.
    #[tokio::test]
    async fn a_seat_goes_to_the_next_model() {
        let _clock = crate::InjectedClock::set(NOW);
        let (harness, routes) = of_two_seats(
            "reported-limit-panel",
            ["example/panel-0", "example/panel-1", "example/panel-2"],
        );
        let owner = harness.bind(reserved("prefrontal"), None).await;
        let operator = harness.bind(json!({"kind":"direct"}), None).await;
        let runner = harness.bind(reserved(fixture::RUNNER_ONE), None).await;
        let ask = json!({"class":"audit", "consumer":fixture::SUMMARY, "seed":"fixed"});
        let preview =
            json!({"consumer":fixture::SUMMARY, "panel":{"class":"audit", "seed":"fixed"}});
        let mut found = Vec::new();
        for blocked in [false, true] {
            if blocked {
                let body = json!({"provider":fixture::SUBSCRIPTION_PROVIDER,
                    "model":"example/panel-0", "conversation_key":"seat", "admission_id":"seat"});
                result(runner.call("route.account_for", &body).await);
                let report = json!({"event_id":"limit", "admission_id":"seat",
                    "kind":"account_limit_exhausted", "limit_window":"credit",
                    "retry_at_ms":NOW + LONG});
                result(runner.call("route.account_observe", &report).await);
            }
            let panel = result(owner.call("route.select_panel", &ask).await);
            let seats: Vec<Value> = panel["seats"]
                .as_array()
                .unwrap()
                .iter()
                .map(|seat| route(&seat["answer"]).clone())
                .collect();
            let shown = result(operator.call("route.what_if", &preview).await);
            let shown: Vec<Value> = shown["panels"][0]["seats"]
                .as_array()
                .unwrap()
                .iter()
                .map(|seat| seat["route"].clone())
                .collect();
            found.push((seats, shown));
        }
        assert_eq!(found[0].0, ["example/panel-0", "example/panel-1"]);
        assert_eq!(found[1].0, ["example/panel-1", "example/panel-2"]);
        assert_eq!(found[0].1, routes[..2]);
        assert_eq!(found[1].1, routes[1..]);
    }
}
