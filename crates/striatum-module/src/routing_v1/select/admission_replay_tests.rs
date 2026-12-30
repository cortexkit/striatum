use super::{rule_sources::reopen, *};
use rusqlite::{params, Connection};

#[path = "reassign_replay_tests.rs"]
mod reassign;

const PROVIDER: &str = "anthropic-platform";

fn db(harness: &Harness) -> Connection {
    Connection::open(harness.store_path()).unwrap()
}

fn forget_decision(harness: &Harness, decision: &Value) {
    let id = decision.as_str().unwrap();
    let sql = db(harness);
    assert_eq!(
        sql.execute("DELETE FROM routing_v1_decision WHERE decision_id=?1", [id])
            .unwrap(),
        1
    );
    assert_eq!(
        sql.execute("DELETE FROM model_route_decisions WHERE id=?1", [id])
            .unwrap(),
        1
    );
    assert!(harness.store().bound_decision(id).unwrap().is_none());
    assert!(harness.store().unbound_decision(id).unwrap().is_none());
}

fn remove(request: &Value, member: &str) -> Value {
    let mut changed = request.clone();
    changed.as_object_mut().unwrap().remove(member);
    changed
}

fn set(request: &Value, member: &str, value: impl Into<Value>) -> Value {
    let mut changed = request.clone();
    changed[member] = value.into();
    changed
}

fn durable_grants(harness: &Harness) -> Vec<String> {
    let sql = db(harness);
    [
        "SELECT json_array(principal, admission_id, request_fingerprint, decision_id, pin_id, pin_generation, state, reply_json) FROM account_admission ORDER BY principal, admission_id",
        "SELECT json_array(principal, provider, conversation_hash, pin_id, pin_generation, account_id, credential_id) FROM account_affinity ORDER BY principal, provider, conversation_hash",
        "SELECT json_array(decision_id, decision_json) FROM account_decision ORDER BY decision_id",
        "SELECT json_array(principal, admission_id, body_json, answer_json) FROM routing_v1_admission ORDER BY principal, admission_id",
    ]
    .into_iter()
    .flat_map(|query| {
        sql.prepare(query).unwrap().query_map([], |row| row.get::<_, String>(0))
            .unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap()
    })
    .collect()
}

fn close(harness: &Harness, ids: Vec<String>) {
    crate::account_writer::execute(
        harness.store(),
        striatum_store::AccountCommandKind::Observe,
        move |tx| {
            for id in &ids {
                tx.mark_admission_finished(&format!("reserved:{RUNNER}"), id, NOW as i64)?;
            }
            Ok(())
        },
    )
    .unwrap();
}

#[tokio::test]
async fn v1_orphaned_ordinary_admission_replays_but_explicit_cost_is_a_final_refusal() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, shape) = key_fixture("apikey");
        let runner = harness.bind(reserved(RUNNER), None).await;
        let consumer = harness.bind(reserved("example-consumer"), None).await;
        let plan = credential("apikey", COVERED);
        key_readings(&harness, PROVIDER, &[(&plan, NOW, 20, Some(RESET))]);

        let ordinary = set(
            &admission(PROVIDER, "fixture-orphan-ordinary", false),
            "decision_id",
            selected(&consumer, &shape).await["decision_id"].clone(),
        );
        let restricted = set(
            &admission(PROVIDER, "fixture-orphan-restricted", false),
            "cost",
            "nothing_extra",
        );
        let grant = ask(&runner, &ordinary).await;
        assert_grant(&ask(&runner, &restricted).await, &plan, Some("nothing_extra"), true);

        let ids = ["fixture-orphan-ordinary", "fixture-orphan-restricted"];
        close(&harness, ids.map(str::to_owned).to_vec());
        // Simulate older retention, which could delete the allocation before its v1 answer.
        let principal = format!("reserved:{RUNNER}");
        for id in ids {
            assert_eq!(db(&harness).execute(
                "DELETE FROM account_admission WHERE principal=?1 AND admission_id=?2 AND state='finished'",
                params![principal, id],
            ).unwrap(), 1);
            assert!(harness.store().v1_admission(&principal, id).unwrap().is_some());
        }

        let reopened = reopen(&harness);
        let runner = reopened.bind(reserved(RUNNER), None).await;
        let before = durable_grants(&reopened);
        assert_eq!(ask(&runner, &ordinary).await, grant);
        let (frame, refusal) = runner.call("route.account_for", &restricted).await;
        assert_eq!(frame, FrameType::Error, "{refusal}");
        assert_eq!(refusal["code"], "admission_conflict", "{refusal}");
        assert!(refusal["message"].as_str().unwrap().contains(ids[1]), "{refusal}");
        assert!(refusal["detail"]["retry_after_s"].is_null(), "{refusal}");
        deny(&runner, &remove(&restricted, "cost"), "admission_conflict").await;
        assert_eq!(durable_grants(&reopened), before);
    }).await;
}

struct ReplayCases {
    with_caller: bool,
    named: &'static str,
    restricted: Value,
    ordinary: Value,
    restricted_alternate: Value,
    ordinary_alternate: Value,
    restricted_gone: Value,
    ordinary_gone: Value,
    direct_restricted: Value,
    direct_ordinary: Value,
    grants: Vec<(Value, Value)>,
}

impl ReplayCases {
    async fn assert_replays(&self, runner: &Route, harness: &Harness, closed: bool) {
        let before = durable_grants(harness);
        // The writer would notice the fixture's external SQL edits on its next
        // command. Settle that reload before tracing the request's reads.
        crate::account_state::initialize(harness.store()).unwrap();
        let reads = harness
            .store()
            .trace_admission_group_reads_for_test()
            .unwrap();
        harness.store().reload_account_state_for_test().unwrap();
        for (request, first) in &self.grants {
            let mut answer = first.clone();
            if self.with_caller && closed {
                answer["admission"]["state"] = json!("finished");
            }
            reads.take();
            assert_eq!(ask(runner, request).await, answer, "{request}");
            let (ordinary, keyed) = reads.take();
            assert!(ordinary.is_empty(), "replay of {request}: {ordinary:?}");
            let plain_v1 = !self.with_caller
                && request.get("cost").is_none()
                && request.get(self.named).is_none();
            assert_eq!(
                keyed.len(),
                usize::from(closed && !plain_v1),
                "replay of {request}: {keyed:?}"
            );
            if request.get("cost").is_none() {
                assert_eq!(
                    ask(runner, &set(request, "cost", Value::Null)).await,
                    answer
                );
            }
            let Some(named) = request.get(self.named) else {
                continue;
            };
            assert_eq!(
                deny(
                    runner,
                    &set(request, "cost", "nothing_extra"),
                    "invalid_request"
                )
                .await["field"],
                "cost"
            );
            let restricted = named == &self.restricted || named == &self.restricted_gone;
            let same_rule = if restricted {
                &self.restricted_alternate
            } else {
                &self.ordinary_alternate
            };
            let different_rule = if restricted {
                &self.ordinary
            } else {
                &self.restricted
            };
            let missing_other = if restricted {
                &self.ordinary_gone
            } else {
                &self.restricted_gone
            };
            for (decision, expected) in [
                (same_rule, self.with_caller.then_some(&answer)),
                (different_rule, None),
            ] {
                let retry = set(request, self.named, decision.clone());
                if let Some(answer) = expected {
                    assert_eq!(&ask(runner, &retry).await, answer, "{retry}");
                } else {
                    deny(runner, &retry, "admission_conflict").await;
                }
            }
            let retry = set(request, self.named, missing_other.clone());
            if !self.with_caller {
                deny(runner, &retry, "admission_conflict").await;
            } else if restricted {
                deny(runner, &retry, "unknown_decision").await;
            } else {
                assert_eq!(ask(runner, &retry).await, answer);
            }
            let dropped = remove(request, self.named);
            if self.with_caller && !restricted {
                assert_eq!(ask(runner, &dropped).await, answer);
            } else {
                deny(runner, &dropped, "admission_conflict").await;
            }
        }
        deny(
            runner,
            &remove(&self.direct_restricted, "cost"),
            "admission_conflict",
        )
        .await;
        deny(
            runner,
            &set(&self.direct_restricted, "cost", Value::Null),
            "admission_conflict",
        )
        .await;
        deny(
            runner,
            &set(&self.direct_ordinary, "cost", "nothing_extra"),
            "admission_conflict",
        )
        .await;
        for request in [&self.direct_ordinary, &self.direct_restricted] {
            assert_eq!(
                deny(runner, &set(request, "cost", "invented"), "invalid_request").await["field"],
                "cost"
            );
        }
        assert_eq!(
            durable_grants(harness),
            before,
            "replays and conflicts must not allocate or modify a binding"
        );
    }
}

#[tokio::test]
async fn repeated_admissions_compare_body_and_cost_rule_before_and_after_reopen() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        for with_caller in [false, true] {
            let (harness, shape) = key_fixture("apikey");
            let runner = harness.bind(reserved(RUNNER), None).await;
            let consumer = harness.bind(reserved("example-consumer"), None).await;
            let plan = credential("apikey", COVERED);
            let paid = credential("apikey", METERED);
            let readings = |harness: &Harness, used| {
                key_readings(
                    harness,
                    PROVIDER,
                    &[
                        (&plan, NOW, used, Some(RESET)),
                        (&paid, NOW, 2, Some(RESET)),
                    ],
                );
            };
            let named = if with_caller {
                "model_decision_id"
            } else {
                "decision_id"
            };
            let body = |id| admission(PROVIDER, id, with_caller);
            let restricted_shape = set(&shape, "cost", "nothing_extra");
            readings(&harness, 10);
            let restricted = selected(&consumer, &restricted_shape).await["decision_id"].clone();
            let restricted_alternate =
                selected(&consumer, &restricted_shape).await["decision_id"].clone();
            let restricted_gone =
                selected(&consumer, &restricted_shape).await["decision_id"].clone();
            let direct_restricted = set(&body("replay-direct-restricted"), "cost", "nothing_extra");
            let mut grants = Vec::new();
            for request in [
                direct_restricted.clone(),
                set(&body("replay-named-restricted"), named, restricted.clone()),
                set(
                    &body("replay-gone-restricted"),
                    named,
                    restricted_gone.clone(),
                ),
            ] {
                let answer = ask(&runner, &request).await;
                assert_grant(&answer, &plan, request["cost"].as_str(), true);
                grants.push((request, answer));
            }
            readings(&harness, 100);
            let ordinary = selected(&consumer, &shape).await["decision_id"].clone();
            let ordinary_alternate = selected(&consumer, &shape).await["decision_id"].clone();
            let ordinary_gone = selected(&consumer, &shape).await["decision_id"].clone();
            let direct_ordinary = body("replay-direct-ordinary");
            for request in [
                direct_ordinary.clone(),
                set(&body("replay-named-ordinary"), named, ordinary.clone()),
                set(&body("replay-gone-ordinary"), named, ordinary_gone.clone()),
            ] {
                let answer = ask(&runner, &request).await;
                assert_grant(&answer, &paid, None, false);
                grants.push((request, answer));
            }
            forget_decision(&harness, &restricted_gone);
            forget_decision(&harness, &ordinary_gone);
            let cases = ReplayCases {
                with_caller,
                named,
                restricted,
                ordinary,
                restricted_alternate,
                ordinary_alternate,
                restricted_gone,
                ordinary_gone,
                direct_restricted,
                direct_ordinary,
                grants,
            };
            cases.assert_replays(&runner, &harness, false).await;
            close(
                &harness,
                cases
                    .grants
                    .iter()
                    .map(|(r, _)| r["admission_id"].as_str().unwrap().to_owned())
                    .collect(),
            );
            let reopened = reopen(&harness);
            drop(runner);
            drop(consumer);
            drop(harness);
            readings(&reopened, 100);
            let runner = reopened.bind(reserved(RUNNER), None).await;
            cases.assert_replays(&runner, &reopened, true).await;
        }
    })
    .await;
}

#[tokio::test]
async fn replay_without_named_decision_checks_verified_pin_and_parent_provenance() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, shape) = key_fixture("apikey");
        let runner = harness.bind(reserved(RUNNER), None).await;
        let consumer = harness.bind(reserved("example-consumer"), None).await;
        let plan = credential("apikey", COVERED);
        key_readings(&harness, PROVIDER, &[(&plan, NOW, 20, Some(RESET))]);
        let selected = selected(&consumer, &set(&shape, "cost", "nothing_extra")).await;
        let named = &selected["decision_id"];
        let body = |id| admission(PROVIDER, id, true);
        let parent = set(&body("replay-parent"), "cost", "nothing_extra");
        let parent_grant = ask(&runner, &parent).await;
        let expected =
            json!({"id":parent_grant["pin"]["id"],"generation":parent_grant["pin"]["generation"]});
        let pinned = set(
            &set(&body("replay-pinned"), "conversation_key", "replay-parent"),
            "expected_pin",
            expected.clone(),
        );
        let pinned_grant = ask(&runner, &pinned).await;
        assert_grant(&pinned_grant, &plan, None, true);
        assert_eq!(pinned_grant["pin"]["id"], expected["id"]);
        let unresolved = set(
            &set(
                &body("replay-unresolved-pin"),
                "model_decision_id",
                named.clone(),
            ),
            "expected_pin",
            json!({"id":"pin_unused","generation":1}),
        );
        ask(&runner, &unresolved).await;

        let fork_body = |id| {
            set(
                &body(id),
                "fork_of",
                json!({"admission_id":"replay-parent"}),
            )
        };
        let inherited_fork = fork_body("replay-parent-fact");
        let inherited_grant = ask(&runner, &inherited_fork).await;
        let named_fork = set(
            &fork_body("replay-decision-fact"),
            "model_decision_id",
            named.clone(),
        );
        let named_grant = ask(&runner, &named_fork).await;
        let dropped = remove(&named_fork, "model_decision_id");
        assert_eq!(ask(&runner, &dropped).await, named_grant);

        for reopened in [false, true] {
            let current = if reopened {
                reopen(&harness)
            } else {
                harness.clone()
            };
            let runner = current.bind(reserved(RUNNER), None).await;
            let before = durable_grants(&current);
            assert_eq!(ask(&runner, &inherited_fork).await, inherited_grant);
            assert_eq!(ask(&runner, &named_fork).await, named_grant);
            assert_eq!(ask(&runner, &pinned).await, pinned_grant);
            deny(
                &runner,
                &set(
                    &pinned,
                    "expected_pin",
                    json!({"id":expected["id"],"generation":0}),
                ),
                "admission_conflict",
            )
            .await;
            deny(
                &runner,
                &remove(&unresolved, "model_decision_id"),
                "admission_conflict",
            )
            .await;
            if reopened {
                deny(&runner, &dropped, "admission_conflict").await;
            } else {
                assert_eq!(ask(&runner, &dropped).await, named_grant);
            }
            assert_eq!(durable_grants(&current), before);
            if !reopened {
                close(&harness, vec!["replay-parent".into()]);
            }
        }
    })
    .await;
}

#[tokio::test]
async fn restricted_replay_rejects_bad_store_proof_and_known_decision_contradictions() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        for with_caller in [false, true] {
            let (harness, shape) = key_fixture("apikey");
            let runner = harness.bind(reserved(RUNNER), None).await;
            let consumer = harness.bind(reserved("example-consumer"), None).await;
            let plan = credential("apikey", COVERED);
            key_readings(&harness, PROVIDER, &[(&plan, NOW, 20, Some(RESET))]);
            let member = if with_caller { "model_decision_id" } else { "decision_id" };
            let named = selected(&consumer, &set(&shape, "cost", "nothing_extra")).await["decision_id"].clone();
            let ordinary_named = selected(&consumer, &shape).await["decision_id"].clone();
            let request = |id| set(&admission(PROVIDER, id, with_caller), member, named.clone());
            let bad_fact = request("replay-bad-fact");
            let removed_fact = request("replay-removed-fact");
            let bad_pin = request("replay-bad-pin");
            let mismatch = request("replay-contradiction");
            let reverse = set(&request("replay-reverse"), member, ordinary_named.clone());
            let bad_open_fact = request("replay-bad-open-fact");
            for body in [&bad_fact, &removed_fact, &bad_pin, &mismatch, &reverse, &bad_open_fact] {
                ask(&runner, body).await;
            }
            close(&harness, [&bad_fact, &removed_fact, &bad_pin, &mismatch, &reverse].map(|r| r["admission_id"].as_str().unwrap().to_owned()).to_vec());
            let sql = db(&harness);
            // Simulate damage to the scratch database that normal writes
            // cannot introduce through the pin's foreign key.
            sql.pragma_update(None, "foreign_keys", false).unwrap();
            sql.execute("UPDATE account_admission SET pin_id='cost_nothing_extra:malformed' WHERE admission_id='replay-bad-pin'", []).unwrap();
            sql.execute("UPDATE account_decision SET decision_json=json_set(decision_json, '$.cost_restriction', NULL) WHERE admission_id='replay-bad-open-fact'", []).unwrap();
            for proof in ["null", "[]", "{}", "{\"rule\":\"unknown\",\"source\":{\"kind\":\"cost\"}}"] {
                assert_eq!(sql.execute("UPDATE account_decision SET decision_json=json_set(decision_json, '$.cost_restriction', json(?1)) WHERE admission_id='replay-bad-fact'", [proof]).unwrap(), 1);
                deny(&runner, &bad_fact, "account_selection_unavailable").await;
            }
            assert_eq!(sql.execute("DELETE FROM account_decision WHERE admission_id='replay-bad-fact'", []).unwrap(), 1);
            assert_eq!(sql.execute("UPDATE account_decision SET decision_json=json_remove(decision_json, '$.cost_restriction') WHERE admission_id='replay-removed-fact'", []).unwrap(), 1);
            assert_eq!(sql.execute("UPDATE routing_v1_decision SET facts_json=json_remove(facts_json, '$.cost_restriction') WHERE decision_id=?1", [named.as_str().unwrap()]).unwrap(), 1);
            assert_eq!(sql.execute("UPDATE routing_v1_decision SET facts_json=json_set(facts_json, '$.cost_restriction', 'nothing_extra') WHERE decision_id=?1", [ordinary_named.as_str().unwrap()]).unwrap(), 1);
            drop(sql);

            for reopened in [false, true] {
                let current = if reopened { reopen(&harness) } else { harness.clone() };
                let runner = current.bind(reserved(RUNNER), None).await;
                let before = durable_grants(&current);
                for bad in [&bad_fact, &removed_fact, &bad_pin, &mismatch] {
                    deny(&runner, bad, "account_selection_unavailable").await;
                }
                if reopened {
                    deny(&runner, &bad_open_fact, "account_selection_unavailable").await;
                }
                deny(&runner, &reverse, if with_caller { "admission_conflict" } else { "account_selection_unavailable" }).await;
                assert_eq!(durable_grants(&current), before);
            }
        }
    }).await;
}

#[tokio::test]
async fn restricted_admission_rejects_a_keyless_binding_or_ledger() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, shape) = key_fixture("apikey");
        let runner = harness.bind(reserved(RUNNER), None).await;
        let consumer = harness.bind(reserved("example-consumer"), None).await;
        let plan = credential("apikey", COVERED);
        key_readings(&harness, PROVIDER, &[(&plan, NOW, 20, Some(RESET))]);
        let shape = set(&shape, "cost", "nothing_extra");
        let binding = selected(&consumer, &shape).await["decision_id"].clone();
        let ledger = selected(&consumer, &shape).await["decision_id"].clone();

        let sql = db(&harness);
        for (change, decision) in [
            ("UPDATE routing_v1_decision SET facts_json = json_set(facts_json, '$.login_not_required', json('true')) WHERE decision_id=?1", &binding),
            ("DELETE FROM routing_v1_decision WHERE decision_id=?1", &ledger),
            ("UPDATE model_route_decisions SET requirements_json = json_set(requirements_json, '$.login_not_required', json('true')) WHERE id=?1", &ledger),
        ] {
            assert_eq!(sql.execute(change, [decision.as_str().unwrap()]).unwrap(), 1);
        }

        let before = durable_grants(&harness);
        for (id, member, with_caller, decision) in [
            ("keyless-binding-v1", "decision_id", false, binding.clone()),
            ("keyless-binding-caller", "model_decision_id", true, binding),
            ("keyless-ledger-caller", "model_decision_id", true, ledger),
        ] {
            let request = set(&admission(PROVIDER, id, with_caller), member, decision);
            deny(&runner, &request, "account_selection_unavailable").await;
        }
        assert_eq!(durable_grants(&harness), before);
    })
    .await;
}

#[tokio::test]
async fn restricted_admission_replays_with_only_one_surviving_decision_record() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, shape) = key_fixture("apikey");
        let runner = harness.bind(reserved(RUNNER), None).await;
        let consumer = harness.bind(reserved("example-consumer"), None).await;
        let plan = credential("apikey", COVERED);
        key_readings(&harness, PROVIDER, &[(&plan, NOW, 20, Some(RESET))]);
        let shape = set(&shape, "cost", "nothing_extra");
        let sql = db(&harness);
        for (id, member, with_caller, prune) in [
            (
                "binding-only-v1",
                "decision_id",
                false,
                "DELETE FROM model_route_decisions WHERE id=?1",
            ),
            (
                "ledger-only-caller",
                "model_decision_id",
                true,
                "DELETE FROM routing_v1_decision WHERE decision_id=?1",
            ),
        ] {
            let decision = selected(&consumer, &shape).await["decision_id"].clone();
            let request = set(
                &admission(PROVIDER, id, with_caller),
                member,
                decision.clone(),
            );
            let answer = ask(&runner, &request).await;
            assert_grant(&answer, &plan, None, true);
            assert_eq!(sql.execute(prune, [decision.as_str().unwrap()]).unwrap(), 1);
            assert_eq!(ask(&runner, &request).await, answer);
        }
    })
    .await;
}

#[tokio::test]
async fn explain_rejects_a_recorded_cost_fact_that_disagrees_with_its_pin() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, shape) = key_fixture("apikey");
        let runner = harness.bind(reserved(RUNNER), None).await;
        let consumer = harness.bind(reserved("example-consumer"), None).await;
        let plan = credential("apikey", COVERED);
        key_readings(&harness, PROVIDER, &[(&plan, NOW, 20, Some(RESET))]);
        let sql = db(&harness);
        for (admission_id, restricted) in [("ordinary-explain", false), ("restricted-explain", true)] {
            let shape = if restricted { set(&shape, "cost", "nothing_extra") } else { shape.clone() };
            let decision = selected(&consumer, &shape).await["decision_id"].clone();
            let grant = ask(&runner, &set(&admission(PROVIDER, admission_id, false), "decision_id", decision.clone())).await;
            assert_eq!(grant["account"]["method"], "apikey");
            let explain = json!({"decision_id": decision});
            let (frame, reply) = consumer.call("route.explain", &explain).await;
            assert_eq!(frame, FrameType::Response, "{reply}");

            let count = if restricted {
                sql.execute(
                    "UPDATE account_decision SET decision_json =
                        json_remove(decision_json, '$.cost_restriction') WHERE admission_id=?1",
                    [admission_id],
                )
            } else {
                let fact = json!({"rule":"nothing_extra","source":{"kind":"decision","id":decision}}).to_string();
                sql.execute(
                    "UPDATE account_decision SET decision_json =
                        json_set(decision_json, '$.cost_restriction', json(?2)) WHERE admission_id=?1",
                    params![admission_id, fact],
                )
            };
            assert_eq!(count.unwrap(), 1);
            let (frame, reply) = consumer.call("route.explain", &explain).await;
            assert_eq!(frame, FrameType::Error, "{reply}");
            assert_eq!(reply["code"], "store_error", "{reply}");
        }
    })
    .await;
}

#[tokio::test]
async fn v1_orphan_replay_does_not_borrow_proof_from_a_different_principal() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, shape) = key_fixture("apikey");
        let runner = harness.bind(reserved(RUNNER), None).await;
        let consumer = harness.bind(reserved("example-consumer"), None).await;
        let plan = credential("apikey", COVERED);
        key_readings(&harness, PROVIDER, &[(&plan, NOW, 20, Some(RESET))]);
        let named = selected(&consumer, &set(&shape, "cost", "nothing_extra")).await["decision_id"].clone();
        let restricted = set(&admission(PROVIDER, "replay-orphan-restricted", false), "decision_id", named.clone());
        let ordinary = admission(PROVIDER, "replay-orphan-ordinary", false);
        assert_grant(&ask(&runner, &restricted).await, &plan, None, true);
        let plain_reply = ask(&runner, &ordinary).await;
        close(&harness, vec!["replay-orphan-restricted".into(), "replay-orphan-ordinary".into()]);
        forget_decision(&harness, &named);
        let sql = db(&harness);
        for request in [&restricted, &ordinary] {
            assert_eq!(sql.execute("UPDATE account_admission SET principal='reserved:other-example-runner' WHERE principal=?1 AND admission_id=?2", params![format!("reserved:{RUNNER}"), request["admission_id"].as_str().unwrap()]).unwrap(), 1);
        }
        drop(sql);
        for current in [harness.clone(), reopen(&harness)] {
            let runner = current.bind(reserved(RUNNER), None).await;
            let before = durable_grants(&current);
            deny(&runner, &restricted, "admission_conflict").await;
            deny(&runner, &remove(&restricted, "decision_id"), "admission_conflict").await;
            assert_eq!(ask(&runner, &ordinary).await, plain_reply);
            assert_eq!(durable_grants(&current), before);
        }
        db(&harness).execute(
            "UPDATE routing_v1_admission SET answer_json='{}' WHERE principal=?1 AND admission_id=?2",
            params![format!("reserved:{RUNNER}"), ordinary["admission_id"].as_str().unwrap()],
        ).unwrap();
        let current = reopen(&harness);
        let runner = current.bind(reserved(RUNNER), None).await;
        let before = durable_grants(&current);
        deny(&runner, &ordinary, "account_selection_unavailable").await;
        assert_eq!(durable_grants(&current), before);
    }).await;
}
