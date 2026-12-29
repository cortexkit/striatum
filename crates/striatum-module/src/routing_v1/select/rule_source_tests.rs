use super::*;

const PROVIDER: &str = "anthropic-platform";

fn pin_ref(answer: &Value) -> Value {
    json!({"id": answer["pin"]["id"], "generation": answer["pin"]["generation"]})
}

fn work(id: &str, conversation: &str, with_caller: bool) -> Value {
    let mut request = admission(PROVIDER, id, with_caller);
    request["conversation_key"] = json!(conversation);
    request
}

fn change_affinity(
    store: &striatum_store::SqliteRouteStateStore,
    admission: &str,
    change: impl Fn(&mut striatum_store::AccountAffinityRow) + Send + 'static,
) {
    let admission = admission.to_owned();
    crate::account_writer::execute(
        store,
        striatum_store::AccountCommandKind::Observe,
        move |tx| {
            let principal = format!("reserved:{RUNNER}");
            let row = tx.admission(&principal, &admission)?.unwrap();
            let mut affinity = tx
                .affinity(&principal, &row.conversation_hash, &row.provider)?
                .unwrap();
            let previous = (affinity.pin_id.clone(), affinity.pin_generation);
            change(&mut affinity);
            assert!(tx.put_affinity(&affinity, Some((&previous.0, previous.1)))?);
            Ok(())
        },
    )
    .unwrap();
}

pub(super) fn reopen(harness: &Harness) -> Arc<Harness> {
    let copy = cortexkit_test_support::ScratchDir::new("rule-source-restart");
    for file in ["store.db", "history.db"] {
        rusqlite::Connection::open(harness.store_path().with_file_name(file))
            .unwrap()
            .execute("VACUUM INTO ?1", [copy.path().join(file).to_str().unwrap()])
            .unwrap();
    }
    let config =
        serde_json::from_slice(&std::fs::read(harness.config_path_for_test()).unwrap()).unwrap();
    let restarted = Harness::from_template("rule-source-restart", &copy.path().join("store.db"));
    restarted.edit_config(|value| *value = config);
    restarted.set_credentials(harness.credentials().lock().unwrap().clone());
    restarted
}

#[tokio::test]
async fn restricted_admission_inherits_only_authenticated_pin_and_parent_rules() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        for with_caller in [false, true] {
            let (harness, shape) = key_fixture("apikey");
            let runner = harness.bind(reserved(RUNNER), None).await;
            let plan = credential("apikey", COVERED);
            key_readings(&harness, PROVIDER, &[(&plan, NOW, 20, Some(RESET))]);
            let mut first = work("source", "source", with_caller);
            first["cost"] = json!("nothing_extra");
            let pin = pin_ref(&ask(&runner, &first).await);

            let principal = format!("reserved:{RUNNER}");
            crate::account_writer::execute(
                harness.store(),
                striatum_store::AccountCommandKind::Observe,
                move |tx| tx.mark_admission_finished(&principal, "source", NOW as i64),
            )
            .unwrap();
            let harness = reopen(&harness);
            key_readings(&harness, PROVIDER, &[(&plan, NOW, 20, Some(RESET))]);
            let runner = harness.bind(reserved(RUNNER), None).await;
            let consumer = harness.bind(reserved("example-consumer"), None).await;
            let ordinary = selected(&consumer, &shape).await;

            for mode in ["admit", "renew", "reassign", "fork"] {
                let id = format!("derived-{mode}");
                let mut derived = work(
                    &id,
                    if mode == "fork" { &id } else { "source" },
                    with_caller,
                );
                if mode == "fork" {
                    derived["fork_of"] = json!({"admission_id":"source"});
                } else {
                    derived["mode"] = json!(mode);
                    derived["expected_pin"] = pin.clone();
                }
                let reply = ask(&runner, &derived).await;
                assert_grant(&reply, &plan, None, true);
                verify_fact(
                    &harness,
                    &id,
                    if mode == "fork" {
                        json!({"kind":"parent_admission", "id":"source"})
                    } else {
                        json!({"kind":"pin", "id":pin["id"]})
                    },
                );
                if mode != "admit" {
                    derived["admission_id"] = json!(format!("ordinary-{mode}"));
                    let member = if with_caller && mode != "renew" {
                        "model_decision_id"
                    } else {
                        "decision_id"
                    };
                    derived[member] = ordinary["decision_id"].clone();
                    assert_eq!(
                        deny(&runner, &derived, "invalid_request").await["field"],
                        member
                    );
                }
            }
        }
    })
    .await;
}

#[tokio::test]
async fn restricted_admission_refuses_dependent_requests_with_unmatched_pins() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        for with_caller in [false, true] {
            let (harness, shape) = key_fixture("apikey");
            let runner = harness.bind(reserved(RUNNER), None).await;
            let consumer = harness.bind(reserved("example-consumer"), None).await;
            let plan = credential("apikey", COVERED);
            let paid = credential("apikey", METERED);
            key_readings(&harness, PROVIDER, &[(&plan, NOW, 20, Some(RESET))]);
            let mut first = work("original", "original", with_caller);
            first["cost"] = json!("nothing_extra");
            let pin = pin_ref(&ask(&runner, &first).await);
            listing(
                &harness,
                PROVIDER,
                "apikey",
                "active",
                ChargeBasis::MeteredApi,
            );
            key_readings(&harness, PROVIDER, &[(&paid, NOW, 1, Some(RESET))]);
            let ordinary = selected(&consumer, &shape).await;

            let check = |expected: Value, case: &str| {
                let runner = &runner;
                let case = case.to_owned();
                async move {
                    for mode in ["admit", "renew", "reassign"] {
                        let mut request = work(&format!("{case}-{mode}"), "original", with_caller);
                        request["mode"] = json!(mode);
                        request["expected_pin"] = expected.clone();
                        deny(runner, &request, "pin_generation_conflict").await;
                        if mode != "admit" {
                            request.as_object_mut().unwrap().remove("expected_pin");
                            deny(runner, &request, "invalid_request").await;
                        }
                    }
                }
            };
            for id in [
                "pin_000000000000000000000001",
                "cost_nothing_extra:not-a-pin",
            ] {
                let expected = json!({"id":id,"generation":pin["generation"]});
                check(expected.clone(), id).await;
                let mut independent = work(id, id, with_caller);
                independent["expected_pin"] = expected;
                independent["decision_id"] = ordinary["decision_id"].clone();
                let reply = ask(&runner, &independent).await;
                assert!(
                    reply["pin"]["id"].as_str().unwrap().starts_with("pin_"),
                    "{reply}"
                );
                independent["admission_id"] = json!(format!("cost-{id}"));
                independent.as_object_mut().unwrap().remove("decision_id");
                independent["cost"] = json!("nothing_extra");
                let refusal = deny(&runner, &independent, "account_unservable").await;
                assert_eq!(refusal["reason"], "none_without_extra_cost", "{refusal}");
            }
            let generation = pin["generation"].as_u64().unwrap();
            check(
                json!({"id":pin["id"],"generation":generation+1}),
                "wrong-generation",
            )
            .await;
            change_affinity(harness.store(), "original", |row| row.pin_generation += 1);
            check(pin.clone(), "superseded").await;
            change_affinity(harness.store(), "original", |row| {
                row.expires_at = NOW as i64;
                row.lease_valid_until = None;
            });
            check(json!({"id":pin["id"],"generation":generation+1}), "expired").await;
        }
    })
    .await;
}

#[tokio::test]
async fn restricted_admission_writer_rechecks_pin_after_roster_preparation() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, _) = key_fixture("apikey");
        let runner = harness.bind(reserved(RUNNER), None).await;
        let plan = credential("apikey", COVERED);
        key_readings(&harness, PROVIDER, &[(&plan, NOW, 20, Some(RESET))]);
        let mut first = work("original", "original", false);
        first["cost"] = json!("nothing_extra");
        let old = pin_ref(&ask(&runner, &first).await);
        let mut request = work("racing-pin", "original", false);
        request["expected_pin"] = old.clone();
        let store = harness.store().clone();
        crate::account_selection::admission::after_roster_prepared("racing-pin", move || {
            change_affinity(&store, "original", |row| row.pin_generation += 1);
        });
        deny(&runner, &request, "pin_generation_conflict").await;
        assert!(harness
            .store()
            .v1_admission(&format!("reserved:{RUNNER}"), "racing-pin")
            .unwrap()
            .is_none());

        request["expected_pin"]["generation"] = json!(old["generation"].as_u64().unwrap() + 1);
        assert_grant(&ask(&runner, &request).await, &plan, None, true);

        change_affinity(harness.store(), "original", |row| {
            row.pin_id = "cost_nothing_extra:malformed".into()
        });
        request["admission_id"] = json!("renew-malformed");
        request["mode"] = json!("renew");
        request["expected_pin"]["id"] = json!("cost_nothing_extra:malformed");
        deny(&runner, &request, "account_selection_unavailable").await;
    })
    .await;
}

#[tokio::test]
async fn restricted_admission_can_narrow_an_ordinary_fork_source() {
    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let (harness, mut shape) = key_fixture("apikey");
        let runner = harness.bind(reserved(RUNNER), None).await;
        let consumer = harness.bind(reserved("example-consumer"), None).await;
        let plan = credential("apikey", COVERED);
        key_readings(&harness, PROVIDER, &[(&plan, NOW, 20, Some(RESET))]);
        shape["cost"] = json!("nothing_extra");
        let selection = selected(&consumer, &shape).await;
        let answer = ask(&runner, &work("ordinary-parent", "ordinary-parent", false)).await;
        assert_grant(&answer, &plan, None, false);

        let mut fork = work("explicit-fork", "explicit-fork", false);
        fork["fork_of"] = json!({"admission_id":"ordinary-parent"});
        fork["cost"] = json!("nothing_extra");
        assert_grant(
            &ask(&runner, &fork).await,
            &plan,
            Some("nothing_extra"),
            true,
        );
        verify_fact(&harness, "explicit-fork", json!({"kind":"cost"}));

        let mut fork = work("named-fork", "named-fork", true);
        fork["fork_of"] = json!({"admission_id":"ordinary-parent"});
        fork["model_decision_id"] = selection["decision_id"].clone();
        assert_grant(&ask(&runner, &fork).await, &plan, None, true);
        verify_fact(
            &harness,
            "named-fork",
            json!({"kind":"decision", "id":selection["decision_id"]}),
        );
    })
    .await;
}
