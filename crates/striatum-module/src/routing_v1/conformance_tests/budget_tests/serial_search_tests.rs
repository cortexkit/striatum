use super::*;
use striatum_store::{writer_entry_trace, KeySearchEntry, KeySearchLoad, KeySearchOutcome};

mod final_question_tests;
mod finished_retry_tests;
mod first_step_search_tests;
pub(in crate::routing_v1) mod linked_admission_tests;
mod pending_repeat_tests;
mod price_recheck_tests;
mod reader_pairs_tests;
mod retry_tests;
mod search_race_tests;

const A: &str = "credential-1";
const B: &str = "credential-2";
const ID: &str = "serial-search-run";
const WAIT: &str = "spend-check-wait/v1";
const EXHAUSTED: &str = "spend-keys-exhausted/v1";

impl KitSubject {
    pub(in crate::routing_v1) fn enable_ordinary_key_search(&self) {
        let harness = self.harness();
        // Production restores the writer snapshot at startup, before a search
        // can be repeated. The fixture otherwise initializes it lazily.
        crate::account_state::initialize(harness.store()).unwrap();
        harness.credentials().lock().unwrap().spending_key_search = true;
    }
}

async fn computer(one: bool, enabled: bool) -> (KitSubject, Route) {
    let (subject, runner) = setup(true, one).await;
    configure_search(&subject, enabled);
    (subject, runner)
}

fn configure_search(subject: &KitSubject, enabled: bool) {
    let harness = subject.harness();
    harness.edit_config(|config| {
        config["providers"][fixture::SUBSCRIPTION_PROVIDER]["accounts"] =
            json!({"strategy":"ordered", "order":["account-1","account-2"]});
    });
    let shared = harness.credentials();
    let mut credentials = shared.lock().unwrap();
    let mut rows = credentials.listed_credentials().to_vec();
    for row in &mut rows {
        row.charge_basis = cortexkit_claustrum_client::ChargeBasis::MeteredApi;
    }
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "search-fixture".into(),
            credentials: rows,
            ..Default::default()
        },
        crate::now_ms(),
    );
    drop(credentials);
    if enabled {
        subject.enable_ordinary_key_search();
    }
}

fn own_limit(key: &str) -> Value {
    json!({"decision":"refuse", "limit":{
        "scope":"sign_in", "id":key, "period":"day", "limit_nanos":100,
        "spent_nanos":100, "resets_at_ms":crate::now_ms() + 60_000
    }})
}

fn record(harness: &Harness, id: &str) -> Option<KeySearchEntry> {
    let key = (format!("reserved:{}", fixture::RUNNER_ONE), id.to_owned());
    let live = crate::account_state::published_spending_records(harness.store()).unwrap();
    let reloaded = harness
        .store()
        .account_read(|tx| tx.load_spending_records())
        .unwrap();
    assert_eq!(live.key_search(&key), reloaded.key_search(&key));
    match live.key_search(&key) {
        Some(KeySearchLoad::OutstandingOrClosed(entry)) => Some(entry.clone()),
        None => None,
        other => panic!("unreadable search: {other:?}"),
    }
}

fn verify_question(params: &Value, id: &str, credential: &str) {
    assert_eq!(params["request_id"], id);
    assert_eq!(params["credential_id"], credential);
    assert_eq!(params["strict_placement"], true);
    assert_eq!(params["card"], "never");
}

fn search_writes(trace: &writer_entry_trace::Trace) -> usize {
    trace
        .entries()
        .iter()
        .filter(|entry| entry.name == "account_command::write_key_search")
        .count()
}

pub(super) async fn wait_for_calls(owner: &Provider, count: usize) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while owner.calls.lock().unwrap().len() < count {
            owner.received.notified().await;
        }
    })
    .await
    .expect("the expected spending question was not sent");
}

#[tokio::test]
async fn allow_first_never_creates_a_search_record() {
    for caller_bearing in [false, true] {
        allow_first(caller_bearing).await;
    }
}

async fn allow_first(caller_bearing: bool) {
    let trace = writer_entry_trace::Trace::default();
    let _trace = trace.install();
    let (subject, runner) = computer(false, true).await;
    let harness = subject.harness();
    let witness = harness.clone();
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![Reply::Apply(Box::new(move |call| {
            verify_question(&call["params"], ID, A);
            assert!(record(&witness, ID).is_none());
            Reply::Now(allow())
        }))],
    )
    .await;
    let (ty, answer) = runner
        .call(
            "route.account_for",
            &on_account_surface(request(ID), caller_bearing),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["account"]["credential_id"], A);
    assert_eq!(owner.calls.lock().unwrap().len(), 1);
    assert!(record(&harness, ID).is_none());
    assert_eq!(search_writes(&trace), 0);
}

/// Drives the queued account handler so writer coverage includes the committed
/// search record and the grant that consumes it.
pub(in crate::routing_v1) async fn writer_witness() {
    write_searched_grant(false).await;
}

async fn write_searched_grant(caller_bearing: bool) {
    let trace = writer_entry_trace::current().unwrap_or_default();
    let _trace = trace.install();
    let before_writes = search_writes(&trace);
    let (subject, runner) = computer(false, true).await;
    let harness = subject.harness();
    let witness = harness.clone();
    let before = harness.clone();
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![
            Reply::Now(json!({"decision":"allow"})),
            Reply::Apply(Box::new(move |call| {
                verify_question(&call["params"], ID, A);
                assert!(record(&before, ID).is_none());
                Reply::Now(own_limit(A))
            })),
            Reply::Apply(Box::new(move |call| {
                verify_question(&call["params"], ID, B);
                let entry =
                    record(&witness, ID).expect("B's question was not committed before its send");
                assert_eq!(
                    entry
                        .record
                        .own_limits
                        .keys()
                        .map(String::as_str)
                        .collect::<Vec<_>>(),
                    [A]
                );
                assert_eq!(
                    serde_json::to_value(&entry.record.outstanding.body).unwrap(),
                    call["params"]
                );
                Reply::Now(allow())
            })),
        ],
    )
    .await;
    let (ty, first) = runner
        .call(
            "route.account_for",
            &on_account_surface(request("search-conversation"), caller_bearing),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{first}");
    assert_eq!(first["result"]["account"]["credential_id"], A);
    let mut next = on_account_surface(request(ID), caller_bearing);
    next["conversation_key"] = json!("search-conversation");
    let (ty, answer) = runner.call("route.account_for", &next).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["account"]["credential_id"], B);
    assert_ne!(
        first["result"]["pin"], answer["result"]["pin"],
        "the new admission moves the conversation pin"
    );
    assert_eq!(owner.calls.lock().unwrap().len(), 3);
    assert!(record(&harness, ID).is_none());
    assert_eq!(search_writes(&trace) - before_writes, 1);
}

#[tokio::test]
async fn own_limit_searches_and_moves_an_existing_conversation_pin() {
    for caller_bearing in [false, true] {
        write_searched_grant(caller_bearing).await;
    }
}

#[tokio::test]
async fn caller_bearing_search_moves_the_pin_and_replays_the_grant() {
    let (subject, runner) = computer(false, true).await;
    let harness = subject.harness();
    let witness = harness.clone();
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![
            Reply::Now(json!({"decision":"allow"})),
            Reply::Now(own_limit(B)),
            Reply::Apply(Box::new(move |call| {
                verify_question(&call["params"], ID, A);
                let entry = record(&witness, ID).expect("alternate question was not saved");
                assert!(entry.record.own_limits.contains_key(B));
                assert_eq!(entry.record.outstanding.body.credential_id, A);
                assert_eq!(
                    entry.record.outstanding.body.decision_id.as_deref(),
                    call["params"]["decision_id"].as_str()
                );
                Reply::Now(allow())
            })),
            Reply::Now(json!({"decision":"allow"})),
        ],
    )
    .await;

    let order = |first, second| {
        harness.replace_settings(|config| {
            config["providers"][fixture::SUBSCRIPTION_PROVIDER]["accounts"] =
                json!({"strategy":"ordered", "order":[first, second]});
        });
    };
    order("account-2", "account-1");
    let initial = caller_bearing_tests::caller_bearing("runner-conversation");
    let (ty, first) = runner.call("route.account_for", &initial).await;
    assert_eq!(ty, FrameType::Response, "{first}");
    assert_eq!(first["result"]["account"]["credential_id"], B);

    order("account-1", "account-2");
    let mut next = caller_bearing_tests::caller_bearing(ID);
    next["conversation_key"] = initial["conversation_key"].clone();
    let (ty, grant) = runner.call("route.account_for", &next).await;
    assert_eq!(ty, FrameType::Response, "{grant}");
    let _: cortexkit_role_routing::account::AccountForAnswer =
        serde_json::from_value(grant["result"].clone()).unwrap();
    assert_eq!(grant["result"]["account"]["credential_id"], A);
    assert_eq!(grant["result"]["budget_hold"]["hold_id"], HOLD);
    assert_ne!(first["result"]["pin"]["id"], grant["result"]["pin"]["id"]);
    let principal = format!("reserved:{}", fixture::RUNNER_ONE);
    assert!(harness
        .store()
        .v1_admission(&principal, ID)
        .unwrap()
        .is_none());
    assert!(harness
        .store()
        .account_read(|tx| tx.admission(&principal, ID))
        .unwrap()
        .is_some());
    assert_eq!(
        runner.call("route.account_for", &next).await,
        (ty, grant.clone())
    );
    let mut changed = next;
    changed["conversation_key"] = json!("different-runner-conversation");
    let (ty, conflict) = runner.call("route.account_for", &changed).await;
    assert_eq!(ty, FrameType::Error, "{conflict}");
    assert_eq!(conflict["code"], "admission_conflict", "{conflict}");
    assert!(record(&harness, ID).is_none());

    // Prefer account-2 again, so ordinary ordering cannot explain the
    // later turn staying on the replacement.
    order("account-2", "account-1");
    let later_id = "runner-later-turn";
    let mut later = caller_bearing_tests::caller_bearing(later_id);
    later["conversation_key"] = initial["conversation_key"].clone();
    let (ty, answer) = runner.call("route.account_for", &later).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["account"]["credential_id"], A);
    assert!(record(&harness, later_id).is_none());
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 4, "{calls:?}");
    verify_question(&calls[1]["params"], ID, B);
    assert_eq!(
        calls[2]["params"]["decision_id"],
        grant["result"]["reason"]["decision_id"]
    );
    verify_question(&calls[3]["params"], later_id, A);
}

#[tokio::test]
async fn ordinary_placements_keep_their_question_form() {
    for caller_bearing in [false, true] {
        ordinary_placement_forms(caller_bearing).await;
    }
}

async fn ordinary_placement_forms(caller_bearing: bool) {
    for (one, enabled, pinned, older, card) in [
        (false, false, false, false, false),
        (true, true, false, false, false),
        (false, true, true, false, false),
        (false, true, false, true, false),
        (false, true, false, true, true),
    ] {
        let (subject, runner) = computer(one, enabled).await;
        let harness = subject.harness();
        let modules = if older {
            running_owner()
        } else {
            strict_owner()
        };
        let owner = Provider::register(&harness, modules, vec![Some(own_limit(A))]).await;
        let mut params = on_account_surface(request(ID), caller_bearing);
        if card {
            params["card"] = json!("never");
        }
        if pinned {
            params["requested_account"] = json!({"credential_id":A});
        }
        let (ty, answer) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{params}: {answer}");
        assert_eq!(answer["code"], "spend_limit_reached", "{params}: {answer}");
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "{calls:?}");
        assert!(calls[0]["params"].get("strict_placement").is_none());
        assert_eq!(
            calls[0]["params"].get("card").and_then(Value::as_str),
            card.then_some("never")
        );
        assert!(record(&harness, ID).is_none());
    }
}

#[tokio::test]
async fn a_pinned_own_limit_proves_exhaustion_without_searching() {
    for caller_bearing in [false, true] {
        pinned_own_limit(caller_bearing).await;
    }
}

async fn pinned_own_limit(caller_bearing: bool) {
    let (subject, _) = computer(false, true).await;
    let harness = subject.harness();
    let runner = bind_reader(&harness, fixture::RUNNER_ONE, &[EXHAUSTED]).await;
    let owner = Provider::register(&harness, strict_owner(), vec![Some(own_limit(A))]).await;
    let mut params = on_account_surface(request(ID), caller_bearing);
    params["requested_account"] = json!({"credential_id":A});
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "spend_limit_reached", "{answer}");
    assert_eq!(answer["detail"]["keys_exhausted"], true, "{answer}");
    assert_eq!(owner.calls.lock().unwrap().len(), 1);
    assert!(record(&harness, ID).is_none());
}

#[tokio::test]
async fn mismatch_never_searches_and_only_a_final_reader_gets_a_final_refusal() {
    for caller_bearing in [false, true] {
        mismatched_placement(caller_bearing).await;
    }
}

async fn mismatched_placement(caller_bearing: bool) {
    for final_reader in [false, true] {
        let (subject, runner) = computer(false, true).await;
        let harness = subject.harness();
        let runner = if final_reader {
            strict_runner(&subject).await
        } else {
            runner
        };
        let owner = Provider::register(
            &harness,
            strict_owner(),
            vec![Some(json!({"decision":"placement_mismatch"}))],
        )
        .await;
        let (ty, answer) = runner
            .call(
                "route.account_for",
                &on_account_surface(request(ID), caller_bearing),
            )
            .await;
        assert_eq!(ty, FrameType::Error, "{answer}");
        if final_reader {
            assert_eq!(answer["code"], "account_unservable", "{answer}");
            assert_eq!(
                answer["detail"]["reason"], "spending_placement_changed",
                "{answer}"
            );
        } else {
            assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
            assert_eq!(
                answer["detail"]["cause"], "runner_update_needed",
                "{answer}"
            );
        }
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        verify_question(&calls[0]["params"], ID, A);
        assert!(record(&harness, ID).is_none());
    }
}

#[tokio::test]
async fn an_unreadable_alternate_never_uses_the_first_refusal_or_grants() {
    for caller_bearing in [false, true] {
        unreadable_alternate(caller_bearing).await;
    }
}

async fn unreadable_alternate(caller_bearing: bool) {
    for (capabilities, expected, missing) in [
        (&[][..], "account_selection_unavailable", false),
        (&[WAIT][..], "account_selection_unavailable", false),
        (
            &[WAIT, FINAL_ON_RESUME][..],
            "spend_check_unavailable",
            false,
        ),
        (&[][..], "account_selection_unavailable", true),
        (
            &[WAIT, FINAL_ON_RESUME][..],
            "spend_check_unavailable",
            true,
        ),
    ] {
        let (subject, _) = computer(false, true).await;
        let harness = subject.harness();
        let runner = bind_reader(&harness, fixture::RUNNER_ONE, capabilities).await;
        let owner = Provider::script(
            &harness,
            strict_owner(),
            vec![
                Reply::Now(own_limit(A)),
                if missing {
                    Reply::Never
                } else {
                    Reply::Now(json!({"decision":"refuse", "limit":{}}))
                },
                Reply::Now(allow()),
            ],
        )
        .await;
        let params = on_account_surface(request(ID), caller_bearing);
        let (ty, answer) = {
            let _deadline = missing.then(RealVerdictDeadline::keep);
            runner.call("route.account_for", &params).await
        };
        assert_eq!(ty, FrameType::Error, "{answer}");
        assert_eq!(answer["code"], expected, "{answer}");
        assert!(answer["detail"].get("limit").is_none());
        assert!(answer["detail"].get("keys_exhausted").is_none());
        no_admission(&subject, ID);
        assert_eq!(
            record(&harness, ID)
                .unwrap()
                .record
                .outstanding
                .body
                .credential_id,
            B
        );
        let (ty, answer) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        let calls = owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[1], calls[2], "repeat the exact outstanding question");
    }
}

#[tokio::test]
async fn stored_wait_names_and_repeats_only_the_outstanding_alternate() {
    for caller_bearing in [false, true] {
        check_stored_wait(caller_bearing).await;
    }
}

async fn check_stored_wait(caller_bearing: bool) {
    let (subject, _) = computer(false, true).await;
    let harness = subject.harness();
    let runner = first_wait_tests::opted_in(&subject).await;
    let owner = Provider::script_tracking_bindings(
        &harness,
        wait_answer_tests::capable(),
        vec![
            Reply::Now(own_limit(A)),
            Reply::Now(first_wait_tests::wait(json!(450))),
            Reply::Now(allow()),
        ],
    )
    .await;
    let mut params = on_account_surface(request(ID), caller_bearing);
    let choice =
        first_wait_tests::choice(runner.call("route.account_for", &params).await, Some(450));
    let waiting = record(&harness, ID).unwrap();
    assert_eq!(waiting.record.outstanding.body.credential_id, B);
    assert!(!waiting.record.outstanding.carried_choice);
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "spend_check_unavailable");
    params["choice"] = choice;
    let (ty, answer) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert!(record(&harness, ID).is_none());
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[1], calls[2]);
}

#[tokio::test]
async fn ineligible_allow_closes_before_returning_and_repeats_only_the_return() {
    for caller_bearing in [false, true] {
        closes_on_live_change(false, caller_bearing).await;
    }
}

#[tokio::test]
async fn a_costlier_live_alternate_also_closes_without_granting() {
    for caller_bearing in [false, true] {
        closes_on_live_change(true, caller_bearing).await;
    }
}

async fn closes_on_live_change(price_rise: bool, caller_bearing: bool) {
    let (subject, runner) = computer(false, true).await;
    let harness = subject.harness();
    if price_rise {
        pricing_tests::set_rates(
            &subject,
            [Some(1.0); 2],
            &[("rate.input", 1.0), ("rate.output", 1.0)],
        );
    }
    let (ready, waiting) = tokio::sync::oneshot::channel();
    let witness = harness.clone();
    let mut resumed = allow();
    resumed["hold_id"] = json!("fixture-resumed-search-hold");
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![
            Reply::Now(own_limit(A)),
            Reply::Wait(waiting),
            Reply::Apply(Box::new(move |call| {
                assert_eq!(call["method"], "budget.release");
                assert_eq!(call["params"]["hold_id"], HOLD);
                assert_eq!(
                    record(&witness, ID).unwrap().record.outcome,
                    KeySearchOutcome::AccountSelectionUnavailable {
                        excluded_hold_id: Some(HOLD.into())
                    }
                );
                Reply::Now(json!({"released":false}))
            })),
            Reply::Now(json!({"released":true})),
            Reply::Now(resumed),
        ],
    )
    .await;
    let params = on_account_surface(request(ID), caller_bearing);
    let ((ty, answer), ()) = tokio::join!(runner.call("route.account_for", &params), async {
        wait_for_calls(&owner, 2).await;
        if price_rise {
            pricing_tests::set_rates(
                &subject,
                [Some(9.0); 2],
                &[("rate.input", 9.0), ("rate.output", 9.0)],
            );
        } else {
            withdraw_credential(&subject, B);
        }
        ready.send(allow()).unwrap();
    });
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
    no_admission(&subject, ID);
    assert_eq!(
        runner.call("route.account_for", &params).await,
        (ty, answer.clone())
    );
    let (ty, granted) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{granted}");
    assert_eq!(
        granted["result"]["budget_hold"]["hold_id"],
        "fixture-resumed-search-hold"
    );
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 5, "{calls:?}");
    assert_eq!(calls[2], calls[3]);
    let credential = if price_rise { B } else { "credential-4" };
    assert_eq!(granted["result"]["account"]["credential_id"], credential);
    verify_question(&calls[4]["params"], ID, credential);
    if price_rise {
        assert!(
            calls[4]["params"]["est_cost_nanos"].as_u64().unwrap()
                > calls[1]["params"]["est_cost_nanos"].as_u64().unwrap()
        );
    }
}

#[tokio::test]
async fn reloaded_settings_do_not_restart_the_first_key_or_reselect_an_allowed_alternate() {
    for caller_bearing in [false, true] {
        check_reloaded_settings(caller_bearing).await;
    }
}

async fn check_reloaded_settings(caller_bearing: bool) {
    let (subject, runner) = computer(false, true).await;
    let harness = subject.harness();
    let (refuse, first_waits) = tokio::sync::oneshot::channel();
    let (permit, second_waits) = tokio::sync::oneshot::channel();
    let owner = Provider::script(
        &harness,
        strict_owner(),
        vec![Reply::Wait(first_waits), Reply::Wait(second_waits)],
    )
    .await;
    let params = on_account_surface(request(ID), caller_bearing);
    let ((ty, answer), ()) = tokio::join!(runner.call("route.account_for", &params), async {
        wait_for_calls(&owner, 1).await;
        harness.replace_settings(|config| {
            config["model_limits"][fixture::HOLD_FIRST] = json!({"output_tokens": 9_000});
        });
        refuse.send(own_limit(A)).unwrap();
        wait_for_calls(&owner, 2).await;
        // The normal ordering still prefers A. The allow is for B even after
        // settings are replaced a second time.
        harness.replace_settings(|config| {
            config["model_limits"][fixture::HOLD_FIRST] = json!({"output_tokens": 4_000});
        });
        permit.send(allow()).unwrap();
    });
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["account"]["credential_id"], B);
    assert_eq!(answer["result"]["limits"]["output_tokens"], 4_000);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    verify_question(&calls[0]["params"], ID, A);
    verify_question(&calls[1]["params"], ID, B);
}

const WRONG_ESTIMATE: &[u8] =
    br#"{"code":"malformed","message":"Wrong estimate form","detail":{"field":"est_cost_nanos"}}"#;

#[tokio::test]
async fn the_estimate_fallback_is_saved_before_dispatch_and_replayed_verbatim() {
    for caller_bearing in [false, true] {
        replay_estimate_fallback(caller_bearing).await;
    }
}

async fn replay_estimate_fallback(caller_bearing: bool) {
    let (subject, runner) = computer(false, true).await;
    let harness = subject.harness();
    let witness = harness.clone();
    let mut wider = own_limit(B);
    wider["limit"]["scope"] = json!("project");
    wider["limit"]["id"] = json!("fixture-project");
    let owner = Provider::script(
        &harness,
        unpriced_tests::owner_with(&[
            cortexkit_role_budget::BUDGET_STRICT_PLACEMENT_CAPABILITY,
            "budget-unpriced/v1",
        ]),
        vec![
            Reply::Now(own_limit(A)),
            Reply::RefuseWire(WRONG_ESTIMATE),
            Reply::Apply(Box::new(move |call| {
                let saved = record(&witness, ID).unwrap();
                assert_eq!(
                    serde_json::to_value(&saved.record.outstanding.body).unwrap(),
                    call["params"]
                );
                Reply::Now(json!({"decision":"refuse", "limit":{}}))
            })),
            Reply::Now(wider.clone()),
        ],
    )
    .await;
    let mut params = on_account_surface(request(ID), caller_bearing);
    params["card"] = json!("never");
    let refusal = runner.call("route.account_for", &params).await;
    assert_eq!(refusal.0, FrameType::Error, "{:?}", refusal.1);
    assert_eq!(refusal.1["code"], "account_selection_unavailable");
    let refusal = runner.call("route.account_for", &params).await;
    assert_eq!(refusal.0, FrameType::Error, "{:?}", refusal.1);
    assert_eq!(
        refusal.1["code"],
        "spend_limit_reached",
        "{:?}; calls: {:?}",
        refusal.1,
        owner.calls.lock().unwrap()
    );
    assert_eq!(refusal.1["detail"]["limit"], wider["limit"]);
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 4, "{calls:?}");
    assert_ne!(
        calls[1]["params"].get("est_cost_nanos"),
        calls[2]["params"].get("est_cost_nanos")
    );
    assert_eq!(calls[2], calls[3]);
}

#[tokio::test]
async fn an_estimate_fallback_that_cannot_be_saved_is_not_sent() {
    for caller_bearing in [false, true] {
        failed_estimate_fallback(caller_bearing).await;
    }
}

async fn failed_estimate_fallback(caller_bearing: bool) {
    let (subject, runner) = computer(false, true).await;
    let harness = subject.harness();
    let db = rusqlite::Connection::open(harness.store_path()).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_resend BEFORE UPDATE ON spending_key_search
        BEGIN SELECT RAISE(ABORT, 'fixture rejected resend'); END;",
    )
    .unwrap();
    let owner = Provider::script(
        &harness,
        unpriced_tests::owner_with(&[
            cortexkit_role_budget::BUDGET_STRICT_PLACEMENT_CAPABILITY,
            "budget-unpriced/v1",
        ]),
        vec![Reply::Now(own_limit(A)), Reply::RefuseWire(WRONG_ESTIMATE)],
    )
    .await;
    let (ty, answer) = runner
        .call(
            "route.account_for",
            &on_account_surface(request(ID), caller_bearing),
        )
        .await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "account_selection_unavailable");
    let calls = owner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(
        serde_json::to_value(&record(&harness, ID).unwrap().record.outstanding.body).unwrap(),
        calls[1]["params"]
    );
    no_admission(&subject, ID);
}
