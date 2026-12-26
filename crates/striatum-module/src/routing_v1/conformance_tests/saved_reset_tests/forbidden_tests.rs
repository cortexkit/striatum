//! Each condition that forbids the question, one by one. The first account is
//! at a confirmed limit in all of them.

use super::*;

async fn first_used_up(accounts: &[&'static str]) -> Rig {
    let rig = Rig::new(accounts).await;
    rig.use_up_as_read(FIRST).await;
    rig
}

#[tokio::test]
async fn a_full_place_forbids_it() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = first_used_up(&[FIRST, SECOND]).await;
    rig.harness.edit_config(|config| {
        config["concurrency"] =
            json!({"enforcement_enabled":true,"providers":{PROVIDER:{"limit":1}}});
    });
    given(&rig.ask_id("holds-the-place").await, SECOND);
    let reply = rig.ask_id("work").await;
    assert_eq!(reply.1["code"], "no_route", "{reply:?}");
    assert_eq!(reply.1["detail"]["reason"], "concurrency_full", "{reply:?}");
    assert!(reply.1["detail"].get("waiting_for").is_none(), "{reply:?}");
    rig.no_question();
}

#[tokio::test]
async fn a_short_pause_forbids_it() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = first_used_up(&[FIRST, SECOND]).await;
    rig.harness
        .store()
        .record_transient_account_route_fence(&striatum_store::AccountRouteFence {
            provider: PROVIDER.into(),
            credential_id: credential(SECOND),
            model: MODEL.into(),
            until_ms: NOW as i64 + 30_000,
            decision_id: "paused".into(),
            recorded_at: NOW as i64,
        })
        .unwrap();
    refused(&rig.ask_id("work").await);
    rig.no_question();
}

#[tokio::test]
async fn a_running_recovery_test_forbids_it() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = first_used_up(&[FIRST]).await;
    // The old reading no longer says anything, so one request may find out.
    let _later = crate::InjectedClock::set(NOW + 31 * MINUTE);
    given(&rig.ask_id("test").await, FIRST);
    refused(&rig.ask_id("work").await);
    rig.no_question();
    // It's refused again: now nothing but the confirmed limit is in the way.
    rig.start("test").await;
    rig.refuse("test", FIRST, "seven_day").await;
    rig.read(Reading::new(FIRST, NOW + 31 * MINUTE - 1, 100.0));
    waits(&rig.ask_id("work").await);
    rig.question();
}

#[tokio::test]
async fn an_unreadable_account_forbids_it() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = first_used_up(&[FIRST, SECOND]).await;
    rig.read(Reading {
        error: Some("credential_unusable"),
        ..Reading::new(SECOND, NOW - 1_000, 0.0)
    });
    let reply = rig.ask_id("work").await;
    assert_eq!(reply.0, FrameType::Error, "{reply:?}");
    assert!(reply.1["detail"].get("waiting_for").is_none(), "{reply:?}");
    rig.no_question();
}

#[tokio::test]
async fn a_reserve_that_a_person_set_forbids_it() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = first_used_up(&[FIRST, SECOND]).await;
    rig.read(Reading::new(SECOND, NOW - 1_000, 96.0));
    for scope in ["accounts", "provider"] {
        rig.harness.edit_config(|config| match scope {
            "accounts" => config["accounts"] = json!({"weekly_reserve_percent":5}),
            _ => {
                config["accounts"] = json!({});
                config["providers"][PROVIDER]["accounts"] = json!({"weekly_reserve_percent":5});
            }
        });
        refused(&rig.ask_id("work").await);
        rig.no_question();
    }
}

/// The five hours are used up, but the week stands in a reserve that a person
/// set. The account stays closed after its reset.
#[tokio::test]
async fn a_set_reserve_beside_the_limit_forbids_it() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::new(&[FIRST]).await;
    rig.use_up(FIRST, "five_hour").await;
    rig.read(Reading {
        five_hours: json!({"usedPercent":100.0}),
        ..Reading::new(FIRST, NOW - 1_000, 96.0)
    });
    rig.harness.edit_config(|config| {
        config["accounts"] = json!({"weekly_reserve_percent":5});
    });
    refused(&rig.ask_id("work").await);
    rig.no_question();
}

#[tokio::test]
async fn an_account_without_a_saved_reset_doesnt_ask() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::new(&[FIRST]).await;
    rig.use_up(FIRST, "seven_day").await;
    rig.read(Reading {
        saved: 0,
        ..Reading::new(FIRST, NOW - 1_000, 100.0)
    });
    refused(&rig.ask_id("work").await);
    rig.no_question();
}

#[tokio::test]
async fn other_settings_never_ask() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = first_used_up(&[FIRST]).await;
    for value in ["by_hand", "before_expiry", "some_future_value"] {
        rig.switch(value);
        refused(&rig.ask_id("work").await);
        rig.no_question();
    }
}

#[tokio::test]
async fn a_lost_sign_in_or_a_refused_key_beside_it_doesnt_forbid_it() {
    let _clock = crate::InjectedClock::set(NOW);
    for lost in ["signed_out", "refused_key"] {
        let mut rig = first_used_up(&[FIRST, SECOND]).await;
        if lost == "refused_key" {
            crate::credential_fences::record(
                rig.harness.store(),
                &rig.harness.credentials(),
                &striatum_core::route_state_store::CredentialRefusal {
                    provider_id: PROVIDER.into(),
                    credential_id: credential(SECOND),
                    code: "ENTITLEMENT_ERROR".into(),
                },
                NOW as i64,
            )
            .unwrap();
        } else {
            // A run on that account finds its sign-in lost.
            let admitted = rig.ask_id("signed-out").await;
            given(&admitted, SECOND);
            rig.start("signed-out").await;
            let reply = rig
                .ask(
                    &json!({"mode":"continue","run_id":"signed-out","admission_id":"signed-out",
                    "conversation_key":"signed-out","selection_id":"signed-out",
                    "previous_decision_id":admitted.1["result"]["reason"]["decision_id"],
                    "exhausted":{"credential_id":credential(SECOND),"account":SECOND,
                        "limit_window":"signed_out","observed_at_ms":NOW}}),
                )
                .await;
            assert_eq!(reply.0, FrameType::Response, "{reply:?}");
            // Its account isn't one that waiting brings back, the other is.
            assert_eq!(
                reply.1["result"]["detail"]["waiting_for"], "saved_reset",
                "{reply:?}"
            );
            assert_eq!(rig.question().question.credential_refs, [credential(FIRST)]);
            waits(&rig.ask_id("work").await);
            rig.no_question();
            continue;
        }
        waits(&rig.ask_id("work").await);
        assert_eq!(rig.question().question.credential_refs, [credential(FIRST)]);
    }
}

/// A model that routing picked by itself isn't the only one: the caller selects
/// again. A pinned one is, if the consumer does work that somebody waits for.
#[tokio::test]
async fn only_a_fixed_model_and_wanted_work_ask() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::new(&[FIRST]).await;
    let pin = format!("{PROVIDER}/{MODEL}");
    let mut decisions = Vec::new();
    for pinned in [false, true] {
        let mut request = json!({"consumer":fixture::SUMMARY,"requirements":{"iq":50}});
        if pinned {
            request["pin"] = json!(pin);
        }
        let selected = rig.owner.call("route.select", &request).await;
        assert_eq!(selected.0, FrameType::Response, "{selected:?}");
        decisions.push(selected.1["result"]["decision_id"].clone());
    }
    rig.use_up_all().await;
    let bound = |rig: &Rig, id: &str, decision: &Value, head: bool| {
        let mut request = rig.request(id);
        request["decision_id"] = decision.clone();
        request["head_turn"] = json!(head);
        request
    };
    let [picked, pinned] = &decisions[..] else {
        panic!()
    };
    // No declared class counts as upkeep.
    refused(&rig.ask(&bound(&rig, "undeclared", pinned, false)).await);
    rig.no_question();
    for (class, asks) in [("background", false), ("worker", true)] {
        rig.harness.edit_config(|config| {
            config["consumer_priorities"] = json!({fixture::SUMMARY:class});
        });
        refused(&rig.ask(&bound(&rig, "picked", picked, false)).await);
        rig.no_question();
        let reply = rig.ask(&bound(&rig, "pinned", pinned, false)).await;
        if asks {
            waits(&reply);
            rig.question();
        } else {
            refused(&reply);
        }
        rig.no_question();
    }
    // Upkeep and routing's own picks wait with the others until the end.
    waits(&rig.ask(&bound(&rig, "picked", picked, false)).await);
    rig.harness.edit_config(|config| {
        config["consumer_priorities"] = json!({fixture::SUMMARY:"background"});
    });
    waits(&rig.ask(&bound(&rig, "pinned", pinned, false)).await);
    let _over = crate::InjectedClock::set(NOW + 60_000);
    refused(&rig.ask(&bound(&rig, "pinned", pinned, false)).await);
}

/// An explanation is text for people. Whether somebody named the model is kept
/// with the decision, so neither the order of the lines nor a missing ledger
/// row changes who waits. An older decision has only its first line for that.
#[tokio::test]
async fn whether_the_model_was_named_doesnt_hang_on_the_explanation() {
    let _clock = crate::InjectedClock::set(NOW);
    let swapped: fn(&striatum_store::SqliteRouteStateStore, &str) = |store, id| {
        store
            .with_writer_for_test(|conn| {
                conn.execute(
                    "UPDATE model_route_decisions
                     SET explanation_json=json_insert(explanation_json,
                         '$[#]', json_extract(explanation_json, '$[0]'), '$[0]', '')
                     WHERE id=?1",
                    [id],
                )?;
                conn.execute(
                    "UPDATE model_route_decisions
                     SET explanation_json=json_set(explanation_json, '$[0]', 'a warning')
                     WHERE id=?1",
                    [id],
                )
            })
            .unwrap();
    };
    for (name, keep) in crate::routing_v1::kept_decision_tests::KEPT
        .into_iter()
        .chain([("with-its-lines-swapped", swapped)])
    {
        for moves in [false, true] {
            let mut rig = Rig::new(&[FIRST]).await;
            rig.harness.edit_config(|config| {
                config["consumer_priorities"] = json!({fixture::SUMMARY:"worker"});
            });
            let selected = rig
                .owner
                .call(
                    "route.select",
                    &json!({"consumer":fixture::SUMMARY,"requirements":{"iq":50},
                        "pin":format!("{PROVIDER}/{MODEL}")}),
                )
                .await;
            assert_eq!(selected.0, FrameType::Response, "{selected:?}");
            let decision = &selected.1["result"]["decision_id"];
            keep(rig.harness.store(), decision.as_str().unwrap());
            let mut request = rig.request("run");
            request["decision_id"] = decision.clone();
            if moves {
                given(&rig.ask(&request).await, FIRST);
                rig.start("run").await;
                rig.read(Reading::new(FIRST, NOW - 1_000, 100.0));
                let reply = rig
                    .ask(
                        &json!({"mode":"continue","run_id":"run","admission_id":"run",
                        "conversation_key":"run","selection_id":"selection",
                        "previous_decision_id":decision,
                        "exhausted":{"credential_id":credential(FIRST),"account":FIRST,
                            "limit_window":"seven_day","observed_at_ms":NOW,"resets_at_ms":RESET}}),
                    )
                    .await;
                assert_eq!(
                    reply.1["result"]["detail"]["waiting_for"], "saved_reset",
                    "{name}: {reply:?}"
                );
            } else {
                rig.use_up_all().await;
                waits(&rig.ask(&request).await);
            }
            rig.question();
        }
    }
}

#[tokio::test]
async fn a_head_turn_asks_whatever_its_decision_was() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::new(&[FIRST]).await;
    let selected = rig
        .owner
        .call(
            "route.select",
            &json!({"consumer":fixture::SUMMARY,"requirements":{"iq":50}}),
        )
        .await;
    rig.use_up_all().await;
    let mut request = rig.request("chat");
    request["decision_id"] = selected.1["result"]["decision_id"].clone();
    refused(&rig.ask(&request).await);
    request["head_turn"] = json!(true);
    waits(&rig.ask(&request).await);
    rig.question();
}

/// In the middle of a run the same holds: a model that routing picked isn't
/// the only one that could do the work, a pinned one is.
#[tokio::test]
async fn a_bound_run_asks_only_for_a_pinned_model() {
    let _clock = crate::InjectedClock::set(NOW);
    for pinned in [false, true] {
        let mut rig = Rig::new(&[FIRST]).await;
        rig.harness.edit_config(|config| {
            config["consumer_priorities"] = json!({fixture::SUMMARY:"worker"});
        });
        let mut request = json!({"consumer":fixture::SUMMARY,"requirements":{"iq":50}});
        if pinned {
            request["pin"] = json!(format!("{PROVIDER}/{MODEL}"));
        }
        let selected = rig.owner.call("route.select", &request).await;
        assert_eq!(selected.0, FrameType::Response, "{selected:?}");
        let decision = &selected.1["result"]["decision_id"];
        let mut request = rig.request("run");
        request["decision_id"] = decision.clone();
        given(&rig.ask(&request).await, FIRST);
        rig.start("run").await;
        rig.read(Reading::new(FIRST, NOW - 1_000, 100.0));
        let reply = rig
            .ask(
                &json!({"mode":"continue","run_id":"run","admission_id":"run",
                "conversation_key":"run","selection_id":"selection",
                "previous_decision_id":decision,
                "exhausted":{"credential_id":credential(FIRST),"account":FIRST,
                    "limit_window":"seven_day","observed_at_ms":NOW,"resets_at_ms":RESET}}),
            )
            .await;
        assert_eq!(reply.0, FrameType::Response, "{reply:?}");
        let answer = &reply.1["result"];
        assert_eq!(answer["kind"], "hold", "{answer}");
        if pinned {
            assert_eq!(answer["detail"]["waiting_for"], "saved_reset", "{answer}");
            rig.question();
        } else {
            assert_eq!(answer["detail"].get("waiting_for"), None, "{answer}");
        }
        rig.no_question();
    }
}
