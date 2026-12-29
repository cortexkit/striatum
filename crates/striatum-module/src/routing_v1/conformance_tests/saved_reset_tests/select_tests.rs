//! `route.select`: the wait comes after the last step that can still find a
//! model, and only confirmed limits lead to it.

use super::*;

const PAID_PROVIDER: &str = "example-provider";

impl Rig {
    /// A rig whose consumer does work that somebody waits for.
    async fn selecting(accounts: &[&'static str], change: impl FnOnce(&mut Catalog)) -> Self {
        let rig = Self::with_models(accounts, change).await;
        rig.class("worker");
        rig
    }

    fn class(&self, class: &str) {
        self.harness.edit_config(|config| {
            config["consumer_priorities"] = json!({fixture::SUMMARY:class});
        });
    }

    async fn select(&self, extra: Value) -> (FrameType, Value) {
        let mut request = json!({"consumer":fixture::SUMMARY,"requirements":{"iq":50}});
        request
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        self.owner.call("route.select", &request).await
    }

    async fn work(&self) -> (FrameType, Value) {
        self.select(json!({})).await
    }

    /// The account for the run that a selection chose.
    async fn launch(&self, selected: &(FrameType, Value), id: &str) -> (FrameType, Value) {
        let mut request = self.request(id);
        request["decision_id"] = selected.1["result"]["decision_id"].clone();
        self.ask(&request).await
    }
}

#[tokio::test]
async fn a_pin_trial_does_not_open_an_account_at_its_saved_reset_margin() {
    use crate::routing_v1::select::pin_trials::tests::trial_for;
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::selecting(&[FIRST], |_| ()).await;
    let mut reading = Reading::new(FIRST, NOW - 1_000, 20.0);
    reading.week = json!({"usedPercent":99.4});
    rig.read(reading);
    let _pools = rig.pools();
    rig.switch("when_work_stops");
    let route = striatum_core::RouteId::from_parts(PROVIDER, MODEL, None);
    let blocked = trial_for(&rig.harness, &rig.owner, fixture::SUMMARY, route)
        .await
        .unwrap_err();
    assert_eq!(blocked.refusal.code.as_str(), "pin_unavailable");
    assert_eq!(blocked.refusal.detail["reason"], "quota_exhausted");
    assert!(!blocked.refusal.detail.contains_key("waiting_for"));
    rig.no_question();
    chosen(
        &rig.select(json!({"pin":route.legacy_pin(),"requirements":{"iq":0}}))
            .await,
        PROVIDER,
    );
    rig.no_question();
}

fn chosen(reply: &(FrameType, Value), provider: &str) {
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    assert_eq!(
        reply.1["result"]["route"]["provider"], provider,
        "{reply:?}"
    );
}

fn no_model(reply: &(FrameType, Value)) {
    assert_eq!(reply.0, FrameType::Error, "{reply:?}");
    assert!(
        matches!(
            reply.1["code"].as_str(),
            Some("no_route" | "pin_unavailable")
        ),
        "{reply:?}"
    );
    assert!(reply.1["detail"].get("waiting_for").is_none(), "{reply:?}");
}

/// Another model as good as the first, on another provider.
fn beside(catalog: &mut Catalog, provider: &str, paid: bool) {
    let mut model = catalog.models[0].clone();
    model.provider = provider.into();
    model.model = "other-model".into();
    model.family = Some("other".into());
    model.priced_per_token = paid;
    catalog.models.push(model);
}

#[tokio::test]
async fn a_selection_waits_for_the_reset_and_gets_the_model() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::selecting(&[FIRST, SECOND], |_| ()).await;
    rig.use_up_all().await;
    waits(&rig.work().await);
    let asked = rig.question();
    assert_eq!(asked.question.provider, "claude");
    assert_eq!(
        asked.question.credential_refs,
        [credential(FIRST), credential(SECOND)]
    );
    rig.answer(&asked, USED());
    let _later = crate::InjectedClock::set(NOW + 5_000);
    waits(&rig.work().await);
    rig.no_question();
    let _reset = crate::InjectedClock::set(NOW + 10_000);
    rig.read(Reading::new(SECOND, NOW + 9_000, 0.0));
    let selected = rig.work().await;
    chosen(&selected, PROVIDER);
    given(&rig.launch(&selected, "run").await, SECOND);
    rig.no_question();
}

/// Neither a refused decision nor anything else is written while it waits, and
/// after "none" the refusal is the one of somebody without automatic resets.
#[tokio::test]
async fn a_selection_that_waits_records_nothing() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::selecting(&[FIRST], |_| ()).await;
    rig.use_up_all().await;
    rig.switch("by_hand");
    let ordinary = rig.work().await;
    no_model(&ordinary);
    let conn = rusqlite::Connection::open(rig.harness.store_path()).unwrap();
    let rows = || -> i64 {
        conn.query_row("SELECT count(*) FROM model_route_decisions", [], |row| {
            row.get(0)
        })
        .unwrap()
    };
    let before = rows();
    rig.switch("when_work_stops");
    for request in [json!({}), json!({"pin":format!("{PROVIDER}/{MODEL}")})] {
        waits(&rig.select(request).await);
    }
    assert_eq!(rows(), before);
    let asked = rig.question();
    rig.answer(&asked, NONE("comes_back_soon"));
    assert_eq!(rig.work().await, ordinary);
    assert_eq!(rows(), before + 1);
    rig.no_question();
}

#[tokio::test]
async fn sixty_seconds_end_the_wait_of_a_selection() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::selecting(&[FIRST], |_| ()).await;
    rig.use_up_all().await;
    waits(&rig.work().await);
    let asked = rig.question();
    rig.answer(&asked, USED());
    let _over = crate::InjectedClock::set(NOW + 60_000);
    no_model(&rig.work().await);
    rig.no_question();
}

/// Only work that somebody waits for has a reset used. Upkeep waits along.
#[tokio::test]
async fn upkeep_selects_without_a_question() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::with_models(&[FIRST], |_| ()).await;
    rig.use_up_all().await;
    no_model(&rig.work().await);
    rig.class("background");
    no_model(&rig.work().await);
    rig.no_question();
    rig.class("interactive");
    waits(&rig.work().await);
    rig.question();
    rig.class("background");
    waits(&rig.work().await);
    rig.no_question();
}

#[tokio::test]
async fn a_pin_and_a_ladder_wait_like_an_automatic_choice() {
    let _clock = crate::InjectedClock::set(NOW);
    let route = format!("{PROVIDER}/{MODEL}");
    let mut rig = Rig::selecting(&[FIRST], |catalog| {
        beside(catalog, "example-subscription", false)
    })
    .await;
    rig.use_up_all().await;
    // The other model could do the job, but neither of them allows it.
    chosen(&rig.work().await, "example-subscription");
    rig.no_question();
    waits(&rig.select(json!({"pin":route})).await);
    rig.question();
    chosen(
        &rig.select(json!({"pin":route,"pin_fallback":"route"}))
            .await,
        "example-subscription",
    );
    rig.harness.edit_config(|config| {
        config["consumers"][fixture::SUMMARY]["mode"] = json!("ladder");
        config["consumers"][fixture::SUMMARY]["ladder"] = json!([route]);
    });
    waits(&rig.work().await);
    rig.no_question();
}

#[tokio::test]
async fn a_pin_trial_observes_an_in_progress_reset_but_never_starts_it() {
    use crate::routing_v1::select::pin_trials::tests::trial_for;
    let _clock = crate::InjectedClock::set(NOW);
    let route = striatum_core::RouteId::from_parts(PROVIDER, MODEL, None);
    let mut rig = Rig::selecting(&[FIRST], |_| ()).await;
    rig.use_up_all().await;
    let before = trial_for(&rig.harness, &rig.owner, fixture::SUMMARY, route)
        .await
        .unwrap_err();
    assert!(!before.refusal.detail.contains_key("waiting_for"));
    rig.no_question();

    let live = rig
        .select(json!({"pin":route.legacy_pin(),"requirements":{"iq":0}}))
        .await;
    waits(&live);
    rig.question();
    let held = trial_for(&rig.harness, &rig.owner, fixture::SUMMARY, route)
        .await
        .unwrap_err();
    assert_eq!(held.refusal.code.as_str(), "no_route");
    assert_eq!(held.refusal.detail["reason"], "concurrency_full");
    assert_eq!(held.refusal.detail["waiting_for"], "saved_reset");
    assert_eq!(json!(held.refusal.detail), live.1["detail"]);
    rig.no_question();
}

/// A paid key that the person allowed does the job before a reset is used. One
/// that they didn't allow is no way out.
#[tokio::test]
async fn an_allowed_paid_key_comes_before_a_reset() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::selecting(&[FIRST], |catalog| beside(catalog, PAID_PROVIDER, true)).await;
    rig.use_up_all().await;
    let allow = |allowed: bool| {
        rig.harness.edit_config(|config| {
            config["providers"][PAID_PROVIDER]["pin_only"] = json!(!allowed);
        });
    };
    allow(true);
    chosen(&rig.work().await, PAID_PROVIDER);
    allow(false);
    waits(&rig.work().await);
    allow(true);
    chosen(&rig.work().await, PAID_PROVIDER);
    rig.question();
    rig.no_question();
}

/// A model that is only paused comes back by itself, so no reset is used. A
/// paused model that this job can't use changes nothing.
#[tokio::test]
async fn a_paused_model_forbids_the_question_when_it_could_do_the_job() {
    let _clock = crate::InjectedClock::set(NOW);
    let key = "example-subscription/other-model";
    for (extra, forbids) in [
        (json!({}), true),
        (json!({"exclude":[key]}), false),
        (
            json!({"requirements":{"iq":50,"context_window":150_000}}),
            false,
        ),
    ] {
        let mut rig = Rig::selecting(&[FIRST], |catalog| {
            beside(catalog, "example-subscription", false);
            catalog.models[1].context_window = 100_000;
        })
        .await;
        rig.use_up_all().await;
        rig.harness
            .store()
            .update_route_state(
                key,
                key,
                &striatum_core::RouteStateUpdate {
                    cooldown_until: Some((NOW + 30_000) as f64),
                    observed_at_ms: Some(NOW as i64),
                    ..Default::default()
                },
            )
            .unwrap();
        let reply = rig.select(extra).await;
        if forbids {
            no_model(&reply);
        } else {
            waits(&reply);
            rig.question();
        }
        rig.no_question();
    }
}

#[tokio::test]
async fn an_account_closed_for_another_reason_forbids_the_question_of_a_selection() {
    let _clock = crate::InjectedClock::set(NOW);
    for reason in ["no_reading", "set_reserve", "full"] {
        let mut rig = Rig::selecting(&[FIRST, SECOND], |_| ()).await;
        rig.use_up_as_read(FIRST).await;
        match reason {
            "no_reading" => rig.read(Reading {
                error: Some("credential_unusable"),
                ..Reading::new(SECOND, NOW - 1_000, 0.0)
            }),
            "set_reserve" => {
                rig.harness.edit_config(|config| {
                    config["providers"][PROVIDER]["accounts"] =
                        json!({"weekly_reserve_percent":10});
                });
                rig.read(Reading::new(SECOND, NOW - 1_000, 95.0));
            }
            _ => {
                rig.harness.edit_config(|config| {
                    config["concurrency"] = json!({"enforcement_enabled":true,
                        "providers":{PROVIDER:{"limit":1}}});
                });
                given(&rig.ask_id("holds-the-place").await, SECOND);
            }
        }
        no_model(&rig.work().await);
        rig.no_question();
    }
}

/// The share that a person keeps free on a plan isn't a limit of the provider.
#[tokio::test]
async fn a_keep_free_share_forbids_the_question() {
    let _clock = crate::InjectedClock::set(NOW);
    for (used, asks) in [(95.0, false), (99.4, false), (100.0, true)] {
        let mut rig = Rig::selecting(&[FIRST], |_| ()).await;
        rig.harness.edit_config(|config| {
            config["providers"][PROVIDER]["keep_free_percent"] = json!(10);
        });
        rig.read(Reading::new(FIRST, NOW - 1_000, used));
        let _pools = rig.pools();
        let reply = rig.work().await;
        if asks {
            waits(&reply);
            rig.question();
        } else {
            no_model(&reply);
        }
        rig.no_question();
    }
}

/// The five hours are used up, and the week stands inside the share. A reset of
/// the five hours wouldn't open the account to this work.
#[tokio::test]
async fn a_keep_free_share_beside_the_limit_forbids_it_for_the_account_too() {
    let _clock = crate::InjectedClock::set(NOW);
    for (share, asks) in [(0, true), (15, false)] {
        let mut rig = Rig::selecting(&[FIRST], |_| ()).await;
        let selected = rig
            .select(json!({"pin":format!("{PROVIDER}/{MODEL}")}))
            .await;
        chosen(&selected, PROVIDER);
        rig.use_up(FIRST, "five_hour").await;
        rig.read(Reading {
            five_hours: json!({"usedPercent":100.0}),
            ..Reading::new(FIRST, NOW - 1_000, 91.0)
        });
        rig.harness.edit_config(|config| {
            config["providers"][PROVIDER]["keep_free_percent"] = json!(share);
        });
        let reply = rig.launch(&selected, "work").await;
        if asks {
            waits(&reply);
            rig.question();
        } else {
            refused(&reply);
        }
        rig.no_question();
    }
}

impl Rig {
    /// The plan's quota as the scorer prices it, from the readings.
    fn pools(&self) -> impl Drop {
        let state = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap().clone();
        crate::subscription_economics::test_pools(
            crate::subscription_economics::test_account_pools(
                &state,
                &Value::Null,
                crate::now_ms() as i64,
            ),
        )
    }
}

#[tokio::test]
async fn a_selection_uses_up_the_built_in_last_percent_first() {
    let _clock = crate::InjectedClock::set(NOW);
    for window in ["seven_day", "five_hour"] {
        for reserve_set in [false, true] {
            let mut rig = Rig::selecting(&[FIRST], |_| ()).await;
            let used = json!({"usedPercent":99.4});
            let mut reading = Reading::new(FIRST, NOW - 1_000, 20.0);
            if window == "seven_day" {
                reading.week = used;
            } else {
                reading.five_hours = used;
            }
            rig.read(reading);
            if reserve_set {
                rig.harness.edit_config(|config| {
                    config["providers"][PROVIDER]["accounts"] = json!({"weekly_reserve_percent":1});
                });
            }
            let _pools = rig.pools();
            rig.switch("by_hand");
            no_model(&rig.work().await);
            rig.switch("when_work_stops");
            let selected = rig.work().await;
            if reserve_set && window == "seven_day" {
                no_model(&selected);
            } else {
                chosen(&selected, PROVIDER);
                given(&rig.launch(&selected, "run").await, FIRST);
            }
            rig.no_question();
        }
    }
}

/// A provider that confirms its limit only by a refusal: the selection finds
/// the model, and its request for an account takes the place.
#[tokio::test]
async fn after_account_has_room_a_selection_finds_out() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::selecting(&[FIRST], |_| ()).await;
    rig.read(Reading::new(FIRST, NOW - 1_000, 100.0));
    let _pools = rig.pools();
    waits(&rig.work().await);
    let asked = rig.question();
    rig.answer(&asked, NONE("account_has_room"));
    let selected = rig.work().await;
    chosen(&selected, PROVIDER);
    given(&rig.launch(&selected, "run").await, FIRST);
    // The place is taken now.
    waits(&rig.work().await);
    rig.no_question();
    rig.start("run").await;
    rig.refuse("run", FIRST, "seven_day").await;
    waits(&rig.work().await);
    rig.question();
}

/// The provider whose model would have won is asked first, the other only
/// after a "no".
#[tokio::test]
async fn two_providers_are_asked_in_a_row() {
    let _clock = crate::InjectedClock::set(NOW);
    for stronger in [0, 1] {
        let mut rig = Rig::selecting(&[FIRST, THIRD], |catalog| {
            catalog.models[1 - stronger].iq = 40;
        })
        .await;
        rig.use_up_all().await;
        let order = if stronger == 0 {
            ["claude", "codex"]
        } else {
            ["codex", "claude"]
        };
        // Both are good enough for this demand.
        let low = json!({"requirements":{"iq":30},"prefer_prompt_cache":false});
        waits(&rig.select(low.clone()).await);
        let first = rig.question();
        rig.no_question();
        rig.answer(&first, NONE("no_fitting_reset"));
        waits(&rig.select(low.clone()).await);
        let second = rig.question();
        assert_ne!(first.question.provider, second.question.provider);
        rig.answer(&second, NONE("no_fitting_reset"));
        no_model(&rig.select(low).await);
        rig.no_question();
        // Only one of them is good enough for this one.
        let mut rig = Rig::selecting(&[FIRST, THIRD], |catalog| {
            catalog.models[1 - stronger].iq = 40;
        })
        .await;
        rig.use_up_all().await;
        waits(&rig.select(json!({"requirements":{"iq":75}})).await);
        assert_eq!(rig.question().question.provider, order[0]);
    }
}

/// A provider whose resets a person uses by hand is at its limit like the
/// other, but isn't asked.
#[tokio::test]
async fn a_provider_by_hand_neither_forbids_nor_is_asked() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::selecting(&[FIRST, THIRD], |_| ()).await;
    rig.use_up_all().await;
    resets().observe_usage(&json!({"savedResetUse":{"codex":"when_work_stops"}}));
    waits(&rig.work().await);
    let asked = rig.question();
    assert_eq!(asked.question.provider, "codex");
    assert_eq!(asked.question.credential_refs, [credential(THIRD)]);
    rig.answer(&asked, NONE("no_fitting_reset"));
    no_model(&rig.work().await);
    rig.no_question();
}

/// A named service level falls back to the lower ones first, then waits like a
/// request without one.
#[tokio::test]
async fn the_wait_comes_after_the_last_service_level() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::selecting(&[FIRST], |_| ()).await;
    let fast = json!({"service_tier":"fast"});
    rig.read(Reading::new(FIRST, NOW - 1_500, 99.4));
    let last_percent = rig.select(fast.clone()).await;
    chosen(&last_percent, PROVIDER);
    rig.no_question();
    rig.read(Reading::new(FIRST, NOW - 1_400, 20.0));
    rig.use_up_all().await;
    waits(&rig.select(fast.clone()).await);
    let asked = rig.question();
    rig.no_question();
    rig.answer(&asked, NONE("comes_back_soon"));
    let after = rig.select(fast.clone()).await;
    no_model(&after);
    rig.switch("by_hand");
    assert_eq!(rig.select(fast).await, after);
}

/// A panel's seats don't lead to a question.
#[tokio::test]
async fn a_panel_doesnt_ask() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut rig = Rig::selecting(&[FIRST], |_| ()).await;
    rig.use_up_all().await;
    rig.harness.edit_config(|config| {
        config["panels"]["audit"] = json!({"top_k":1,"by":"iq","extra":0,"floor":0});
    });
    let reply = rig
        .owner
        .call(
            "route.select_panel",
            &json!({"class":"audit","consumer":fixture::SUMMARY}),
        )
        .await;
    assert!(!reply.1.to_string().contains("saved_reset"), "{reply:?}");
    rig.no_question();
}
