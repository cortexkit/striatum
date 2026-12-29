use super::media::samples::Samples;
use super::other_key_grant::{
    active_affinity, grant, original, release, serving, FIRST, SECOND, THIRD,
};
use super::other_key_original::{
    admission, alternate, ok, refused, reopen, stored, PRINCIPAL, START,
};
use super::*;
use crate::routing_v1::conformance_tests::budget_tests::{running_owner, Provider};
use cortexkit_role_routing::{
    capabilities::{ACCOUNT_FOR_OTHER_KEY, MEDIA_OTHER_KEY, SELECT_MEDIA},
    describe::{check_describe, RoleDescribe},
};
use std::path::Path;

#[tokio::test]
async fn declared_media_other_key_serves_voice_and_media_samples() {
    let _clock = crate::InjectedClock::set(START);
    let _ids = striatum_store::replay::Inputs::new(START as i64).install();
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let describe: RoleDescribe =
        serde_json::from_value(ok(&route, "role.describe", &json!({})).await).unwrap();
    check_describe(&describe).unwrap();
    assert_eq!(
        describe
            .capabilities
            .iter()
            .filter(|group| *group == MEDIA_OTHER_KEY)
            .count(),
        1,
    );
    assert!(describe.serves(SELECT_MEDIA));
    assert!(!describe.serves(ACCOUNT_FOR_OTHER_KEY));

    let a = original(&h, &route).await;
    h.set_credentials(media_credentials(vec![key(FIRST), key(SECOND)]));
    let mut samples = Samples::default();
    let b = alternate(&a, "alternate");
    let answer = samples
        .capture_method("grant", &h, &route, "route.account_for", &b, None)
        .await;
    assert_eq!(answer["result"]["account"]["credential_id"], SECOND);
    assert!(answer["result"].get("_media_admission").is_none());
    assert!(answer["result"].get("budget_hold").is_none());

    let mut exhausted = alternate(&a, "exhausted");
    exhausted["other_key"]["limited_keys"] = json!([FIRST, SECOND]);
    samples
        .capture_method(
            "exhausted",
            &h,
            &route,
            "route.account_for",
            &exhausted,
            Some(("no_other_key", Some(json!({"keys_exhausted":true})))),
        )
        .await;
    let mut unknown = alternate(&a, "unknown");
    unknown["other_key"]["admission_id"] = json!("not-admitted");
    samples
        .capture_method(
            "unknown",
            &h,
            &route,
            "route.account_for",
            &unknown,
            Some(("no_other_key", Some(json!({})))),
        )
        .await;

    let mut invalid_list = alternate(&a, "invalid-list");
    invalid_list["other_key"]["limited_keys"] = json!([SECOND]);
    samples
        .capture_method(
            "invalid-limited-keys",
            &h,
            &route,
            "route.account_for",
            &invalid_list,
            Some((
                "invalid_request",
                Some(json!({"field":"other_key.limited_keys"})),
            )),
        )
        .await;
    release(&route, "original", true, true).await;
    let invalid_original = alternate(&a, "invalid-original");
    samples
        .capture_method(
            "invalid-admission-id",
            &h,
            &route,
            "route.account_for",
            &invalid_original,
            Some((
                "invalid_request",
                Some(json!({"field":"other_key.admission_id"})),
            )),
        )
        .await;

    samples.verify_directory(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("fixtures/media-other-key-v1"),
        "UPDATE_MEDIA_OTHER_KEY_VECTORS",
    );
}

#[tokio::test]
async fn media_other_key_lifecycle_never_calls_the_spending_tracker() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let pick = selected(&route, &request()).await;
    let mut a = admission("original", &pick["decision_id"]);
    a["initial_input_bytes"] = json!(4096);
    h.set_credentials(media_credentials(vec![key(FIRST), key(SECOND)]));
    let tracker = Provider::register(&h, running_owner(), vec![]).await;
    tracker.wait_for_startup_status().await;
    let active_blocks = || {
        rusqlite::Connection::open(h.store_path())
            .unwrap()
            .query_row(
                "SELECT count(*) FROM block WHERE source_present=1",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
    };
    let before = active_blocks();

    let answer = ok(&route, "route.account_for", &a).await;
    assert!(answer.get("budget_hold").is_none());
    let original_credential = answer["account"]["credential_id"].clone();
    let mut b = alternate(&a, "alternate");
    b["initial_input_bytes"] = json!(4096);
    b["other_key"]["limited_keys"] = json!([original_credential]);
    let answer = ok(&route, "route.account_for", &b).await;
    assert_ne!(answer["account"]["credential_id"], original_credential);
    assert!(answer.get("budget_hold").is_none());
    assert_eq!(ok(&route, "route.account_for", &b).await, answer);

    let mut declined = alternate(&b, "declined");
    declined["other_key"]["limited_keys"] = json!([FIRST, SECOND]);
    let detail = refused(&route, &declined, "no_other_key").await;
    assert_eq!(detail["keys_exhausted"], true);
    assert_eq!(refused(&route, &declined, "no_other_key").await, detail);
    release(&route, "unknown", false, false).await;
    release(&route, "declined", false, false).await;
    release(&route, "original", true, true).await;
    release(&route, "original", false, false).await;

    let pin = stored(&h, &b);
    let renew = |id| {
        let mut request = admission(id, &b["decision_id"]);
        request["mode"] = json!("renew");
        request["expected_pin"] = json!({"id":pin.pin_id, "generation":pin.pin_generation});
        request
    };
    let before_start = renew("renew-before-start");
    let answer = ok(&route, "route.account_for", &before_start).await;
    assert!(answer.get("budget_hold").is_none());
    assert_eq!(ok(&route, "route.account_for", &before_start).await, answer);
    let start =
        json!({"kind":"admission_started", "admission_id":"alternate", "event_id":"started"});
    ok(&route, "route.account_observe", &start).await;
    let answer = ok(&route, "route.account_for", &renew("renew-after-start")).await;
    assert!(answer.get("budget_hold").is_none());
    let finish = json!({"kind":"run_finished", "admission_id":"alternate", "event_id":"finished"});
    ok(&route, "route.account_observe", &finish).await;
    ok(&route, "route.account_observe", &finish).await;
    let unknown =
        json!({"kind":"run_finished", "admission_id":"unknown", "event_id":"unknown-finished"});
    assert_eq!(
        ok(&route, "route.account_observe", &unknown).await["observation"]["bound"],
        false
    );

    tracker.assert_only_startup_status();
    assert_eq!(active_blocks(), before);
}

#[tokio::test]
async fn media_binding_does_not_opt_in_to_unsettled_spending() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let (route, calls) =
        crate::routing_v1::conformance_tests::bind_with_unsettled_tracker(&h, "colliculus").await;
    assert!(!route.caller_for_test().spending_unsettled);
    let before = calls();
    let pick = selected(&route, &request()).await;
    let mut a = admission("unsettled-disabled-for-media", &pick["decision_id"]);
    a["initial_input_bytes"] = json!(4096);
    h.set_credentials(media_credentials(vec![key(FIRST), key(SECOND)]));
    let answer = ok(&route, "route.account_for", &a).await;
    assert!(answer.get("budget_hold").is_none());
    a["choice"] = json!("not-a-media-choice");
    assert_eq!(
        refused(&route, &a, "invalid_request").await["field"],
        "choice"
    );
    assert_eq!(calls(), before);
}

#[tokio::test]
async fn media_other_key_refusal_wins_after_concurrent_losers_pass_preflight() {
    for (expires, changed, ordinary) in [
        (false, false, false),
        (true, false, false),
        (true, true, false),
        (false, true, true),
    ] {
        let _clock = crate::InjectedClock::set(START);
        let h = setup(vec![engine("remote", false)]);
        let route = Arc::new(h.bind(reserved("colliculus"), None).await);
        let a = original(&h, &route).await;
        let held = stored(&h, &a);
        let affinity = active_affinity(&h, &held);
        let first = alternate(&a, "racing-admission");
        let mut loser = first.clone();
        if ordinary {
            loser.as_object_mut().unwrap().remove("other_key");
            loser["requested_account"] = json!({"credential_id":SECOND});
        } else if changed {
            loser["other_key"]["limited_keys"] = json!([FIRST, "unused-key"]);
        }

        crate::account_selection::admission::after_roster_prepared(
            "v1-replay-checked:racing-admission",
            {
                let route = route.clone();
                let first = first.clone();
                let credentials = h.credentials();
                move || {
                    let won = route.account_for_direct(&first).unwrap_err();
                    assert_eq!(won.code.as_str(), "no_other_key");
                    assert_eq!(won.detail.get("keys_exhausted"), Some(&json!(true)));
                    credentials
                        .lock()
                        .unwrap()
                        .apply_listing(&listing(vec![key(FIRST), key(SECOND)], true), START);
                    if expires {
                        crate::routing_clock::INJECTED_NOW_MS
                            .with(|clock| clock.set(Some(START + 60_000)));
                    }
                }
            },
        );
        let answer = route.account_for_direct(&loser).unwrap_err();
        let expected = if changed {
            "admission_conflict"
        } else {
            "no_other_key"
        };
        assert_eq!(answer.code.as_str(), expected);
        assert_eq!(active_affinity(&h, &held), affinity);
        let rows = |h: &Harness| {
            rusqlite::Connection::open(h.store_path()).unwrap().query_row(
                "SELECT (SELECT count(*) FROM account_admission), (SELECT count(*) FROM account_pin)",
                [], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            ).unwrap()
        };
        assert_eq!(rows(&h), (1, 1));

        let _clock = crate::InjectedClock::set(START + 600_001);
        let h = reopen(&h);
        h.set_credentials(media_credentials(vec![key(FIRST), key(SECOND)]));
        let route = h.bind(reserved("colliculus"), None).await;
        let mut replay = first.clone();
        replay["mode"] = json!("admit");
        replay["card"] = json!("never");
        assert_eq!(
            refused(&route, &replay, "no_other_key").await,
            json!({"keys_exhausted":true})
        );
        refused(&route, &loser, expected).await;
        assert_eq!(rows(&h), (1, 1));
        assert_eq!(active_affinity(&h, &held), affinity);
    }
}

#[tokio::test]
async fn media_other_key_current_pin_renewal_ignores_search_and_unbound_jobs() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let a = original(&h, &route).await;
    super::super::consumers::replace_catalog(&json!([
        {"module_id":"colliculus", "nonce_verified":true, "role_declarations":{
            "routing/v1":{"consumers":[{"name":"colliculus.search", "kind":"search", "selectors":["colliculus"]}]},
            "media-provider/v1":{"engines":[engine("remote", false)]},
            "search-provider/v1":{"routes":[{"provider":"media-vendor", "model":"remote"}]}
        }}
    ]));
    let catalog = json!({"catalog_version":1, "resolved_at_ms":START,
    "models":{"media-vendor/remote":{
        "existence":"present", "model.type":"search",
        "rate.request.per_request":{"state":"priced","currency":"USD","units":1,"exponent":3,"per":1}
    }}});
    h.credentials().lock().unwrap().catalog_snapshot = Some(
        crate::fusiform_catalog::decode_catalog_get(&serde_json::to_vec(&catalog).unwrap())
            .unwrap(),
    );
    let search_decision = ok(
        &route,
        "route.select",
        &json!({
            "consumer":"colliculus.search", "kind":"search", "privacy":"remote_allowed",
            "requirements":{}, "eligible_routes":[{"provider":"media-vendor", "model":"remote"}]
        }),
    )
    .await;
    let search = admission("search", &search_decision["decision_id"]);
    let unbound = admission("unbound", &Value::Null);
    let first = stored(&h, &a);
    for params in [&search, &unbound] {
        let answer = ok(&route, "route.account_for", params).await;
        assert_eq!(answer["pin"]["id"], first.pin_id);
        assert_eq!(answer["pin"]["generation"], first.pin_generation);
    }
    let search_row = stored(&h, &search);
    let unbound_row = stored(&h, &unbound);

    let _clock = crate::InjectedClock::set(START + 50_000);
    let h = reopen(&h);
    h.set_credentials(media_credentials(vec![key(FIRST), key(SECOND)]));
    let route = h.bind(reserved("colliculus"), None).await;
    let mut r = admission("search-renewal", &search_decision["decision_id"]);
    r["mode"] = json!("renew");
    r["expected_pin"] = json!({"id":first.pin_id, "generation":first.pin_generation});
    ok(&route, "route.account_for", &r).await;
    assert_eq!(stored(&h, &a), first);
    assert_eq!(stored(&h, &search), search_row);
    assert_eq!(stored(&h, &unbound), unbound_row);
    assert!(striatum_store::attached_renewal_owner(&stored(&h, &r).reply_json).is_none());

    r.as_object_mut().unwrap().remove("decision_id");
    r["admission_id"] = json!("decisionless-renewal");
    ok(&route, "route.account_for", &r).await;
    let extended = stored(&h, &a);
    assert_eq!(extended.admission_valid_until, (START + 110_000) as i64);
    assert_eq!(extended.lease_valid_until, (START + 170_000) as i64);
    assert_eq!(stored(&h, &search), search_row);
    assert_eq!(stored(&h, &unbound), unbound_row);
    assert_eq!(
        striatum_store::attached_renewal_owner(&stored(&h, &r).reply_json).as_deref(),
        Some("original")
    );

    let _clock = crate::InjectedClock::set(START + 65_000);
    let h = reopen(&h);
    h.set_credentials(media_credentials(vec![key(FIRST), key(SECOND)]));
    let route = h.bind(reserved("colliculus"), None).await;
    grant(
        &h,
        &route,
        &alternate(&a, "after-shared-pin-renewal"),
        SECOND,
    )
    .await;
    release(&route, "original", true, true).await;
    assert_eq!(stored(&h, &r).state, "finished");
    assert_eq!(
        stored(&h, &json!({"admission_id":"search-renewal"})).state,
        "reserved"
    );
}

#[tokio::test]
async fn media_other_key_restrictions_follow_only_the_named_branch_after_restart() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let a = original(&h, &route).await;
    let rows = || vec![key(FIRST), key(SECOND), key(THIRD)];
    let view = listing(rows(), true).view;
    h.set_credentials(media_credentials(rows()));
    let mut discovery = admission("discover-second", &Value::Null);
    discovery["conversation_key"] = json!("discover-second");
    discovery["requested_account"] = json!({"credential_id":SECOND});
    let second = ok(&route, "route.account_for", &discovery).await;
    let first = stored(&h, &a);

    let mut b = alternate(&a, "restricted-branch");
    b["candidates"] = json!({"view_digest":view, "accounts":[
        {"account_id":first.account_id, "credential_id":FIRST},
        {"account_id":second["account"]["account_id"], "credential_id":SECOND}
    ]});
    let b_answer = grant(&h, &route, &b, SECOND).await;
    let mut c = alternate(&a, "unrestricted-sibling");
    c["other_key"]["limited_keys"] = json!([FIRST, SECOND]);
    let c_answer = grant(&h, &route, &c, THIRD).await;
    assert!(c_answer["pin"]["generation"].as_i64() > b_answer["pin"]["generation"].as_i64());

    release(&route, "original", true, true).await;
    let h = reopen(&h);
    h.set_credentials(media_credentials(rows()));
    let route = h.bind(reserved("colliculus"), None).await;
    let mut exhausted = alternate(&b, "restricted-descendant");
    exhausted["other_key"]["limited_keys"] = json!([FIRST, SECOND]);
    assert_eq!(
        refused(&route, &exhausted, "no_other_key").await,
        json!({"keys_exhausted":true})
    );

    let _clock = crate::InjectedClock::set(START + 600_001);
    let h = reopen(&h);
    h.set_credentials(media_credentials(rows()));
    let route = h.bind(reserved("colliculus"), None).await;
    assert_eq!(ok(&route, "route.account_for", &b).await, b_answer);
    assert_eq!(ok(&route, "route.account_for", &c).await, c_answer);
    assert_eq!(
        refused(&route, &exhausted, "no_other_key").await,
        json!({"keys_exhausted":true})
    );
    for mut changed in [b, exhausted] {
        changed["other_key"]["admission_id"] = json!("different-original");
        refused(&route, &changed, "admission_conflict").await;
    }
}

#[tokio::test]
async fn media_other_key_can_renew_a_superseded_running_grant_past_its_first_lease() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let a = original(&h, &route).await;
    let rows = || vec![key(FIRST), key(SECOND), key(THIRD)];
    h.set_credentials(media_credentials(rows()));
    let mut b = alternate(&a, "winning-grant");
    b["other_key"]["limited_keys"] = json!([FIRST, THIRD]);
    grant(&h, &route, &b, SECOND).await;
    let mut c = alternate(&a, "superseded-grant");
    c["other_key"]["limited_keys"] = json!([FIRST, SECOND]);
    grant(&h, &route, &c, THIRD).await;
    for (params, event) in [(&b, "start-winner"), (&c, "start-superseded")] {
        ok(&route, "route.account_observe", &json!({"kind":"admission_started", "admission_id":params["admission_id"], "event_id":event})).await;
    }
    let started_b = stored(&h, &b);
    let started_c = stored(&h, &c);
    assert_eq!(started_b.state, "started");
    assert_eq!(started_c.state, "started");
    let current = active_affinity(&h, &started_c);
    assert_eq!(current[0], started_b.pin_id);
    let binding = serving(&h, &a);
    assert_eq!(binding["credentialId"], THIRD);

    let _clock = crate::InjectedClock::set(START + 125_000);
    let h = reopen(&h);
    h.set_credentials(media_credentials(rows()));
    let route = h.bind(reserved("colliculus"), None).await;
    let mut r = admission("renew-superseded", &Value::Null);
    r["mode"] = json!("renew");
    r["expected_pin"] = json!({"id":started_c.pin_id, "generation":started_c.pin_generation});
    let answer = ok(&route, "route.account_for", &r).await;
    let renewed = stored(&h, &c);
    assert_eq!(answer["account"]["credential_id"], THIRD);
    assert_eq!(answer["pin"]["id"], started_c.pin_id);
    assert_eq!(answer["pin"]["generation"], started_c.pin_generation);
    assert_eq!(
        answer["pin"]["lease_valid_until_ms"],
        (START + 245_000) as i64
    );
    assert_eq!(renewed.lease_valid_until, (START + 245_000) as i64);
    assert_eq!(
        renewed.admission_valid_until,
        started_c.admission_valid_until
    );
    assert_eq!(active_affinity(&h, &renewed), current);
    assert_eq!(serving(&h, &a), binding);
    release(&route, "renew-superseded", false, false).await;
    assert_eq!(stored(&h, &c), renewed);
    ok(&route, "route.account_observe", &json!({"kind":"run_finished", "event_id":"finish-superseded", "admission_id":c["admission_id"]})).await;
    assert_eq!(stored(&h, &r).state, "finished");
    assert_eq!(stored(&h, &c).state, "finished");
    assert_eq!(stored(&h, &b), started_b);
    assert_eq!(active_affinity(&h, &renewed), current);
}

#[tokio::test]
async fn media_other_key_refusals_never_authorize_decision_owner_observations() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let owner = h.bind(reserved("callosum"), None).await;
    let media = h.bind(reserved("colliculus"), None).await;
    let mut pick = request();
    pick["consumer"] = json!("colliculus.voice_message");
    let decision = selected(&owner, &pick).await["decision_id"].clone();
    let a = admission("owner-original", &decision);
    ok(&media, "route.account_for", &a).await;

    let declined = alternate(&a, "owner-refusal");
    h.store()
        .with_writer_for_test(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER reject_refusal BEFORE INSERT ON routing_v1_admission
         WHEN NEW.admission_id = 'owner-refusal'
         BEGIN SELECT RAISE(ABORT, 'forced refusal write failure'); END;",
            )
        })
        .unwrap();
    refused(&media, &declined, "account_selection_unavailable").await;
    assert!(h
        .store()
        .v1_admission(PRINCIPAL, "owner-refusal")
        .unwrap()
        .is_none());
    h.store()
        .with_writer_for_test(|conn| conn.execute_batch("DROP TRIGGER reject_refusal"))
        .unwrap();
    assert_eq!(
        refused(&media, &declined, "no_other_key").await,
        json!({"keys_exhausted":true})
    );
    h.set_credentials(media_credentials(vec![key(FIRST), key(SECOND)]));
    let granted = alternate(&a, "owner-grant");
    grant(&h, &media, &granted, SECOND).await;
    assert_eq!(serving(&h, &a)["credentialId"], FIRST);

    let h = reopen(&h);
    h.set_credentials(media_credentials(vec![key(FIRST), key(SECOND)]));
    let owner = h.bind(reserved("callosum"), None).await;
    let blocks = || {
        crate::account_state::snapshot(h.store())
            .unwrap()
            .blocks
            .clone()
    };
    let before = blocks();
    let mut observation = json!({"event_id":"owner-observed-refusal", "kind":"credential_refused",
        "decision_id":decision, "admission_id":"owner-refusal"});
    let (frame, denial) = owner.call("route.account_observe", &observation).await;
    assert_eq!(frame, FrameType::Error, "{denial}");
    assert_eq!(denial["code"], "account_not_authorized");
    assert_eq!(blocks(), before);
    observation["event_id"] = json!("owner-observed-grant");
    observation["admission_id"] = json!("owner-grant");
    let accepted = ok(&owner, "route.account_observe", &observation).await;
    assert_eq!(accepted["observation"]["bound"], true);
    assert_ne!(blocks(), before);
    for route in [&owner, &h.bind(reserved("colliculus"), None).await] {
        let (frame, explanation) = route
            .call("route.explain", &json!({"decision_id":decision}))
            .await;
        assert_eq!(frame, FrameType::Error, "{explanation}");
        assert_eq!(explanation["code"], "unknown_decision");
    }
}
