use super::super::describe::with_candidate_capabilities;
use super::*;

pub(super) const PRINCIPAL: &str = "reserved:colliculus";
pub(super) const START: u64 = 1_800_000_000_000;

pub(super) fn admission(id: &str, decision: &Value) -> Value {
    let mut params = json!({
        "provider":"media-vendor", "model":"remote", "conversation_key":"fixture-job",
        "admission_id":id, "hold_wait_max_s":0
    });
    if !decision.is_null() {
        params["decision_id"] = decision.clone();
    }
    params
}

pub(super) fn alternate(original: &Value, id: &str) -> Value {
    let mut params = admission(id, &original["decision_id"]);
    params["conversation_key"] = original["conversation_key"].clone();
    params["other_key"] =
        json!({"admission_id": original["admission_id"], "limited_keys":["opaque-media"]});
    params
}

pub(super) async fn ok(route: &Route, method: &str, params: &Value) -> Value {
    let (frame, answer) = route.call(method, params).await;
    assert_eq!(frame, FrameType::Response, "{method} {params}: {answer}");
    answer["result"].clone()
}

pub(super) async fn refused(route: &Route, params: &Value, code: &str) -> Value {
    let (frame, answer) = route.call("route.account_for", params).await;
    assert_eq!(frame, FrameType::Error, "{params}: {answer}");
    assert_eq!(answer["code"], code, "{params}: {answer}");
    answer["detail"].clone()
}

pub(super) fn stored(h: &Harness, params: &Value) -> striatum_store::AccountAdmissionRow {
    let id = params["admission_id"].as_str().unwrap();
    crate::account_state::open_preflight_admission(h.store(), PRINCIPAL, id, START as i64)
        .unwrap()
        .or_else(|| {
            crate::account_state::closed_admission(h.store(), PRINCIPAL, id)
                .unwrap()
                .map(|replay| replay.row)
        })
        .unwrap()
}

pub(super) fn reopen(h: &Harness) -> Arc<Harness> {
    let checkpoint = cortexkit_test_support::ScratchDir::new("media-original-reopen");
    let state = h.store_path();
    for (source, name) in [
        (state.clone(), "store.db"),
        (state.with_file_name("history.db"), "history.db"),
    ] {
        rusqlite::Connection::open(source)
            .unwrap()
            .execute("VACUUM INTO ?1", [checkpoint.join(name).to_str().unwrap()])
            .unwrap();
    }
    let h = Harness::from_template("media-original-reopened", &checkpoint.join("store.db"));
    configure(&h, vec![engine("remote", false)], &["callosum"]);
    h
}

#[tokio::test]
async fn stores_media_metadata_without_exposing_it_and_treats_an_old_reply_as_unknown() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let pick = selected(&route, &request()).await;
    let bound = h
        .store()
        .bound_decision(pick["decision_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    other_key_entry::record_decision_kind(
        &h,
        &bound,
        "older-engine",
        "colliculus",
        "remote",
        striatum_store::DecisionKind::Engine { work: None },
    );
    let original = admission("old-original", &pick["decision_id"]);
    let mut restricted = original.clone();
    let unbound = admission("unbound", &Value::Null);
    let account = ok(&route, "route.account_for", &unbound).await["account"]["account_id"].clone();
    restricted["pool"] = json!("fixture-pool");
    restricted["requested_account"] = json!({"credential_id":"opaque-media"});
    restricted["candidates"] = json!({"view_digest":"synthetic-opaque-media-true", "accounts":[{"account_id":account, "credential_id":"opaque-media"}]});
    let answer = ok(&route, "route.account_for", &restricted).await;
    assert!(answer.get("_media_admission").is_none());
    assert_eq!(ok(&route, "route.account_for", &restricted).await, answer);
    let mut reply: Value = serde_json::from_str(&stored(&h, &original).reply_json).unwrap();
    assert_eq!(
        reply["_media_admission"],
        json!({
            "kind":"media", "provider":"media-vendor", "engine":"remote", "decision_id":pick["decision_id"],
            "effective_tier":"standard", "chosen_tier":"standard", "pool":"fixture-pool",
            "contacted_provider":false,
            "restriction":{"candidates":restricted["candidates"]["accounts"], "requested_account":{"account_id":null,"credential_id":"opaque-media"}}
        })
    );
    reply.as_object_mut().unwrap().remove("_media_admission");
    for (id, decision, kind) in [
        ("unbound", Value::Null, "unbound"),
        ("other", json!("older-engine"), "other"),
    ] {
        let params = admission(id, &decision);
        let answer = ok(&route, "route.account_for", &params).await;
        assert!(answer.get("_media_admission").is_none());
        let stored: Value = serde_json::from_str(&stored(&h, &params).reply_json).unwrap();
        assert_eq!(stored["_media_admission"]["kind"], kind);
        assert_eq!(
            stored["_media_admission"]["restriction"],
            json!({"candidates":null,"requested_account":null})
        );
    }
    h.store().with_writer_for_test(|conn| conn.execute(
        "UPDATE account_admission SET reply_json = ?1 WHERE principal = ?2 AND admission_id = 'old-original'",
        rusqlite::params![reply.to_string(), PRINCIPAL],
    )).unwrap();
    let h = reopen(&h);
    let route = h.bind(reserved("colliculus"), None).await;
    assert_eq!(ok(&route, "route.account_for", &restricted).await, answer);
    with_candidate_capabilities(&["media_other_key"], async {
        let params = alternate(&restricted, "for-legacy-original");
        assert!(refused(&route, &params, "no_other_key")
            .await
            .get("keys_exhausted")
            .is_none());
        assert!(h
            .store()
            .v1_admission(PRINCIPAL, "for-legacy-original")
            .unwrap()
            .is_some());
    })
    .await;
}

#[tokio::test]
async fn original_must_match_the_job_and_still_be_held() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let pick = selected(&route, &request()).await;
    let other_pick = selected(&route, &request()).await;
    with_candidate_capabilities(&["media_other_key"], async {
        let mut original = admission("original", &pick["decision_id"]);
        original["pool"] = json!("fixture-pool");
        let granted = ok(&route, "route.account_for", &original).await;
        let followup = alternate(&original, "followup");
        let exhausted = refused(&route, &followup, "no_other_key").await;
        assert_eq!(exhausted["keys_exhausted"], true);
        assert!(h.store().v1_admission(PRINCIPAL, "followup").unwrap().is_some());
        assert_eq!(refused(&route, &followup, "no_other_key").await, exhausted);
        let mut conflict = followup;
        conflict["other_key"]["limited_keys"] = json!(["opaque-media", "another-key"]);
        refused(&route, &conflict, "admission_conflict").await;
        let followup = alternate(&original, "validation-followup");
        for (field, value) in [
            ("conversation_key", json!("different-job")),
            ("decision_id", other_pick["decision_id"].clone()),
            ("service_tier", json!("fast")),
            ("pool", json!("different-pool")),
        ] {
            let mut params = followup.clone();
            params[field] = value;
            assert_eq!(refused(&route, &params, "invalid_request").await["field"], "other_key.admission_id", "{field}");
        }
        let mut params = followup.clone();
        params["other_key"]["limited_keys"] = json!(["not-the-original-key"]);
        assert_eq!(refused(&route, &params, "invalid_request").await["field"], "other_key.limited_keys");

        for mode in ["renew", "reassign"] {
            let mut changed = admission(mode, &pick["decision_id"]);
            changed["mode"] = json!(mode);
            changed["expected_pin"] = json!({"id":granted["pin"]["id"],"generation":granted["pin"]["generation"]});
            ok(&route, "route.account_for", &changed).await;
            assert_eq!(refused(&route, &alternate(&changed, "validation-followup"), "invalid_request").await["field"], "other_key.admission_id", "{mode}");
        }

        for kind in ["admission_started", "run_finished", "released"] {
            let mut params = admission(kind, &pick["decision_id"]);
            params["conversation_key"] = json!(kind);
            ok(&route, "route.account_for", &params).await;
            if kind == "released" {
                assert_eq!(ok(&route, "route.account_release", &json!({"admission_id":kind})).await["release"]["released"], true);
            } else {
                ok(&route, "route.account_observe", &json!({"kind":kind,"event_id":kind,"admission_id":kind,"run_id":"fixture-run"})).await;
            }
            assert_eq!(refused(&route, &alternate(&params, "validation-followup"), "invalid_request").await["field"], "other_key.admission_id", "{kind}");
        }
        // The reservation is still unswept. Check the boundary just after
        // the replay preflight, before handing the validation to the writer.
        let deadline = stored(&h, &original).admission_valid_until;
        let _preflight = crate::InjectedClock::set(deadline as u64 - 1);
        crate::account_selection::admission::after_roster_prepared("v1-replay-checked:validation-followup", move || {
            crate::routing_clock::INJECTED_NOW_MS.with(|clock| clock.set(Some(deadline as u64)));
        });
        assert_eq!(refused(&route, &followup, "invalid_request").await["field"], "other_key.admission_id");
        assert_eq!(stored(&h, &original).state, "reserved");
        assert!(h.store().v1_admission(PRINCIPAL, "validation-followup").unwrap().is_none());
    }).await;
}

#[tokio::test]
async fn only_bound_provider_contact_bars_a_held_original_even_after_reopening() {
    let _clock = crate::InjectedClock::set(START);
    for (fields, bound) in [
        (
            json!({"kind":"attempt","run_id":"fixture-run","served_account_id":"wrong-account"}),
            false,
        ),
        (json!({"kind":"attempt","run_id":"fixture-run"}), true),
        (
            json!({"kind":"account_limit_exhausted","limit_window":"credit"}),
            true,
        ),
        (
            json!({"kind":"transient_backoff","retry_at_ms":START + 60_000}),
            true,
        ),
        (
            json!({"kind":"credential_refused","credential_id":"opaque-media"}),
            true,
        ),
        (
            json!({"kind":"scoped_not_found","credential_id":"opaque-media","view_digest":"synthetic-opaque-media-true"}),
            true,
        ),
        (
            json!({"kind":"model_retired","provider":"media-vendor","model":"remote","provider_code":"ModelDeprecated","status":410}),
            true,
        ),
    ] {
        let h = setup(vec![engine("remote", false)]);
        let route = h.bind(reserved("colliculus"), None).await;
        let pick = selected(&route, &request()).await;
        let original = admission("observed-original", &pick["decision_id"]);
        let answer = ok(&route, "route.account_for", &original).await;
        let mut report = fields.clone();
        report["admission_id"] = original["admission_id"].clone();
        report["event_id"] = json!("fixture-event");
        assert_eq!(
            ok(&route, "route.account_observe", &report).await["observation"]["bound"],
            bound,
            "{report}"
        );
        let row = stored(&h, &original);
        assert_eq!(row.state, "reserved", "{report}");
        if report["kind"] == "attempt" {
            assert_eq!(row.last_observed_at, Some(START as i64), "{report}");
        }
        crate::account_state::assert_published_equals_fresh_load(
            h.store(),
            "after bound or unbound contact",
        );
        let reopened = reopen(&h);
        let route_after = reopened.bind(reserved("colliculus"), None).await;
        with_candidate_capabilities(&["media_other_key"], async {
            for route in [&route, &route_after] {
                let params = alternate(&original, "after-observation");
                if bound {
                    assert_eq!(
                        refused(route, &params, "invalid_request").await["field"],
                        "other_key.admission_id",
                        "{report}"
                    );
                } else {
                    let exhausted = refused(route, &params, "no_other_key").await;
                    assert_eq!(exhausted["keys_exhausted"], true);
                    assert_eq!(refused(route, &params, "no_other_key").await, exhausted);
                }
                assert_eq!(ok(route, "route.account_for", &original).await, answer);
            }
        })
        .await;
    }
}

pub(in crate::routing_v1) async fn writer_witness() {
    let h = setup(vec![engine("remote", false)]);
    super::super::consumers::replace_catalog(&json!([
        {"module_id":"colliculus", "nonce_verified":true, "role_declarations":{
            "media-provider/v1":{"engines":[engine("remote", false)]}
        }},
        {"module_id":"example-media-caller", "nonce_verified":true, "role_declarations":{
            "media-provider/v1":{"engines":[engine("remote", false)]}
        }}
    ]));
    let route = h.bind(reserved("colliculus"), None).await;
    let foreign = h.bind(reserved("example-media-caller"), None).await;
    let pick = selected(&route, &request()).await;
    let original = admission("own-original", &pick["decision_id"]);
    ok(&route, "route.account_for", &original).await;
    ok(
        &foreign,
        "route.account_for",
        &admission("foreign-original", &Value::Null),
    )
    .await;
    with_candidate_capabilities(&["media_other_key"], async {
        for (original_id, id) in [("foreign-original", "missing-original"), ("missing-original", "named-refusal")] {
            let mut params = alternate(&original, id);
            params["other_key"]["admission_id"] = json!(original_id);
            let detail = refused(&route, &params, "no_other_key").await;
            assert!(detail.get("keys_exhausted").is_none());
            assert!(h.store().v1_admission(PRINCIPAL, id).unwrap().is_some());
            assert_eq!(refused(&route, &params, "no_other_key").await, detail);
            crate::account_state::assert_published_equals_fresh_load(h.store(), id);
        }
        let exhausted = alternate(&original, "all-applicable-keys-limited");
        let detail = refused(&route, &exhausted, "no_other_key").await;
        assert_eq!(detail["keys_exhausted"], true);
        assert!(h.store().v1_admission(PRINCIPAL, "all-applicable-keys-limited").unwrap().is_some());
        let report = json!({"kind":"attempt","event_id":"fixture-witness-event","admission_id":"own-original","run_id":"fixture-run"});
        assert_eq!(ok(&route, "route.account_observe", &report).await["observation"]["bound"], true);
        assert_eq!(refused(&route, &exhausted, "no_other_key").await, detail);
        let followup = alternate(&original, "followup-after-contact");
        assert_eq!(refused(&route, &followup, "invalid_request").await["field"], "other_key.admission_id");
        crate::account_state::assert_published_equals_fresh_load(h.store(), "after a media contact write");
    }).await;
}

#[tokio::test]
async fn refuses_foreign_original_and_ids_without_an_allocator_row() {
    let _clock = crate::InjectedClock::set(START);
    writer_witness().await;
}
