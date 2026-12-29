use super::super::describe::with_candidate_capabilities;
use super::other_key_original::{
    admission, alternate, ok, refused, reopen, stored, PRINCIPAL, START,
};
use super::*;

pub(super) const FIRST: &str = "opaque-media";
pub(super) const SECOND: &str = "opaque-backup";
pub(super) const THIRD: &str = "opaque-third";

fn read_value(h: &Harness, sql: &str, params: impl rusqlite::Params) -> Value {
    let conn = rusqlite::Connection::open(h.store_path()).unwrap();
    let value: String = conn.query_row(sql, params, |r| r.get(0)).unwrap();
    serde_json::from_str(&value).unwrap()
}

pub(super) fn active_affinity(
    h: &Harness,
    original: &striatum_store::AccountAdmissionRow,
) -> Value {
    read_value(
        h,
        "SELECT json_array(pin_id, pin_generation, provider, affinity_model, account_id,
                 credential_id, credential_binding_revision, policy_version, initial_demand_bytes,
                 created_at, last_used_at, expires_at, lease_valid_until)
         FROM account_affinity WHERE principal=?1 AND conversation_hash=?2 AND provider=?3",
        rusqlite::params![
            original.principal,
            original.conversation_hash,
            original.provider
        ],
    )
}

pub(super) fn serving(h: &Harness, original: &Value) -> Value {
    read_value(
        h,
        "SELECT provider_identity_json FROM model_route_decisions WHERE id=?1",
        [original["decision_id"].as_str().unwrap()],
    )
}

pub(super) async fn grant(h: &Harness, route: &Route, params: &Value, credential: &str) -> Value {
    let original = json!({"admission_id":params["other_key"]["admission_id"]});
    let original_row = stored(h, &original);
    let affinity = active_affinity(h, &original_row);
    let answer = ok(route, "route.account_for", params).await;
    assert_eq!(answer["account"]["credential_id"], credential);
    assert!(!params["other_key"]["limited_keys"]
        .as_array()
        .unwrap()
        .contains(&json!(credential)));
    assert_eq!(answer["account"]["provider"], params["provider"]);
    let row = stored(h, params);
    assert_eq!(json!(row.provider), params["provider"]);
    assert_eq!(json!(row.model), params["model"]);
    assert_ne!(row.pin_id, original_row.pin_id);
    assert_eq!(answer["pin"]["id"], row.pin_id);
    assert_eq!(answer["pin"]["generation"], row.pin_generation);
    assert_eq!(read_value(h,
        "SELECT json_array(pin_generation, account_id, credential_id) FROM account_pin WHERE pin_id=?1",
        [&row.pin_id],
    ), json!([row.pin_generation, row.account_id, row.credential_id]));
    assert_eq!(
        answer["pin"]["affinity_expires_at_ms"],
        row.lease_valid_until
    );
    assert_eq!(answer["pin"]["lease_valid_until_ms"], row.lease_valid_until);
    assert_eq!(
        answer["pin"]["admission_valid_until_ms"],
        row.admission_valid_until
    );
    assert_eq!(row.admission_valid_until, row.committed_at + 60_000);
    assert_eq!(row.lease_valid_until, row.committed_at + 120_000);
    assert_eq!(original_row.state, "reserved");
    assert_eq!(stored(h, &original), original_row);
    assert_eq!(active_affinity(h, &original_row), affinity);
    assert!(answer.get("_media_admission").is_none());
    assert!(answer.get("budget_hold").is_none());
    assert_eq!(ok(route, "route.account_for", params).await, answer);
    assert_eq!(stored(h, params), row);
    answer
}

pub(super) async fn release(route: &Route, id: &str, released: bool, lease_ended: bool) {
    let answer = ok(route, "route.account_release", &json!({"admission_id":id})).await;
    assert_eq!(answer["release"]["released"], released, "{answer}");
    assert_eq!(answer["release"]["lease_ended"], lease_ended, "{answer}");
}

pub(super) async fn original(h: &Harness, route: &Route) -> Value {
    let decision = selected(route, &request()).await;
    let params = admission("original", &decision["decision_id"]);
    assert_eq!(
        ok(route, "route.account_for", &params).await["account"]["credential_id"],
        FIRST
    );
    assert_eq!(serving(h, &params)["credentialId"], FIRST);
    params
}

#[tokio::test]
async fn alternate_grants_keep_their_own_pins_and_the_active_baseline() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let a = original(&h, &route).await;
    let original_row = stored(&h, &a);
    let baseline = active_affinity(&h, &original_row);
    let serving_a = serving(&h, &a);
    assert_eq!(serving_a["accountRef"], original_row.account_id);
    h.set_credentials(media_credentials(vec![key(FIRST), key(SECOND)]));

    with_candidate_capabilities(&["media_other_key"], async {
        let _later = crate::InjectedClock::set(START + 7_123);
        let b = alternate(&a, "grant-b");
        let answer_b = grant(&h, &route, &b, SECOND).await;
        let row_b = stored(&h, &b);
        assert_eq!(row_b.committed_at, START as i64 + 7_123);
        assert_eq!(row_b.pin_generation, original_row.pin_generation + 1);
        let reply: Value = serde_json::from_str(&row_b.reply_json).unwrap();
        assert_eq!(
            reply["_media_admission"]["provisional_pin"],
            json!({
                "baseline":{"id":original_row.pin_id,"generation":original_row.pin_generation},
                "affinity_model": baseline[3], "policy_version": baseline[7]
            })
        );

        h.set_credentials(media_credentials(vec![key(FIRST), key(SECOND), key(THIRD)]));
        let mut from_a = alternate(&a, "grant-from-a");
        from_a["other_key"]["limited_keys"] = json!([FIRST, SECOND]);
        let answer_from_a = grant(&h, &route, &from_a, THIRD).await;
        assert_eq!(answer_from_a["pin"]["generation"], row_b.pin_generation + 1);
        assert_eq!(serving(&h, &a), serving_a);
        release(&route, "original", true, true).await;
        let after_release = active_affinity(&h, &original_row);
        assert_eq!(after_release[0], baseline[0]);
        assert_eq!(stored(&h, &b), row_b);
        let h = reopen(&h);
        h.set_credentials(media_credentials(vec![key(FIRST), key(SECOND), key(THIRD)]));
        let route = h.bind(reserved("colliculus"), None).await;
        assert_eq!(active_affinity(&h, &original_row), after_release);
        assert_eq!(serving(&h, &a), serving_a);
        assert_eq!(ok(&route, "route.account_for", &b).await, answer_b);

        let mut from_b = alternate(&b, "grant-from-b");
        from_b["other_key"]["limited_keys"] = json!([FIRST, SECOND]);
        let answer_from_b = grant(&h, &route, &from_b, THIRD).await;
        assert_ne!(answer_from_a["pin"]["id"], answer_from_b["pin"]["id"]);
        let row_c = stored(&h, &from_b);
        release(&route, "grant-b", true, true).await;
        assert_eq!(stored(&h, &b).lease_valid_until, START as i64 + 7_123);
        release(&route, "grant-b", false, false).await;
        assert_eq!(stored(&h, &from_b), row_c);
        assert_eq!(active_affinity(&h, &original_row), after_release);
        assert_eq!(serving(&h, &a), serving_a);
        crate::account_state::assert_published_equals_fresh_load(
            h.store(),
            "after a chained grant and release",
        );
    })
    .await;
}

#[tokio::test]
async fn two_provisional_pins_share_one_conversation_slot_after_reopen() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let caps = |h: &Harness| {
        h.edit_config(|config| {
        config["concurrency"] = json!({"enforcement_enabled":true,"providers":{"media-vendor":{"limit":1,"scope":"account"}}});
    })
    };
    caps(&h);
    let route = h.bind(reserved("colliculus"), None).await;
    let a = original(&h, &route).await;
    h.set_credentials(media_credentials(vec![key(FIRST), key(SECOND)]));
    with_candidate_capabilities(&["media_other_key"], async {
        let b = alternate(&a, "shared-b");
        let c = alternate(&a, "shared-c");
        let b_answer = grant(&h, &route, &b, SECOND).await;
        let c_answer = grant(&h, &route, &c, SECOND).await;
        assert_ne!(b_answer["pin"]["id"], c_answer["pin"]["id"]);
        let mut stranger = admission("other-reservation", &Value::Null);
        stranger["conversation_key"] = json!("other-conversation");
        stranger["requested_account"] = json!({"credential_id":SECOND});
        refused(&route, &stranger, "no_route").await;

        let h = reopen(&h);
        caps(&h);
        h.set_credentials(media_credentials(vec![key(FIRST), key(SECOND)]));
        let route = h.bind(reserved("colliculus"), None).await;
        refused(&route, &stranger, "no_route").await;
        let reserved_c = stored(&h, &c);
        release(&route, "shared-b", true, true).await;
        assert_eq!(stored(&h, &c), reserved_c);
        refused(&route, &stranger, "no_route").await;
        release(&route, "shared-c", true, true).await;
        assert_eq!(
            ok(&route, "route.account_for", &stranger).await["account"]["credential_id"],
            SECOND
        );
        crate::account_state::assert_published_equals_fresh_load(
            h.store(),
            "after releasing both shared grants",
        );
    })
    .await;
}

#[tokio::test]
async fn lapsed_grant_does_not_change_the_original_or_revive_after_reopen() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let a = original(&h, &route).await;
    let control = reopen(&h);
    let control_route = control.bind(reserved("colliculus"), None).await;
    h.set_credentials(media_credentials(vec![key(FIRST), key(SECOND)]));
    with_candidate_capabilities(&["media_other_key"], async {
        let b = alternate(&a, "lapsed-b");
        let b_answer = grant(&h, &route, &b, SECOND).await;
        let held_a = stored(&h, &a);
        let affinity = active_affinity(&h, &held_a);
        let binding = serving(&h, &a);
        let mut from_b = alternate(&b, "from-lapsed-b");
        from_b["other_key"]["limited_keys"] = json!([SECOND]);
        let mut renew = admission("renew-lapsed-b", &Value::Null);
        renew["mode"] = json!("renew");
        renew["expected_pin"] =
            json!({"id":b_answer["pin"]["id"],"generation":b_answer["pin"]["generation"]});
        let _lapse = crate::InjectedClock::set(START + 60_000);

        let report = json!({"kind":"admission_started", "event_id":"fixture-start-late", "admission_id":"original", "run_id":"fixture-run"});
        let control_result = ok(&control_route, "route.account_observe", &report).await;
        let late_a = stored(&control, &a);
        assert!(late_a.started_late);

        let reloaded = reopen(&h);
        reloaded.set_credentials(media_credentials(vec![key(FIRST), key(SECOND)]));
        let fresh = reloaded.bind(reserved("colliculus"), None).await;
        for (h, route) in [(&h, &route), (&reloaded, &fresh)] {
            assert_eq!(
                refused(route, &from_b, "invalid_request").await["field"],
                "other_key.admission_id"
            );
            refused(route, &renew, "pin_generation_conflict").await;
            assert_eq!(ok(route, "route.account_for", &b).await, b_answer);
            assert_eq!(active_affinity(h, &held_a), affinity);
            assert_eq!(serving(h, &a), binding);
            assert_eq!(stored(h, &a), held_a);
            release(route, "lapsed-b", true, false).await;
            assert_eq!(stored(h, &b).lease_valid_until, START as i64 + 60_000);
            assert_eq!(active_affinity(h, &held_a), affinity);
            assert_eq!(stored(h, &a), held_a);
            let observed = ok(route, "route.account_observe", &report).await;
            for field in ["bound", "duplicate", "effects"] {
                assert_eq!(observed["observation"][field], control_result["observation"][field]);
            }
            assert_eq!(stored(h, &a), late_a);
            assert_eq!(active_affinity(h, &late_a), active_affinity(&control, &late_a));
            release(route, "original", false, false).await;
        }
    })
    .await;
}

#[tokio::test]
async fn grant_and_pin_roll_back_when_the_first_answer_cannot_be_recorded() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let a = original(&h, &route).await;
    let held_a = stored(&h, &a);
    let affinity = active_affinity(&h, &held_a);
    h.set_credentials(media_credentials(vec![key(FIRST), key(SECOND)]));
    h.store()
        .with_writer_for_test(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER reject_grant BEFORE INSERT ON routing_v1_admission
         WHEN NEW.admission_id = 'rollback-grant'
         BEGIN SELECT RAISE(ABORT, 'forced grant write failure'); END;",
            )
        })
        .unwrap();
    with_candidate_capabilities(&["media_other_key"], async {
        let b = alternate(&a, "rollback-grant");
        refused(&route, &b, "account_selection_unavailable").await;
        assert!(h
            .store()
            .v1_admission(PRINCIPAL, "rollback-grant")
            .unwrap()
            .is_none());
        assert!(crate::account_state::open_preflight_admission(
            h.store(),
            PRINCIPAL,
            "rollback-grant",
            START as i64
        )
        .unwrap()
        .is_none());
        assert_eq!(active_affinity(&h, &held_a), affinity);
        crate::account_state::assert_published_equals_fresh_load(
            h.store(),
            "after rollback of a provisional grant",
        );
        h.store()
            .with_writer_for_test(|conn| conn.execute_batch("DROP TRIGGER reject_grant"))
            .unwrap();
        let answer = grant(&h, &route, &b, SECOND).await;
        assert_eq!(answer["pin"]["generation"], held_a.pin_generation + 1);
    })
    .await;
}
