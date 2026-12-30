use super::super::describe::with_candidate_capabilities;
use super::other_key_grant::{
    active_affinity, grant, original, release, serving, FIRST, SECOND, THIRD,
};
use super::other_key_original::{admission, alternate, ok, reopen, stored, PRINCIPAL, START};
use super::*;
use striatum_store::{AccountAdmissionRow, AccountCommandKind};

fn listing(h: &Harness) {
    h.set_credentials(media_credentials(vec![key(FIRST), key(SECOND), key(THIRD)]));
}

fn backup_request(original: &Value, id: &str) -> Value {
    let mut request = alternate(original, id);
    request["other_key"]["limited_keys"] = json!([FIRST, THIRD]);
    request
}

fn renew_request(owner: &Value, pin: &AccountAdmissionRow, id: &str) -> Value {
    let mut request = owner.clone();
    request.as_object_mut().unwrap().remove("other_key");
    request["mode"] = json!("renew");
    request["admission_id"] = json!(id);
    request["expected_pin"] = json!({"id":pin.pin_id, "generation":pin.pin_generation});
    request
}

fn charged_demand(h: &Harness, owner: &AccountAdmissionRow) -> u64 {
    h.store()
        .account_read(|tx| {
            Ok(tx
                .demand(&owner.provider, &owner.account_id, None)?
                .iter()
                .map(|row| row.request_bytes)
                .sum())
        })
        .unwrap()
}

fn assert_history_demand_and_attachment(h: &Harness, request: &Value, owner: Option<&str>) {
    let row = stored(h, request);
    let from_reply = striatum_store::attached_renewal_owner(&row.reply_json);
    assert_eq!(from_reply.as_deref(), owner);
    let group = h
        .store()
        .account_read(|tx| tx.load_admission_group())
        .unwrap();
    let historical = group
        .admissions
        .into_iter()
        .find(|scan| {
            scan.latest.principal == row.principal && scan.latest.admission_id == row.admission_id
        })
        .unwrap();
    assert_eq!(historical.attached_renewal, from_reply.is_some());
    assert_eq!(historical.request_bytes, row.request_bytes);
    assert_eq!(historical.charged, row.charged);
}

#[tokio::test]
async fn media_renewal_extends_the_one_original_past_its_first_deadline() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let a = original(&h, &route).await;
    listing(&h);
    let first = stored(&h, &a);
    let before_demand = charged_demand(&h, &first);
    let ra = renew_request(&a, &first, "renewed-original");
    let answer = {
        let _clock = crate::InjectedClock::set(START + 10_000);
        crate::account_selection::admission::after_roster_prepared("renewed-original", || {
            crate::routing_clock::INJECTED_NOW_MS.with(|clock| clock.set(Some(START + 50_000)));
        });
        ok(&route, "route.account_for", &ra).await
    };
    let extended = stored(&h, &a);
    assert_eq!(charged_demand(&h, &first), before_demand);
    assert_history_demand_and_attachment(&h, &a, None);
    assert_history_demand_and_attachment(&h, &ra, Some("original"));
    assert_eq!(extended.admission_valid_until, (START + 110_000) as i64);
    assert_eq!(extended.lease_valid_until, (START + 170_000) as i64);
    assert_eq!(
        answer["pin"]["admission_valid_until_ms"],
        extended.admission_valid_until
    );
    assert_eq!(stored(&h, &ra).request_bytes, 0);

    let _clock = crate::InjectedClock::set(START + 65_000);
    let h = reopen(&h);
    listing(&h);
    let route = h.bind(reserved("colliculus"), None).await;
    assert_eq!(charged_demand(&h, &first), before_demand);
    assert_eq!(ok(&route, "route.account_for", &ra).await, answer);
    assert_eq!(stored(&h, &a), extended);
    with_candidate_capabilities(&["media_other_key"], async {
        grant(
            &h,
            &route,
            &backup_request(&a, "grant-after-original-deadline"),
            SECOND,
        )
        .await;
    })
    .await;
    let ra_start = observe(
        &route,
        &report(&ra, "admission_started", "renewal-start-ignored"),
    )
    .await;
    assert_eq!(ra_start["effects"][0]["effect"], "none");
    release(&route, "renewed-original", false, false).await;
    let ra_finish = observe(
        &route,
        &report(&ra, "run_finished", "renewal-finish-ignored"),
    )
    .await;
    assert_eq!(ra_finish["effects"][0]["effect"], "none");
    assert_eq!(stored(&h, &a), extended);
    observe(
        &route,
        &report(&a, "admission_started", "start-extended-original"),
    )
    .await;
    {
        let _clock = crate::InjectedClock::set(START + 130_000);
        parent(&h, &extended, Some(&extended.account_id), true);
    }
    observe(
        &route,
        &report(&a, "run_finished", "finish-extended-original"),
    )
    .await;
    assert_eq!(stored(&h, &ra).state, "finished");
    assert_history_demand_and_attachment(&h, &ra, Some("original"));
    parent(&h, &extended, None, true);
}

#[tokio::test]
async fn media_renewal_refuses_a_missing_or_signed_out_grant_key() {
    use super::other_key_original::refused;

    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let a = original(&h, &route).await;
    listing(&h);
    with_candidate_capabilities(&["media_other_key"], async {
        let b = backup_request(&a, "grant-with-changing-listing");
        grant(&h, &route, &b, SECOND).await;
        let _clock = crate::InjectedClock::set(START + 20_000);
        for started in [false, true] {
            if started {
                listing(&h);
                observe(
                    &route,
                    &report(&b, "admission_started", "start-after-sign-in"),
                )
                .await;
            }
            let row = stored(&h, &b);
            let baseline = active_affinity(&h, &row);
            let binding = serving(&h, &a);
            for signed_out in [false, true] {
                let mut keys = vec![key(FIRST)];
                if signed_out {
                    let mut login = key(SECOND);
                    login.state = "needs_reauth".into();
                    keys.push(login);
                }
                h.set_credentials(media_credentials(keys));
                let mut r = renew_request(&b, &row, "check-grant-key");
                if !signed_out {
                    r.as_object_mut().unwrap().remove("decision_id");
                }
                refused(&route, &r, "auth_required").await;
                assert_eq!(stored(&h, &b), row);
                assert_eq!(active_affinity(&h, &row), baseline);
                assert_eq!(serving(&h, &a), binding);
            }
        }
    })
    .await;
}

fn media_speed_catalog(h: &Harness, fast_available: bool, rows: Vec<ListedCredential>) {
    use crate::fusiform_catalog::PlaneCatalog;
    use crate::routing_v1::{conformance_tests::publish_runner_serves, runners};

    let wire = "openai.responses";
    h.edit_config(|config| config["runners"] = json!([{"module":"colliculus", "via_vault":true}]));
    let mut credentials = media_credentials(rows);
    let mut model = json!({"existence":"present", "model.type":"transcription"});
    if fast_available {
        for dimension in ["input", "output"] {
            model[format!("rate.{dimension}.mode.fast")] =
                json!({"state":"priced","currency":"USD","units":5,"exponent":0});
        }
    }
    let catalog = json!({"catalog_version":1,"resolved_at_ms":START,
        "models":{"media-vendor/remote":model}});
    credentials
        .wire_apis
        .insert("media-vendor/remote".into(), wire.into());
    credentials.publish_billing_catalog(
        PlaneCatalog::ordinary_test_catalog(&[])
            .with_test_catalog(&serde_json::to_vec(&catalog).unwrap()),
    );
    credentials.publish_plan_prices(&json!({"prices":[]}));
    credentials.runner_declarations.insert(
        "colliculus".into(),
        runners::parse_declaration(&json!({"runner":{"follows_account_choice":true}}))
            .unwrap()
            .unwrap(),
    );
    credentials.runner_service_tiers.insert(
        "colliculus".into(),
        runners::service_tiers_from_describe(&json!({"capabilities":["service_tier"],
            "service_tiers":{(wire):{"levels":["fast"], "served":"reported"}}}))
        .unwrap(),
    );
    publish_runner_serves(
        &mut credentials,
        "colliculus",
        &json!({
            "generation":"media-fast", "entries":[{"provider":"media-vendor", "models":["remote"]}]
        }),
    );
    h.set_credentials(credentials);
}

#[tokio::test]
async fn off_pin_media_renewal_keeps_fast_and_refuses_when_fast_disappears() {
    use super::other_key_original::refused;

    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    media_speed_catalog(&h, true, vec![key(FIRST)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let pick = selected(&route, &request()).await;
    let mut a = admission("fast-original", &pick["decision_id"]);
    a["service_tier"] = json!("fast");
    let answer = ok(&route, "route.account_for", &a).await;
    assert_eq!(answer["account"]["credential_id"], FIRST);
    assert_eq!(answer["service_tier_chosen"], "fast");
    with_candidate_capabilities(&["media_other_key"], async {
        media_speed_catalog(&h, true, vec![key(FIRST), key(SECOND)]);
        let mut b = backup_request(&a, "fast-grant");
        b["service_tier"] = json!("fast");
        let answer = grant(&h, &route, &b, SECOND).await;
        assert_eq!(answer["service_tier_chosen"], "fast");
        let mut r = renew_request(&b, &stored(&h, &b), "fast-renewal");
        r.as_object_mut().unwrap().remove("service_tier");

        let _clock = crate::InjectedClock::set(START + 50_000);
        let h = reopen(&h);
        media_speed_catalog(&h, true, vec![key(FIRST), key(SECOND)]);
        let route = h.bind(reserved("colliculus"), None).await;
        let before = stored(&h, &b);
        let baseline = active_affinity(&h, &before);
        let binding = serving(&h, &a);
        let answer = ok(&route, "route.account_for", &r).await;
        assert_eq!(answer["service_tier_chosen"], "fast");
        assert_eq!(answer["account"]["credential_id"], SECOND);
        assert_eq!(answer["pin"]["id"], before.pin_id);
        assert_eq!(answer["pin"]["generation"], before.pin_generation);
        let extended = stored(&h, &b);
        assert_eq!(extended.admission_valid_until, (START + 110_000) as i64);
        assert_eq!(extended.lease_valid_until, (START + 170_000) as i64);
        assert_eq!(active_affinity(&h, &before), baseline);
        assert_eq!(serving(&h, &a), binding);

        let _clock = crate::InjectedClock::set(START + 55_000);
        media_speed_catalog(&h, false, vec![key(FIRST), key(SECOND)]);
        let mut gone = r.clone();
        gone["admission_id"] = json!("missing-fast-renewal");
        let refusal = refused(&route, &gone, "account_unservable").await;
        assert_eq!(refusal["reason"], "bound_tier_unavailable");
        assert!(h
            .store()
            .v1_admission(PRINCIPAL, "missing-fast-renewal")
            .unwrap()
            .is_none());
        assert_eq!(stored(&h, &b), extended);
        assert_eq!(active_affinity(&h, &before), baseline);
        assert_eq!(serving(&h, &a), binding);

        let _clock = crate::InjectedClock::set(START + 80_000);
        observe(&route, &report(&b, "admission_started", "start-fast-grant")).await;
        let started = stored(&h, &b);
        assert_eq!(started.state, "started");
        assert_eq!(active_affinity(&h, &started)[0], before.pin_id);
        assert_eq!(serving(&h, &a)["credentialId"], SECOND);
        let reply: Value = serde_json::from_str(&started.reply_json).unwrap();
        assert_eq!(reply["_media_admission"]["chosen_tier"], "fast");
    })
    .await;
}

#[tokio::test]
async fn media_renewal_does_not_choose_between_originals_on_one_pin() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let a = original(&h, &route).await;
    let mut second = a.clone();
    second["admission_id"] = json!("second-original");
    ok(&route, "route.account_for", &second).await;
    let before = stored(&h, &a);
    let other = stored(&h, &second);
    assert_eq!(before.pin_id, other.pin_id);
    let _clock = crate::InjectedClock::set(START + 50_000);
    let ra = renew_request(&a, &before, "ambiguous-original-renewal");
    ok(&route, "route.account_for", &ra).await;
    assert_eq!(stored(&h, &a), before);
    assert_eq!(stored(&h, &second), other);
    assert!(striatum_store::attached_renewal_owner(&stored(&h, &ra).reply_json).is_none());
}

#[tokio::test]
async fn media_renewal_contact_belongs_to_the_owner_and_the_renewal_expires_with_it() {
    use super::other_key_original::refused;
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let a = original(&h, &route).await;
    listing(&h);
    with_candidate_capabilities(&["media_other_key"], async {
        let b = backup_request(&a, "contact-owner-grant");
        grant(&h, &route, &b, SECOND).await;
        let r = renew_request(&b, &stored(&h, &b), "contact-attached-renewal");
        let saved = {
            let _clock = crate::InjectedClock::set(START + 50_000);
            ok(&route, "route.account_for", &r).await
        };
        let _clock = crate::InjectedClock::set(START + 70_000);
        let before = stored(&h, &b);
        observe(&route, &report(&r, "attempt", "contact-under-renewal")).await;
        let mut after = stored(&h, &b);
        assert_ne!(after.reply_json, before.reply_json);
        after.reply_json.clone_from(&before.reply_json);
        assert_eq!(after, before);
        let mut again = alternate(&b, "grant-after-renewal-contact");
        again["other_key"]["limited_keys"] = json!([SECOND]);
        assert_eq!(
            refused(&route, &again, "invalid_request").await["field"],
            "other_key.admission_id"
        );
        let _clock = crate::InjectedClock::set(START + 110_000);
        crate::account_writer::tick(h.store(), (START + 110_000) as i64).unwrap();
        assert_eq!(stored(&h, &b).state, "expired");
        assert_eq!(stored(&h, &r).state, "finished");
        assert_no_slot(&h, &before, (START + 110_000) as i64);
        assert_eq!(ok(&route, "route.account_for", &r).await, saved);
        crate::account_state::assert_published_equals_fresh_load(
            h.store(),
            "expired attached renewal",
        );
    })
    .await;
}

#[tokio::test]
async fn media_renewal_extends_an_off_pin_grant_without_moving_or_rebinding() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let a = original(&h, &route).await;
    listing(&h);
    with_candidate_capabilities(&["media_other_key"], async {
        let b = backup_request(&a, "renewable-grant");
        grant(&h, &route, &b, SECOND).await;
        let first = stored(&h, &b);
        release(&route, "original", true, true).await;
        let base = active_affinity(&h, &first);
        let r = renew_request(&b, &first, "renewed-grant");
        let saved = {
            let _clock = crate::InjectedClock::set(START + 50_000);
            ok(&route, "route.account_for", &r).await
        };
        assert_eq!(saved["account"]["credential_id"], SECOND);
        assert_eq!(saved["pin"]["id"], first.pin_id);
        assert_eq!(
            saved["pin"]["affinity_expires_at_ms"],
            (START + 170_000) as i64
        );
        assert_eq!(active_affinity(&h, &first), base);
        assert_eq!(serving(&h, &a)["credentialId"], FIRST);

        let _clock = crate::InjectedClock::set(START + 100_000);
        let h = reopen(&h);
        listing(&h);
        let route = h.bind(reserved("colliculus"), None).await;
        assert_eq!(ok(&route, "route.account_for", &r).await, saved);
        let mut again = renew_request(&b, &first, "renewed-again");
        again.as_object_mut().unwrap().remove("decision_id");
        let answer = ok(&route, "route.account_for", &again).await;
        assert_eq!(
            answer["pin"]["admission_valid_until_ms"],
            (START + 160_000) as i64
        );
        let _clock = crate::InjectedClock::set(START + 130_000);
        observe(
            &route,
            &report(&b, "admission_started", "start-extended-grant"),
        )
        .await;
        let started = stored(&h, &b);
        assert_eq!(started.state, "started");
        assert_eq!(serving(&h, &a)["credentialId"], SECOND);
        let current = renew_request(&b, &started, "renewed-current-grant");
        ok(&route, "route.account_for", &current).await;
        assert_eq!(stored(&h, &b).lease_valid_until, (START + 250_000) as i64);
        assert_eq!(
            stored(&h, &b).admission_valid_until,
            started.admission_valid_until
        );
        let next_decision = selected(&route, &request()).await;
        let mut next = a.clone();
        next["admission_id"] = json!("current-pin-next-job");
        next["decision_id"] = next_decision["decision_id"].clone();
        ok(&route, "route.account_for", &next).await;
        let next_row = stored(&h, &next);
        assert_eq!(next_row.pin_id, started.pin_id);
        let _clock = crate::InjectedClock::set(START + 150_000);
        let next_renewal = renew_request(&next, &next_row, "next-job-renewal");
        ok(&route, "route.account_for", &next_renewal).await;
        assert_eq!(
            stored(&h, &next).admission_valid_until,
            (START + 210_000) as i64
        );
        assert_eq!(stored(&h, &b).lease_valid_until, (START + 270_000) as i64);
        observe(&route, &report(&b, "run_finished", "finish-extended-grant")).await;
        assert_eq!(stored(&h, &r).state, "finished");
        assert_eq!(stored(&h, &again).state, "finished");
        assert_eq!(stored(&h, &current).state, "reserved");
        assert_eq!(stored(&h, &next_renewal).state, "reserved");
        assert_history_demand_and_attachment(&h, &next_renewal, Some("current-pin-next-job"));
        assert_history_demand_and_attachment(&h, &b, None);
        assert_history_demand_and_attachment(&h, &current, None);
        assert_history_demand_and_attachment(&h, &r, Some("renewable-grant"));
        assert_eq!(ok(&route, "route.account_for", &r).await, saved);
    })
    .await;
}

#[tokio::test]
async fn media_renewal_checks_the_decision_against_the_exact_live_pin() {
    use super::other_key_original::refused;

    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let a = original(&h, &route).await;
    listing(&h);
    let different = selected(&route, &request()).await;
    assert_ne!(different["decision_id"], a["decision_id"]);
    with_candidate_capabilities(&["media_other_key"], async {
        let b = backup_request(&a, "decision-grant");
        grant(&h, &route, &b, SECOND).await;
        let before = stored(&h, &b);
        let mut r = renew_request(&b, &before, "decision-renewal");
        r["decision_id"] = different["decision_id"].clone();
        refused(&route, &r, "unknown_decision").await;
        r.as_object_mut().unwrap().remove("decision_id");
        r["expected_pin"]["generation"] = json!(before.pin_generation + 1);
        refused(&route, &r, "pin_generation_conflict").await;
        r["expected_pin"]["generation"] = json!(before.pin_generation);
        r["conversation_key"] = json!("somewhere-else");
        refused(&route, &r, "pin_generation_conflict").await;
        assert_eq!(stored(&h, &b), before);

        let mut credentials = media_credentials(vec![key(FIRST), key(SECOND), key(THIRD)]);
        credentials.engine_clock_offset_ms = 600001;
        h.set_credentials(credentials);
        let mut ordinary = renew_request(&a, &stored(&h, &a), "expired-original-decision");
        refused(&route, &ordinary, "unknown_decision").await;
        ordinary.as_object_mut().unwrap().remove("decision_id");
        ok(&route, "route.account_for", &ordinary).await;
        let r = renew_request(&b, &before, "expired-grant-decision");
        ok(&route, "route.account_for", &r).await;
        observe(
            &route,
            &report(&b, "admission_started", "start-expired-decision-grant"),
        )
        .await;
        let r = renew_request(&b, &before, "expired-current-grant-decision");
        ok(&route, "route.account_for", &r).await;
        observe(
            &route,
            &report(&b, "run_finished", "finish-expired-decision-grant"),
        )
        .await;
        let r = renew_request(&b, &before, "expired-finished-grant-decision");
        refused(&route, &r, "unknown_decision").await;
    })
    .await;
}

#[tokio::test]
async fn expired_media_decision_is_checked_even_when_the_media_listing_is_unusable() {
    use super::other_key_original::refused;

    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let a = original(&h, &route).await;
    listing(&h);
    let different = selected(&route, &request()).await;
    assert_ne!(different["decision_id"], a["decision_id"]);
    with_candidate_capabilities(&["media_other_key"], async {
        let b = backup_request(&a, "grant-before-vault-refusal");
        grant(&h, &route, &b, SECOND).await;

        let h = reopen(&h);
        let route = h.bind(reserved("colliculus"), None).await;
        let original = stored(&h, &a);
        let grant = stored(&h, &b);
        let binding = serving(&h, &a);
        let baseline = active_affinity(&h, &grant);
        for (credentials, code) in [
            (media_credentials(vec![]), "auth_required"),
            (
                media_credentials(vec![key(FIRST)]),
                "account_selection_unavailable",
            ),
        ] {
            let mut credentials = credentials;
            if code == "account_selection_unavailable" {
                credentials
                    .apply_listing(&super::listing(vec![key(FIRST)], true), START - 86_400_000);
            }
            credentials.engine_clock_offset_ms = 600001;
            h.set_credentials(credentials);

            let own = renew_request(&b, &grant, "expired-own-renewal");
            let mut foreign = renew_request(&b, &grant, "expired-different-renewal");
            foreign["decision_id"] = different["decision_id"].clone();
            let on_original = renew_request(&a, &original, "expired-original-renewal");
            refused(&route, &foreign, "unknown_decision").await;
            refused(&route, &on_original, "unknown_decision").await;
            refused(&route, &own, code).await;
            for r in [&own, &foreign, &on_original] {
                assert!(h
                    .store()
                    .v1_admission(PRINCIPAL, r["admission_id"].as_str().unwrap())
                    .unwrap()
                    .is_none());
            }
            assert_eq!(stored(&h, &a), original);
            assert_eq!(stored(&h, &b), grant);
            assert_eq!(serving(&h, &a), binding);
            assert_eq!(active_affinity(&h, &grant), baseline);
        }
    })
    .await;
}

fn report(row: &Value, kind: &str, event: &str) -> Value {
    json!({"kind":kind,"event_id":event,"admission_id":row["admission_id"]})
}

async fn observe(route: &Route, report: &Value) -> Value {
    let response = ok(route, "route.account_observe", report).await;
    assert_eq!(response["observation"]["bound"], true, "{response}");
    let mut observation = response["observation"].clone();
    for effect in observation["effects"].as_array_mut().unwrap() {
        if let Some(encoded) = effect.as_str() {
            *effect = serde_json::from_str::<Value>(encoded).unwrap();
        }
    }
    observation
}

fn assert_no_slot(h: &Harness, row: &AccountAdmissionRow, now: i64) {
    let (provider, account) = (row.provider.clone(), row.account_id.clone());
    let count =
        crate::account_writer::execute(h.store(), AccountCommandKind::Maintenance, move |tx| {
            Ok(tx.inflight_count(
                &provider,
                &account,
                crate::account_state::InflightScope::Account,
                now,
            ))
        })
        .unwrap();
    assert_eq!(count, 0);
}

fn parent(h: &Harness, row: &AccountAdmissionRow, expected: Option<&str>, started: bool) {
    let now = crate::routing_clock::now_ms() as i64;
    let (principal, hash, provider) = (&row.principal, &row.conversation_hash, &row.provider);
    let expected = expected.map(str::to_owned);
    h.store()
        .account_read(|tx| {
            assert_eq!(
                tx.media_parent_used_account(principal, hash, provider, now)?,
                expected
            );
            let affinity = tx.affinity(principal, hash, provider)?.unwrap();
            assert_eq!(tx.pin_has_started(&affinity)?, started);
            Ok(())
        })
        .unwrap();
    let (principal, hash, provider) = (principal.clone(), hash.clone(), provider.clone());
    crate::account_writer::execute(h.store(), AccountCommandKind::Maintenance, move |tx| {
        assert_eq!(
            tx.media_parent_used_account(&principal, &hash, &provider, now)?,
            expected
        );
        let affinity = tx.affinity(&principal, &hash, &provider)?.unwrap();
        assert_eq!(tx.pin_has_started(&affinity)?, started);
        Ok(())
    })
    .unwrap();
    crate::account_state::assert_published_equals_fresh_load(
        h.store(),
        "media parent and pin start state",
    );
}

#[tokio::test]
async fn chained_start_promotes_after_original_and_intermediate_releases() {
    let _clock = crate::InjectedClock::set(START);
    for restart in [false, true] {
        let h = setup(vec![engine("remote", false)]);
        let route = h.bind(reserved("colliculus"), None).await;
        let a = original(&h, &route).await;
        listing(&h);
        with_candidate_capabilities(&["media_other_key"], async {
            let b = backup_request(&a, "intermediate-grant");
            grant(&h, &route, &b, SECOND).await;
            let base = stored(&h, &a);
            parent(&h, &base, Some(&base.account_id), false);
            release(&route, "original", true, true).await;
            let mut c = alternate(&b, "chained-grant");
            c["other_key"]["limited_keys"] = json!([FIRST, SECOND]);
            grant(&h, &route, &c, THIRD).await;
            release(&route, "intermediate-grant", true, true).await;
            let h = if restart { reopen(&h) } else { h.clone() };
            listing(&h);
            let route = h.bind(reserved("colliculus"), None).await;
            parent(&h, &base, None, false);
            let before = stored(&h, &c);
            let at = START + 1_234;
            let _clock = crate::InjectedClock::set(at);
            let mut start = report(&c, "admission_started", "start-chain");
            if !restart {
                start["caller"] = json!({"runner":"colliculus"});
            }
            let observation = observe(&route, &start).await;
            assert_eq!(
                observation["effects"],
                json!([{"effect":"admission_started","late":false}])
            );
            let row = stored(&h, &c);
            assert_eq!(row.state, "started");
            assert_eq!(row.started_at, Some(at as i64));
            let active = active_affinity(&h, &row);
            assert_eq!(active[0], row.pin_id);
            assert_eq!(active[1], row.pin_generation);
            assert_eq!(active[8], row.request_bytes);
            assert_eq!(active[10], at);
            assert_eq!(active[12], before.lease_valid_until);
            assert_eq!(serving(&h, &a)["credentialId"], THIRD);
            assert_eq!(serving(&h, &a)["accountRef"], row.account_id);
            parent(&h, &row, Some(&row.account_id), true);
            assert_eq!(observe(&route, &start).await["duplicate"], true);
            assert_eq!(
                observe(&route, &report(&c, "admission_started", "again-chain")).await["effects"]
                    [0]["effect"],
                "none"
            );
            assert_eq!(active_affinity(&h, &row), active);
            assert_eq!(stored(&h, &c), row);
        })
        .await;
    }
}

#[tokio::test]
async fn siblings_start_once_without_regressing_affinity_or_rebinding_on_redelivery() {
    let _clock = crate::InjectedClock::set(START);
    for (restart, reverse) in [(false, false), (true, false), (false, true), (true, true)] {
        let h = setup(vec![engine("remote", false)]);
        let route = h.bind(reserved("colliculus"), None).await;
        let a = original(&h, &route).await;
        listing(&h);
        with_candidate_capabilities(&["media_other_key"], async {
            let b = backup_request(&a, "sibling-b");
            let mut c = alternate(&a, "sibling-c");
            c["other_key"]["limited_keys"] = json!([FIRST, SECOND]);
            grant(&h, &route, &b, SECOND).await;
            grant(&h, &route, &c, THIRD).await;
            let e = admission("ordinary-before-start", &Value::Null);
            ok(&route, "route.account_for", &e).await;
            assert_eq!(stored(&h, &e).pin_id, stored(&h, &a).pin_id);
            observe(&route, &report(&a, "admission_started", "start-original")).await;
            let h = if restart { reopen(&h) } else { h.clone() };
            listing(&h);
            let route = h.bind(reserved("colliculus"), None).await;
            let (winner, other) = if reverse { (&c, &b) } else { (&b, &c) };
            let start = report(winner, "admission_started", "start-sibling-one");
            observe(&route, &start).await;
            let winner_row = stored(&h, winner);
            let active = active_affinity(&h, &winner_row);
            assert_eq!(active[0], winner_row.pin_id);
            parent(&h, &winner_row, Some(&winner_row.account_id), true);
            observe(
                &route,
                &report(other, "admission_started", "start-sibling-two"),
            )
            .await;
            let other_row = stored(&h, other);
            assert_eq!(other_row.state, "started");
            assert_ne!(other_row.pin_id, winner_row.pin_id);
            assert_eq!(active_affinity(&h, &other_row), active);
            let other_binding = serving(&h, &a);
            assert_eq!(other_binding["credentialId"], other_row.credential_id);
            assert_eq!(other_binding["accountRef"], other_row.account_id);
            assert_eq!(observe(&route, &start).await["duplicate"], true);
            observe(
                &route,
                &report(winner, "admission_started", "redeliver-sibling"),
            )
            .await;
            assert_eq!(serving(&h, &a), other_binding);
            observe(&route, &report(other, "run_finished", "finish-off-pin")).await;
            parent(&h, &winner_row, Some(&winner_row.account_id), true);
            assert_eq!(active_affinity(&h, &other_row), active);
        })
        .await;
    }
}

#[tokio::test]
async fn finish_before_start_binds_the_engine_without_reopening_the_admission() {
    for (restart, newer, with_run, removed_decision) in [
        (false, false, false, false),
        (true, false, true, false),
        (false, true, true, false),
        (true, true, false, false),
        (true, false, true, true),
    ] {
        let _clock = crate::InjectedClock::set(START);
        let h = setup(vec![engine("remote", false)]);
        let route = h.bind(reserved("colliculus"), None).await;
        let a = original(&h, &route).await;
        listing(&h);
        with_candidate_capabilities(&["media_other_key"], async {
            let b = backup_request(&a, "finish-first");
            grant(&h, &route, &b, SECOND).await;
            let held_grant = stored(&h, &b);
            assert_ne!(json!(held_grant.decision_id), a["decision_id"]);
            if newer {
                let mut move_to = admission("ordinary-new-pin", &Value::Null);
                move_to["candidates"] = json!({
                    "view_digest": format!("synthetic-{FIRST},{SECOND},{THIRD}-true"),
                    "accounts": [{"account_id":THIRD,"credential_id":THIRD}]
                });
                ok(&route, "route.account_for", &move_to).await;
                let moved = stored(&h, &move_to);
                assert!(moved.pin_generation > held_grant.pin_generation);
                assert_eq!(active_affinity(&h, &moved)[0], moved.pin_id);
            }
            let before = active_affinity(&h, &held_grant);
            let finish_at = START + 15_000;
            {
                let _clock = crate::InjectedClock::set(finish_at);
                let mut finish = report(&b, "run_finished", "finish-held-grant");
                if with_run { finish["run_id"] = json!("finish-before-start-run"); }
                let observed = observe(&route, &finish).await;
                assert_eq!(observed["effects"], json!([{"effect":"admission_finished"},{"effect":"lease_ended","lease_ended":true}]));
                let finished = stored(&h, &b);
                assert_eq!(finished.finished_at, Some(finish_at as i64));
                assert_eq!(finished.lease_valid_until, finish_at as i64);
                assert_eq!(finished.run_id, None);
                assert_eq!(active_affinity(&h, &held_grant), before);
                assert_eq!(serving(&h, &a)["credentialId"], FIRST);
                crate::account_state::assert_published_equals_fresh_load(h.store(), "grant finished before start");
            }
            let h = if restart { reopen(&h) } else { h.clone() };
            listing(&h);
            let route = h.bind(reserved("colliculus"), None).await;
            if removed_decision {
                h.store().with_writer_for_test(|conn| conn.execute(
                    "DELETE FROM model_route_decisions WHERE id=?1", [a["decision_id"].as_str().unwrap()]
                )).unwrap();
            }
            let start_at = START + 125_000;
            let _clock = crate::InjectedClock::set(start_at);
            let mut start = report(&b, "admission_started", "start-after-finish");
            if with_run { start["run_id"] = json!("finish-before-start-run"); }
            crate::account_state::initialize(h.store()).unwrap();
            let sql_reads = h.store().trace_admission_group_reads_for_test().unwrap();
            sql_reads.take();
            observe(&route, &start).await;
            let (ordinary, keyed) = sql_reads.take();
            assert!(ordinary.is_empty(), "{ordinary:#?}");
            assert_eq!(keyed.len(), 1, "{keyed:#?}");
            assert!(keyed[0].contains("model_decision_id"), "{keyed:#?}");
            let row = stored(&h, &b);
            assert_eq!(row.state, "finished");
            assert_eq!(row.started_at, Some(start_at as i64));
            assert_eq!(row.finished_at, Some(finish_at as i64));
            assert_eq!(row.lease_valid_until, finish_at as i64);
            assert!(!row.started_late);
            assert_no_slot(&h, &row, start_at as i64);
            let active = active_affinity(&h, &row);
            if newer {
                assert_eq!(active, before);
            } else {
                assert_eq!(active[0], row.pin_id);
                assert_eq!(active[12], finish_at);
            }
            if !removed_decision {
                assert_eq!(serving(&h, &a)["accountRef"], row.account_id);
                assert_eq!(serving(&h, &a)["credentialId"], SECOND);
            }
            parent(&h, &row, None, !newer);
            assert_eq!(observe(&route, &start).await["duplicate"], true);
            start["event_id"] = json!("start-after-finish-again");
            observe(&route, &start).await;
            assert_eq!(stored(&h, &b), row);
            assert_eq!(active_affinity(&h, &row), active);
        }).await;
    }
}

fn advance_for_writer(event: &str, at: u64) {
    crate::account_selection::admission::after_roster_prepared(
        &format!("observation-prepared:{event}"),
        move || crate::routing_clock::INJECTED_NOW_MS.with(|clock| clock.set(Some(at))),
    );
}

#[tokio::test]
async fn stale_grant_starts_cannot_move_a_pin_or_create_start_evidence() {
    for (restart, state) in [false, true].into_iter().flat_map(|restart| {
        ["released", "swept", "reserved", "finished-at-deadline"].map(|state| (restart, state))
    }) {
        let _clock = crate::InjectedClock::set(START);
        let h = setup(vec![engine("remote", false)]);
        let route = h.bind(reserved("colliculus"), None).await;
        let a = original(&h, &route).await;
        listing(&h);
        with_candidate_capabilities(&["media_other_key"], async {
            let b = backup_request(&a, "stale-grant");
            grant(&h, &route, &b, SECOND).await;
            let grant = stored(&h, &b);
            let deadline = grant.admission_valid_until as u64;
            match state {
                "released" => {
                    release(&route, "stale-grant", true, true).await;
                    observe(&route, &report(&b, "run_finished", "finish-after-release")).await;
                }
                "swept" => crate::account_writer::tick(h.store(), deadline as i64).unwrap(),
                "finished-at-deadline" => {
                    let _received = crate::InjectedClock::set(deadline - 1);
                    advance_for_writer("finish-at-deadline", deadline);
                    observe(&route, &report(&b, "run_finished", "finish-at-deadline")).await;
                    assert_eq!(stored(&h, &b).finished_at, Some(deadline as i64));
                }
                _ => {}
            }
            let h = if restart { reopen(&h) } else { h.clone() };
            listing(&h);
            let route = h.bind(reserved("colliculus"), None).await;
            let before = active_affinity(&h, &grant);
            let before_row = stored(&h, &b);
            let before_bind = serving(&h, &a);
            let _received = crate::InjectedClock::set(if state == "released" {
                START
            } else {
                deadline - 1
            });
            if state != "released" {
                advance_for_writer("stale-start", deadline);
            }
            let observation =
                observe(&route, &report(&b, "admission_started", "stale-start")).await;
            assert_eq!(
                observation["effects"],
                json!([{"effect":"none","state":before_row.state}])
            );
            assert_eq!(stored(&h, &b), before_row);
            let _after =
                crate::InjectedClock::set(if state == "released" { START } else { deadline });
            observe(&route, &report(&b, "attempt", "attempt-after-stale-start")).await;
            observe(
                &route,
                &report(&b, "run_finished", "finish-after-stale-start"),
            )
            .await;
            assert_eq!(
                observe(
                    &route,
                    &report(&b, "admission_started", "stale-start-again")
                )
                .await["effects"][0]["effect"],
                "none"
            );
            let after = stored(&h, &b);
            assert_eq!(after.started_at, None);
            assert_eq!(after.run_id, None);
            assert_no_slot(&h, &after, crate::routing_clock::now_ms() as i64);
            assert_eq!(active_affinity(&h, &grant), before);
            assert_eq!(serving(&h, &a), before_bind);
            parent(
                &h,
                &grant,
                (state == "released").then(|| before[4].as_str().unwrap()),
                false,
            );
        })
        .await;
    }
}

#[tokio::test]
async fn rolled_back_promotion_leaves_the_original_current_and_can_retry() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let a = original(&h, &route).await;
    let base = stored(&h, &a);
    let baseline = active_affinity(&h, &base);
    listing(&h);
    with_candidate_capabilities(&["media_other_key"], async {
        let b = backup_request(&a, "start-rollback");
        grant(&h, &route, &b, SECOND).await;
        let before = stored(&h, &b);
        let start = report(&b, "admission_started", "start-to-retry");
        h.store().with_writer_for_test(|conn| conn.execute_batch(
            "CREATE TRIGGER reject_binding BEFORE UPDATE OF provider_identity_json ON model_route_decisions
             BEGIN SELECT RAISE(ABORT, 'forced binding failure'); END;"
        )).unwrap();
        let (frame, answer) = route.call("route.account_observe", &start).await;
        assert_eq!(frame, FrameType::Error, "{answer}");
        assert_eq!(stored(&h, &b), before);
        assert_eq!(active_affinity(&h, &base), baseline);
        assert_eq!(serving(&h, &a)["credentialId"], FIRST);
        parent(&h, &base, Some(&base.account_id), false);
        h.store().with_writer_for_test(|conn| conn.execute_batch("DROP TRIGGER reject_binding")).unwrap();
        assert_eq!(observe(&route, &start).await["duplicate"], false);
        assert_eq!(serving(&h, &a)["credentialId"], SECOND);
        parent(&h, &before, Some(&before.account_id), true);
    }).await;
}

#[tokio::test]
async fn closed_rows_on_the_current_pin_can_be_pruned_while_the_grant_runs() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let a = original(&h, &route).await;
    listing(&h);
    with_candidate_capabilities(&["media_other_key"], async {
        let b = backup_request(&a, "running-parent");
        grant(&h, &route, &b, SECOND).await;
        observe(&route, &report(&b, "admission_started", "start-running-parent")).await;
        let b_row = stored(&h, &b);
        let _clock = crate::InjectedClock::set(START + 1_000);
        let e = admission("later-on-current-pin", &Value::Null);
        ok(&route, "route.account_for", &e).await;
        assert_eq!(stored(&h, &e).pin_id, b_row.pin_id);
        observe(&route, &report(&e, "run_finished", "close-later-admission")).await;
        let _clock = crate::InjectedClock::set(START + 2_000);
        let mut c = alternate(&a, "newest-off-pin");
        c["other_key"]["limited_keys"] = json!([FIRST,SECOND]);
        grant(&h, &route, &c, THIRD).await;
        release(&route, "newest-off-pin", true, true).await;
        parent(&h, &b_row, Some(&b_row.account_id), true);
        let h = reopen(&h);
        listing(&h);
        let route = h.bind(reserved("colliculus"), None).await;
        parent(&h, &b_row, Some(&b_row.account_id), true);
        let mut child = admission("child-of-running-grant", &Value::Null);
        child["parent_conversation_key"] = a["conversation_key"].clone();
        child["conversation_key"] = json!("child");
        let c_row = stored(&h, &c);
        child["candidates"] = json!({"view_digest": format!("synthetic-{FIRST},{SECOND},{THIRD}-true"), "accounts":[
            {"credential_id":SECOND,"account_id":b_row.account_id},
            {"credential_id":THIRD,"account_id":c_row.account_id}
        ]});
        assert_eq!(ok(&route, "route.account_for", &child).await["account"]["credential_id"], THIRD);
        let closed = h.store().account_read(|tx| tx.admission_success_by_key(PRINCIPAL, "later-on-current-pin")).unwrap().unwrap();
        let cutoff = closed.row.lease_valid_until + 1;
        let _retention_clock = crate::InjectedClock::set(cutoff as u64);
        crate::account_writer::prune_v1_admissions(h.store(), cutoff, 256).unwrap();
        assert_eq!(crate::account_writer::execute(h.store(), AccountCommandKind::Maintenance, move |tx| {
            tx.delete_account_admissions(cutoff, &[closed.rowid], cutoff)
        }).unwrap(), 1);
        assert!(h.store().account_read(|tx| tx.admission(PRINCIPAL, "later-on-current-pin")).unwrap().is_none());
        assert_eq!(stored(&h, &c).state, "released");
        parent(&h, &b_row, None, true);
    }).await;
}

#[tokio::test]
async fn lapsed_grant_returns_its_recovery_probe_without_blocking_the_key_again() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    h.set_credentials(media_credentials(vec![key(SECOND)]));
    let route = h.bind(reserved("colliculus"), None).await;
    let mut seed = admission("probe-source", &Value::Null);
    seed["conversation_key"] = json!("probe-source-conversation");
    ok(&route, "route.account_for", &seed).await;
    let mut limit = report(&seed, "account_limit_exhausted", "probe-source-limit");
    limit["limit_window"] = json!("credit");
    limit["retry_at_ms"] = json!(START + 20_000);
    observe(&route, &limit).await;
    let origin = |h: &Harness| {
        h.store()
            .fence_rechecks()
            .unwrap()
            .into_iter()
            .find(|row| {
                row.credential_id.as_deref() == Some(SECOND) && row.kind == "non_quota_route"
            })
            .unwrap()
    };
    let before = origin(&h);
    let owner = json!(["account_admission", PRINCIPAL, "probe-grant"]).to_string();
    let owners = |h: &Harness| {
        h.store()
            .account_read(|tx| tx.probe_authorization_owners())
            .unwrap()
    };
    let _clock = crate::InjectedClock::set(before.next_recheck_at as u64 + 1);
    h.set_credentials(media_credentials(vec![key(FIRST)]));
    let a = original(&h, &route).await;
    let baseline = active_affinity(&h, &stored(&h, &a));
    h.set_credentials(media_credentials(vec![key(FIRST), key(SECOND)]));
    with_candidate_capabilities(&["media_other_key"], async {
        let b = alternate(&a, "probe-grant");
        let answer = grant(&h, &route, &b, SECOND).await;
        assert_eq!(answer["reason"]["code"], "credential_fence_probe");
        let claimed = origin(&h);
        assert!(owners(&h).contains(&owner));
        let deadline = stored(&h, &b).admission_valid_until;
        let _clock = crate::InjectedClock::set(deadline as u64);
        let h = reopen(&h);
        h.set_credentials(media_credentials(vec![key(FIRST), key(SECOND)]));
        let route = h.bind(reserved("colliculus"), None).await;
        crate::account_writer::tick(h.store(), deadline).unwrap();
        assert_eq!(stored(&h, &b).state, "expired");
        let freed = origin(&h);
        assert!(!owners(&h).contains(&owner));
        assert_eq!(freed.evidence, claimed.evidence);
        assert!(freed.next_recheck_at <= deadline);
        assert_eq!(active_affinity(&h, &stored(&h, &a)), baseline);
        let stale = observe(
            &route,
            &report(&b, "admission_started", "lapsed-probe-start"),
        )
        .await;
        assert_eq!(stale["effects"][0]["effect"], "none");
        assert_eq!(origin(&h), freed);
        // Offer only the fenced key; a fresh conversation would prefer an unfenced one.
        h.set_credentials(media_credentials(vec![key(SECOND)]));
        let mut next = admission("next-probe", &Value::Null);
        next["conversation_key"] = json!("fresh-probe-conversation");
        let next = ok(&route, "route.account_for", &next).await;
        assert_eq!(next["account"]["credential_id"], SECOND);
        assert_eq!(next["reason"]["code"], "credential_fence_probe");
        crate::account_state::assert_published_equals_fresh_load(
            h.store(),
            "lapsed grant probe reused on a different admission",
        );
    })
    .await;
}

pub(in crate::routing_v1) async fn writer_witness() {
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let a = original(&h, &route).await;
    listing(&h);
    with_candidate_capabilities(&["media_other_key"], async {
        let b = backup_request(&a, "finished-writer-grant");
        grant(&h, &route, &b, SECOND).await;
        crate::account_state::assert_published_equals_fresh_load(
            h.store(),
            "provisional media pin",
        );
        let renewal = renew_request(&b, &stored(&h, &b), "off-pin-writer-renewal");
        ok(&route, "route.account_for", &renewal).await;
        crate::account_state::assert_published_equals_fresh_load(
            h.store(),
            "media renewal off the current pin",
        );
        observe(&route, &report(&b, "run_finished", "writer-finished-grant")).await;
        assert_eq!(stored(&h, &renewal).state, "finished");
        observe(
            &route,
            &report(&b, "admission_started", "writer-late-grant-report"),
        )
        .await;
        crate::account_state::assert_published_equals_fresh_load(
            h.store(),
            "promotion after media finish",
        );
        let c = backup_request(&a, "running-writer-grant");
        grant(&h, &route, &c, SECOND).await;
        observe(
            &route,
            &report(&c, "admission_started", "writer-started-grant"),
        )
        .await;
        let mut d = alternate(&a, "lapsed-writer-grant");
        d["other_key"]["limited_keys"] = json!([FIRST, SECOND]);
        grant(&h, &route, &d, THIRD).await;
        let _clock = crate::InjectedClock::set(stored(&h, &d).admission_valid_until as u64);
        observe(
            &route,
            &report(&d, "admission_started", "writer-lapsed-grant"),
        )
        .await;
        parent(&h, &stored(&h, &c), Some(&stored(&h, &c).account_id), true);
        let mut credentials = media_credentials(vec![]);
        credentials.engine_clock_offset_ms = 600001;
        h.set_credentials(credentials);
        let absent_grant = renew_request(&d, &stored(&h, &d), "lapsed-writer-renewal");
        super::other_key_original::refused(&route, &absent_grant, "unknown_decision").await;
    })
    .await;
}
