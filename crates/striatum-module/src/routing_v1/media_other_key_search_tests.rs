use super::super::describe::with_candidate_capabilities;
use super::other_key_original::{
    admission, alternate, ok, refused, reopen, stored, PRINCIPAL, START,
};
use super::*;

const BACKUP: &str = "opaque-backup";

fn keys() -> Vec<ListedCredential> {
    vec![key("opaque-media"), key(BACKUP)]
}

fn state(h: &Harness) -> crate::account_state::AccountState {
    let mut state = (*crate::account_state::snapshot(h.store()).unwrap()).clone();
    state.generation = 0;
    state
}

async fn original(route: &Route) -> Value {
    let picked = selected(route, &request()).await;
    let params = admission("original", &picked["decision_id"]);
    ok(route, "route.account_for", &params).await;
    params
}

#[tokio::test]
async fn current_empty_listing_is_a_durable_refusal_but_a_stale_snapshot_is_not() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let original = original(&route).await;
    let mut released = original.clone();
    released["admission_id"] = json!("released-original");
    released["conversation_key"] = json!("released-job");
    ok(&route, "route.account_for", &released).await;
    assert_eq!(
        ok(
            &route,
            "route.account_release",
            &json!({"admission_id":"released-original"})
        )
        .await["release"]["released"],
        true
    );
    with_candidate_capabilities(&["media_other_key"], async {
        let mut stale = crate::broca_credentials::BrocaCredentials::default();
        stale.apply_listing(&listing(vec![], true), START - 86_400_000);
        h.set_credentials(stale);
        let invalid = alternate(&released, "invalid-while-stale");
        assert_eq!(
            refused(&route, &invalid, "invalid_request").await["field"],
            "other_key.admission_id"
        );
        assert!(h
            .store()
            .v1_admission(PRINCIPAL, "invalid-while-stale")
            .unwrap()
            .is_none());
        let mut missing = alternate(&original, "missing-while-stale");
        missing["other_key"]["admission_id"] = json!("unknown-original");
        let detail = refused(&route, &missing, "no_other_key").await;
        assert!(detail.get("keys_exhausted").is_none());
        assert!(h
            .store()
            .v1_admission(PRINCIPAL, "missing-while-stale")
            .unwrap()
            .is_some());
        let creds = h.credentials();
        crate::account_selection::admission::after_roster_prepared(
            "media-search-listing:retry",
            move || {
                creds
                    .lock()
                    .unwrap()
                    .apply_listing(&listing(keys(), true), START);
            },
        );
        let retry = alternate(&original, "retry");
        let before = state(&h);
        let (_, stale) = route.call("route.account_for", &retry).await;
        assert_eq!(stale["code"], "account_selection_unavailable");
        assert!(stale["message"]
            .as_str()
            .unwrap()
            .contains("last list is stale"));
        assert!(h
            .store()
            .v1_admission(PRINCIPAL, "retry")
            .unwrap()
            .is_none());
        let (_, available) = route.call("route.account_for", &retry).await;
        assert_eq!(available["code"], "account_selection_unavailable");
        assert_eq!(
            available["message"],
            "Routing can't choose another media key yet"
        );
        assert!(h
            .store()
            .v1_admission(PRINCIPAL, "retry")
            .unwrap()
            .is_none());
        assert_eq!(state(&h), before);

        let mut unlisted = crate::broca_credentials::BrocaCredentials::default();
        let mut denied = listing(vec![], false);
        denied.grant_tuples.push(ListedGrant {
            selector_kind: "category".into(),
            selector: "llm-provider".into(),
            operation: "list".into(),
        });
        unlisted.apply_listing(&denied, START);
        h.set_credentials(unlisted);
        let empty = alternate(&original, "empty");
        assert_eq!(
            refused(&route, &empty, "auth_required").await["cause"],
            "keys_withheld"
        );
        assert!(h
            .store()
            .v1_admission(PRINCIPAL, "empty")
            .unwrap()
            .is_none());

        h.set_credentials(media_credentials(vec![]));
        let detail = refused(&route, &empty, "no_other_key").await;
        assert!(detail.get("keys_exhausted").is_none());
        assert!(h
            .store()
            .v1_admission(PRINCIPAL, "empty")
            .unwrap()
            .is_some());
        assert_eq!(state(&h), before);
        let h = reopen(&h);
        h.set_credentials(media_credentials(keys()));
        let route = h.bind(reserved("colliculus"), None).await;
        assert_eq!(refused(&route, &empty, "no_other_key").await, detail);
        assert!(refused(&route, &missing, "no_other_key")
            .await
            .get("keys_exhausted")
            .is_none());
    })
    .await;
}

pub(in crate::routing_v1) async fn full_alternate_witness() {
    let h = setup(vec![engine("remote", false)]);
    h.edit_config(|config| {
        config["concurrency"] = json!({"enforcement_enabled":true,"providers":{"media-vendor":{"limit":1,"scope":"account"}}});
    });
    let route = h.bind(reserved("colliculus"), None).await;
    let original = original(&route).await;
    h.set_credentials(media_credentials(vec![key(BACKUP)]));
    let mut holder = admission("holder", &Value::Null);
    holder["conversation_key"] = json!("holding-the-backup-account");
    assert_eq!(
        ok(&route, "route.account_for", &holder).await["account"]["credential_id"],
        BACKUP
    );
    h.set_credentials(media_credentials(keys()));
    with_candidate_capabilities(&["media_other_key"], async {
        let before = state(&h);
        let full = alternate(&original, "full-alternate");
        let detail = refused(&route, &full, "no_other_key").await;
        assert!(detail.get("keys_exhausted").is_none());
        assert!(h.store().v1_admission(PRINCIPAL, "full-alternate").unwrap().is_some());
        assert_eq!(state(&h), before, "a search refusal must not enqueue a waiter or change a pin, lease or block");

        assert_eq!(ok(&route, "route.account_release", &json!({"admission_id":"holder"})).await["release"]["released"], true);
        let free = alternate(&original, "free-alternate");
        let before = state(&h);
        refused(&route, &free, "account_selection_unavailable").await;
        assert!(h.store().v1_admission(PRINCIPAL, "free-alternate").unwrap().is_none());
        assert_eq!(state(&h), before, "a successful search must not reserve or claim anything before the grant is implemented");
        assert_eq!(refused(&route, &full, "no_other_key").await, detail);
        h.set_credentials(media_credentials(vec![key(BACKUP)]));
        let mut next = admission("next", &Value::Null);
        next["conversation_key"] = json!("next-job");
        assert_eq!(ok(&route, "route.account_for", &next).await["account"]["credential_id"], BACKUP);
        crate::account_state::assert_published_equals_fresh_load(h.store(), "after full and free alternate searches");
    }).await;
}

#[tokio::test]
async fn full_alternate_is_untried_and_refusal_leaves_no_waiter() {
    let _clock = crate::InjectedClock::set(START);
    full_alternate_witness().await;
}

#[tokio::test]
async fn omitted_or_repeated_requested_tier_searches_at_the_originals_chosen_tier() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let original = original(&route).await;
    // Keep the actual Standard reservation and reproduce the durable metadata
    // of an original whose Fast request was stepped down to Standard.
    let mut reply: Value = serde_json::from_str(&stored(&h, &original).reply_json).unwrap();
    assert_eq!(reply["_media_admission"]["chosen_tier"], "standard");
    reply["_media_admission"]["effective_tier"] = json!("fast");
    h.store()
        .with_writer_for_test(|conn| {
            conn.execute(
                "UPDATE account_admission SET reply_json=?1 WHERE principal=?2 AND admission_id=?3",
                rusqlite::params![
                    reply.to_string(),
                    PRINCIPAL,
                    original["admission_id"].as_str().unwrap()
                ],
            )
        })
        .unwrap();
    let h = reopen(&h);
    h.set_credentials(media_credentials(keys()));
    let route = h.bind(reserved("colliculus"), None).await;
    with_candidate_capabilities(&["media_other_key"], async {
        for (requested, id) in [
            (None, "default-tier"),
            (Some("fast"), "requested-tier"),
            (Some("standard"), "chosen-tier"),
        ] {
            let mut params = alternate(&original, id);
            if let Some(tier) = requested {
                params["service_tier"] = json!(tier);
            }
            let (frame, refusal) = route.call("route.account_for", &params).await;
            assert_eq!(frame, FrameType::Error, "{refusal}");
            assert_eq!(
                refusal["code"], "account_selection_unavailable",
                "{refusal}"
            );
            assert_eq!(
                refusal["message"],
                "Routing can't choose another media key yet"
            );
            assert!(h.store().v1_admission(PRINCIPAL, id).unwrap().is_none());
        }
        let mut unrelated = alternate(&original, "unrelated-tier");
        unrelated["service_tier"] = json!("ultrafast");
        assert_eq!(
            refused(&route, &unrelated, "invalid_request").await["field"],
            "other_key.admission_id"
        );
    })
    .await;
}

#[tokio::test]
async fn original_pool_is_used_after_reopening_and_named_mismatch_is_not_recorded() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let picked = selected(&route, &request()).await;
    let mut original = admission("original-in-pool", &picked["decision_id"]);
    original["pool"] = json!("fixture-pool");
    ok(&route, "route.account_for", &original).await;
    h.set_credentials(media_credentials(vec![key(BACKUP)]));
    let mut used = admission("blocked-key", &Value::Null);
    used["conversation_key"] = json!("another-job");
    used["pool"] = json!("fixture-pool");
    ok(&route, "route.account_for", &used).await;
    let report = ok(&route, "route.account_observe", &json!({
        "kind":"account_limit_exhausted", "event_id":"fixture-pool-limit", "admission_id":"blocked-key",
        "pool":"fixture-pool", "resets_at_ms":START + 120_000, "resets_at_source":"retry_after"
    })).await;
    assert_eq!(report["observation"]["bound"], true);
    let h = reopen(&h);
    h.set_credentials(media_credentials(keys()));
    let route = h.bind(reserved("colliculus"), None).await;
    with_candidate_capabilities(&["media_other_key"], async {
        let before = state(&h);
        for (pool, id) in [(None, "implicit-pool"), (Some("fixture-pool"), "same-pool")] {
            let mut params = alternate(&original, id);
            if let Some(pool) = pool {
                params["pool"] = json!(pool);
            }
            assert!(refused(&route, &params, "no_other_key")
                .await
                .get("keys_exhausted")
                .is_none());
            assert!(h.store().v1_admission(PRINCIPAL, id).unwrap().is_some());
        }
        let mut mismatch = alternate(&original, "different-pool");
        mismatch["pool"] = json!("separate-pool");
        assert_eq!(
            refused(&route, &mismatch, "invalid_request").await["field"],
            "other_key.admission_id"
        );
        assert!(h
            .store()
            .v1_admission(PRINCIPAL, "different-pool")
            .unwrap()
            .is_none());
        assert_eq!(state(&h), before);
    })
    .await;
}

#[tokio::test]
async fn only_applicable_media_keys_count_and_either_request_can_narrow_them() {
    let _clock = crate::InjectedClock::set(START);
    let h = setup(vec![engine("remote", false)]);
    let route = h.bind(reserved("colliculus"), None).await;
    let original = original(&route).await;
    let account = ok(&route, "route.account_for", &original).await["account"]["account_id"].clone();
    let mut sign_in = key("fixture-sign-in");
    sign_in.auth_method = Some("oauth".into());
    let mut llm_key = key("fixture-llm-key");
    llm_key.categories = vec!["llm-provider".into()];
    let mut inactive = key("fixture-disabled");
    inactive.state = "disabled".into();
    let listing = [keys(), vec![sign_in, llm_key, inactive]].concat();
    h.set_credentials(media_credentials(listing.clone()));
    with_candidate_capabilities(&["media_other_key"], async {
        let before = state(&h);
        let mut both = alternate(&original, "both");
        both["other_key"]["limited_keys"] = json!(["opaque-media", BACKUP]);
        assert_eq!(refused(&route, &both, "no_other_key").await["keys_exhausted"], true);

        let mut requested = alternate(&original, "request-narrowed");
        requested["requested_account"] = json!({"credential_id":"opaque-media"});
        assert_eq!(refused(&route, &requested, "no_other_key").await["keys_exhausted"], true);

        let mut disjoint = alternate(&original, "disjoint");
        disjoint["requested_account"] = json!({"credential_id":"missing"});
        assert!(refused(&route, &disjoint, "no_other_key").await.get("keys_exhausted").is_none());
        assert_eq!(state(&h), before);

        h.set_credentials(media_credentials(vec![key("opaque-media")]));
        let mut restricted = original.clone();
        restricted["admission_id"] = json!("original-candidates");
        restricted["candidates"] = json!({"view_digest":"synthetic-opaque-media-true", "accounts":[{"account_id":account, "credential_id":"opaque-media"}]});
        ok(&route, "route.account_for", &restricted).await;
        let h = reopen(&h);
        h.set_credentials(media_credentials(listing));
        let route = h.bind(reserved("colliculus"), None).await;
        assert_eq!(refused(&route, &alternate(&restricted, "inherited"), "no_other_key").await["keys_exhausted"], true);
        let available = alternate(&original, "unrestricted-sibling");
        refused(&route, &available, "account_selection_unavailable").await;
        assert!(h.store().v1_admission(PRINCIPAL, "unrestricted-sibling").unwrap().is_none());
    }).await;
}
