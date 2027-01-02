use super::*;
use cortexkit_claustrum_client::decode_credential_reply;

const GET_REPLY: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/fixtures/claustrum-get-scoped-claude-org-identity-v1.json"
));
const LIST_REPLY: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/fixtures/claustrum-list-scoped-claude-org-identity-v1.json"
));
const BARE: &str = "11111111-2222-4333-8444-555555555555";
const ORG: &str = "66666666-7777-4888-9999-000000000000";
const COMBINED: &str = "11111111-2222-4333-8444-555555555555:66666666-7777-4888-9999-000000000000";
const LOGIN: &str = "oauth:anthropic:example";
const OTHER_ORG: &str = "77777777-7777-4888-9999-000000000000";
const OTHER_COMBINED: &str =
    "11111111-2222-4333-8444-555555555555:77777777-7777-4888-9999-000000000000";
const OTHER_LOGIN: &str = "oauth:anthropic:example-other-org";
const REFRESHED: i64 = NOW + 1_000;

fn decode_list(wire: Value) -> ScopedCredentialListing {
    let mut listing = decode_list_scoped_reply(wire).unwrap();
    assert!(listing.undecodable_credentials.is_empty(), "{listing:?}");
    assert!(listing.undecodable_grants.is_empty(), "{listing:?}");
    for row in &mut listing.credentials {
        crate::tests::assign_recorded_login_provider(row, "anthropic");
    }
    listing
}

fn recorded_listing() -> ScopedCredentialListing {
    decode_list(serde_json::from_slice(LIST_REPLY).unwrap())
}

fn before_refresh(account: Option<&str>, version: u64) -> ScopedCredentialListing {
    let mut wire: Value = serde_json::from_slice(LIST_REPLY).unwrap();
    wire["result"]["view"] = json!(format!("before-org-refresh-{version}"));
    let row = wire["result"]["credentials"][0].as_object_mut().unwrap();
    for field in ["org_id", "person_id", "org_name"] {
        row.remove(field).unwrap();
    }
    row.insert("account_id".into(), json!(account));
    row.insert("record_version".into(), json!(version));
    decode_list(wire)
}

fn usage(account: &str, credential: &str, at: i64, percent: f64) -> Value {
    let mut reading = claude(account, at);
    reading["credentialRef"] = json!(credential);
    reading["usage"]["primary"]["usedPercent"] = json!(percent);
    reading["usage"]["secondary"]["usedPercent"] = json!(percent);
    reading
}

async fn observe_weekly_wall(
    fixture: &Fixture,
    event: &str,
    admission: &str,
) -> (FrameType, Value) {
    let at = NOW + 1;
    let _clock = crate::InjectedClock::set(at as u64);
    // The limit report must agree with the weekly poll; headroom would make
    // routing record only a route-local refusal, not a shared account wall.
    let mut reading = usage(BARE, LOGIN, at, 20.0);
    reading["usage"]["secondary"]["usedPercent"] = json!(100.0);
    fixture.ingest.snapshot(at, &[reading], false).await;
    fixture
        .route
        .as_ref()
        .unwrap()
        .call(
            "route.account_observe",
            &json!({
                "event_id":event, "kind":"account_limit_exhausted", "admission_id":admission,
                "served_account_id":BARE, "credential_id":LOGIN, "limit_window":"seven_day",
                "observed_at_ms":at, "resets_at_ms":NOW + 7_200_000, "resets_at_source":"body",
            }),
        )
        .await
}

async fn bare_fixture() -> Fixture {
    let mut fixture = Fixture::empty();
    fixture.apply_listing(NOW, &before_refresh(Some(BARE), 1));
    fixture.bind().await;
    fixture
        .ingest
        .snapshot(NOW, &[usage(BARE, LOGIN, NOW, 20.0)], true)
        .await;
    fixture
}

fn restart_from(fixture: &Fixture) -> Fixture {
    let copy = cortexkit_test_support::ScratchDir::new("org-refresh-restart");
    let state = fixture.harness.store_path();
    for (source, name) in [
        (state.clone(), "store.db"),
        (state.with_file_name("history.db"), "history.db"),
    ] {
        rusqlite::Connection::open(source)
            .unwrap()
            .execute("VACUUM INTO ?1", [copy.join(name).to_str().unwrap()])
            .unwrap();
    }
    let restarted = Fixture::with_harness(Harness::from_template(
        "org-refresh",
        &copy.join("store.db"),
    ));
    restarted.restore_quota();
    restarted
}

async fn request(
    fixture: &Fixture,
    at: i64,
    id: &str,
    conversation: &str,
    candidates: &[(&str, &str)],
) -> (FrameType, Value) {
    let _clock = crate::InjectedClock::set(at as u64);
    let accounts = candidates
        .iter()
        .map(|(account, credential)| json!({"account_id": account, "credential_id": credential}))
        .collect::<Vec<_>>();
    fixture.route.as_ref().unwrap().call("route.account_for", &json!({
        "provider": "anthropic", "model": MODEL, "admission_id": id,
         "conversation_key": conversation, "initial_input_bytes": 1000,
        "hold_wait_max_s": 0, "candidates": {"view_digest": "runner-list", "accounts": accounts},
    })).await
}

fn admitted(reply: (FrameType, Value), account: &str, login: &str) -> Value {
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    let result = &reply.1["result"];
    assert_eq!(result["account"]["account_id"], account, "{result}");
    assert_eq!(result["account"]["credential_id"], login, "{result}");
    result.clone()
}

#[test]
fn vault_listing_and_get_decode_recorded_claude_org_identity() {
    let get = decode_credential_reply(serde_json::from_slice(GET_REPLY).unwrap()).unwrap();
    assert_eq!(get.account_id.as_deref(), Some(COMBINED));
    assert_eq!(get.org_name.as_deref(), Some("Combined Example Org"));
    assert_eq!(get.record_version, "2");
    let listing = recorded_listing();
    let [row] = listing.credentials.as_slice() else {
        panic!("expected one vault login: {listing:?}");
    };
    assert_eq!(row.account_id.as_deref(), Some(COMBINED));
    assert_eq!(row.org_id.as_deref(), Some(ORG));
    assert_eq!(row.org_name.as_deref(), get.org_name.as_deref());
    assert_eq!(row.id, LOGIN);
    assert_eq!(row.state, "active");
    assert_eq!(row.record_version, 2);
    assert_eq!(
        row.incarnation.as_deref(),
        Some("0123456789abcdef0123456789abcdef")
    );
    let old = before_refresh(Some(BARE), 1);
    assert_eq!(old.credentials[0].id, row.id);
    assert_eq!(old.credentials[0].incarnation, row.incarnation);
    assert_ne!(old.view, listing.view);
}

#[tokio::test]
async fn account_selection_bare_to_org_keeps_the_pin_on_the_same_login() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = bare_fixture().await;
    let initial = admitted(
        request(&fixture, NOW, "first", "sticky", &[(BARE, LOGIN)]).await,
        BARE,
        LOGIN,
    );
    let unchanged = admitted(
        request(&fixture, NOW, "unchanged", "sticky", &[(BARE, LOGIN)]).await,
        BARE,
        LOGIN,
    );
    assert_eq!(unchanged["reason"]["code"], "sticky_hit", "{unchanged}");
    assert_eq!(unchanged["pin"]["id"], initial["pin"]["id"]);

    fixture.apply_listing(REFRESHED, &recorded_listing());
    fixture
        .ingest
        .snapshot(REFRESHED, &[usage(COMBINED, LOGIN, REFRESHED, 20.0)], false)
        .await;
    let after = admitted(
        request(&fixture, REFRESHED, "after", "sticky", &[(COMBINED, LOGIN)]).await,
        COMBINED,
        LOGIN,
    );
    assert_eq!(after["reason"]["code"], "sticky_hit", "{after}");
    assert_eq!(after["pin"]["id"], initial["pin"]["id"]);
    assert_eq!(after["pin"]["generation"], initial["pin"]["generation"]);
    crate::account_state::assert_load_equivalent(fixture.harness.store(), REFRESHED);
}

#[tokio::test]
async fn account_selection_weekly_block_on_bare_id_holds_combined_login() {
    assert_weekly_block_carries(false).await;
}

#[tokio::test]
async fn vault_listing_reconciles_weekly_block_on_the_first_list_after_restart() {
    assert_weekly_block_carries(true).await;
}

async fn assert_weekly_block_carries(restart: bool) {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = bare_fixture().await;
    admitted(
        request(&fixture, NOW, "before-wall", "first", &[(BARE, LOGIN)]).await,
        BARE,
        LOGIN,
    );
    let observed = observe_weekly_wall(&fixture, "weekly-wall", "before-wall").await;
    assert_eq!(observed.0, FrameType::Response, "{observed:?}");
    assert_eq!(
        observed.1["result"]["observation"]["bound"], true,
        "{observed:?}"
    );
    let active_fences = |fixture: &Fixture| {
        fixture
            .harness
            .store()
            .account_read(|tx| tx.active_pool_fences("anthropic"))
            .unwrap()
    };
    let fences = active_fences(&fixture);
    assert_eq!(fences.len(), 1, "{fences:?}");
    assert_eq!(fences[0].evidence.account_id, BARE);
    let blocked = request(&fixture, NOW + 1, "while-blocked", "cold", &[(BARE, LOGIN)]).await;
    assert_eq!(blocked.0, FrameType::Error, "{blocked:?}");

    if restart {
        fixture = restart_from(&fixture);
        let restored = active_fences(&fixture);
        assert_eq!(restored[0].evidence.account_id, BARE);
    }
    fixture.apply_listing(REFRESHED, &recorded_listing());
    if restart {
        fixture.bind().await;
    }
    // A newer reading with free quota can heal the wall; repeat the old
    // observation under the new key so only the identity changes here.
    fixture
        .ingest
        .snapshot(REFRESHED, &[usage(COMBINED, LOGIN, NOW, 20.0)], false)
        .await;
    let blocked = request(
        &fixture,
        REFRESHED,
        "after-wall",
        "cold",
        &[(COMBINED, LOGIN)],
    )
    .await;
    assert_eq!(blocked.0, FrameType::Error, "{blocked:?}");
    let fences = active_fences(&fixture);
    assert_eq!(fences.len(), 1, "{fences:?}");
    assert_eq!(fences[0].evidence.account_id, COMBINED);
    crate::account_state::assert_load_equivalent(fixture.harness.store(), REFRESHED);
}

fn assert_scored_quota(fixture: &Fixture, id: &str, account: &str, percent: f64) {
    let decision = fixture.decision(id);
    let note = decision["explanation"]["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|note| note["account_id"] == account)
        .unwrap();
    let weights = note["window_weights"].as_array().unwrap();
    assert!(!weights.is_empty(), "{note}");
    assert!(
        weights
            .iter()
            .all(|window| window["used_percent"] == percent),
        "{note}"
    );
}

#[tokio::test]
async fn quota_carries_bare_usage_until_the_combined_reading_arrives() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = bare_fixture().await;
    admitted(
        request(&fixture, NOW, "bare-usage", "bare", &[(BARE, LOGIN)]).await,
        BARE,
        LOGIN,
    );
    assert_scored_quota(&fixture, "bare-usage", BARE, 20.0);
    admitted(
        request(
            &fixture,
            NOW,
            "same-account-load",
            "cold-bare",
            &[(BARE, LOGIN)],
        )
        .await,
        BARE,
        LOGIN,
    );
    assert_eq!(
        fixture.decision("same-account-load")["explanation"]["accounts"][0]["pending_bytes"],
        1000
    );

    fixture.apply_listing(REFRESHED, &recorded_listing());
    admitted(
        request(
            &fixture,
            REFRESHED,
            "only-bare-usage",
            "cold",
            &[(COMBINED, LOGIN)],
        )
        .await,
        COMBINED,
        LOGIN,
    );
    assert_scored_quota(&fixture, "only-bare-usage", COMBINED, 20.0);
    let decision = fixture.decision("only-bare-usage");
    assert_eq!(
        decision["explanation"]["roster"]["account_ids"],
        json!([COMBINED])
    );
    assert_eq!(
        decision["explanation"]["accounts"][0]["pending_bytes"], 2000,
        "{decision}"
    );

    fixture
        .ingest
        .snapshot(REFRESHED, &[usage(COMBINED, LOGIN, REFRESHED, 37.0)], false)
        .await;
    admitted(
        request(
            &fixture,
            REFRESHED,
            "combined-usage",
            "combined",
            &[(COMBINED, LOGIN)],
        )
        .await,
        COMBINED,
        LOGIN,
    );
    assert_scored_quota(&fixture, "combined-usage", COMBINED, 37.0);

    let later = REFRESHED + 1_000;
    fixture
        .ingest
        .snapshot(later, &[usage(BARE, LOGIN, later, 63.0)], true)
        .await;
    admitted(
        request(
            &fixture,
            later,
            "late-bare-usage",
            "late",
            &[(COMBINED, LOGIN)],
        )
        .await,
        COMBINED,
        LOGIN,
    );
    assert_scored_quota(&fixture, "late-bare-usage", COMBINED, 37.0);
    let quota = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
    for (account, fetched) in [(BARE, later), (COMBINED, REFRESHED)] {
        let reading = &quota.readings.readings[&("claude".into(), account.into())];
        assert_eq!(
            reading.entry["fetchedAt"],
            account_selection::rfc3339(fetched)
        );
        assert_eq!(reading.tombstoned_at_ms, None);
    }
    let [identity] = quota.roster.as_ref().unwrap().identities.as_slice() else {
        panic!("expected one vault identity: {:?}", quota.roster);
    };
    assert_eq!(identity.first_seen_ms, NOW);
}

#[tokio::test]
async fn quota_recent_pace_follows_the_combined_account() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = Fixture::empty();
    let hour_ms = 3_600_000;
    let first = NOW - hour_ms;
    fixture.apply_listing(first, &before_refresh(Some(BARE), 1));
    fixture.bind().await;
    let reading = |account, at, percent| {
        let mut entry = usage(account, LOGIN, at, percent);
        entry["usage"]["primary"]["resetsAt"] = json!(account_selection::rfc3339(NOW + hour_ms));
        entry
    };
    fixture
        .ingest
        .snapshot(first, &[reading(BARE, first, 20.0)], true)
        .await;
    fixture
        .ingest
        .snapshot(NOW, &[reading(BARE, NOW, 30.0)], false)
        .await;
    let pace = |account: &str| {
        let quota = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
        let row = &quota.readings.readings[&("claude".into(), account.into())];
        quota
            .recent_pace
            .reading(row, "primary", &row.entry["usage"]["primary"])
            .unwrap()
            .pace_points_per_hour
    };
    assert_eq!(pace(BARE), Some(10.0));
    admitted(
        request(&fixture, NOW, "before", "before", &[(BARE, LOGIN)]).await,
        BARE,
        LOGIN,
    );

    fixture.apply_listing(REFRESHED, &recorded_listing());
    admitted(
        request(&fixture, REFRESHED, "after", "after", &[(COMBINED, LOGIN)]).await,
        COMBINED,
        LOGIN,
    );
    assert_eq!(pace(COMBINED), Some(10.0));
}

#[tokio::test]
async fn quota_binding_carries_inference_until_combined_account_is_explicit() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = Fixture::empty();
    let accountless = before_refresh(None, 1);
    fixture.apply_listing(NOW, &accountless);
    fixture.bind().await;
    fixture
        .ingest
        .snapshot(NOW, &[usage(BARE, LOGIN, NOW, 20.0)], true)
        .await;
    let known = |listing: &ScopedCredentialListing| {
        crate::ACCOUNT_QUOTA
            .get()
            .unwrap()
            .lock()
            .unwrap()
            .inferred_account(&listing.credentials[0])
            .flatten()
            .map(str::to_owned)
    };
    assert_eq!(known(&accountless).as_deref(), Some(BARE));
    admitted(
        request(&fixture, NOW, "inferred", "inferred", &[(BARE, LOGIN)]).await,
        BARE,
        LOGIN,
    );

    // A version bump that carries no account still keeps the learned binding.
    let bumped = before_refresh(None, 2);
    fixture.apply_listing(REFRESHED, &bumped);
    assert_eq!(known(&bumped).as_deref(), Some(BARE));
    admitted(
        request(&fixture, REFRESHED, "carried", "carried", &[(BARE, LOGIN)]).await,
        BARE,
        LOGIN,
    );

    let combined = recorded_listing();
    let at = REFRESHED + 1_000;
    fixture.apply_listing(at, &combined);
    assert_eq!(known(&combined).as_deref(), Some(COMBINED));
    let after = admitted(
        request(&fixture, at, "explicit", "inferred", &[(COMBINED, LOGIN)]).await,
        COMBINED,
        LOGIN,
    );
    assert_eq!(after["reason"]["code"], "sticky_hit", "{after}");
    assert_eq!(
        fixture.decision("explicit")["explanation"]["roster"]["account_ids"],
        json!([COMBINED])
    );
}

fn one_slot_per_account(fixture: &Fixture) {
    fixture.harness.edit_config(|config| {
        config["concurrency"] = json!({
            "enforcement_enabled": true, "providers": {"anthropic": {"limit": 1}},
        });
    });
}

fn in_flight(fixture: &Fixture, at: i64, account: &str) -> usize {
    crate::account_state::snapshot(fixture.harness.store())
        .unwrap()
        .inflight
        .count(
            "anthropic",
            account,
            crate::account_state::InflightScope::Account,
            at,
        )
}

#[tokio::test]
async fn account_selection_bare_to_org_keeps_the_slot_until_old_run_finishes() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = bare_fixture().await;
    one_slot_per_account(&fixture);
    admitted(
        request(&fixture, NOW, "old-admission", "old-run", &[(BARE, LOGIN)]).await,
        BARE,
        LOGIN,
    );
    let started = fixture.route.as_ref().unwrap().call("route.account_observe", &json!({
        "event_id": "start-old", "kind": "admission_started", "admission_id": "old-admission", "run_id": "old-run",
    })).await;
    assert_eq!(started.0, FrameType::Response, "{started:?}");
    assert_eq!(
        started.1["result"]["observation"]["bound"], true,
        "{started:?}"
    );
    assert_eq!(in_flight(&fixture, NOW, BARE), 1);
    let full = request(
        &fixture,
        NOW,
        "blocked-before",
        "blocked-before",
        &[(BARE, LOGIN)],
    )
    .await;
    assert_eq!(full.0, FrameType::Error, "{full:?}");
    assert_eq!(full.1["detail"]["reason"], "concurrency_full", "{full:?}");
    let waiting_on = |fixture: &Fixture, at| {
        crate::account_state::snapshot(fixture.harness.store())
            .unwrap()
            .waiters
            .live(at)
            .flat_map(|(_, waiter)| waiter.counts.iter().map(|count| count.account.clone()))
            .collect::<Vec<_>>()
    };
    assert_eq!(waiting_on(&fixture, NOW), [BARE]);

    let _clock = crate::InjectedClock::set(REFRESHED as u64);
    fixture.apply_listing(REFRESHED, &recorded_listing());
    fixture
        .ingest
        .snapshot(REFRESHED, &[usage(COMBINED, LOGIN, REFRESHED, 37.0)], false)
        .await;
    assert_eq!(waiting_on(&fixture, REFRESHED), [COMBINED]);
    let full = request(
        &fixture,
        REFRESHED,
        "blocked-after",
        "blocked-before",
        &[(COMBINED, LOGIN)],
    )
    .await;
    assert_eq!(full.0, FrameType::Error, "{full:?}");
    assert_eq!(full.1["detail"]["reason"], "concurrency_full", "{full:?}");
    assert_eq!(in_flight(&fixture, REFRESHED, BARE), 0);
    assert_eq!(in_flight(&fixture, REFRESHED, COMBINED), 1);
    assert_eq!(waiting_on(&fixture, REFRESHED), [COMBINED]);

    let finished = fixture.route.as_ref().unwrap().call("route.account_observe", &json!({
        "event_id": "finish-old", "kind": "run_finished", "admission_id": "old-admission", "run_id": "old-run",
        "served_account_id": BARE, "credential_id": LOGIN,
    })).await;
    assert_eq!(finished.0, FrameType::Response, "{finished:?}");
    assert_eq!(in_flight(&fixture, REFRESHED, BARE), 0);
    assert_eq!(in_flight(&fixture, REFRESHED, COMBINED), 0);
    admitted(
        request(
            &fixture,
            REFRESHED,
            "after-finish",
            "blocked-before",
            &[(COMBINED, LOGIN)],
        )
        .await,
        COMBINED,
        LOGIN,
    );
    crate::account_state::assert_published_equals_fresh_load(
        fixture.harness.store(),
        "cap re-key and release",
    );
}

#[tokio::test]
async fn account_selection_retries_a_prepared_bare_admission_after_the_carry() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let fixture = bare_fixture().await;
    one_slot_per_account(&fixture);
    let first = admitted(
        request(&fixture, NOW, "before-race", "race", &[(BARE, LOGIN)]).await,
        BARE,
        LOGIN,
    );
    let accounts = crate::ACCOUNT_QUOTA.get().unwrap().clone();
    let store = fixture.harness.store().clone();
    let credentials = fixture.harness.credentials();
    let fact = fixture.fact.clone();
    crate::account_selection::admission::after_roster_prepared("race-admission", move || {
        let listing = recorded_listing();
        account_quota::apply_and_persist_listing(&store, &accounts, &listing, REFRESHED, &mut None)
            .unwrap();
        let quota = accounts.lock().unwrap().clone();
        let mut credentials = credentials.lock().unwrap();
        credentials.apply_listing(&listing, REFRESHED as u64);
        credentials.refresh_serving_methods(&quota, &[fact], REFRESHED, &[]);
    });
    let request_on_old_view = || {
        request(
            &fixture,
            REFRESHED,
            "race-admission",
            "race",
            &[(BARE, LOGIN)],
        )
    };
    let retried = admitted(request_on_old_view().await, COMBINED, LOGIN);
    assert_eq!(retried["reason"]["code"], "sticky_hit", "{retried}");
    assert_eq!(retried["pin"]["id"], first["pin"]["id"]);
    assert_eq!(in_flight(&fixture, REFRESHED, BARE), 0);
    assert_eq!(in_flight(&fixture, REFRESHED, COMBINED), 1);
    assert_eq!(
        admitted(request_on_old_view().await, COMBINED, LOGIN),
        retried
    );
    let full = request(
        &fixture,
        REFRESHED,
        "new-conversation",
        "other",
        &[(COMBINED, LOGIN)],
    )
    .await;
    assert_eq!(full.0, FrameType::Error, "{full:?}");
    assert_eq!(full.1["detail"]["reason"], "concurrency_full", "{full:?}");
}

fn two_org_listing() -> ScopedCredentialListing {
    let mut wire: Value = serde_json::from_slice(LIST_REPLY).unwrap();
    let mut other = wire["result"]["credentials"][0].clone();
    other["id"] = json!(OTHER_LOGIN);
    other["incarnation"] = json!("0123456789abcdef0123456789abcdee");
    other["account_id"] = json!(OTHER_COMBINED);
    other["org_id"] = json!(OTHER_ORG);
    other["org_name"] = json!("Other Example Org");
    wire["result"]["credentials"]
        .as_array_mut()
        .unwrap()
        .push(other);
    wire["result"]["grant_tuples"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "operation":"list", "selector":OTHER_LOGIN, "selector_kind":"exact",
        }));
    wire["result"]["grants"] = json!(2);
    wire["result"]["view"] = json!("two-organization-logins");
    decode_list(wire)
}

#[tokio::test]
async fn account_selection_same_person_different_orgs_keep_separate_quota_and_slots() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = Fixture::empty();
    fixture.apply_listing(NOW, &two_org_listing());
    fixture.bind().await;
    one_slot_per_account(&fixture);
    fixture
        .ingest
        .snapshot(
            NOW,
            &[
                usage(COMBINED, LOGIN, NOW, 20.0),
                usage(OTHER_COMBINED, OTHER_LOGIN, NOW, 60.0),
            ],
            true,
        )
        .await;
    let candidates = [(COMBINED, LOGIN), (OTHER_COMBINED, OTHER_LOGIN)];
    admitted(
        request(&fixture, NOW, "first-org", "first-org", &candidates[..1]).await,
        COMBINED,
        LOGIN,
    );
    assert_scored_quota(&fixture, "first-org", COMBINED, 20.0);
    admitted(
        request(&fixture, NOW, "other-org", "other-org", &candidates).await,
        OTHER_COMBINED,
        OTHER_LOGIN,
    );
    assert_scored_quota(&fixture, "other-org", OTHER_COMBINED, 60.0);
    assert_eq!(
        fixture.decision("other-org")["explanation"]["roster"]["account_ids"],
        json!([COMBINED, OTHER_COMBINED])
    );
    assert_eq!(in_flight(&fixture, NOW, COMBINED), 1);
    assert_eq!(in_flight(&fixture, NOW, OTHER_COMBINED), 1);
}

#[tokio::test]
async fn account_selection_shared_weekly_wall_survives_each_side_of_an_org_split() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    for keep_bare in [false, true] {
        let mut fixture = Fixture::empty();
        let mut split = two_org_listing();
        let mut before = split.clone();
        before.view = "shared-bare-account".into();
        for row in &mut before.credentials {
            row.account_id = Some(BARE.into());
            row.record_version = 1;
        }
        fixture.apply_listing(NOW, &before);
        fixture.bind().await;
        fixture
            .ingest
            .snapshot(NOW, &[usage(BARE, LOGIN, NOW, 20.0)], true)
            .await;
        admitted(
            request(&fixture, NOW, "before-split", "before", &[(BARE, LOGIN)]).await,
            BARE,
            LOGIN,
        );
        let observed = observe_weekly_wall(&fixture, "shared-wall", "before-split").await;
        assert_eq!(
            observed.1["result"]["observation"]["bound"], true,
            "{observed:?}"
        );
        let second = if keep_bare {
            split.credentials[1] = before.credentials[1].clone();
            BARE
        } else {
            OTHER_COMBINED
        };
        fixture.apply_listing(REFRESHED, &split);
        fixture
            .ingest
            .snapshot(
                REFRESHED,
                &[
                    usage(COMBINED, LOGIN, NOW, 20.0),
                    usage(second, OTHER_LOGIN, NOW, 20.0),
                ],
                true,
            )
            .await;
        for (admission, account, login) in [
            ("first-wall", COMBINED, LOGIN),
            ("other-wall", second, OTHER_LOGIN),
        ] {
            let blocked = request(
                &fixture,
                REFRESHED,
                admission,
                admission,
                &[(account, login)],
            )
            .await;
            assert_eq!(blocked.0, FrameType::Error, "{keep_bare}: {blocked:?}");
        }
        let fences = fixture
            .harness
            .store()
            .account_read(|tx| tx.active_pool_fences("anthropic"))
            .unwrap();
        assert_eq!(fences.len(), 2, "{fences:?}");
        assert_eq!(
            fences
                .iter()
                .map(|row| row.evidence.account_id.as_str())
                .collect::<std::collections::BTreeSet<_>>(),
            [COMBINED, second].into_iter().collect()
        );
        assert_ne!(fences[0].evidence.fence_id, fences[1].evidence.fence_id);
        assert_eq!(fences[0].pool_key, fences[1].pool_key);
        assert_eq!(
            fences[0].evidence.observed_at,
            fences[1].evidence.observed_at
        );
        crate::account_state::assert_load_equivalent(fixture.harness.store(), REFRESHED);
        let fresh = REFRESHED + 1_000;
        fixture
            .ingest
            .snapshot(fresh, &[usage(COMBINED, LOGIN, fresh, 20.0)], false)
            .await;
        admitted(
            request(&fixture, fresh, "healed", "healed", &[(COMBINED, LOGIN)]).await,
            COMBINED,
            LOGIN,
        );
        let other = request(
            &fixture,
            fresh,
            "other-still-walled",
            "other-still-walled",
            &[(second, OTHER_LOGIN)],
        )
        .await;
        assert_eq!(other.0, FrameType::Error, "{keep_bare}: {other:?}");
    }
}

#[tokio::test]
async fn vault_listing_reconciles_affinity_on_the_first_list_after_restart() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let fixture = bare_fixture().await;
    let first = admitted(
        request(&fixture, NOW, "before-restart", "sticky", &[(BARE, LOGIN)]).await,
        BARE,
        LOGIN,
    );
    let mut restarted = restart_from(&fixture);
    let persisted = restarted
        .harness
        .store()
        .account_vault_roster()
        .unwrap()
        .unwrap();
    assert_eq!(persisted.view, before_refresh(Some(BARE), 1).view);
    restarted.apply_listing(REFRESHED, &recorded_listing());
    restarted.bind().await;
    let after = admitted(
        request(
            &restarted,
            REFRESHED,
            "after-restart",
            "sticky",
            &[(COMBINED, LOGIN)],
        )
        .await,
        COMBINED,
        LOGIN,
    );
    assert_eq!(after["reason"]["code"], "sticky_hit", "{after}");
    assert_eq!(after["pin"]["id"], first["pin"]["id"]);
    assert_eq!(after["pin"]["generation"], first["pin"]["generation"]);
    let mut after_commit = restart_from(&restarted);
    after_commit.apply_listing(REFRESHED, &recorded_listing());
    after_commit.bind().await;
    let after_commit = admitted(
        request(
            &after_commit,
            REFRESHED,
            "after-second-restart",
            "sticky",
            &[(COMBINED, LOGIN)],
        )
        .await,
        COMBINED,
        LOGIN,
    );
    assert_eq!(
        after_commit["reason"]["code"], "sticky_hit",
        "{after_commit}"
    );
    assert_eq!(after_commit["pin"]["id"], first["pin"]["id"]);
}

#[tokio::test]
async fn vault_listing_carries_combined_back_to_bare_on_rollback() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = Fixture::empty();
    fixture.apply_listing(NOW, &recorded_listing());
    fixture.bind().await;
    fixture
        .ingest
        .snapshot(NOW, &[usage(COMBINED, LOGIN, NOW, 20.0)], true)
        .await;
    let first = admitted(
        request(
            &fixture,
            NOW,
            "before-rollback",
            "sticky",
            &[(COMBINED, LOGIN)],
        )
        .await,
        COMBINED,
        LOGIN,
    );
    fixture.apply_listing(REFRESHED, &before_refresh(Some(BARE), 3));
    let after = admitted(
        request(
            &fixture,
            REFRESHED,
            "after-rollback",
            "sticky",
            &[(BARE, LOGIN)],
        )
        .await,
        BARE,
        LOGIN,
    );
    assert_eq!(after["reason"]["code"], "sticky_hit", "{after}");
    assert_eq!(after["pin"]["id"], first["pin"]["id"]);
    assert_eq!(after["pin"]["generation"], first["pin"]["generation"]);
}

/// Routing restarted `hours` after it stored this listing for the first time,
/// having seen the same one every hour since, or not at all.
async fn restarted_after(hours: i64, confirmed: bool) -> (Fixture, i64) {
    const HOUR: i64 = 60 * 60 * 1_000;
    let fixture = bare_fixture().await;
    let listing = before_refresh(Some(BARE), 1);
    let accounts = crate::ACCOUNT_QUOTA.get().unwrap().clone();
    let mut view = None;
    for hour in (0..hours).filter(|hour| confirmed || *hour == 0) {
        account_quota::apply_and_persist_listing(
            fixture.harness.store(),
            &accounts,
            &listing,
            NOW + hour * HOUR,
            &mut view,
        )
        .unwrap();
    }
    let at = NOW + hours * HOUR;
    let mut restarted = restart_from(&fixture);
    let mut credentials = BrocaCredentials::default();
    account_quota::restore_credential_listing(restarted.harness.store(), &mut credentials);
    credentials.refresh_serving_methods(
        &accounts.lock().unwrap(),
        &[restarted.fact.clone()],
        at,
        &[],
    );
    credentials.publish_billing_catalog(
        crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&[restarted.fact.clone()]),
    );
    credentials.publish_plan_prices(&json!({"prices":[]}));
    restarted.credentials = credentials;
    restarted
        .harness
        .set_credentials(restarted.credentials.clone());
    restarted.bind().await;
    restarted
        .ingest
        .snapshot(at, &[usage(BARE, LOGIN, at, 20.0)], true)
        .await;
    (restarted, at)
}

/// Logins rarely change. The vault confirming the same list all the time must
/// keep it fresh for the restart that comes while the vault is away.
#[tokio::test]
async fn a_restart_long_after_the_last_login_change_serves_from_the_confirmed_list() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let (restarted, at) = restarted_after(30, true).await;
    let _later = crate::InjectedClock::set(at as u64);
    let (ty, answer) = request(&restarted, at, "after", "new", &[(BARE, LOGIN)]).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["account"]["account_id"], BARE);
}

/// A list nobody confirmed for a day may name logins that are gone. The refusal
/// says when to ask again, as it does while routing has no list at all.
#[tokio::test]
async fn an_unconfirmed_list_of_yesterday_is_refused_with_a_retry_time() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let (restarted, at) = restarted_after(30, false).await;
    let _later = crate::InjectedClock::set(at as u64);
    let (ty, answer) = request(&restarted, at, "after", "new", &[(BARE, LOGIN)]).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "account_selection_unavailable", "{answer}");
    assert_eq!(answer["detail"]["retry_after_s"], 3, "{answer}");
}
