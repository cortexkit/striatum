//! A workspace whose every sign-in names a distinct person splits into one
//! routing account per seat. These drive the real listing, quota intake,
//! allocator and carry against an on-disk store, with runners sending only the
//! vault's own workspace id and the seat's credential.

use super::*;

const WORKSPACE: &str = "00000000-0000-4000-8000-0000000000aa";
const SEAT_A: &str = "oauth:anthropic:seat-split-a";
const SEAT_B: &str = "oauth:anthropic:seat-split-b";
const SEAT_C: &str = "oauth:anthropic:seat-split-c";
const PERSON_A: &str = "person-split-a";
const PERSON_B: &str = "person-split-b";
const KEY_A: &str = "00000000-0000-4000-8000-0000000000aa:person-split-a";
const KEY_B: &str = "00000000-0000-4000-8000-0000000000aa:person-split-b";

/// The vault rows of one workspace, each with `person_id` when the vault knows it.
fn workspace_listing(view: &str, seats: &[(&str, Option<&str>)]) -> ScopedCredentialListing {
    let credentials: Vec<Value> = seats
        .iter()
        .map(|(credential, person)| {
            let mut row = json!({
                "id": credential, "type": "oauth", "auth_method": "oauth", "state": "active",
                "incarnation": format!("incarnation-{credential}"), "record_version": 1,
                "operations": ["get", "list"], "refresh_adapter": "anthropic",
                "serves": ["anthropic"], "categories": ["llm-provider"],
                "provider_ids": ["anthropic"], "account_id": WORKSPACE,
            });
            if let Some(person) = person {
                row["person_id"] = json!(person);
            }
            row
        })
        .collect();
    let listing = decode_list_scoped_reply(json!({
        "view": view, "credentials": credentials, "grant_tuples": []
    }))
    .unwrap();
    assert!(listing.undecodable_credentials.is_empty(), "{listing:?}");
    assert_eq!(listing.credentials.len(), seats.len());
    listing
}

/// A Usage Limits row for one seat, named by the workspace as Usage Limits does.
fn seat_usage(credential: &str, person: Option<&str>, at: i64, percent: f64) -> Value {
    let mut reading = claude(WORKSPACE, at);
    reading["credentialRef"] = json!(credential);
    if let Some(person) = person {
        reading["personId"] = json!(person);
    }
    reading["usage"]["primary"]["usedPercent"] = json!(percent);
    reading["usage"]["secondary"]["usedPercent"] = json!(percent);
    reading
}

async fn split_fixture() -> Fixture {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = Fixture::empty();
    fixture.apply_listing(
        NOW,
        &workspace_listing(
            "split",
            &[(SEAT_A, Some(PERSON_A)), (SEAT_B, Some(PERSON_B))],
        ),
    );
    fixture.bind().await;
    fixture
        .ingest
        .snapshot(
            NOW,
            &[
                seat_usage(SEAT_A, Some(PERSON_A), NOW, 10.0),
                seat_usage(SEAT_B, Some(PERSON_B), NOW, 60.0),
            ],
            true,
        )
        .await;
    fixture
}

async fn account_for(
    fixture: &Fixture,
    at: i64,
    id: &str,
    conversation: &str,
    candidates: &[&str],
) -> (FrameType, Value) {
    let _clock = crate::InjectedClock::set(at as u64);
    // Runners relay the vault's values: the workspace id and the seat's credential.
    let accounts = candidates
        .iter()
        .map(|credential| json!({"account_id": WORKSPACE, "credential_id": credential}))
        .collect::<Vec<_>>();
    let reply = fixture
        .route
        .as_ref()
        .unwrap()
        .call(
            "route.account_for",
            &json!({
                "provider": "anthropic", "model": MODEL, "admission_id": id,
                "conversation_key": conversation, "initial_input_bytes": 1000, "hold_wait_max_s": 0,
                "candidates": {"view_digest": "runner-list", "accounts": accounts},
            }),
        )
        .await;
    assert_no_seat_key(&reply.1);
    reply
}

/// A seat key never leaves routing: the sign-in plugins accept only the
/// vault's own account id.
fn assert_no_seat_key(wire: &Value) {
    let text = wire.to_string();
    assert!(
        !text.contains(KEY_A) && !text.contains(KEY_B),
        "seat key on the wire: {text}"
    );
}

fn admitted_on(reply: (FrameType, Value), credential: &str) -> Value {
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    let result = &reply.1["result"];
    assert_eq!(result["account"]["account_id"], WORKSPACE, "{result}");
    assert_eq!(result["account"]["credential_id"], credential, "{result}");
    result.clone()
}

async fn observe(fixture: &Fixture, body: Value) -> Value {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let reply = fixture
        .route
        .as_ref()
        .unwrap()
        .call("route.account_observe", &body)
        .await;
    assert_no_seat_key(&reply.1);
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    reply.1["result"].clone()
}

/// Usage Limits reports `credential`'s allowance used up, as it does when a
/// runner hits the wall. A wall the latest reading contradicts is not a quota
/// wall, so each wall below follows such a reading.
async fn exhaust(fixture: &Fixture, credential: &str, person: Option<&str>) {
    fixture
        .ingest
        .snapshot(NOW, &[seat_usage(credential, person, NOW, 99.0)], false)
        .await;
}

async fn weekly_wall(fixture: &Fixture, admission: &str, credential: &str, event: &str) {
    let observed = observe(fixture, json!({
        "event_id": event, "kind": "account_limit_exhausted", "admission_id": admission,
        "served_account_id": WORKSPACE, "credential_id": credential, "limit_window": "seven_day",
        "observed_at_ms": NOW, "resets_at_ms": NOW + 7_200_000, "resets_at_source": "body",
    }))
    .await;
    assert_eq!(observed["observation"]["bound"], true, "{observed}");
}

/// The accounts with an active wall, read inside every wall's reset window.
fn walled_accounts(fixture: &Fixture) -> Vec<String> {
    let _clock = crate::InjectedClock::set(NOW as u64 + 5_000);
    let mut accounts: Vec<String> = fixture
        .harness
        .store()
        .account_read(|tx| tx.active_pool_fences("anthropic"))
        .unwrap()
        .into_iter()
        .map(|fence| fence.evidence.account_id)
        .collect();
    accounts.sort();
    accounts
}

async fn account_status(fixture: &Fixture, at: i64) -> Value {
    let _clock = crate::InjectedClock::set(at as u64);
    let reply = fixture
        .route
        .as_ref()
        .unwrap()
        .call(
            "route.account_status",
            &json!({"provider": "anthropic", "account_id": WORKSPACE}),
        )
        .await;
    assert_no_seat_key(&reply.1);
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    let status = reply.1["result"].clone();
    assert_eq!(status["account_id"], WORKSPACE, "{status}");
    status
}

fn used_percent(account: &str) -> Option<f64> {
    let quota = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
    quota
        .readings
        .readings
        .get(&("claude".to_owned(), account.to_owned()))
        .filter(|reading| reading.tombstoned_at_ms.is_none())
        .and_then(|reading| reading.entry["usage"]["primary"]["usedPercent"].as_f64())
}

#[tokio::test]
async fn split_seats_are_two_accounts_with_their_own_readings() {
    let fixture = split_fixture().await;
    assert_eq!(used_percent(KEY_A), Some(10.0));
    assert_eq!(used_percent(KEY_B), Some(60.0));
    assert_eq!(used_percent(WORKSPACE), None);

    // The answer names the plain vault account id with the seat's credential.
    admitted_on(
        account_for(&fixture, NOW, "first", "first", &[SEAT_A, SEAT_B]).await,
        SEAT_A,
    );
    let decision = fixture.decision("first");
    assert_eq!(
        decision["explanation"]["roster"]["account_ids"],
        json!([KEY_A, KEY_B]),
        "{decision}"
    );
    let status = account_status(&fixture, NOW).await;
    assert_eq!(status["limit_state"], "available", "{status}");
}

#[tokio::test]
async fn a_weekly_wall_on_one_seat_leaves_the_other_seat_offered() {
    let fixture = split_fixture().await;
    admitted_on(
        account_for(&fixture, NOW, "walled", "walled", &[SEAT_A, SEAT_B]).await,
        SEAT_A,
    );
    exhaust(&fixture, SEAT_A, Some(PERSON_A)).await;
    // The runner echoes the vault's workspace id with the seat's credential.
    weekly_wall(&fixture, "walled", SEAT_A, "seat-a-wall").await;
    assert_eq!(walled_accounts(&fixture), [KEY_A]);

    admitted_on(
        account_for(&fixture, NOW, "after-wall", "cold", &[SEAT_A, SEAT_B]).await,
        SEAT_B,
    );
    let status = account_status(&fixture, NOW).await;
    assert_eq!(status["limit_state"], "available", "{status}");

    // Only the walled seat offered: the refusal names the workspace, never a seat.
    let refused = account_for(&fixture, NOW, "only-a", "only-a", &[SEAT_A]).await;
    assert_eq!(refused.0, FrameType::Error, "{refused:?}");
}

#[tokio::test]
async fn continuation_with_vault_ids_moves_to_the_other_seat() {
    let fixture = split_fixture().await;
    let admitted = admitted_on(
        account_for(&fixture, NOW, "run-a", "run-a", &[SEAT_A, SEAT_B]).await,
        SEAT_A,
    );
    observe(
        &fixture,
        json!({
            "event_id": "run-a-started", "kind": "admission_started",
            "admission_id": "run-a", "run_id": "run-a",
        }),
    )
    .await;
    exhaust(&fixture, SEAT_A, Some(PERSON_A)).await;
    let _clock = crate::InjectedClock::set(NOW as u64);
    let reply = fixture.route.as_ref().unwrap().call("route.account_for", &json!({
        "mode": "continue", "run_id": "run-a", "admission_id": "run-a",
        "conversation_key": "run-a", "previous_decision_id": admitted["reason"]["decision_id"],
        "selection_id": "run-a-continue",
        "exhausted": {
            "credential_id": SEAT_A, "account": WORKSPACE, "limit_window": "seven_day",
            "observed_at_ms": NOW, "resets_at_ms": NOW + 7_200_000,
        },
    })).await;
    assert_no_seat_key(&reply.1);
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    let offer = &reply.1["result"];
    assert_eq!(offer["kind"], "offer", "{offer}");
    assert_eq!(offer["account"], WORKSPACE, "{offer}");
    assert_eq!(offer["credential_id"], SEAT_B, "{offer}");
    assert_eq!(walled_accounts(&fixture), [KEY_A]);
}

#[tokio::test]
async fn a_workspace_concurrency_cap_applies_to_each_seat() {
    let fixture = split_fixture().await;
    fixture.harness.edit_config(|config| {
        config["concurrency"] = json!({"enforcement_enabled": true, "accounts": {
            format!("anthropic/{WORKSPACE}"): {"limit": 1, "scope": "account"}
        }});
    });
    admitted_on(
        account_for(&fixture, NOW, "cap-a", "cap-a", &[SEAT_A]).await,
        SEAT_A,
    );
    // The second conversation on seat A finds that seat full; seat B has its own slot.
    let full = account_for(&fixture, NOW, "cap-a-again", "cap-a-again", &[SEAT_A]).await;
    assert_eq!(full.0, FrameType::Error, "{full:?}");
    admitted_on(
        account_for(&fixture, NOW, "cap-b", "cap-b", &[SEAT_B]).await,
        SEAT_B,
    );
    let count = |account: &str| {
        crate::account_state::snapshot(fixture.harness.store())
            .unwrap()
            .inflight
            .count(
                "anthropic",
                account,
                crate::account_state::InflightScope::Account,
                NOW,
            )
    };
    assert_eq!((count(KEY_A), count(KEY_B)), (1, 1));
}

#[tokio::test]
async fn a_workspace_with_an_unknown_person_stays_one_account() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = Fixture::empty();
    fixture.apply_listing(
        NOW,
        &workspace_listing("half-known", &[(SEAT_A, Some(PERSON_A)), (SEAT_B, None)]),
    );
    fixture.bind().await;
    // Usage Limits sends one merged row while any seat's person is unknown.
    fixture
        .ingest
        .snapshot(NOW, &[seat_usage(SEAT_A, None, NOW, 30.0)], true)
        .await;
    assert_eq!(used_percent(WORKSPACE), Some(30.0));
    assert_eq!(used_percent(KEY_A), None);
    let reply = account_for(&fixture, NOW, "merged", "merged", &[SEAT_A, SEAT_B]).await;
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    assert_eq!(reply.1["result"]["account"]["account_id"], WORKSPACE);
    assert_eq!(
        fixture.decision("merged")["explanation"]["roster"]["account_ids"],
        json!([WORKSPACE])
    );
}

#[tokio::test]
async fn a_split_and_a_re_merge_carry_walls_both_ways() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = Fixture::empty();
    fixture.apply_listing(
        NOW,
        &workspace_listing("merged", &[(SEAT_A, Some(PERSON_A)), (SEAT_B, None)]),
    );
    fixture.bind().await;
    fixture
        .ingest
        .snapshot(NOW, &[seat_usage(SEAT_A, None, NOW, 20.0)], true)
        .await;
    admitted_on(
        account_for(&fixture, NOW, "merged-run", "merged-run", &[SEAT_A]).await,
        SEAT_A,
    );
    exhaust(&fixture, SEAT_A, None).await;
    weekly_wall(&fixture, "merged-run", SEAT_A, "workspace-wall").await;
    assert_eq!(walled_accounts(&fixture), [WORKSPACE]);

    // Every seat's person becomes known: the workspace wall stays on each seat.
    let at = NOW + 1_000;
    fixture.apply_listing(
        at,
        &workspace_listing(
            "split",
            &[(SEAT_A, Some(PERSON_A)), (SEAT_B, Some(PERSON_B))],
        ),
    );
    assert_eq!(walled_accounts(&fixture), [KEY_A, KEY_B]);
    let blocked = account_for(&fixture, at, "split-blocked", "cold", &[SEAT_A, SEAT_B]).await;
    assert_eq!(blocked.0, FrameType::Error, "{blocked:?}");

    // A new seat without a person merges the workspace again; both seats'
    // walls land on the merged account.
    let at = at + 1_000;
    fixture.apply_listing(
        at,
        &workspace_listing(
            "re-merged",
            &[
                (SEAT_A, Some(PERSON_A)),
                (SEAT_B, Some(PERSON_B)),
                (SEAT_C, None),
            ],
        ),
    );
    assert_eq!(walled_accounts(&fixture), [WORKSPACE, WORKSPACE]);
    let blocked = account_for(&fixture, at, "merged-blocked", "cold-2", &[SEAT_C]).await;
    assert_eq!(blocked.0, FrameType::Error, "{blocked:?}");
    crate::account_state::assert_load_equivalent(fixture.harness.store(), at);
}

#[tokio::test]
async fn a_re_merge_keeps_a_wall_from_either_seat() {
    let mut fixture = split_fixture().await;
    admitted_on(
        account_for(&fixture, NOW, "seat-b-run", "seat-b-run", &[SEAT_B]).await,
        SEAT_B,
    );
    exhaust(&fixture, SEAT_B, Some(PERSON_B)).await;
    weekly_wall(&fixture, "seat-b-run", SEAT_B, "seat-b-wall").await;
    assert_eq!(walled_accounts(&fixture), [KEY_B]);
    let at = NOW + 1_000;
    fixture.apply_listing(
        at,
        &workspace_listing(
            "re-merged-b",
            &[
                (SEAT_A, Some(PERSON_A)),
                (SEAT_B, Some(PERSON_B)),
                (SEAT_C, None),
            ],
        ),
    );
    assert_eq!(walled_accounts(&fixture), [WORKSPACE]);
    let blocked = account_for(&fixture, at, "via-seat-a", "via-seat-a", &[SEAT_A]).await;
    assert_eq!(blocked.0, FrameType::Error, "{blocked:?}");
}

#[tokio::test]
async fn a_single_seat_gaining_a_person_keeps_its_account_without_a_carry() {
    const SOLO: &str = "oauth:anthropic:seat-split-solo";
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = Fixture::empty();
    fixture.apply_listing(NOW, &workspace_listing("solo-unknown", &[(SOLO, None)]));
    fixture.bind().await;
    fixture
        .ingest
        .snapshot(NOW, &[seat_usage(SOLO, None, NOW, 15.0)], true)
        .await;
    let before = fixture.harness.store().account_quota_readings().unwrap();

    fixture.apply_listing(
        NOW + 1_000,
        &workspace_listing("solo-known", &[(SOLO, Some(PERSON_A))]),
    );
    {
        let quota = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
        assert_eq!(quota.credential_identities[SOLO].account_id, WORKSPACE);
        assert!(
            quota.identity_aliases.is_empty(),
            "{:?}",
            quota.identity_aliases
        );
    }
    assert_eq!(
        fixture.harness.store().account_quota_readings().unwrap(),
        before
    );
    let roster = fixture
        .harness
        .store()
        .account_vault_roster()
        .unwrap()
        .unwrap();
    let persisted: Value = serde_json::from_str(&roster.roster_json).unwrap();
    assert!(
        persisted.get("account_identity_aliases").is_none(),
        "{persisted}"
    );
    assert_eq!(
        persisted["listing"]["credentials"][0]["person_id"],
        PERSON_A
    );
    assert_eq!(used_percent(WORKSPACE), Some(15.0));
}

#[tokio::test]
async fn a_restart_derives_the_same_seat_accounts_from_the_boot_listing() {
    let fixture = split_fixture().await;
    let roster = fixture
        .harness
        .store()
        .account_vault_roster()
        .unwrap()
        .unwrap();
    let persisted: Value = serde_json::from_str(&roster.roster_json).unwrap();
    // The boot listing keeps the vault's own ids and each seat's person.
    for (row, (credential, person)) in persisted["listing"]["credentials"]
        .as_array()
        .unwrap()
        .iter()
        .zip([(SEAT_A, PERSON_A), (SEAT_B, PERSON_B)])
    {
        assert_eq!(row["id"], credential, "{row}");
        assert_eq!(row["account_id"], WORKSPACE, "{row}");
        assert_eq!(row["person_id"], person, "{row}");
    }

    *crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap() = Default::default();
    fixture.restore_quota();
    let quota = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
    assert_eq!(quota.credential_identities[SEAT_A].account_id, KEY_A);
    assert_eq!(quota.credential_identities[SEAT_B].account_id, KEY_B);
    let identities: Vec<_> = quota
        .roster
        .iter()
        .flat_map(|roster| &roster.identities)
        .map(|identity| identity.account_id.as_str())
        .collect();
    assert_eq!(identities, [KEY_A, KEY_B]);
    drop(quota);

    let mut credentials = BrocaCredentials::default();
    account_quota::restore_credential_listing(fixture.harness.store(), &mut credentials);
    assert_eq!(credentials.seat_accounts.vault_account(KEY_A), WORKSPACE);
    assert_eq!(
        credentials.seat_accounts.incoming(WORKSPACE, Some(SEAT_B)),
        [KEY_B]
    );
}

/// Model Runner's own request shapes: candidates and `requested_account` from
/// the vault rows (the workspace id, and only a credential), then `exhausted`
/// and `served_account_id` copied from routing's previous answer. It accepts an
/// answer only when the (`account_id`, `credential_id`) pair equals one it
/// offered, and the account id equals the token's vault `account_id`.
#[tokio::test]
async fn model_runner_round_trip_with_vault_ids_reaches_each_seat() {
    let fixture = split_fixture().await;
    fixture.harness.edit_config(|config| {
        config["runners"] = json!([
            {"module": RUNNER, "via_vault": true},
            {"module": "broca", "via_vault": true}
        ]);
    });
    let runner = fixture.harness.bind(reserved("broca"), None).await;
    let offered = [(WORKSPACE, SEAT_A), (WORKSPACE, SEAT_B)];
    let accepts = |answer_account: &Value, answer_credential: &Value| {
        assert_eq!(answer_account, WORKSPACE, "not the token's account id");
        assert!(
            offered
                .iter()
                .any(|(account, credential)| answer_account == account
                    && answer_credential == credential),
            "{answer_account} / {answer_credential} was not offered"
        );
    };
    let _clock = crate::InjectedClock::set(NOW as u64);
    let candidates = json!({"view_digest": "runner-list", "accounts": offered
        .iter()
        .map(|(account, credential)| json!({"account_id": account, "credential_id": credential}))
        .collect::<Vec<_>>()});
    // A request naming only a seat's credential gets a pair it offered.
    let requested = runner
        .call(
            "route.account_for",
            &json!({
                "mode": "admit", "provider": "anthropic", "model": MODEL,
                "admission_id": "runner-requested", "conversation_key": "runner-requested",
                "initial_input_bytes": 1000, "hold_wait_max_s": 0,
                "requested_account": {"credential_id": SEAT_B}, "candidates": candidates,
            }),
        )
        .await;
    assert_no_seat_key(&requested.1);
    assert_eq!(requested.0, FrameType::Response, "{requested:?}");
    let pinned = &requested.1["result"]["account"];
    accepts(&pinned["account_id"], &pinned["credential_id"]);

    // A requested account pins the run to it, and a pinned run is not moved
    // by a continuation, so the run that moves seats is admitted unpinned.
    let admit = runner
        .call(
            "route.account_for",
            &json!({
                "mode": "admit", "provider": "anthropic", "model": MODEL,
                "admission_id": "runner-run", "conversation_key": "runner-conversation",
                "initial_input_bytes": 1000, "hold_wait_max_s": 0, "candidates": candidates,
            }),
        )
        .await;
    assert_no_seat_key(&admit.1);
    assert_eq!(admit.0, FrameType::Response, "{admit:?}");
    let admitted = &admit.1["result"]["account"];
    accepts(&admitted["account_id"], &admitted["credential_id"]);
    assert_eq!(admitted["credential_id"], SEAT_A, "{admit:?}");
    let started = runner
        .call(
            "route.account_observe",
            &json!({
                "event_id": "runner-started", "kind": "admission_started",
                "admission_id": "runner-run", "run_id": "runner-run",
            }),
        )
        .await;
    assert_eq!(started.0, FrameType::Response, "{started:?}");
    drop(_clock);

    exhaust(&fixture, SEAT_A, Some(PERSON_A)).await;
    let _clock = crate::InjectedClock::set(NOW as u64);
    let next = runner.call("route.account_for", &json!({
        "mode": "continue", "run_id": "runner-run", "admission_id": "runner-run",
        "conversation_key": "runner-conversation",
        "previous_decision_id": admit.1["result"]["reason"]["decision_id"],
        "selection_id": "runner-continue",
        "exhausted": {
            "account": admitted["account_id"], "credential_id": admitted["credential_id"],
            "limit_window": "seven_day", "observed_at_ms": NOW, "resets_at_ms": NOW + 7_200_000,
        },
    })).await;
    assert_no_seat_key(&next.1);
    assert_eq!(next.0, FrameType::Response, "{next:?}");
    let offer = &next.1["result"];
    assert_eq!(offer["kind"], "offer", "{offer}");
    accepts(&offer["account"], &offer["credential_id"]);
    assert_eq!(offer["credential_id"], SEAT_B, "{offer}");

    // The run reports the seat it moved to with the vault id it was given.
    let served = runner
        .call(
            "route.account_observe",
            &json!({
                "event_id": "runner-moved", "kind": "admission_started",
                "admission_id": "runner-run", "run_id": "runner-run",
                "served_account_id": offer["account"], "credential_id": offer["credential_id"],
            }),
        )
        .await;
    assert_no_seat_key(&served.1);
    assert_eq!(served.0, FrameType::Response, "{served:?}");
    let effects: Vec<Value> = served.1["result"]["observation"]["effects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|effect| serde_json::from_str(effect.as_str().unwrap()).unwrap())
        .collect();
    assert!(
        effects.contains(&json!({"effect": "continuation_used"})),
        "{served:?}"
    );
    assert!(
        !effects
            .iter()
            .any(|effect| effect["effect"] == "served_account_mismatch"),
        "{served:?}"
    );
    assert_eq!(served.1["result"]["observation"]["bound"], true);
}

#[tokio::test]
async fn an_account_order_naming_the_workspace_ranks_each_seat_there() {
    const OTHER_LOGIN: &str = "oauth:anthropic:seat-split-other";
    const OTHER: &str = "00000000-0000-4000-8000-0000000000bb";
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = Fixture::empty();
    let mut listing = workspace_listing(
        "ordered",
        &[(SEAT_A, Some(PERSON_A)), (SEAT_B, Some(PERSON_B))],
    );
    let mut other = listing.credentials[0].clone();
    other.id = OTHER_LOGIN.into();
    other.account_id = Some(OTHER.into());
    other.person_id = None;
    other.incarnation = Some("incarnation-other".into());
    listing.credentials.push(other);
    fixture.apply_listing(NOW, &listing);
    fixture.bind().await;
    let mut other_usage = seat_usage(OTHER_LOGIN, None, NOW, 5.0);
    other_usage["account"] = json!(OTHER);
    fixture
        .ingest
        .snapshot(
            NOW,
            &[
                seat_usage(SEAT_A, Some(PERSON_A), NOW, 30.0),
                seat_usage(SEAT_B, Some(PERSON_B), NOW, 40.0),
                other_usage,
            ],
            true,
        )
        .await;
    let fixture = &fixture;
    let pick =
        |order: Value, id: &'static str| {
            fixture.harness.edit_config(|config| {
                config["accounts"] = json!({"strategy": "ordered", "order": order});
            });
            async move {
                let _clock = crate::InjectedClock::set(NOW as u64);
                let reply = fixture.route.as_ref().unwrap().call("route.account_for", &json!({
                "provider": "anthropic", "model": MODEL, "admission_id": id,
                "conversation_key": id, "initial_input_bytes": 1000, "hold_wait_max_s": 0,
                "candidates": {"view_digest": "runner-list", "accounts": [
                    {"account_id": WORKSPACE, "credential_id": SEAT_A},
                    {"account_id": WORKSPACE, "credential_id": SEAT_B},
                    {"account_id": OTHER, "credential_id": OTHER_LOGIN},
                ]},
            })).await;
                assert_no_seat_key(&reply.1);
                assert_eq!(reply.0, FrameType::Response, "{reply:?}");
                reply.1["result"]["account"]["credential_id"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            }
        };
    // An order written before the split names the workspace: its seats keep
    // that place, ahead of the account with more quota left.
    let first = pick(json!([WORKSPACE, OTHER]), "workspace-first").await;
    assert!([SEAT_A, SEAT_B].contains(&first.as_str()), "{first}");
    assert_eq!(
        pick(json!([OTHER, WORKSPACE]), "other-first").await,
        OTHER_LOGIN
    );
    // An entry naming the seat itself wins over the workspace entry.
    assert_eq!(
        pick(json!([KEY_B, OTHER, WORKSPACE]), "seat-b-first").await,
        SEAT_B
    );
}

#[tokio::test]
async fn a_copied_row_joins_its_original_seat() {
    const COPY: &str = "oauth:anthropic:seat-split-a-copy";
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = Fixture::empty();
    // Another computer's copy of seat A, listed without a marker.
    fixture.apply_listing(
        NOW,
        &workspace_listing(
            "with-copy",
            &[
                (SEAT_A, Some(PERSON_A)),
                (COPY, Some(PERSON_A)),
                (SEAT_B, Some(PERSON_B)),
            ],
        ),
    );
    fixture.bind().await;
    let quota = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
    let identities: Vec<_> = quota
        .roster
        .iter()
        .flat_map(|roster| &roster.identities)
        .map(|identity| {
            (
                identity.account_id.as_str(),
                identity.credential_ids.clone(),
            )
        })
        .collect();
    assert_eq!(
        identities,
        [
            (KEY_A, vec![SEAT_A.to_owned(), COPY.to_owned()]),
            (KEY_B, vec![SEAT_B.to_owned()]),
        ]
    );
}

#[tokio::test]
async fn the_vaults_recorded_seat_split_carries_the_first_sign_in() {
    // The vault's own samples: one sign-in whose person becomes known, then a
    // second seat in the same workspace, both for the same incarnation.
    let sample = |case: &str| {
        use base64::Engine;
        let samples: Value = serde_json::from_str(include_str!(
            "../../../../fixtures/claustrum-chatgpt-person-identity-v1/samples.json"
        ))
        .unwrap();
        let entry = samples["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["case"] == case)
            .unwrap()
            .clone();
        let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(entry["reply_b64url"].as_str().unwrap())
            .unwrap();
        decode_list_scoped_reply(serde_json::from_slice(&bytes).unwrap()).unwrap()
    };
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = Fixture::empty();
    fixture.apply_listing(NOW, &sample("established_list_scoped"));
    {
        let quota = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
        assert_eq!(
            quota.credential_identities["chatgpt:openai"].account_id,
            "workspace-synthetic-shared"
        );
        assert!(quota.identity_aliases.is_empty());
    }
    fixture.apply_listing(NOW + 1_000, &sample("workspace_seats_list_scoped"));
    let quota = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
    assert_eq!(
        quota.carried_account("chatgpt:openai", "workspace-synthetic-shared"),
        Some("workspace-synthetic-shared:person-synthetic-first")
    );
    assert_eq!(
        quota.credential_identities["chatgpt:openai:second-seat"].account_id,
        "workspace-synthetic-shared:person-synthetic-second"
    );
}
