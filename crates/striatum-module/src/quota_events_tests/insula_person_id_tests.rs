use super::*;
use cortexkit_claustrum_client::decode_list_scoped_reply;

const TWO_SEATS: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/fixtures/insula-person-id-v1.1/usage-get-two-seats.reply.json"
));
const PERSON_UNKNOWN: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/fixtures/insula-person-id-v1.1/usage-get-person-unknown.reply.json"
));
const WORKSPACE: &str = "00000000-0000-4000-8000-00000000a001";
const SEAT_A: &str = "chatgpt:openai:seat-a";
const SEAT_B: &str = "chatgpt:openai:seat-b";
const NOW: i64 = 1_797_606_010_000;

fn seat_event(person: &str, key: &str) -> (Message, Vec<u8>) {
    let body = json!({"provider":"codex", "account":"workspace", "epoch":"test",
                      "seq":1, "personId":person});
    let digest = ContentDigest::of_bytes(&serde_json::to_vec(&body).unwrap());
    let message = Message {
        subject: SUBJECT.into(),
        id: key.into(),
        digest,
        headers: Headers::from([
            ("kind".into(), "quota_sampled".into()),
            ("provider".into(), "codex".into()),
            ("account".into(), "workspace".into()),
            ("person".into(), person.into()),
            ("epoch".into(), "test".into()),
            ("seq".into(), "1".into()),
        ]),
    };
    let envelope = json!({"result":{"event_name":"quota_sampled", "event_key":key,
        "digest":digest.to_string(), "body":body}});
    (message, serde_json::to_vec(&envelope).unwrap())
}

#[test]
fn seat_event_keys_and_sequence_numbers_are_person_specific() {
    // SHA-256 of {"account":"workspace","epoch":"test","person":"first","provider":"codex","seq":1}
    // and the same identity with "second". The sample body uses personId instead.
    let first = "30569b9735f0fda2ccdb0bc0946ed09b737bd9c8b322674c6baaea476616a259";
    let second = "76787218e36d5b15c166b4b060bdf843ceedbccb5b3b9904879f4f2298777321";
    let mut state = SequenceState::default();
    for (name, id) in [("first", first), ("second", second)] {
        let (message, bytes) = seat_event(name, id);
        let (sample, _) = verify(&message, &bytes).unwrap();
        assert!(!state.stale(&sample));
        state.commit(sample);
        assert!(state.stale(&verify(&message, &bytes).unwrap().0));
    }
    let (message, bytes) = seat_event("second", first);
    assert_eq!(
        verify(&message, &bytes).err().as_deref(),
        Some("quota sample event key mismatch")
    );
    let (mut message, bytes) = seat_event("first", first);
    for hint in [None, Some("second")] {
        message.headers.remove("person");
        if let Some(hint) = hint {
            message.headers.insert("person".into(), hint.into());
        }
        assert_eq!(
            verify(&message, &bytes).err().as_deref(),
            Some("quota sample header/body mismatch")
        );
    }
}

#[test]
fn first_person_notice_is_not_hidden_by_a_workspace_snapshot() {
    let (_scratch, live) = fixture();
    live.store(&snapshot_body(&body("epoch", 500, 33)), false)
        .unwrap();
    let mut event: Value = serde_json::from_str(&body("epoch", 1, 34)).unwrap();
    assert!(live.covered_by_snapshot(&event, false).unwrap());
    event["personId"] = json!(PERSON_A);
    assert!(!live.covered_by_snapshot(&event, false).unwrap());
}

fn vault_row(credential: &str, person: Option<&str>) -> Value {
    let mut row = json!({
        "id": credential, "type": "oauth", "auth_method": "chatgpt", "state": "active",
        "operations": ["read"], "categories": ["llm-provider"], "provider_ids": [],
        "record_version": 1, "refresh_adapter": "openai", "serves": ["openai"],
        "account_id": WORKSPACE
    });
    if let Some(person) = person {
        row["person_id"] = json!(person);
    }
    row
}

fn apply_vault_listing(live: &LiveQuota, rows: Vec<Value>) {
    let expected_len = rows.len();
    let listing = decode_list_scoped_reply(json!({
        "view": "chatgpt-workspace", "credentials": rows, "grant_tuples": []
    }))
    .expect("vault listing decodes");
    assert_eq!(listing.credentials.len(), expected_len);
    assert!(listing.undecodable_credentials.is_empty());
    assert!(listing
        .credentials
        .iter()
        .all(|row| row.account_id.as_deref() == Some(WORKSPACE)));
    account_quota::apply_roster_listing(&mut live.accounts.lock().unwrap(), &listing, NOW);
}

fn assert_decodes(body: &[u8], expected: &[(&str, f64)]) {
    let decoded = account_quota::decode_usage_envelope(body).expect("account envelope decodes");
    assert_eq!(decoded.complete_providers, ["codex"]);
    assert_eq!(decoded.unkeyed_entries, 0);
    assert!(decoded.undecodable_entries.is_empty(), "{decoded:?}");
    assert_eq!(decoded.entries.len(), expected.len());

    let envelope: Value = serde_json::from_slice(body).unwrap();
    let windows = crate::quota_consumer::decode_usage_result(&envelope["result"])
        .expect("cache result decodes");
    assert_eq!(windows.len(), expected.len());
    for (window, &(credential, used)) in windows.iter().zip(expected) {
        assert_eq!(window.account.as_deref(), Some(WORKSPACE));
        assert_eq!(window.credential_ref.as_deref(), Some(credential));
        assert_eq!(window.error_class, None);
        assert_eq!(
            window
                .usage
                .as_ref()
                .unwrap()
                .primary
                .as_ref()
                .unwrap()
                .used_percent,
            used
        );
    }
}

fn assert_workspace_reading(live: &LiveQuota, winner: &str, used: f64, credentials: &[&str]) {
    assert_account_readings(live, &[(WORKSPACE, winner, used, credentials)]);
}

/// Every stored reading, cache window and quota account, in account order:
/// (routing account, credentialRef of its reading, five-hour percent, the
/// active sign-ins the report joins to it).
fn assert_account_readings(live: &LiveQuota, expected: &[(&str, &str, f64, &[&str])]) {
    let rows = live.store.account_quota_readings().unwrap();
    assert_eq!(rows.len(), expected.len(), "{rows:?}");
    for (row, &(account, credential, used, _)) in rows.iter().zip(expected) {
        assert_eq!(row.account_id, account);
        let raw: Value = serde_json::from_str(&row.entry_json).unwrap();
        assert_eq!(raw["credentialRef"], credential);
        assert_eq!(raw["usage"]["primary"]["usedPercent"], used);
    }

    let cache = live.cache.lock().unwrap();
    let mut windows: Vec<_> = cache
        .windows
        .iter()
        .map(|window| {
            (
                window.account.clone().unwrap_or_default(),
                window.credential_ref.clone().unwrap_or_default(),
            )
        })
        .collect();
    windows.sort();
    let expected_windows: Vec<_> = expected
        .iter()
        .map(|&(account, credential, _, _)| (account.to_owned(), credential.to_owned()))
        .collect();
    assert_eq!(windows, expected_windows);
    drop(cache);

    let accounts = live.accounts.lock().unwrap();
    let report = account_quota::build_report(
        &accounts.readings,
        accounts.roster.as_ref(),
        &accounts.roster_poll,
        NOW,
    );
    assert_eq!(report.roster.identity_count, expected.len());
    assert_eq!(
        report.accounts.len(),
        expected.len(),
        "{:?}",
        report.accounts
    );
    for (account, &(id, _, used, credentials)) in report.accounts.iter().zip(expected) {
        assert_eq!(account.account_id, id);
        assert_eq!(account.five_hour.as_ref().unwrap().used_percent, used);
        assert!(account.vault.joined);
        assert_eq!(account.vault.active_credential_ids, credentials);
    }
}

const PERSON_A: &str = "user-0000000000000000000000a1";
const PERSON_B: &str = "user-0000000000000000000000b2";
const KEY_A: &str = "00000000-0000-4000-8000-00000000a001:user-0000000000000000000000a1";
const KEY_B: &str = "00000000-0000-4000-8000-00000000a001:user-0000000000000000000000b2";

#[test]
fn insula_two_chatgpt_seats_each_keep_their_own_reading() {
    assert_decodes(TWO_SEATS, &[(SEAT_A, 40.0), (SEAT_B, 100.0)]);
    let (_scratch, live) = fixture();
    apply_vault_listing(
        &live,
        vec![
            vault_row(SEAT_A, Some(PERSON_A)),
            vault_row(SEAT_B, Some(PERSON_B)),
        ],
    );
    let _clock = crate::InjectedClock::set(NOW as u64);
    let counts = account_quota::stable_readings::measure_rejections(KEY_B, || {
        live.store(TWO_SEATS, false).expect("inventory accepted");
    });
    // Every sign-in of the workspace names a distinct person, so each seat is
    // its own account: seat A keeps its 40% reading instead of losing to
    // seat B's newer 100% one, and neither reading is a conflict.
    assert_eq!(counts.classified, 1);
    assert_eq!(counts.conflict_warnings, 0);
    assert_eq!(counts.tombstone_warnings, 0);
    assert_account_readings(
        &live,
        &[
            (KEY_A, SEAT_A, 40.0, &[SEAT_A]),
            (KEY_B, SEAT_B, 100.0, &[SEAT_B]),
        ],
    );
}

#[test]
fn insula_chatgpt_person_unknown_still_joins_by_workspace() {
    assert_decodes(PERSON_UNKNOWN, &[(SEAT_A, 40.0)]);
    let (_scratch, live) = fixture();
    apply_vault_listing(&live, vec![vault_row(SEAT_A, None)]);
    let _clock = crate::InjectedClock::set(NOW as u64);
    live.store(PERSON_UNKNOWN, false)
        .expect("inventory accepted");
    assert_workspace_reading(&live, SEAT_A, 40.0, &[SEAT_A]);
}

#[test]
fn insula_reading_without_a_seat_in_a_split_workspace_is_not_used() {
    let (_scratch, live) = fixture();
    apply_vault_listing(
        &live,
        vec![
            vault_row(SEAT_A, Some(PERSON_A)),
            vault_row(SEAT_B, Some(PERSON_B)),
        ],
    );
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut envelope: Value = serde_json::from_slice(TWO_SEATS).unwrap();
    let rows = envelope["result"].as_array_mut().unwrap();
    // Seat B's row names a person the vault does not list for seat A's sign-in.
    rows[1]["credentialRef"] = json!(SEAT_A);
    // Seat A's row names neither a person nor a listed sign-in.
    rows[0].as_object_mut().unwrap().remove("personId");
    rows[0]["credentialRef"] = json!("chatgpt:openai:unlisted");
    // A row naming a person who is no listed seat of the workspace.
    let mut stranger = rows[1].clone();
    stranger["credentialRef"] = json!("chatgpt:openai:unlisted-seat");
    stranger["personId"] = json!("user-0000000000000000000000c3");
    rows.push(stranger);
    live.store(&serde_json::to_vec(&envelope).unwrap(), false)
        .expect("inventory accepted");
    assert!(live.store.account_quota_readings().unwrap().is_empty());
    assert!(live.cache.lock().unwrap().windows.is_empty());
}
