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
    let rows = live.store.account_quota_readings().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].account_id, WORKSPACE);
    let raw: Value = serde_json::from_str(&rows[0].entry_json).unwrap();
    assert_eq!(raw["credentialRef"], winner);
    assert_eq!(raw["usage"]["primary"]["usedPercent"], used);

    let cache = live.cache.lock().unwrap();
    assert_eq!(cache.windows.len(), 1);
    assert_eq!(cache.windows[0].credential_ref.as_deref(), Some(winner));
    drop(cache);

    let accounts = live.accounts.lock().unwrap();
    let report = account_quota::build_report(
        &accounts.readings,
        accounts.roster.as_ref(),
        &accounts.roster_poll,
        NOW,
    );
    assert_eq!(report.roster.identity_count, 1);
    let [account] = report.accounts.as_slice() else {
        panic!("expected one quota account: {:?}", report.accounts);
    };
    assert_eq!(account.account_id, WORKSPACE);
    assert_eq!(account.five_hour.as_ref().unwrap().used_percent, used);
    assert!(account.vault.joined);
    assert_eq!(account.vault.active_credential_ids, credentials);
}

#[test]
fn insula_two_chatgpt_seats_currently_share_one_workspace_reading() {
    assert_decodes(TWO_SEATS, &[(SEAT_A, 40.0), (SEAT_B, 100.0)]);
    let (_scratch, live) = fixture();
    apply_vault_listing(
        &live,
        vec![
            vault_row(SEAT_A, Some("user-0000000000000000000000a1")),
            vault_row(SEAT_B, Some("user-0000000000000000000000b2")),
        ],
    );
    let _clock = crate::InjectedClock::set(NOW as u64);
    let counts = account_quota::stable_readings::measure_rejections(WORKSPACE, || {
        live.store(TWO_SEATS, false).expect("inventory accepted");
    });
    // Pin today's behavior for the seat-identity design: the newer workspace
    // reading is shared by both logins instead of attaching one reading per seat.
    assert_eq!(counts.classified, 1);
    assert_eq!(counts.conflict_warnings, 0);
    assert_eq!(counts.tombstone_warnings, 0);
    assert_workspace_reading(&live, SEAT_B, 100.0, &[SEAT_A, SEAT_B]);
}

#[test]
fn insula_chatgpt_person_unknown_currently_joins_by_workspace() {
    assert_decodes(PERSON_UNKNOWN, &[(SEAT_A, 40.0)]);
    let (_scratch, live) = fixture();
    apply_vault_listing(&live, vec![vault_row(SEAT_A, None)]);
    let _clock = crate::InjectedClock::set(NOW as u64);
    live.store(PERSON_UNKNOWN, false)
        .expect("inventory accepted");
    assert_workspace_reading(&live, SEAT_A, 40.0, &[SEAT_A]);
}
