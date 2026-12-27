use super::*;
use crate::account_selection::roster::allocator_roster;
use crate::account_selection::{handle, rfc3339, Ctx, OpReply, ACCOUNT_FOR_OP};
use crate::config_overrides::AccountSelectionFlags;
use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use striatum_core::accounts::{AllocatorPolicy, ResetTime};
use striatum_core::model_router::ModelRouteStateSnapshot;
use striatum_core::quota::merge_quota_overlay;

#[path = "supply_tests.rs"]
mod supply_tests;

pub(crate) const NOW: i64 = 1_795_708_800_000;
pub(crate) const A: &str = "00000000-0000-4000-8000-00000000001a";
pub(crate) const B: &str = "00000000-0000-4000-8000-00000000001b";
pub(crate) const CRED_A: &str = "oauth:anthropic:quota-incident-a";
pub(crate) const CRED_B: &str = "oauth:anthropic:quota-incident-b";

fn list_logins(live: &LiveQuota, ambiguous: bool) {
    let login = |credential: &str, account: &str, adapter: &str| ListedCredential {
        id: credential.into(),
        credential_type: "oauth".into(),
        refresh_adapter: Some(adapter.into()),
        provider_ids: vec![adapter.into()],
        account_id: Some(account.into()),
        state: "active".into(),
        ..Default::default()
    };
    let mut credentials = vec![login(CRED_A, A, "anthropic"), login(CRED_B, B, "anthropic")];
    if ambiguous {
        credentials.push(login("oauth:openai:other", A, "openai"));
    }
    account_quota::apply_roster_listing(
        &mut live.accounts.lock().unwrap(),
        &ScopedCredentialListing {
            credentials,
            view: if ambiguous { "ambiguous" } else { "initial" }.into(),
            ..Default::default()
        },
        NOW,
    );
}

pub(crate) fn claude(account: &str, at: i64) -> Value {
    let (credential, used) = if account == A {
        (CRED_A, 5.0)
    } else {
        (CRED_B, 50.0)
    };
    json!({
        "provider": "claude", "apiProvider": "anthropic", "account": account,
        "credentialRef": credential, "accountInfo": {"email": format!("{account}@example.test")},
        "fetchedAt": rfc3339(at), "usage": {
            "primary": {"usedPercent": used, "windowMinutes": 300},
            "secondary": {"usedPercent": used, "windowMinutes": 10080}
        }
    })
}

pub(crate) fn timed_out_claude() -> Value {
    json!({
        "provider": "claude", "apiProvider": "anthropic", "credentialRef": CRED_A,
        "error": "fetch deadline exceeded", "errorClass": "upstream_failed"
    })
}

pub(crate) struct AdmissionIngest(LiveQuota);

impl AdmissionIngest {
    pub(crate) fn new(store: SharedStore, accounts: account_quota::SharedAccountQuota) -> Self {
        Self(LiveQuota {
            cache: Default::default(),
            accounts,
            store,
            snapshot_baseline: Default::default(),
            supply: Default::default(),
        })
    }

    pub(crate) async fn snapshot(&self, at: i64, entries: &[Value], complete: bool) {
        ingest_snapshot(&self.0, at, entries, complete).await;
    }

    pub(crate) async fn sample(&self, at: i64, entry: Value) {
        ingest_sample(&self.0, at, entry).await;
    }

    pub(crate) fn commit_inventory(&self, at: i64, entries: &[Value]) {
        let _clock = crate::InjectedClock::set(at as u64);
        let body = json!({"result": entries, "completeProviders": ["claude"]});
        self.0
            .store(&serde_json::to_vec(&body).unwrap(), false)
            .unwrap();
    }
}

async fn ingest_snapshot(live: &LiveQuota, at: i64, entries: &[Value], complete: bool) {
    let _clock = crate::InjectedClock::set(at as u64);
    let mut source = Source {
        snapshot: serde_json::to_vec(&json!({
            "result": entries, "completeProviders": if complete { vec!["claude"] } else { vec![] }
        }))
        .unwrap(),
        ..Default::default()
    };
    assert!(snapshot(&mut source, live).await);
}

fn selection_overlay(windows: &[crate::ProviderUsage], at: i64) -> ModelRouteStateSnapshot {
    let mut snapshot = ModelRouteStateSnapshot {
        now: at as f64,
        ..Default::default()
    };
    let facts = [crate::tests::fact("anthropic", "synthetic-model")];
    merge_quota_overlay(&mut snapshot, windows, &facts, &[]);
    snapshot
}

fn live_selection_overlay(live: &LiveQuota, at: i64) -> ModelRouteStateSnapshot {
    selection_overlay(&live.cache.lock().unwrap().windows, at)
}

#[tokio::test]
async fn timestamps_agree_in_overlay_roster_and_reading_log() {
    const BASE: i64 = 1_767_225_600_000; // 2026-01-01T00:00:00Z
    let at = BASE + 60_000;
    for (timestamp, expected) in [
        (Some("2026-01-01T00:02:00Z"), Some(BASE + 120_000)),
        (Some("2026-01-01T00:02:00z"), Some(BASE + 120_000)),
        (
            Some("2026-01-01T02:02:00.123999999999+02:00"),
            Some(BASE + 120_123),
        ),
        (Some("2025-12-31T19:02:00-05:00"), Some(BASE + 120_000)),
        (Some("2026-01-01T00:02:00.5"), Some(BASE + 120_500)),
        (Some("2026-01-01T00:00:00z"), Some(BASE)),
        (Some("1969-12-31T23:59:59.9999Z"), Some(-1)),
        (Some("2026-02-31T00:02:00Z"), None),
        (Some("2026-01-01T00:02:00Zextra"), None),
        (Some("2026-01-01T00:02:00+02"), None),
        (Some("2026-01-01X00:02:00Z"), None),
        (Some("2026-01-01T00:02:00."), None),
        (None, None),
    ] {
        let (_scratch, live) = fixture();
        list_logins(&live, false);
        let mut entry = claude(A, at);
        entry["fetchedAt"] = json!(timestamp);
        entry["usage"] = json!({"primary": {
            "usedPercent": 100.0, "windowMinutes": 300, "resetsAt": timestamp,
        }});
        ingest_snapshot(&live, at, &[entry], true).await;

        let overlay = live_selection_overlay(&live, at);
        let expected_wall = match expected {
            Some(reset) if reset <= at => None,
            Some(reset) => Some(reset as f64),
            None => Some((at + 15 * 60_000) as f64),
        };
        assert_eq!(
            overlay
                .by_capacity
                .get(&striatum_core::CapacityId::from_parts(
                    "anthropic".to_owned(),
                    "synthetic-model".to_owned()
                ))
                .and_then(|state| state.quota_exhausted_until),
            expected_wall,
            "overlay: {timestamp:?}"
        );

        let roster = allocator_roster(&live.accounts.lock().unwrap(), "anthropic", at)
            .roster
            .unwrap();
        let quota = roster
            .accounts
            .into_iter()
            .find(|row| row.account_id == A)
            .unwrap()
            .quota
            .unwrap();
        assert_eq!(quota.observed_at_ms, expected, "roster: {timestamp:?}");
        let window = quota.five_hour.unwrap();
        let expected_reset = match (timestamp, expected) {
            (_, Some(reset)) => ResetTime::At(reset),
            (Some(_), None) => ResetTime::Unparsable,
            (None, None) => ResetTime::Missing,
        };
        assert_eq!(window.resets_at, expected_reset, "roster: {timestamp:?}");
        assert_eq!(window.used_percent, 100.0);

        let log = live
            .store
            .get_quota_readings(&format!("anthropic/{A}"))
            .unwrap();
        assert_eq!(log.len(), 1, "log: {timestamp:?}");
        assert_eq!(log[0].fetched_at, expected, "log: {timestamp:?}");
        assert_eq!(log[0].resets_at, expected, "log: {timestamp:?}");
        assert_eq!(log[0].used_percent, 100.0);
    }
}

#[tokio::test]
async fn duplicate_lanes_share_one_winner_for_accounts_picks_log_and_coverage() {
    let mut winner = claude(A, NOW);
    winner["epoch"] = json!("epoch-winner");
    winner["seq"] = json!(10);
    winner["source"] = json!("first-lane");
    let mut loser = winner.clone();
    loser["seq"] = json!(20);
    loser["usage"]["primary"]["usedPercent"] = json!(100.0);
    for (fetched_at, source) in [
        (NOW - 60_000, "earlier-lane"),
        (NOW, "second-lane"),
        (NOW, "first-lane"),
    ] {
        loser["fetchedAt"] = json!(rfc3339(fetched_at));
        loser["source"] = json!(source);
        for entries in [
            [loser.clone(), winner.clone()],
            [winner.clone(), loser.clone()],
        ] {
            let (_scratch, live) = fixture();
            ingest_snapshot(&live, NOW, &entries, true).await;
            let rows = stored_rows(&live);
            assert_eq!(rows.len(), 1);
            assert_eq!(
                serde_json::from_str::<Value>(&rows[0].entry_json).unwrap(),
                winner
            );

            let expected: crate::ProviderUsage = serde_json::from_value(winner.clone()).unwrap();
            assert_eq!(
                live.cache.lock().unwrap().windows.as_slice(),
                std::slice::from_ref(&expected)
            );
            assert_eq!(
                live_selection_overlay(&live, NOW),
                selection_overlay(&[expected], NOW)
            );

            let coverage = live.snapshot_baseline.lock().unwrap();
            assert_eq!(coverage.entries.len(), 1);
            let watermark = &coverage.entries[&("claude".into(), Some(A.into()))].watermark;
            assert_eq!(
                watermark
                    .as_ref()
                    .map(|(epoch, seq)| (epoch.as_str(), *seq)),
                Some(("epoch-winner", 10))
            );

            let log = live
                .store
                .get_quota_readings(&format!("anthropic/{A}"))
                .unwrap();
            assert_eq!(log.len(), 2);
            assert!(log.iter().all(|row| row.used_percent == 5.0), "{log:?}");
        }
    }
}

#[tokio::test]
async fn complete_inventory_omissions_leave_the_same_overlay_as_a_fresh_healthy_inventory() {
    let reset = NOW + 12 * 60 * 60_000;
    let window = |account, used| {
        let mut row = claude(account, NOW);
        row["usage"] = json!({"secondary": {
            "usedPercent": used, "windowMinutes": 10080, "resetsAt": rfc3339(reset),
        }});
        row
    };
    let idle = window(A, 0.0);
    let busy = window(B, 100.0);
    let mut cache_only = idle.clone();
    cache_only["account"] = Value::Null;
    cache_only["credentialRef"] = json!("oauth:anthropic:unlisted");
    let (_scratch, live) = fixture();
    ingest_snapshot(&live, NOW, &[idle, busy.clone(), cache_only], true).await;
    assert_eq!(stored_rows(&live).len(), 2);

    let at = NOW + 60_000;
    ingest_snapshot(&live, at, std::slice::from_ref(&busy), false).await;
    assert_eq!(live.cache.lock().unwrap().windows.len(), 3);
    assert_eq!(
        live_selection_overlay(&live, at).by_capacity[&striatum_core::CapacityId::from_parts(
            "anthropic".to_owned(),
            "synthetic-model".to_owned()
        )]
            .quota_exhausted_until,
        None
    );

    let undecodable = json!({"provider": "claude", "account": "unreadable", "usage": false});
    ingest_snapshot(&live, at, &[busy.clone(), undecodable], true).await;
    assert!(stored_rows(&live)
        .iter()
        .all(|row| row.tombstoned_at.is_none()));
    assert_eq!(
        live_selection_overlay(&live, at).by_capacity[&striatum_core::CapacityId::from_parts(
            "anthropic".to_owned(),
            "synthetic-model".to_owned()
        )]
            .quota_exhausted_until,
        None
    );

    let mut degraded = busy.clone();
    degraded["usage"] = Value::Null;
    degraded["error"] = json!("upstream read timed out");
    degraded["errorClass"] = json!("upstream_failed");
    ingest_snapshot(&live, at, &[degraded], true).await;
    let removed = stored_rows(&live)
        .into_iter()
        .find(|row| row.account_id == A)
        .unwrap();
    assert_eq!(removed.tombstoned_at, Some(at));
    assert_eq!(live.cache.lock().unwrap().windows.len(), 1);
    assert_eq!(
        live_selection_overlay(&live, at).by_capacity[&striatum_core::CapacityId::from_parts(
            "anthropic".to_owned(),
            "synthetic-model".to_owned()
        )]
            .quota_exhausted_until,
        Some(reset as f64)
    );

    ingest_snapshot(&live, at, std::slice::from_ref(&busy), true).await;
    let (_fresh_scratch, fresh) = fixture();
    ingest_snapshot(&fresh, at, &[busy], true).await;
    let expected = live_selection_overlay(&fresh, at);
    assert_eq!(
        expected.by_capacity[&striatum_core::CapacityId::from_parts(
            "anthropic".to_owned(),
            "synthetic-model".to_owned()
        )]
            .quota_exhausted_until,
        Some(reset as f64)
    );
    assert_eq!(live_selection_overlay(&live, at), expected);
    assert_eq!(
        live.cache.lock().unwrap().windows.as_slice(),
        fresh.cache.lock().unwrap().windows.as_slice()
    );
}

#[tokio::test]
async fn complete_inventory_keeps_only_the_winning_spelling_of_a_resolved_login() {
    let (_scratch, live) = fixture();
    list_logins(&live, false);
    let explicit = claude(A, NOW);
    ingest_snapshot(&live, NOW, std::slice::from_ref(&explicit), true).await;

    let at = NOW + 60_000;
    let mut credential_only = claude(A, at);
    credential_only["account"] = Value::Null;
    ingest_snapshot(&live, at, &[credential_only.clone(), explicit], true).await;

    let rows = stored_rows(&live);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].account_id, A);
    assert_eq!(rows[0].tombstoned_at, None);
    assert_eq!(
        serde_json::from_str::<Value>(&rows[0].entry_json).unwrap(),
        credential_only
    );
    let cache = live.cache.lock().unwrap();
    assert_eq!(cache.windows.len(), 1);
    assert_eq!(cache.windows[0].account_identity(), Some(CRED_A));
    let coverage = live.snapshot_baseline.lock().unwrap();
    assert_eq!(coverage.entries.len(), 2);
    let kept: crate::ProviderUsage = serde_json::from_value(credential_only).unwrap();
    for name in [CRED_A, A] {
        assert_eq!(
            coverage.entries[&("claude".into(), Some(name.into()))].entry,
            kept
        );
    }
}

#[tokio::test]
async fn a_notice_under_a_logins_other_name_replaces_only_an_older_reading() {
    let (_scratch, live) = fixture();
    list_logins(&live, false);
    let at = NOW + 60_000;
    let by_account = claude(A, at);
    let by_credential = |fetched_at: i64, used: f64| {
        let mut reading = claude(A, fetched_at);
        reading["account"] = Value::Null;
        reading["usage"]["primary"]["usedPercent"] = json!(used);
        reading
    };
    ingest_snapshot(
        &live,
        at,
        &[by_account.clone(), by_credential(NOW, 5.0)],
        true,
    )
    .await;

    // The inventory's row under this name is older than this notice, but the
    // reading it kept for the login is newer.
    assert!(live
        .covered_by_snapshot(&by_credential(NOW + 30_000, 90.0), false)
        .unwrap());

    let store_sample = |at: i64, sample: &Value| {
        let _clock = crate::InjectedClock::set(at as u64);
        assert!(!live.covered_by_snapshot(sample, false).unwrap());
        live.store_sample(sample.clone()).unwrap();
    };
    let newer = by_credential(at + 30_000, 40.0);
    store_sample(at + 30_000, &newer);
    let mut expected: crate::ProviderUsage = serde_json::from_value(newer).unwrap();
    assert_eq!(
        live.cache.lock().unwrap().windows.as_slice(),
        std::slice::from_ref(&expected)
    );

    // An error keeps the last good window, whichever name it comes under.
    let mut failed = by_account;
    failed["fetchedAt"] = json!(rfc3339(at + 60_000));
    failed["usage"] = Value::Null;
    failed["error"] = json!("upstream read timed out");
    failed["errorClass"] = json!("upstream_failed");
    store_sample(at + 60_000, &failed);
    expected.account = Some(A.into());
    let cache = live.cache.lock().unwrap();
    assert_eq!(cache.windows.as_slice(), std::slice::from_ref(&expected));
    assert_eq!(
        cache.retained_degraded_since_ms.keys().collect::<Vec<_>>(),
        [&crate::quota_cache_key(&expected)]
    );
}

async fn ingest_sample(live: &LiveQuota, at: i64, sample: Value) {
    let bus = bus();
    let mut cursor = Cursor::new(&bus, live).await;
    let notice = |mut entry: Value, seq| {
        entry["epoch"] = json!("test-epoch");
        entry["seq"] = json!(seq);
        entry
    };
    let initial = notice(claude(A, NOW), 1);
    let mut source = Source {
        snapshot: serde_json::to_vec(&json!({
            "result": [initial, claude(B, NOW)], "completeProviders": ["claude"]
        }))
        .unwrap(),
        ..Default::default()
    };
    let mut sequence = SequenceState::default();
    // A fresh consumer first recovers the inventory; the next notice is incremental.
    for (at, entry) in [(NOW, initial), (at, notice(sample, 2))] {
        let _clock = crate::InjectedClock::set(at as u64);
        publish(&bus, &mut source, &entry.to_string()).await;
        consume_one(&mut cursor, &mut source, live, &mut sequence, SUBJECT)
            .await
            .unwrap();
    }
    assert_eq!(cursor.acks, 2);
    assert_eq!(source.snapshots, 1);
}

fn admit(live: &LiveQuota, at: i64, id: &str, key: &str, pin: Option<&Value>) -> Value {
    let mut params = json!({
        "provider": "anthropic", "model": "claude-opus-5-5", "affinity_model": "claude-opus-5-5",
        "conversation_key": key, "caller": {"runner": "broca", "harness": "test"},
        "admission_id": id, "mode": "admit", "initial_input_bytes": 1000,
        "candidates": {"view_digest": "runner-view", "accounts": [
            {"account_id": A, "credential_id": CRED_A},
            {"account_id": B, "credential_id": CRED_B}
        ]}
    });
    if let Some(pin) = pin {
        params["mode"] = json!("renew");
        params["expected_pin"] = json!({"id": pin["id"], "generation": pin["generation"]});
    }
    let body = serde_json::to_vec(&json!({"method": ACCOUNT_FOR_OP, "params": params})).unwrap();
    let ctx = Ctx {
        store: &live.store,
        accounts: Some(&live.accounts),
        flags: AccountSelectionFlags { enabled: true },
        policy: &AllocatorPolicy::default(),
        now_ms: at,
        classes: None,
    };
    match handle(ACCOUNT_FOR_OP, &body, "reserved:broca", &ctx) {
        OpReply::Result(value) => value,
        error => panic!("{id}: expected admission, got {error:?}"),
    }
}

fn admitted_on_a(reply: &Value, reason: &str) {
    assert_eq!(reply["reason"]["code"], reason, "{reply}");
    assert_eq!(reply["account"]["account_id"], A);
    assert_eq!(reply["account"]["credential_id"], CRED_A);
}

fn decision(live: &LiveQuota, id: &str) -> (Value, Value) {
    let row = live
        .store
        .account_decisions(striatum_store::DECISION_MODE_SERVE, 20)
        .unwrap()
        .into_iter()
        .find(|row| row.admission_id.as_deref() == Some(id))
        .unwrap();
    (
        serde_json::from_str(row.context_json.as_deref().unwrap()).unwrap(),
        serde_json::from_str(&row.decision_json).unwrap(),
    )
}

fn assert_cold_quota_unknown(live: &LiveQuota, id: &str, reason: &str) {
    let (context, decision) = decision(live, id);
    assert_eq!(context["roster"]["account_ids"], json!([A, B]));
    let note = decision["explanation"]["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|note| note["account_id"] == A)
        .unwrap();
    assert!(
        note["exclusions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|exclusion| exclusion["reason"] == reason),
        "expected {reason} for A: {note}"
    );
}

async fn pin_a(live: &LiveQuota) -> Value {
    list_logins(live, false);
    ingest_snapshot(live, NOW, &[claude(A, NOW), claude(B, NOW)], true).await;
    let first = admit(live, NOW, "initial", "sticky", None);
    admitted_on_a(&first, "cold_scored");
    first["pin"].clone()
}

fn renew_a(live: &LiveQuota, at: i64, id: &str, pin: &Value) {
    let reply = admit(live, at, id, "sticky", Some(pin));
    admitted_on_a(&reply, "sticky_hit");
    assert_eq!(reply["pin"]["id"], pin["id"]);
    assert_eq!(reply["pin"]["generation"], pin["generation"]);
}

#[tokio::test]
async fn claude_outage_shapes_keep_a_sticky_login_and_its_last_good_quota() {
    let (_scratch, live) = fixture();
    let pin = pin_a(&live).await;
    let mut stale = claude(A, NOW);
    stale["stale"] = json!({"since": rfc3339(NOW + 1_000), "class": "upstream_failed"});
    ingest_sample(&live, NOW + 1_000, stale.clone()).await;
    renew_a(&live, NOW + 1_000, "fast-failure", &pin);

    ingest_snapshot(
        &live,
        NOW + 2_000,
        &[timed_out_claude(), claude(B, NOW + 2_000)],
        false,
    )
    .await;
    {
        let guard = live.accounts.lock().unwrap();
        let key = ("claude".into(), A.into());
        let kept = &guard.readings.readings[&key];
        assert_eq!(kept.entry["fetchedAt"], stale["fetchedAt"]);
        assert_eq!(kept.entry["usage"], stale["usage"]);
        assert_eq!(kept.entry["stale"], stale["stale"]);
        assert!(!guard.readings.completeness["claude"].last_poll_complete);
    }
    renew_a(&live, NOW + 2_000, "deadline", &pin);

    ingest_snapshot(&live, NOW + 3_000, &[stale, claude(B, NOW + 3_000)], true).await;
    renew_a(&live, NOW + 3_000, "fast-failure-again", &pin);
}

#[tokio::test]
async fn claude_outage_deadline_shape_keeps_a_cold_login_with_unknown_quota() {
    let (_scratch, live) = fixture();
    list_logins(&live, false);
    ingest_snapshot(&live, NOW, &[timed_out_claude(), claude(B, NOW)], false).await;
    {
        let guard = live.accounts.lock().unwrap();
        let key = ("claude".into(), A.into());
        let stored = &guard.readings.readings[&key];
        assert_eq!(stored.entry, timed_out_claude());
        assert!(stored.tombstoned_at_ms.is_none());
    }
    let reply = admit(&live, NOW, "cold-deadline", "cold", None);
    assert_eq!(reply["account"]["account_id"], B);
    assert_cold_quota_unknown(&live, "cold-deadline", "entry_error_class");
}

#[tokio::test]
async fn vendorless_sample_does_not_withdraw_a_sticky_vault_login() {
    let (_scratch, live) = fixture();
    let pin = pin_a(&live).await;
    let mut sample = claude(A, NOW + 1_000);
    sample.as_object_mut().unwrap().remove("apiProvider");
    ingest_sample(&live, NOW + 1_000, sample).await;
    renew_a(&live, NOW + 1_000, "vendorless", &pin);
}

#[tokio::test]
async fn foreign_vendor_sample_does_not_withdraw_a_sticky_vault_login() {
    let (_scratch, live) = fixture();
    let pin = pin_a(&live).await;
    let mut sample = claude(A, NOW + 1_000);
    sample["apiProvider"] = json!("openai");
    ingest_sample(&live, NOW + 1_000, sample).await;
    renew_a(&live, NOW + 1_000, "foreign", &pin);
}

#[tokio::test]
async fn ambiguous_sample_join_does_not_withdraw_a_sticky_vault_login() {
    let (_scratch, live) = fixture();
    let pin = pin_a(&live).await;
    list_logins(&live, true);
    ingest_sample(&live, NOW + 1_000, claude(A, NOW + 1_000)).await;
    renew_a(&live, NOW + 1_000, "ambiguous", &pin);
}

#[tokio::test]
async fn tombstoned_vendorless_sample_does_not_withdraw_a_sticky_vault_login() {
    let (_scratch, live) = fixture();
    let pin = pin_a(&live).await;
    let mut sample = claude(A, NOW + 1_000);
    sample.as_object_mut().unwrap().remove("apiProvider");
    ingest_sample(&live, NOW + 1_000, sample).await;
    ingest_snapshot(&live, NOW + 2_000, &[claude(B, NOW + 2_000)], true).await;
    {
        let guard = live.accounts.lock().unwrap();
        let key = ("claude".into(), A.into());
        assert_eq!(
            guard.readings.readings[&key].tombstoned_at_ms,
            Some(NOW + 2_000)
        );
    }
    renew_a(&live, NOW + 2_000, "tombstone", &pin);
}

#[tokio::test]
async fn foreign_vendor_numbers_are_not_quota_for_a_vault_mapped_login() {
    let (_scratch, live) = fixture();
    list_logins(&live, false);
    let mut foreign = claude(A, NOW);
    foreign["apiProvider"] = json!("openai");
    ingest_snapshot(&live, NOW, &[foreign, claude(B, NOW)], true).await;
    let reply = admit(&live, NOW, "cold-foreign", "cold", None);
    assert_eq!(reply["account"]["account_id"], B);
    assert_cold_quota_unknown(&live, "cold-foreign", "quota_missing");
}
