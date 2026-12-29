use super::*;
use striatum_store::{AccountAdmissionRow, AccountCommandKind, AccountPinRow};

const PROVIDER: &str = "anthropic-platform";

fn busy(harness: &Harness, account: &str, credential: &str) {
    let now = NOW as i64;
    let row: AccountAdmissionRow = AccountAdmissionRow {
        principal: "fixture-runner".into(),
        admission_id: "fixture-holder".into(),
        request_fingerprint: "fixture-holder".into(),
        request_mode: "admit".into(),
        decision_id: "fixture-decision".into(),
        conversation_hash: "fixture-conversation".into(),
        provider: PROVIDER.into(),
        model: "claude".into(),
        account_id: account.into(),
        credential_id: credential.into(),
        pin_id: "pin-fixture-holder".into(),
        pin_generation: 1,
        state: "reserved".into(),
        charged: true,
        request_bytes: 1,
        request_bytes_estimated: false,
        committed_at: now,
        admission_valid_until: now + 60_000,
        lease_valid_until: now + 120_000,
        reply_json: "{}".into(),
        replay_cost_fact: None,
        run_id: None,
        started_at: None,
        started_late: false,
        released_at: None,
        finished_at: None,
        last_observed_at: None,
    };
    crate::account_writer::execute(harness.store(), AccountCommandKind::Repair, move |tx| {
        tx.insert_pin(&AccountPinRow {
            pin_id: row.pin_id.clone(),
            principal: row.principal.clone(),
            conversation_hash: row.conversation_hash.clone(),
            provider: row.provider.clone(),
            pin_generation: 1,
            affinity_model: row.model.clone(),
            account_id: row.account_id.clone(),
            credential_id: row.credential_id.clone(),
            pin_mode: "conversation_lease".into(),
            previous_pin_id: None,
            decision_id: row.decision_id.clone(),
            created_at: now,
        })?;
        tx.insert_admission(&row)
    })
    .unwrap();
}

fn fixture() -> (Arc<Harness>, Value) {
    let (harness, mut request) = key_fixture("apikey");
    harness.edit_config(|config| {
        config["concurrency"] =
            json!({"enforcement_enabled":true,"providers":{PROVIDER:{"limit":1}}});
        // The ordinary payment class includes the other keys. The restriction
        // still needs proof from the Vault row of the credential it can use.
        config["providers"][PROVIDER]["subscription"] = json!(true);
    });
    request["hold_wait_max_s"] = json!(0);
    key_readings(
        &harness,
        PROVIDER,
        &[(&credential("apikey", COVERED), NOW, 20, Some(RESET))],
    );
    (harness, request)
}

#[tokio::test]
async fn restricted_worker_waits_for_the_busy_covered_account_but_head_may_defer_admission() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, request) = fixture();
    let covered = credential("apikey", COVERED);
    // A prior run on a different credential still occupies the account's slot.
    busy(
        &harness,
        &covered,
        "apikey:anthropic:fixture-previous-login",
    );
    let caller = harness.bind(reserved("example-consumer"), None).await;
    assert!(selected(&caller, &request).await.get("cost").is_none());
    let mut restricted = request.clone();
    restricted["cost"] = json!("nothing_extra");
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        let detail = refused(&caller, &restricted, "no_route").await;
        assert_eq!(detail["reason"], "concurrency_full", "{detail}");
        assert_eq!(detail["reset_at_ms"], NOW + 30_000, "{detail}");
        harness
            .edit_config(|config| config["consumer_priorities"] = json!({"mason":"interactive"}));
        assert!(selected(&caller, &request).await.get("cost").is_none());
        assert_eq!(
            selected(&caller, &restricted).await["cost"],
            "nothing_extra"
        );
    })
    .await;
}

#[tokio::test]
async fn restricted_worker_can_use_idle_covered_account_when_metered_account_is_full() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, request) = fixture();
    let metered = credential("apikey", METERED);
    busy(&harness, &metered, &metered);
    let caller = harness.bind(reserved("example-consumer"), None).await;
    assert!(selected(&caller, &request).await.get("cost").is_none());
    let mut restricted = request.clone();
    restricted["cost"] = json!("nothing_extra");
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA], async {
        assert_eq!(
            selected(&caller, &restricted).await["cost"],
            "nothing_extra"
        );
        harness
            .edit_config(|config| config["consumer_priorities"] = json!({"mason":"interactive"}));
        assert!(selected(&caller, &request).await.get("cost").is_none());
        assert_eq!(
            selected(&caller, &restricted).await["cost"],
            "nothing_extra"
        );
    })
    .await;
}
