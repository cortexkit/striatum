use super::*;
use crate::quota_events::admission_test_ingest::{
    claude, timed_out_claude, AdmissionIngest, A, B, CRED_A, CRED_B, NOW,
};
use cortexkit_claustrum_client::{decode_list_scoped_reply, ScopedCredentialListing};

mod claude_org_identity_tests;
mod seat_account_tests;

const OTHER_ACCOUNT: &str = "00000000-0000-4000-8000-00000000002a";
const MODEL: &str = "claude-opus-5-5";
const RUNNER: &str = "thalamus-harness";
const DEADLINE_AT: i64 = NOW + 31 * 60_000;
const INCARNATION: &str = "fixture-sign-in-a";

struct Fixture {
    harness: Arc<Harness>,
    credentials: BrocaCredentials,
    ingest: AdmissionIngest,
    fact: ModelFact,
    route: Option<Route>,
}

impl Fixture {
    async fn new() -> Self {
        Self::with_incarnation(Some(INCARNATION)).await
    }

    async fn with_incarnation(incarnation: Option<&str>) -> Self {
        let _clock = crate::InjectedClock::set(NOW as u64);
        let mut fixture = Self::empty();
        fixture.list(NOW, 1, incarnation, None);
        fixture.bind().await;
        fixture
            .ingest
            .snapshot(NOW, &[claude(A, NOW), claude(B, NOW)], true)
            .await;
        fixture
    }

    fn empty() -> Self {
        Self::with_harness(Harness::new("quota-binding"))
    }

    fn with_harness(harness: Arc<Harness>) -> Self {
        let mut fact = super::super::account_classes_tests::account_fact("anthropic");
        fact.model_id = MODEL.into();
        fact.auth_methods = Some(vec!["oauth".into()]);
        fact.billing_plane.as_mut().unwrap().auth_method = "oauth".into();
        fact.billing_plane.as_mut().unwrap().kind = "subscription".into();
        harness.install_facts(&[fact.clone()]);
        super::super::account_classes_tests::catalog_fact(&harness, &fact);
        let accounts = crate::ACCOUNT_QUOTA.get().unwrap().clone();
        let ingest = AdmissionIngest::new(harness.store.clone(), accounts);
        Self {
            harness,
            credentials: BrocaCredentials::default(),
            ingest,
            fact,
            route: None,
        }
    }

    async fn bind(&mut self) {
        self.harness.edit_config(|config| {
            config["runners"] = json!([{"module": RUNNER, "via_vault": true}]);
            config["providers"]["anthropic"]["subscription"] = json!(true);
        });
        self.route = Some(self.harness.bind(reserved(RUNNER), None).await);
    }

    fn list(&mut self, at: i64, version: u64, incarnation: Option<&str>, explicit_a: Option<&str>) {
        let listing = decode_list_scoped_reply(json!({
            "view": format!("{}-v{version}", incarnation.unwrap_or("legacy")), "credentials": [
                {"id": CRED_A, "type": "oauth", "auth_method": "oauth", "state": "active",
                    "incarnation": incarnation, "record_version": version, "operations":["get","list"], "refresh_adapter":"anthropic", "serves":["anthropic"],
                    "categories": ["llm-provider"], "provider_ids":["anthropic"], "account_id": explicit_a},
                {"id": CRED_B, "type": "oauth", "auth_method": "oauth", "state": "active",
                    "incarnation": "fixture-sign-in-b", "record_version": 1, "operations":["get","list"], "refresh_adapter":"anthropic", "serves":["anthropic"],
                    "categories": ["llm-provider"], "provider_ids":["anthropic"], "account_id": B}
            ], "grant_tuples": []
        })).unwrap();
        assert_eq!(
            listing.credentials.len(),
            2,
            "{:?}",
            listing.undecodable_credentials
        );
        assert_eq!(listing.credentials[0].account_id.as_deref(), explicit_a);
        assert_eq!(listing.credentials[0].record_version, version);
        assert_eq!(listing.credentials[0].incarnation.as_deref(), incarnation);
        self.apply_listing(at, &listing);
    }

    fn apply_listing(&mut self, at: i64, listing: &ScopedCredentialListing) {
        let accounts = crate::ACCOUNT_QUOTA.get().unwrap();
        account_quota::apply_and_persist_listing(
            self.harness.store(),
            accounts,
            listing,
            at,
            &mut None,
        )
        .unwrap();
        self.credentials.apply_listing(listing, at as u64);
        self.credentials.refresh_serving_methods(
            &accounts.lock().unwrap(),
            &[self.fact.clone()],
            at,
            &[],
        );
        self.credentials.publish_billing_catalog(
            crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&[self.fact.clone()]),
        );
        self.credentials.publish_plan_prices(&json!({"prices": []}));
        self.harness.set_credentials(self.credentials.clone());
    }

    fn restore_quota(&self) {
        let restored = account_quota::restore_account_state(self.harness.store());
        *crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap() = restored;
    }

    async fn admit(&self, at: i64, id: &str, conversation: &str, account: &str) -> Value {
        let _clock = crate::InjectedClock::set(at as u64);
        let runners = self.harness.operator_config().v1_runners();
        assert!(
            runners.iter().any(|runner| runner.module == RUNNER),
            "{runners:?}"
        );
        let reply = self.route.as_ref().unwrap().call("route.account_for", &json!({
            "provider": "anthropic", "model": MODEL, "conversation_key": conversation,
            "admission_id": id, "initial_input_bytes": 1000, "head_turn": true,
            "candidates": {"view_digest":"runner-list", "accounts":[
                {"account_id":account,"credential_id": CRED_A}, {"account_id":B,"credential_id": CRED_B}
            ]}
        })).await;
        assert_eq!(reply.0, FrameType::Response, "{reply:?}");
        reply.1["result"].clone()
    }

    fn decision(&self, id: &str) -> Value {
        let row = self
            .harness
            .store()
            .account_decisions(striatum_store::DECISION_MODE_SERVE, 20)
            .unwrap()
            .into_iter()
            .find(|row| row.admission_id.as_deref() == Some(id))
            .unwrap();
        let context: Value = serde_json::from_str(row.context_json.as_deref().unwrap()).unwrap();
        assert_eq!(context["roster"]["account_classes"], true);
        serde_json::from_str(&row.decision_json).unwrap()
    }

    async fn deadline(&self) {
        self.ingest
            .snapshot(
                DEADLINE_AT,
                &[timed_out_claude(), claude(B, DEADLINE_AT)],
                false,
            )
            .await;
    }
}

fn assert_sticky_on_a(reply: &Value) {
    assert_eq!(reply["reason"]["code"], "sticky_hit", "{reply}");
    assert_eq!(reply["account"]["account_id"], A, "{reply}");
    assert_eq!(reply["account"]["credential_id"], CRED_A, "{reply}");
}

#[tokio::test]
async fn recorded_claude_combined_account_joins_only_exact_usage_and_stays_sticky() {
    const REPLY: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/fixtures/claustrum-list-scoped-claude-combined-account-v1.json"
    ));
    const COMBINED: &str =
        "11111111-2222-4333-8444-555555555555:66666666-7777-4888-9999-000000000000";
    const BARE: &str = "11111111-2222-4333-8444-555555555555";
    const LOGIN: &str = "oauth:anthropic:example";

    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut listing = decode_list_scoped_reply(serde_json::from_slice(REPLY).unwrap()).unwrap();
    crate::tests::assign_recorded_login_provider(&mut listing.credentials[0], "anthropic");
    assert!(listing.undecodable_credentials.is_empty());
    let [row] = listing.credentials.as_slice() else {
        panic!(
            "expected one vault login, got {}",
            listing.credentials.len()
        );
    };
    assert_eq!(row.id, LOGIN);
    assert_eq!(row.state, "active");
    assert_eq!(row.account_id.as_deref(), Some(COMBINED));

    let mut fixture = Fixture::empty();
    fixture.apply_listing(NOW, &listing);
    fixture.bind().await;
    let route = fixture.route.as_ref().unwrap();
    let request = |id: &str, conversation: &str| {
        json!({
            "provider": "anthropic", "model": MODEL, "conversation_key": conversation,
            "admission_id": id, "initial_input_bytes": 1000, "head_turn": true,
            "candidates": {"view_digest": listing.view, "accounts": [
                {"account_id": row.account_id, "credential_id": row.id}
            ]}
        })
    };
    let reading = |account, at| {
        let mut entry = claude(account, at);
        // Make account the only identity the usage reading can join on.
        entry.as_object_mut().unwrap().remove("credentialRef");
        entry
    };
    fixture
        .ingest
        .snapshot(NOW, &[reading(BARE, NOW)], true)
        .await;
    let bare = route
        .call("route.account_for", &request("bare-usage", "bare"))
        .await;
    let decision = fixture.decision("bare-usage");
    assert_eq!(
        decision["explanation"]["roster"]["account_ids"],
        json!([COMBINED]),
        "{bare:?}"
    );
    assert_eq!(
        decision["explanation"]["accounts"][0]["exclusions"],
        json!([{"reason": "quota_missing"}]),
        "{decision}"
    );

    let at = NOW + 1_000;
    let _clock = crate::InjectedClock::set(at as u64);
    fixture
        .ingest
        .snapshot(at, &[reading(COMBINED, at)], true)
        .await;
    let first = route
        .call("route.account_for", &request("exact-usage", "sticky"))
        .await;
    assert_eq!(first.0, FrameType::Response, "{first:?}");
    let first = &first.1["result"];
    assert_eq!(first["account"]["account_id"], COMBINED, "{first}");
    assert_eq!(first["account"]["credential_id"], LOGIN, "{first}");
    assert_eq!(first["reason"]["code"], "cold_scored", "{first}");
    let decision = fixture.decision("exact-usage");
    let note = &decision["explanation"]["accounts"][0];
    assert_eq!(note["account_id"], COMBINED, "{note}");
    assert!(
        note["window_weights"]
            .as_array()
            .unwrap()
            .iter()
            .any(|window| window["used_percent"] == 50.0),
        "expected the matching Insula reading to score the login: {note}"
    );

    let sticky = route
        .call("route.account_for", &request("sticky-reuse", "sticky"))
        .await;
    assert_eq!(sticky.0, FrameType::Response, "{sticky:?}");
    let sticky = &sticky.1["result"];
    assert_eq!(sticky["reason"]["code"], "sticky_hit", "{sticky}");
    assert_eq!(sticky["account"], first["account"], "{sticky}");
    assert_eq!(sticky["pin"]["id"], first["pin"]["id"], "{sticky}");
}

#[tokio::test]
async fn claude_deadline_preserves_inferred_binding_and_thalamus_affinity() {
    let fixture = Fixture::new().await;
    let first = fixture.admit(NOW, "initial", "sticky", A).await;
    assert_eq!(first["account"]["account_id"], A, "{first}");
    assert_eq!(
        fixture.decision("initial")["explanation"]["roster"]["account_ids"],
        json!([A, B])
    );

    let mut stale = claude(A, NOW);
    stale["stale"] =
        json!({"class":"upstream_failed", "since":account_selection::rfc3339(NOW + 1_000)});
    fixture.ingest.sample(NOW + 1_000, stale.clone()).await;
    assert_sticky_on_a(
        &fixture
            .admit(NOW + 1_000, "fast-failure", "sticky", A)
            .await,
    );

    fixture.deadline().await;
    fixture.restore_quota();
    assert_sticky_on_a(&fixture.admit(DEADLINE_AT, "deadline", "sticky", A).await);
    fixture
        .ingest
        .snapshot(
            DEADLINE_AT + 1_000,
            &[stale, claude(B, DEADLINE_AT + 1_000)],
            true,
        )
        .await;
    assert_sticky_on_a(
        &fixture
            .admit(DEADLINE_AT + 1_000, "fast-failure-again", "sticky", A)
            .await,
    );
}

#[tokio::test]
async fn claude_deadline_leaves_inferred_login_in_thalamus_cold_roster_without_quota() {
    let mut fixture = Fixture::new().await;
    fixture.deadline().await;
    fixture.list(DEADLINE_AT, 1, Some(INCARNATION), None);
    let reply = fixture.admit(DEADLINE_AT, "cold", "cold", A).await;
    assert_eq!(reply["account"]["account_id"], B, "{reply}");
    let decision = fixture.decision("cold");
    assert_eq!(
        decision["explanation"]["roster"]["account_ids"],
        json!([A, B]),
        "{decision}"
    );
    let note = decision["explanation"]["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|note| note["account_id"] == A)
        .unwrap();
    assert!(
        note["exclusions"].as_array().unwrap().iter().any(|reason| {
            matches!(
                reason["reason"].as_str(),
                Some("quota_missing" | "entry_error_class")
            )
        }),
        "{note}"
    );
}

#[tokio::test]
async fn recreated_credential_drops_binding_and_learns_from_next_good_reading() {
    let mut fixture = Fixture::new().await;
    let first = fixture.admit(NOW, "initial", "sticky", A).await;
    assert_eq!(first["account"]["account_id"], A, "{first}");

    let at = NOW + 1_000;
    fixture.restore_quota();
    fixture.list(at, 1, Some("recreated-sign-in-a"), None);
    let cold = fixture.admit(at, "recreated", "new-cold", A).await;
    assert_eq!(cold["account"]["account_id"], B, "{cold}");
    assert_eq!(
        fixture.decision("recreated")["explanation"]["roster"]["account_ids"],
        json!([B, CRED_A])
    );

    let at = at + 1_000;
    let mut entry = claude(A, at);
    entry["account"] = json!(OTHER_ACCOUNT);
    fixture
        .ingest
        .snapshot(at, &[entry, claude(B, at)], true)
        .await;
    let rebound = fixture
        .admit(at, "rebound", "other-conversation", OTHER_ACCOUNT)
        .await;
    assert_eq!(rebound["account"]["account_id"], OTHER_ACCOUNT, "{rebound}");
    assert_eq!(rebound["account"]["credential_id"], CRED_A, "{rebound}");
}

#[tokio::test]
async fn same_incarnation_version_bump_without_new_quota_keeps_sticky_and_cold_binding() {
    let mut fixture = Fixture::new().await;
    let first = fixture.admit(NOW, "initial", "sticky", A).await;
    assert_eq!(first["account"]["account_id"], A, "{first}");

    let at = NOW + 1_000;
    fixture.restore_quota();
    fixture.list(at, 2, Some(INCARNATION), None);
    assert_sticky_on_a(&fixture.admit(at, "after-bump", "sticky", A).await);

    fixture.admit(at, "cold-after-bump", "cold", A).await;
    let decision = fixture.decision("cold-after-bump");
    assert_eq!(
        decision["explanation"]["roster"]["account_ids"],
        json!([A, B]),
        "{decision}"
    );
}

#[tokio::test]
async fn same_version_legacy_binding_adopts_incarnation_and_survives_refresh() {
    let mut fixture = Fixture::with_incarnation(None).await;
    let first = fixture.admit(NOW, "initial", "sticky", A).await;
    assert_eq!(first["account"]["account_id"], A, "{first}");

    let at = NOW + 1_000;
    fixture.restore_quota();
    fixture.list(at, 1, Some(INCARNATION), None);
    assert_sticky_on_a(&fixture.admit(at, "adopt", "sticky", A).await);

    let at = at + 1_000;
    fixture.restore_quota();
    fixture.list(at, 2, Some(INCARNATION), None);
    assert_sticky_on_a(&fixture.admit(at, "refresh", "sticky", A).await);
}

#[tokio::test]
async fn same_incarnation_rebind_needs_usable_attributable_quota() {
    let fixture = Fixture::new().await;
    let first = fixture.admit(NOW, "initial", "sticky", A).await;
    assert_eq!(first["account"]["account_id"], A, "{first}");

    let at = NOW + 1_000;
    let mut foreign = claude(A, at);
    foreign["account"] = json!(OTHER_ACCOUNT);
    foreign["apiProvider"] = json!("openai");
    fixture
        .ingest
        .snapshot(at, &[foreign, claude(B, at)], true)
        .await;
    assert_sticky_on_a(&fixture.admit(at, "foreign", "sticky", A).await);

    let at = at + 1_000;
    let mut error = timed_out_claude();
    error["account"] = json!(OTHER_ACCOUNT);
    fixture
        .ingest
        .snapshot(at, &[error, claude(B, at)], true)
        .await;
    assert_sticky_on_a(&fixture.admit(at, "unusable", "sticky", A).await);

    let at = at + 1_000;
    let mut stale = claude(A, NOW);
    stale["account"] = json!(OTHER_ACCOUNT);
    stale["stale"] = json!({"class":"upstream_failed", "since":account_selection::rfc3339(at)});
    fixture
        .ingest
        .snapshot(at, &[stale, claude(B, at)], true)
        .await;
    assert_sticky_on_a(&fixture.admit(at, "stale", "sticky", A).await);

    let at = at + 1_000;
    let mut good = claude(A, at);
    good["account"] = json!(OTHER_ACCOUNT);
    fixture
        .ingest
        .snapshot(at, &[good, claude(B, at)], true)
        .await;
    let rebound = fixture
        .admit(at, "same-incarnation", "cold", OTHER_ACCOUNT)
        .await;
    assert_eq!(rebound["account"]["account_id"], OTHER_ACCOUNT, "{rebound}");
    assert_eq!(rebound["account"]["credential_id"], CRED_A, "{rebound}");
}
