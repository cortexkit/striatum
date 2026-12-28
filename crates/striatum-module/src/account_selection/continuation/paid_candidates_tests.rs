use super::*;
use crate::account_quota::{apply_provider_reply, apply_roster_listing};
use crate::account_selection::*;
use crate::broca_credentials::BrocaCredentials;
use cortexkit_claustrum_client::{ChargeBasis, ListedCredential, ScopedCredentialListing};
use std::sync::{Arc, Mutex};
use striatum_core::accounts::{decide_with_context, AllocationContext};
use striatum_core::route_state_store::CredentialEntitlementFence;
use striatum_core::RouteStateStore;

const NOW: i64 = 1_800_000_000_000;
const PROVIDER: &str = "anthropic";
const MODEL: &str = "claude-haiku-5-5";
const VIEW: &str = "paid-candidates-listing";

fn pool(minor: i64, expiry: Option<i64>) -> Value {
    let mut pool = json!({
        "id":"prepaid", "label":"Prepaid balance", "basis":"stated", "funding":"granted",
        "remaining": {"minor":minor,"exponent":2,"unit":"USD"},
    });
    if let Some(at) = expiry {
        pool["expiresAt"] = json!(rfc3339(at));
    }
    pool
}

fn reading(source: &str, account: &str, at: i64, spend: Value) -> Value {
    json!({"provider":source,"apiProvider":PROVIDER,"account":account,"fetchedAt":rfc3339(at),"spend":spend})
}

fn key(id: &str, org: Option<&str>) -> ListedCredential {
    ListedCredential {
        id: id.into(),
        state: "active".into(),
        categories: vec!["llm-provider".into()],
        provider_ids: vec![PROVIDER.into()],
        auth_method: Some("apikey".into()),
        credential_type: "apikey".into(),
        charge_basis: ChargeBasis::MeteredApi,
        org_id: org.map(str::to_owned),
        ..Default::default()
    }
}

fn inputs(subscription: Option<bool>) -> Inputs {
    serde_json::from_value(json!({
        "version":1,"provider":PROVIDER,"model":MODEL,"auth_method":"apikey",
        "allowed_account_class":"not_pay_per_token","subscription":subscription,
        "harness":"example-runner","owner_scope":{"owner":"reserved:example-runner"},
        "initial_input_bytes":100,"initial_input_estimated":false
    }))
    .unwrap()
}

fn context(rows: Vec<ListedCredential>, readings: &[Value], vault_view: &str) -> ClassContext {
    let scratch = cortexkit_test_support::ScratchDir::new("paid-continuation-candidates");
    let store = SqliteRouteStateStore::open(&striatum_store::dev_descriptor(
        "paid-continuation-candidates",
        scratch.path().join("routing.db").to_string_lossy(),
    ))
    .unwrap();
    let mut fact = crate::tests::fact(PROVIDER, MODEL);
    fact.auth_methods = Some(vec!["apikey".into(), "oauth".into()]);
    store
        .upsert_fact(&fact, striatum_core::FactSource::Override)
        .unwrap();
    let config_file = scratch.path().join("routing.jsonc");
    crate::test_config::write(&config_file, "{}").unwrap();
    let config = crate::config_overrides::live_config(&config_file);
    let mut listing = ScopedCredentialListing {
        view: VIEW.into(),
        credentials: rows,
        ..Default::default()
    };
    let mut quota = AccountQuotaState::default();
    apply_roster_listing(&mut quota, &listing, NOW);
    let mut batch = BTreeMap::<_, Vec<Value>>::new();
    for row in readings {
        batch
            .entry(row["provider"].as_str().unwrap())
            .or_default()
            .push(row.clone());
    }
    for (provider, rows) in batch {
        apply_provider_reply(
            &mut quota,
            provider,
            &serde_json::to_vec(&json!({"result":rows})).unwrap(),
            NOW,
        )
        .unwrap();
    }
    listing.view = vault_view.into();
    let mut credentials = BrocaCredentials::default();
    credentials.apply_listing(&listing, NOW as u64);
    credentials.refresh_serving_methods(&Default::default(), &[fact], NOW, &[]);
    ClassContext::load(
        &store,
        &Arc::new(Mutex::new(credentials)),
        config,
        Some(&Arc::new(Mutex::new(quota))),
        NOW,
    )
    .unwrap()
}

fn view(account: &str, keys: &[&str]) -> AccountView {
    AccountView {
        account_id: account.into(),
        routing_provider: PROVIDER.into(),
        refresh_adapter: String::new(),
        credentials: keys
            .iter()
            .enumerate()
            .map(|(i, id)| CredentialRecord {
                credential_id: (*id).into(),
                default_record: i == 0,
                shared_copy: false,
                needs_reauth: false,
            })
            .collect(),
        model_reach: ModelReach::All,
        quota: None,
    }
}

fn roster(accounts: Vec<AccountView>, listing: &str) -> Roster {
    Roster {
        view_digest: listing.into(),
        fetched_at_ms: NOW,
        accounts,
    }
}

fn state(roster: Roster) -> AllocatorState {
    AllocatorState {
        roster: Some(roster),
        affinity: None,
        admissions: vec![],
        fences: vec![],
        principal_exclusions: vec![],
        operator_override: None,
        policy: AllocatorPolicy {
            strategy: AccountStrategy::Ordered,
            ..Default::default()
        },
    }
}

fn request() -> AccountRequest {
    AccountRequest {
        principal: "reserved:example-runner".into(),
        provider: PROVIDER.into(),
        model: MODEL.into(),
        affinity_model: MODEL.into(),
        conversation_key: "example-conversation".into(),
        conversation_key_source: ConversationKeySource::Caller,
        caller: CallerKind::Plugin,
        via_safety_recovery: false,
        initial_input_bytes: 100,
        initial_input_estimated: false,
        candidates: None,
        requested_account: None,
        preferred_existing_account: None,
        hold_wait_max_s: 0,
        pool: None,
    }
}

fn allocator_inputs(paid: &PaidCandidates) -> AllocationContext {
    AllocationContext {
        credit_expiry_by_credential: paid.expiries().clone(),
        ..Default::default()
    }
}

fn chosen(decision: &Decision) -> &str {
    &decision
        .admission()
        .expect("allocator admitted")
        .credential_id
}

#[test]
fn paid_continuation_prefers_unexpiring_credit_over_missing_local_sibling() {
    let classes = context(
        vec![
            key("missing-local", None),
            key("funded-shared", Some("org-funded")),
        ],
        &[reading(
            "example-console",
            "org-funded",
            NOW,
            json!([pool(100, None)]),
        )],
        VIEW,
    );
    let mut sibling = view("same-account", &["missing-local", "funded-shared"]);
    sibling.credentials[1].shared_copy = true;
    let roster = roster(vec![sibling], VIEW);
    let candidates =
        PaidCandidates::for_roster(&inputs(Some(false)), &classes, &roster, &BTreeSet::new());
    assert!(candidates.allows("funded-shared"));
    assert!(candidates.expiries().is_empty());
    let mut state = state(roster);
    let alloc = allocator_inputs(&candidates);
    assert_eq!(
        chosen(&decide_with_context(&request(), &state, NOW, &alloc)),
        "missing-local"
    );
    assert_eq!(
        chosen(&candidates.decide(&request(), &state, NOW, &alloc)),
        "funded-shared"
    );

    // Removing the funded credential in a later allocator iteration must not
    // remove its sibling or prevent the missing-reading fallback.
    state.roster.as_mut().unwrap().accounts[0].credentials.pop();
    assert_eq!(
        chosen(&candidates.decide(&request(), &state, NOW, &alloc)),
        "missing-local"
    );
}

#[test]
fn paid_continuation_balance_uses_current_readable_provider_or_console_evidence() {
    let rows = vec![
        key("missing", None),
        key("expired", None),
        key("unreadable", None),
        key("foreign", None),
        key("positive", None),
        key("provider-zero", Some("org-funded")),
        key("console-zero", Some("org-empty")),
        key("console-invalid", Some("org-invalid")),
    ];
    let mut foreign = reading("example-other", "foreign", NOW, json!([pool(100, None)]));
    foreign["apiProvider"] = json!("example-other");
    let readings = vec![
        reading(
            "example-provider",
            "expired",
            NOW - 24 * 60 * 60_000,
            json!([pool(0, None)]),
        ),
        reading(
            "example-old",
            "unreadable",
            NOW - 1_000,
            json!([pool(100, None)]),
        ),
        reading(
            "example-provider",
            "unreadable",
            NOW,
            json!([{"remaining":"invalid"}]),
        ),
        foreign,
        reading(
            "example-provider",
            "positive",
            NOW,
            json!([pool(100, None)]),
        ),
        reading(
            "example-provider",
            "provider-zero",
            NOW,
            json!([pool(0, None)]),
        ),
        reading(
            "example-console",
            "org-funded",
            NOW,
            json!([pool(100, Some(NOW + 60_000))]),
        ),
        reading(
            "example-provider",
            "console-zero",
            NOW,
            json!([pool(100, None)]),
        ),
        reading("example-console", "org-empty", NOW, json!([pool(0, None)])),
        reading(
            "example-console",
            "org-invalid",
            NOW,
            json!([{"remaining":"invalid"}]),
        ),
    ];
    let views: Vec<_> = rows.iter().map(|row| view(&row.id, &[&row.id])).collect();
    let fresh = context(rows.clone(), &readings, VIEW);
    let paid = PaidCandidates::for_roster(
        &inputs(Some(false)),
        &fresh,
        &roster(views.clone(), VIEW),
        &BTreeSet::new(),
    );
    assert_eq!(paid.funded, BTreeSet::from(["positive".into()]));
    assert_eq!(
        paid.allowed,
        [
            "missing",
            "expired",
            "unreadable",
            "foreign",
            "positive",
            "console-invalid"
        ]
        .map(str::to_owned)
        .into()
    );
    assert!(
        paid.expiries().is_empty(),
        "known provider emptiness outranks positive Console credit"
    );

    let stale = context(rows.clone(), &readings, "replacement-listing");
    let paid = PaidCandidates::for_roster(
        &inputs(Some(false)),
        &stale,
        &roster(views, "replacement-listing"),
        &BTreeSet::new(),
    );
    assert!(paid.funded.is_empty());
    assert_eq!(
        paid.allowed,
        rows.into_iter().map(|row| row.id).collect(),
        "old zeroes do not exclude new listings"
    );
}

#[test]
fn paid_continuation_real_expiry_order_and_unavailable_funded_fallback() {
    let rows = vec![
        key("missing", None),
        key("later", Some("org-later")),
        key("earliest", Some("org-earliest")),
    ];
    let classes = context(
        rows,
        &[
            reading(
                "example-console",
                "org-later",
                NOW,
                json!([pool(200, Some(NOW + 60_000))]),
            ),
            reading(
                "example-console",
                "org-earliest",
                NOW,
                json!([pool(100, Some(NOW + 10_000))]),
            ),
        ],
        VIEW,
    );
    let roster = roster(
        vec![
            view("a-missing", &["missing"]),
            view("b-later", &["later"]),
            view("c-earliest", &["earliest"]),
        ],
        VIEW,
    );
    let paid =
        PaidCandidates::for_roster(&inputs(Some(false)), &classes, &roster, &BTreeSet::new());
    let mut alloc = allocator_inputs(&paid);
    let state = state(roster);
    let result = paid.decide(&request(), &state, NOW, &alloc);
    assert_eq!(chosen(&result), "earliest");
    assert_eq!(
        result.explanation.credit_expiry.unwrap().expires_at_ms,
        NOW + 10_000
    );

    let mut limited = request();
    limited.candidates = Some(RunnerCandidates {
        view_digest: VIEW.into(),
        accounts: vec![CandidateRef {
            account_id: "a-missing".into(),
            credential_id: "missing".into(),
        }],
    });
    assert_eq!(
        chosen(&paid.decide(&limited, &state, NOW, &alloc)),
        "missing",
        "funded keys cannot escape the runner's candidates"
    );
    alloc.route_fenced.insert("c-earliest".into());
    assert_eq!(
        chosen(&paid.decide(&request(), &state, NOW, &alloc)),
        "later"
    );
    alloc.route_fenced.insert("b-later".into());
    assert_eq!(
        chosen(&paid.decide(&request(), &state, NOW, &alloc)),
        "missing"
    );
}

#[test]
fn paid_continuation_filters_class_global_blocks_and_run_exclusions_by_key() {
    let mut plan = key("plan-key", None);
    plan.charge_basis = ChargeBasis::SubscriptionIncluded;
    let mut inactive_plan = key("inactive-plan-key", None);
    inactive_plan.charge_basis = ChargeBasis::SubscriptionIncluded;
    inactive_plan.state = "disabled".into();
    let mut unknown = key("unknown-auth", None);
    unknown.auth_method = None;
    let mut signin = key("signin", None);
    signin.auth_method = Some("oauth".into());
    signin.credential_type = "oauth".into();
    let mut classes = context(
        vec![
            key("refused", None),
            key("sibling", None),
            key("blocked", None),
            plan,
            inactive_plan,
            unknown,
            signin,
        ],
        &[],
        VIEW,
    );
    classes.replace_refusals(vec![CredentialEntitlementFence {
        provider_id: PROVIDER.into(),
        credential_id: "blocked".into(),
        code: "ENTITLEMENT_ERROR".into(),
        listing_fingerprint: None,
        observed_at_ms: NOW - 20 * 60_000,
        console_credit_micros_at_refusal: None,
    }]);
    let roster = roster(
        vec![
            view("shared", &["refused", "sibling"]),
            view("blocked", &["blocked"]),
            view("plan", &["plan-key"]),
            view("unknown", &["unknown-auth"]),
            view("signin", &["signin"]),
        ],
        VIEW,
    );
    let run_excluded = BTreeSet::from(["refused".into()]);
    let stored = inputs(Some(false));
    assert!(!stored.known_pay_per_use(&classes, "plan-key"));
    assert!(!stored.known_pay_per_use(&classes, "inactive-plan-key"));
    let paid = PaidCandidates::for_roster(&stored, &classes, &roster, &run_excluded);
    let mut built = RosterBuild {
        roster: Some(roster.clone()),
        context: Value::Null,
    };
    paid.retain(&mut built);
    let mut expected = view("shared", &["sibling"]);
    expected.credentials[0].default_record = false;
    assert_eq!(built.roster.unwrap().accounts, vec![expected]);
    assert!(
        PaidCandidates::for_roster(&inputs(None), &classes, &roster, &run_excluded)
            .allowed
            .is_empty()
    );
}
