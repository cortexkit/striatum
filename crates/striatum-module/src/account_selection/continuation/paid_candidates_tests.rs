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

fn search_params() -> AccountForParams {
    serde_json::from_value(json!({
        "provider": PROVIDER, "model": MODEL, "caller": {"runner":"example-runner"},
        "admission_id":"example-admission", "conversation_key":"established-conversation"
    }))
    .unwrap()
}

fn built(accounts: Vec<AccountView>) -> RosterBuild {
    RosterBuild {
        roster: Some(roster(accounts, VIEW)),
        context: Value::Null,
    }
}

#[test]
fn search_uses_the_paid_allocator_with_exact_exclusions_and_caller_candidates() {
    let rows = ["key-a", "key-b", "key-c", "key-d"]
        .map(|id| {
            let mut row = key(id, None);
            row.account_id = Some(if id == "key-d" { "unoffered" } else { "shared" }.into());
            row
        })
        .to_vec();
    let classes = context(rows, &[], VIEW);
    let mut built = built(vec![
        view("shared", &["key-a", "key-b", "key-c"]),
        view("unoffered", &["key-d"]),
    ]);
    let mut params = search_params();
    params.candidates = Some(
        serde_json::from_value(json!({"view_digest":VIEW, "accounts":[
            {"account_id":"shared", "credential_id":"key-a"},
            {"account_id":"shared", "credential_id":"key-b"},
            {"account_id":"shared", "credential_id":"key-c"}
        ]}))
        .unwrap(),
    );
    let search = SearchCandidates::prepare(
        &params,
        &classes,
        &built,
        Some("key-a"),
        &BTreeSet::from(["key-a".into()]),
    )
    .unwrap();
    assert!(!search.paid.allows("key-a"));
    assert!(search.paid.allows("key-b"));
    assert!(search.paid.allows("key-c"));
    assert!(!search.paid.allows("key-d"));
    search.paid.retain(&mut built);
    let mut state = state(built.roster.unwrap());
    state.affinity = Some(ConversationAffinity {
        pin_id: "old-pin".into(),
        pin_generation: 1,
        account_id: "shared".into(),
        credential_id: "key-a".into(),
        affinity_model: MODEL.into(),
        expires_at_ms: NOW + 1000,
        lease_active: true,
    });
    let alloc = allocator_inputs(&search.paid);
    assert_eq!(
        chosen(&search.paid.decide(
            &params.request("reserved:example-runner", false),
            &state,
            NOW,
            &alloc
        )),
        "key-b"
    );
}

#[test]
fn search_proof_uses_the_union_not_the_length_and_keeps_blocked_keys() {
    let ids: Vec<_> = (0..65).map(|i| format!("key-{i:02}")).collect();
    let listed = &ids[..64];
    let excluded: BTreeSet<_> = listed.iter().cloned().collect();
    let mut classes = context(ids.iter().map(|id| key(id, None)).collect(), &[], VIEW);
    let mut built = built(ids.iter().map(|id| view(id, &[id])).collect());
    let params = search_params();
    let assess = |classes: &ClassContext, built: &RosterBuild| {
        SearchCandidates::prepare(&params, classes, built, Some(&ids[0]), &excluded).unwrap()
    };
    let only_64 = context(listed.iter().map(|id| key(id, None)).collect(), &[], VIEW);
    assert!(assess(&only_64, &built).exhausted(listed, &BTreeMap::new(), NOW as u64));
    let search = assess(&classes, &built);
    assert!(search.paid.allows(&ids[64]));
    let mut live = built.clone();
    search.paid.retain(&mut live);
    assert_eq!(
        chosen(&search.paid.decide(
            &request(),
            &state(live.roster.unwrap()),
            NOW,
            &allocator_inputs(&search.paid)
        )),
        ids[64]
    );
    assert!(!search.exhausted(listed, &BTreeMap::new(), NOW as u64));
    let own = BTreeMap::from([(ids[64].clone(), NOW as u64 + 1)]);
    assert!(search.exhausted(listed, &own, NOW as u64));
    assert!(!search.exhausted(listed, &own, NOW as u64 + 1));
    classes.replace_refusals(vec![CredentialEntitlementFence {
        provider_id: PROVIDER.into(),
        credential_id: ids[64].clone(),
        code: "ENTITLEMENT_ERROR".into(),
        listing_fingerprint: None,
        observed_at_ms: NOW,
        console_credit_micros_at_refusal: None,
    }]);
    let search = assess(&classes, &built);
    search.paid.retain(&mut built);
    assert!(built.roster.unwrap().accounts.is_empty());
    assert!(!search.exhausted(listed, &BTreeMap::new(), NOW as u64));
}

#[test]
fn a_search_survives_removal_of_the_first_key() {
    let classes = context(vec![key("key-b", None)], &[], VIEW);
    let built = built(vec![view("key-b", &["key-b"])]);
    let params = search_params();
    let excluded = BTreeSet::from(["key-a".into()]);
    assert!(
        SearchCandidates::prepare(&params, &classes, &built, Some("key-a"), &excluded).is_none()
    );
    let search = SearchCandidates::prepare(&params, &classes, &built, None, &excluded).unwrap();
    assert!(search.paid.allows("key-b"));
    assert_eq!(search.proof, BTreeSet::from(["key-b".into()]));
}

#[test]
fn search_proof_distinguishes_structural_mismatches_from_inactive_or_unknown_logins() {
    let mut plan = key("plan-key", None);
    plan.charge_basis = ChargeBasis::SubscriptionIncluded;
    let mut sign_in = key("plan-sign-in", None);
    sign_in.credential_type = "oauth".into();
    sign_in.auth_method = Some("oauth".into());
    let mut foreign = key("foreign", None);
    foreign.provider_ids = vec!["example-other".into()];
    let mut wrong_model = key("wrong-model", None);
    wrong_model.auth_method = Some("gateway".into());
    wrong_model.credential_type = "gateway".into();
    let mut inactive = key("inactive", None);
    inactive.state = "disabled".into();
    let mut unknown = key("unknown", None);
    unknown.auth_method = None;
    let mut classes = context(
        vec![
            key("key-a", None),
            wrong_model,
            key("too-small", None),
            plan,
            sign_in,
            foreign,
            inactive,
            unknown,
        ],
        &[],
        VIEW,
    );
    let fact = Arc::make_mut(&mut classes.catalog)
        .facts
        .iter_mut()
        .find(|fact| fact.provider_id == PROVIDER && fact.model_id == MODEL)
        .unwrap();
    fact.login_methods_documented = true;
    fact.auth_methods = Some(vec!["apikey".into(), "oauth".into()]);
    let size = input_size_class(100);
    let at = classes.now_ms;
    classes
        .size_refusals
        .push(striatum_store::AccountSizeRefusal {
            provider: PROVIDER.into(),
            model: MODEL.into(),
            credential_id: "too-small".into(),
            size_class: size,
            expires_at: at + 1000,
            observed_at: at,
        });
    classes.replace_rechecks(vec![striatum_store::FenceRecheck {
        kind: "non_quota_size".into(),
        origin_key: "[]".into(),
        account_id: Some("too-small".into()),
        credential_id: Some("too-small".into()),
        provider: PROVIDER.into(),
        model: Some(MODEL.into()),
        evidence_at: at,
        quota: false,
        evidence: "{}".into(),
        console_credit_micros_at_refusal: None,
        size_class: Some(i64::from(size)),
        principal: None,
        admission_id: None,
        classified: true,
        next_recheck_at: at + 1000,
        reset_check_at: None,
        last_claimed_at: Some(at),
        claim_owner: Some("fixture-selection".into()),
        early_billing_probe: false,
        cleared_models: vec![],
    }]);
    let views = [
        "key-a",
        "plan-key",
        "plan-sign-in",
        "foreign",
        "too-small",
        "wrong-model",
    ]
    .map(|id| view(id, &[id]))
    .to_vec();
    let built = built(views);
    let mut params = search_params();
    params.request_input_tokens = Some(100);
    let excluded = BTreeSet::from(["key-a".into()]);
    let search =
        SearchCandidates::prepare(&params, &classes, &built, Some("key-a"), &excluded).unwrap();
    assert_eq!(search.paid.allowed, BTreeSet::new());
    assert_eq!(
        search.proof,
        BTreeSet::from(["key-a".into(), "inactive".into()])
    );
    assert!(search.unknown_kind);
    let own = BTreeMap::from([("key-a".into(), NOW as u64 + 1000)]);
    assert!(!search.exhausted(&["inactive".into()], &own, NOW as u64));
    for rejected_anchor in ["plan-key", "plan-sign-in", "foreign", "unknown"] {
        assert!(SearchCandidates::prepare(
            &params,
            &classes,
            &built,
            Some(rejected_anchor),
            &excluded
        )
        .is_none());
    }

    params.requested_account =
        Some(serde_json::from_value(json!({"credential_id":"key-a"})).unwrap());
    let pinned =
        SearchCandidates::prepare(&params, &classes, &built, Some("key-a"), &excluded).unwrap();
    assert!(pinned.exhausted(&[], &own, NOW as u64));
    assert!(pinned.paid.allowed.is_empty());
}

#[test]
fn only_a_movable_paid_model_admit_may_search() {
    let mut params = search_params();
    assert!(params.may_search_spending_keys());
    for mode in [RequestMode::Renew, RequestMode::Reassign] {
        params.mode = mode;
        assert!(!params.may_search_spending_keys(), "{mode:?}");
    }
    params.mode = RequestMode::Admit;
    params.fork_of = Some(serde_json::from_value(json!({"admission_id":"parent"})).unwrap());
    assert!(!params.may_search_spending_keys());
    params.fork_of = None;
    params.admission_id_generated = true;
    assert!(!params.may_search_spending_keys());
    params.admission_id_generated = false;
    params.requested_account =
        Some(serde_json::from_value(json!({"credential_id":"key-a"})).unwrap());
    assert!(!params.may_search_spending_keys());
    params.requested_account = None;
    params.media = Some(
        serde_json::from_value(json!({"kind":"media", "provider":"media-vendor",
        "engine":"example-engine", "effective_tier":"standard"}))
        .unwrap(),
    );
    assert!(!params.may_search_spending_keys());
    params.media = None;
    params.cost_restriction = Some(
        crate::account_selection::admission::cost::CostFact::explicit(
            cortexkit_role_routing::cost::Cost::NothingExtra,
        ),
    );
    assert!(!params.may_search_spending_keys());
}
