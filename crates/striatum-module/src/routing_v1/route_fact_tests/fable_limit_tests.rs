use super::*;
use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};

const RUNNER: &str = "thalamus-harness";
const SUBJECT: &str = "ck.box_test.event.thalamus-harness.route_fact.v1";
const FABLE: &str = "claude-fable-5-2";
const OPUS: &str = "claude-opus-5-5";
const A: &str = "00000000-0000-4000-8000-00000000000a";
const B: &str = "00000000-0000-4000-8000-00000000000b";
const A_CREDENTIAL: &str = "oauth:anthropic";
const B_CREDENTIAL: &str = "oauth:anthropic:second";
const HEADER_POOL: &str = "seven_day_overage_included";
const AT: i64 = 1_795_700_000_000;
const READING_RESET: i64 = 1_795_789_000_000;
const START: &[u8] =
    include_bytes!("../../../fixtures/route-limit-fable-v1/admission_started.json");
const LIMIT: &[u8] =
    include_bytes!("../../../fixtures/route-limit-fable-v1/account_limit_exhausted.json");

async fn setup() -> (Arc<Harness>, Route) {
    let harness = Harness::new("relayed-fable-limit");
    let runner = setup_runner(&harness, RUNNER).await;
    (harness, runner)
}

async fn setup_runner(harness: &Arc<Harness>, runner: &str) -> Route {
    let facts = [FABLE, OPUS].map(|model| {
        let mut fact = super::super::account_classes_tests::account_fact("anthropic");
        fact.model_id = model.into();
        fact.auth_methods = Some(vec!["oauth".into()]);
        let plane = fact.billing_plane.as_mut().unwrap();
        plane.auth_method = "oauth".into();
        plane.kind = "subscription".into();
        fact
    });
    harness.install_facts(&facts);
    for fact in &facts {
        super::super::account_classes_tests::catalog_fact(harness, fact);
    }
    let mut credentials = crate::broca_credentials::BrocaCredentials::default();
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "claude-sign-ins".into(),
            credentials: [(A, A_CREDENTIAL), (B, B_CREDENTIAL)]
                .into_iter()
                .map(|(account, credential)| ListedCredential {
                    id: credential.into(),
                    account_id: Some(account.into()),
                    state: "active".into(),
                    categories: vec!["llm-provider".into()],
                    provider_ids: vec!["anthropic".into()],
                    serves: vec!["anthropic".into()],
                    credential_type: "oauth".into(),
                    auth_method: Some("oauth".into()),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        },
        AT as u64,
    );
    credentials.refresh_serving_methods(&Default::default(), &facts, AT, &[]);
    credentials.publish_billing_catalog(
        crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&facts),
    );
    credentials.publish_plan_prices(&json!({"prices": []}));
    harness.set_credentials(credentials);
    harness.edit_config(|config| {
        config["providers"]["anthropic"]["subscription"] = json!(true);
        config["runners"] = json!([{"module":runner,"via_vault":true}]);
    });
    harness.bind(reserved(runner), None).await
}

fn readings(fetched_at: i64, a_fable_used: f64) {
    publish_readings(fetched_at, a_fable_used, 15.0, false);
}

fn publish_readings(fetched_at: i64, a_fable: f64, b_fable: f64, explicit_scope: bool) {
    publish_windows(fetched_at, 10.0, a_fable, b_fable, explicit_scope);
}

fn publish_windows(
    fetched_at: i64,
    five_hour: f64,
    a_fable: f64,
    b_fable: f64,
    explicit_scope: bool,
) {
    let entries = [(A, 64.0, a_fable), (B, 25.0, b_fable)].map(|(account, weekly, fable)| {
        let mut reading = json!({
            "provider":"claude", "apiProvider":"anthropic", "account":account,
            "source":"vault", "fetchedAt":crate::account_selection::rfc3339(fetched_at),
            "usage": {
                "primary":{"usedPercent":five_hour,"windowMinutes":300},
                "secondary":{"usedPercent":weekly,"windowMinutes":10080},
                "extraRateWindows":[{"id":"Fable","title":"7 Day (Fable)","window":{
                    "usedPercent":fable,"windowKind":"weekly","windowMinutes":10080,
                    "resetsAt":crate::account_selection::rfc3339(READING_RESET)
                }}]
            }
        });
        if explicit_scope {
            reading["usage"]["extraRateWindows"][0]["window"]["modelScope"] = json!("subset");
        }
        reading
    });
    crate::account_quota::apply_provider_reply(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        "claude",
        &serde_json::to_vec(&json!({"result": entries, "completeProviders": ["claude"]})).unwrap(),
        fetched_at,
    )
    .unwrap();
}

async fn admit(
    runner: &Route,
    id: &str,
    session: &str,
    model: &str,
    only_a: bool,
) -> (FrameType, Value) {
    admit_with_pair(
        runner,
        id,
        session,
        model,
        only_a.then_some((A, A_CREDENTIAL)),
    )
    .await
}

async fn admit_with_pair(
    runner: &Route,
    id: &str,
    session: &str,
    model: &str,
    pair: Option<(&str, &str)>,
) -> (FrameType, Value) {
    let mut body = json!({"provider":"anthropic", "model":model, "conversation_key":session,
        "admission_id":id, "hold_wait_max_s":0});
    if let Some((account, credential)) = pair {
        body["candidates"] = json!({"view_digest":if account == A { "a-only" } else { "b-only" },
            "accounts":[{"account_id":account,"credential_id":credential}]});
    }
    runner.call("route.account_for", &body).await
}

async fn exercise_relayed_fable_limit(with_reset: bool) {
    let _clock = crate::InjectedClock::set(AT as u64);
    let (harness, runner) = setup().await;
    readings(AT, 45.0);
    let first = result(admit(&runner, "pin-a", "sticky", FABLE, true).await);
    assert_eq!(first["account"]["account_id"], A);

    let receipt_at = AT + 60_000;
    let _receipt = crate::InjectedClock::set(receipt_at as u64);
    readings(receipt_at, 100.0);
    let start: Value = serde_json::from_slice(START).unwrap();
    // Use the sample's synthetic ID as the real admission ID to keep both
    // captures unchanged on the wire.
    let admission = start["params"]["admission_id"].as_str().unwrap();
    let sticky = result(admit(&runner, admission, "sticky", FABLE, false).await);
    assert_eq!(sticky["account"]["account_id"], A);
    assert_eq!(sticky["pin"]["id"], first["pin"]["id"]);
    assert_eq!(sticky["pin"]["generation"], first["pin"]["generation"]);
    assert_eq!(sticky["reason"]["code"], "sticky_hit");

    let mut limit: Value = serde_json::from_slice(LIMIT).unwrap();
    let no_reset;
    let limit_body = if with_reset {
        LIMIT
    } else {
        let params = limit["params"].as_object_mut().unwrap();
        assert!(params.remove("resets_at_ms").is_some());
        assert!(params.remove("resets_at_source").is_some());
        no_reset = serde_json::to_vec(&limit).unwrap();
        no_reset.as_slice()
    };
    let handler = harness.fact_handler();
    let (bus, mut cursor) = bus(&handler).await;
    cursor.expect_finished = false;
    for (fact, bytes) in [(&start, START), (&limit, limit_body)] {
        super::digest_tests::consume_notice(
            &handler,
            &bus,
            &mut cursor,
            SUBJECT,
            fact["params"]["event_id"].as_str().unwrap(),
            digest_headers(ContentDigest::of_bytes(bytes)),
            bytes,
        )
        .await;
    }
    assert_eq!((cursor.acks, cursor.terms), (2, 0));
    assert_publisher(&handler, RUNNER, [2, 0, 0, 0], Some(receipt_at as u64));

    let moved = result(admit(&runner, "move-to-b", "sticky", FABLE, false).await);
    assert_eq!(moved["account"]["account_id"], B);
    assert_ne!(moved["pin"]["id"], sticky["pin"]["id"]);
    let fresh = result(admit(&runner, "cold-fable", "cold-fable", FABLE, false).await);
    assert_eq!(fresh["account"]["account_id"], B);
    let opus = result(admit(&runner, "opus-on-a", "opus", OPUS, true).await);
    assert_eq!(opus["account"]["account_id"], A);

    let fences = || {
        harness
            .store()
            .account_read(|tx| tx.active_pool_fences("anthropic"))
            .unwrap()
    };
    let still_full_at = receipt_at + 60_000;
    let _still_full = crate::InjectedClock::set(still_full_at as u64);
    readings(still_full_at, 100.0);
    let cold = result(admit(&runner, "still-full", "still-full", FABLE, false).await);
    assert_eq!(cold["account"]["account_id"], B);
    assert_eq!(
        fences().len(),
        1,
        "another 100% reading must not clear the fence"
    );

    let recovered_at = still_full_at + 60_000;
    let _recovered = crate::InjectedClock::set(recovered_at as u64);
    readings(recovered_at, 64.0);
    let recovered = admit(&runner, "recovered", "recovered", FABLE, true).await;
    assert_eq!(
        recovered.0,
        FrameType::Response,
        "fresh Insula Fable headroom must clear A's fence: {}",
        recovered.1
    );
    assert_eq!(recovered.1["result"]["account"]["account_id"], A);
    assert!(fences().is_empty(), "the recovered fence must be retired");
}

#[tokio::test]
async fn relayed_fable_limit_with_header_clears_on_fresh_insula_reading() {
    exercise_relayed_fable_limit(true).await;
}

#[tokio::test]
async fn relayed_fable_limit_without_header_clears_on_fresh_insula_reading() {
    exercise_relayed_fable_limit(false).await;
}

async fn report_header_limit(runner: &Route, pair: (&str, &str), admission: &str) {
    let admitted = result(admit_with_pair(runner, admission, admission, FABLE, Some(pair)).await);
    assert_eq!(admitted["account"]["account_id"], pair.0);
    result(
        runner
            .call(
                "route.account_observe",
                &json!({"event_id":format!("limit-{admission}"), "kind":"account_limit_exhausted",
                    "admission_id":admission, "served_account_id":pair.0, "pool":HEADER_POOL,
                    "resets_at_ms":READING_RESET, "resets_at_source":"header"}),
            )
            .await,
    );
}

fn header_fences(harness: &Harness) -> Vec<striatum_store::AccountPoolFenceRow> {
    harness
        .store()
        .account_read(|tx| tx.active_pool_fences("anthropic"))
        .unwrap()
}

fn assert_header_key(fence: &striatum_store::AccountPoolFenceRow) {
    assert_eq!(
        serde_json::to_value(fence.pool_key.as_ref().unwrap()).unwrap(),
        json!({"window_minutes":null,"scope":{"kind":"family","value":"fable"},"name":HEADER_POOL}),
    );
}

#[tokio::test]
async fn header_named_fable_limit_clears_only_on_fable_headroom() {
    let _clock = crate::InjectedClock::set(AT as u64);
    let harness = Harness::new("header-named-fable-limit");
    let runner = setup_runner(&harness, "broca").await;
    publish_readings(AT, 45.0, 45.0, true);
    report_header_limit(&runner, (A, A_CREDENTIAL), "limit-a").await;
    report_header_limit(&runner, (B, B_CREDENTIAL), "limit-b").await;
    let fences = header_fences(&harness);
    assert_eq!(fences.len(), 2);
    fences.iter().for_each(assert_header_key);

    let later = AT + 60_000;
    let _later = crate::InjectedClock::set(later as u64);
    publish_readings(later, 1.0, 100.0, true);
    let admitted = admit(&runner, "fable-headroom", "fable-headroom", FABLE, false).await;
    assert_eq!(admitted.0, FrameType::Response, "{}", admitted.1);
    assert_eq!(admitted.1["result"]["account"]["account_id"], A);
    let still_full = admit_with_pair(
        &runner,
        "fable-full",
        "fable-full",
        FABLE,
        Some((B, B_CREDENTIAL)),
    )
    .await;
    assert_eq!(still_full.0, FrameType::Error, "{}", still_full.1);
    assert_eq!(still_full.1["code"], "account_pool_exhausted");
    let fences = header_fences(&harness);
    assert_eq!(fences.len(), 1);
    assert_eq!(fences[0].evidence.account_id, B);
}

#[tokio::test]
async fn header_named_fable_limit_heals_after_store_reload() {
    let _clock = crate::InjectedClock::set(AT as u64);
    let harness = Harness::new("seed-header-named-fable-limit");
    let runner = setup_runner(&harness, "broca").await;
    publish_readings(AT, 45.0, 45.0, true);
    report_header_limit(&runner, (A, A_CREDENTIAL), "before-reload").await;

    let snapshot = cortexkit_test_support::ScratchDir::new("header-named-fable-snapshot");
    for file in ["store.db", "history.db"] {
        rusqlite::Connection::open(harness.store_path().with_file_name(file))
            .unwrap()
            .execute("VACUUM INTO ?1", [snapshot.join(file).to_str().unwrap()])
            .unwrap();
    }
    drop(runner);
    drop(harness);
    let reloaded = Harness::from_template("reload-header-named-fable", &snapshot.join("store.db"));
    let fences = header_fences(&reloaded);
    assert_eq!(fences.len(), 1);
    assert_header_key(&fences[0]);
    let later = AT + 60_000;
    let _later = crate::InjectedClock::set(later as u64);
    let runner = setup_runner(&reloaded, "broca").await;
    publish_readings(later, 1.0, 100.0, true);
    let admitted = admit(&runner, "after-reload", "after-reload", FABLE, true).await;
    assert_eq!(admitted.0, FrameType::Response, "{}", admitted.1);
    assert_eq!(admitted.1["result"]["account"]["account_id"], A);
    assert!(header_fences(&reloaded).is_empty());
}

#[tokio::test]
async fn header_named_fable_limits_retry_no_later_than_fifteen_minutes() {
    let _clock = crate::InjectedClock::set(AT as u64);
    let harness = Harness::new("header-named-fable-retry");
    let runner = setup_runner(&harness, "broca").await;
    publish_readings(AT, 45.0, 45.0, true);
    report_header_limit(&runner, (A, A_CREDENTIAL), "limit-a").await;
    report_header_limit(&runner, (B, B_CREDENTIAL), "limit-b").await;

    let later = AT + 60_000;
    let _later = crate::InjectedClock::set(later as u64);
    publish_readings(later, 100.0, 100.0, true);
    let refused = admit(&runner, "no-fable-room", "no-fable-room", FABLE, true).await;
    assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
    assert_eq!(refused.1["code"], "account_pool_exhausted");
    let detail = &refused.1["detail"];
    assert!(detail["exclusions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["account_id"] == B && row["reason"] == "not_in_runner_candidates"));
    let reset = detail["reset_at_ms"].as_i64().expect("timed quota refusal");
    assert!((later..=later + 900_000).contains(&reset), "{}", refused.1);
    assert_eq!(detail["retry_after_s"], (reset - later + 999) / 1000);
}

/// A job on Opus hit account A's 5-hour limit while the week of Fable is spent.
async fn opus_blocked_beside_spent_fable(name: &str, fable_block: bool) -> (Arc<Harness>, Route) {
    let harness = Harness::new(name);
    let runner = setup_runner(&harness, "broca").await;
    publish_readings(AT, 45.0, 45.0, false);
    if fable_block {
        report_header_limit(&runner, (A, A_CREDENTIAL), "fable-limit").await;
    }
    publish_readings(AT + 1, 100.0, 45.0, false);
    harness
        .store()
        .record_account_route_fence(&striatum_store::AccountRouteFence {
            provider: "anthropic".into(),
            credential_id: A_CREDENTIAL.into(),
            model: OPUS.into(),
            until_ms: AT + 5 * 3_600_000,
            decision_id: "opus-limit".into(),
            recorded_at: AT + 2,
        })
        .unwrap();
    (harness, runner)
}

async fn admitted_on_a(runner: &Route, id: &str, model: &str) -> bool {
    let (ty, answer) = admit(runner, id, id, model, true).await;
    if ty == FrameType::Response {
        assert_eq!(answer["result"]["account"]["account_id"], A);
        return true;
    }
    // `account_pool_reserve_limited` when only the reading keeps the model out.
    let code = answer["code"].as_str().unwrap();
    assert!(code.starts_with("account_pool_"), "{id}: {answer}");
    false
}

/// The spent week of Fable can last for days after Opus has room again.
#[tokio::test]
async fn a_spent_fable_week_doesnt_keep_opus_blocked_when_its_own_limit_ends() {
    for fable_block in [false, true] {
        let _clock = crate::InjectedClock::set(AT as u64);
        let (_harness, runner) =
            opus_blocked_beside_spent_fable("opus-beside-spent-fable", fable_block).await;

        let later = AT + 60_000;
        let _later = crate::InjectedClock::set(later as u64);
        publish_windows(later, 100.0, 100.0, 45.0, false);
        let full = admitted_on_a(&runner, "opus-still-full", OPUS).await;
        assert!(!full, "fable_block={fable_block}");

        let ended = AT + 5 * 3_600_000 + 60_000;
        let _ended = crate::InjectedClock::set(ended as u64);
        publish_windows(ended, 0.0, 100.0, 45.0, false);
        let again = admitted_on_a(&runner, "opus-again", OPUS).await;
        assert!(again, "fable_block={fable_block}");
        let fable = admitted_on_a(&runner, "fable-still-full", FABLE).await;
        assert!(!fable, "fable_block={fable_block}");
    }
}

/// The reading from before the limit is the newest one, so only a test request
/// can show that Opus works again.
#[tokio::test]
async fn a_spent_fable_week_doesnt_hold_back_the_recheck_of_opus() {
    let _clock = crate::InjectedClock::set(AT as u64);
    let (_harness, runner) = opus_blocked_beside_spent_fable("opus-recheck", false).await;
    let _soon = crate::InjectedClock::set((AT + 60_000) as u64);
    assert!(!admitted_on_a(&runner, "too-early", OPUS).await);
    let _due = crate::InjectedClock::set((AT + 16 * 60_000) as u64);
    assert!(admitted_on_a(&runner, "recheck", OPUS).await);
}

/// Whether a refusal is written as a quota block asks the same windows as its
/// end does. Otherwise a refusal that Opus' own windows contradict would be
/// held as a spent quota until Fable's week ends.
#[tokio::test]
async fn only_the_windows_of_the_refused_model_contradict_its_refusal() {
    let _clock = crate::InjectedClock::set(AT as u64);
    let (harness, _runner) = setup().await;
    let contradicted = |model: &str| {
        let quota = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap().clone();
        let accounts = harness
            .credentials()
            .lock()
            .unwrap()
            .quota_account_ids(&quota);
        let config = harness.operator_config();
        crate::credential_fences::quota_refusal_contradicted(
            &quota,
            &accounts,
            A_CREDENTIAL,
            ("anthropic", model),
            AT + 1,
            &config.allocator_policy("anthropic"),
            config.quota_model_pools_ref(),
        )
    };
    publish_windows(AT, 10.0, 100.0, 45.0, false);
    assert!(contradicted(OPUS));
    assert!(!contradicted(FABLE));
    publish_windows(AT + 1, 100.0, 45.0, 45.0, false);
    assert!(!contradicted(OPUS));
    assert!(!contradicted(FABLE));
}

/// A block of one size of request names a model, too.
#[tokio::test]
async fn a_spent_fable_week_doesnt_keep_a_size_of_opus_blocked() {
    const TOKENS: u64 = 169_000;
    let _clock = crate::InjectedClock::set(AT as u64);
    let (harness, runner) = setup().await;
    publish_windows(AT, 100.0, 100.0, 45.0, false);
    for model in [OPUS, FABLE] {
        harness
            .store()
            .record_account_size_refusal(&striatum_store::AccountSizeRefusal {
                provider: "anthropic".into(),
                credential_id: A_CREDENTIAL.into(),
                model: model.into(),
                size_class: striatum_core::accounts::input_size_class(TOKENS),
                expires_at: AT + 5 * 3_600_000,
                observed_at: AT + 1,
            })
            .unwrap();
    }
    let later = AT + 60_000;
    let _later = crate::InjectedClock::set(later as u64);
    publish_windows(later, 3.0, 100.0, 45.0, false);
    let body = json!({"provider":"anthropic", "model":OPUS, "conversation_key":"large",
        "admission_id":"large", "hold_wait_max_s":0, "initial_input_bytes":TOKENS * 4,
        "candidates":{"view_digest":"a-only", "accounts":[
            {"account_id":A, "credential_id":A_CREDENTIAL}]}});
    let admitted = result(runner.call("route.account_for", &body).await);
    assert_eq!(admitted["account"]["account_id"], A);
    let standing = harness.store().account_size_refusals(later).unwrap();
    assert_eq!(standing.len(), 1);
    assert_eq!(standing[0].model, FABLE);
}

/// A person who asks for a new try means the whole login. If a limit is real,
/// the next refusal writes its block again.
#[tokio::test]
async fn a_persons_clear_of_a_login_ends_the_limits_of_its_account() {
    let _clock = crate::InjectedClock::set(AT as u64);
    let (harness, runner) = opus_blocked_beside_spent_fable("clear-login", true).await;
    assert!(!header_fences(&harness).is_empty());
    let person = harness.bind(json!({"kind":"direct"}), None).await;
    let cleared = result(
        person
            .call(
                "route.clear_credential_fences",
                &json!({"credentialId":A_CREDENTIAL}),
            )
            .await,
    );
    assert_eq!(cleared["listed"], true, "{cleared}");
    assert_eq!(cleared["lifted"], json!([]), "{cleared}");
    let blocks = cleared["cleared"].as_array().unwrap();
    assert!(
        blocks.iter().any(|block| block["kind"] == "account"
            && block["model"].is_null()
            && block["reason"] == "The account's usage limit was reached."),
        "{cleared}"
    );
    assert!(
        blocks
            .iter()
            .any(|block| block["kind"] == "account_route" && block["model"] == OPUS),
        "{cleared}"
    );
    assert!(header_fences(&harness).is_empty());
    let _soon = crate::InjectedClock::set((AT + 1_000) as u64);
    assert!(admitted_on_a(&runner, "new-try", OPUS).await);
}
