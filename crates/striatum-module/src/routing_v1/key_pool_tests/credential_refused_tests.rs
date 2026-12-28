use super::super::conformance_tests::Route;
use super::*;
use striatum_core::route_state_store::CredentialRefusal;
use striatum_store::PoolWallKind;

const POOL_KEY: &str = "apikey:pool-vendor:main";
const PLAIN_KEY: &str = "apikey:catalog:main";
const ONE_HOUR: i64 = 3_600_000;

#[tokio::test]
async fn billing_continuation_writes_a_pooled_wall_once_at_clamped_evidence_time() {
    use cortexkit_role_routing::{
        account_continue::BILLING_EXHAUSTED, capabilities::ACCOUNT_CONTINUE_BILLING,
    };

    let now = 1_800_000_000_000;
    let _clock = crate::InjectedClock::set(now);
    let harness = harness_with_routed_accounts(Some(&["apikey"]));
    let runner = harness.bind(reserved("zeta-runner"), None).await;
    let id = "pool-billing-admission";
    let admitted = result(runner.call("route.account_for", &json!({
        "provider":POOL, "model":POOL_MODEL_SHORT, "conversation_key":id, "admission_id":id,
    })).await);
    assert_eq!(admitted["account"]["credential_id"], POOL_KEY, "{admitted}");
    observe(
        &runner,
        json!({"kind":"admission_started", "event_id":"pool-billing-start",
        "admission_id":id, "run_id":id}),
    )
    .await;

    let question = json!({"mode":"continue", "admission_id":id, "run_id":id, "conversation_key":id,
        "previous_decision_id":admitted["reason"]["decision_id"], "selection_id":"pool-billing-hold",
        "exhausted":{"credential_id":POOL_KEY, "account":admitted["account"]["account_id"],
            "limit_window":BILLING_EXHAUSTED, "observed_at_ms":now+5_000}});
    let reply = result(
        crate::routing_v1::describe::with_candidate_capabilities(
            &[ACCOUNT_CONTINUE_BILLING],
            runner.call("route.account_for", &question),
        )
        .await,
    );
    assert_eq!(reply["kind"], "hold", "{reply}");
    let wall = || {
        let snapshot = crate::account_state::snapshot(harness.store()).unwrap();
        assert!(snapshot.blocks.entitlement_fence(POOL, POOL_KEY).is_none());
        let key = json!([POOL, POOL_KEY]).to_string();
        snapshot
            .blocks
            .clock("pool_billing", &key)
            .map(|(block, _)| block.clone())
            .unwrap()
    };
    let first = wall();
    assert_eq!(first.evidence_at, now as i64);
    assert_eq!(first.next_recheck_at, now as i64 + ONE_HOUR);

    let _later = crate::InjectedClock::set(now + 10_000);
    let observed = observe(
        &runner,
        json!({"kind":"credential_refused", "event_id":"pool-billing-delayed",
        "admission_id":id,"provider_code":BILLING_EXHAUSTED}),
    )
    .await;
    assert_eq!(observed["observation"]["effects"], json!([]), "{observed}");
    assert_eq!(wall(), first);
}

#[tokio::test]
async fn llm_run_finished_does_not_lift_a_successful_probe_fence() {
    let _clock = crate::InjectedClock::set(1_800_000_000_000);
    let harness = harness_with_routed_accounts(Some(&["apikey"]));
    harness
        .store()
        .record_credential_entitlement_fence(
            &CredentialRefusal {
                provider_id: BORROWED.into(),
                credential_id: PLAIN_KEY.into(),
                code: "credential_refused".into(),
            },
            None,
            crate::now_ms() as i64 - ONE_HOUR - 1,
        )
        .unwrap();
    let runner = harness.bind(reserved("zeta-runner"), None).await;
    result(
        runner
            .call(
                "route.account_for",
                &admit("llm-probe", BORROWED, "model-a", PLAIN_KEY),
            )
            .await,
    );
    let finished = observe(
        &runner,
        json!({"event_id":"llm-probe/finished", "kind":"run_finished",
        "admission_id":"llm-probe"}),
    )
    .await;
    assert!(
        !finished["observation"]["effects"]
            .as_array()
            .unwrap()
            .iter()
            .map(|effect| serde_json::from_str::<Value>(effect.as_str().unwrap()).unwrap())
            .any(|effect| effect["effect"] == "credential_fence_lifted"),
        "{finished}"
    );
    let fences = harness.store().credential_entitlement_fences().unwrap();
    assert_eq!(fences.len(), 1);
    assert_eq!(fences[0].credential_id, PLAIN_KEY);
    assert_eq!(
        fences[0].observed_at_ms,
        crate::now_ms() as i64 - ONE_HOUR - 1
    );
}

#[tokio::test]
async fn pool_credential_entitlement_fence_explains_its_timed_probe() {
    let _clock = crate::InjectedClock::set(1_800_000_000_000);
    let harness = harness_with_routed_accounts(Some(&["apikey"]));
    harness
        .store()
        .record_credential_entitlement_fence(
            &CredentialRefusal {
                provider_id: POOL.into(),
                credential_id: POOL_KEY.into(),
                code: "billing_exhausted".into(),
            },
            None,
            crate::now_ms() as i64,
        )
        .unwrap();
    let runner = harness.bind(reserved("zeta-runner"), None).await;
    let refused = runner
        .call(
            "route.account_for",
            &admit("fenced-pool", POOL, POOL_MODEL_SHORT, POOL_KEY),
        )
        .await;
    assert_eq!(refused.0, FrameType::Error, "{}", refused.1);
    assert_eq!(refused.1["code"], "account_pool_exhausted", "{}", refused.1);
    assert_eq!(
        refused.1["detail"]["reset_at_ms"],
        json!(crate::now_ms() as i64 + ONE_HOUR)
    );
    let exclusion = &refused.1["detail"]["exclusions"][0];
    assert_eq!(exclusion["credential_id"], POOL_KEY);
    assert_eq!(exclusion["reason"], "billing_exhausted");
    assert_eq!(
        exclusion["reset_at_ms"],
        json!(crate::now_ms() as i64 + ONE_HOUR)
    );
    assert!(exclusion["message"]
        .as_str()
        .unwrap()
        .contains("single probe"));
    assert!(exclusion["message"]
        .as_str()
        .unwrap()
        .contains("reset_at_ms"));
}

fn result(reply: (FrameType, Value)) -> Value {
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    reply.1["result"].clone()
}

fn admit(id: &str, provider: &str, model: &str, credential: &str) -> Value {
    json!({"provider":provider, "model":model, "conversation_key":id,
        "admission_id":id, "requested_account":{"credential_id":credential}})
}

async fn observe(route: &Route, params: Value) -> Value {
    result(route.call("route.account_observe", &params).await)
}

fn relist_key(
    harness: &Harness,
    credential: &str,
    view: &str,
    update: impl FnOnce(&mut ListedCredential),
) {
    let shared = harness.credentials();
    let mut credentials = shared.lock().unwrap();
    let mut rows = credentials.listed_credentials().to_vec();
    update(rows.iter_mut().find(|row| row.id == credential).unwrap());
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: view.into(),
            credentials: rows,
            ..Default::default()
        },
        crate::now_ms(),
    );
}

async fn observe_empty_balance(runner: &Route, provider: &str, model: &str, credential: &str) {
    result(
        runner
            .call(
                "route.account_for",
                &admit("first", provider, model, credential),
            )
            .await,
    );
    observe(
        runner,
        json!({"event_id":"refused", "kind":"credential_refused",
            "admission_id":"first", "provider_code":"billing_exhausted"}),
    )
    .await;
    observe(
        runner,
        json!({"event_id":"finished", "kind":"run_finished", "admission_id":"first"}),
    )
    .await;
}

async fn assert_key_refused(runner: &Route, id: &str, provider: &str, model: &str, key: &str) {
    let reply = runner
        .call("route.account_for", &admit(id, provider, model, key))
        .await;
    assert_eq!(reply.0, FrameType::Error, "{reply:?}");
    assert_eq!(reply.1["code"], "account_pool_exhausted", "{reply:?}");
}

#[tokio::test]
async fn replaced_api_key_ends_credential_billing_refusal() {
    let _clock = crate::InjectedClock::set(1_800_000_000_000);
    let harness = harness_with_routed_accounts(Some(&["apikey"]));
    relist_key(&harness, PLAIN_KEY, "v2", |row| row.record_version = 2);
    let runner = harness.bind(reserved("zeta-runner"), None).await;
    observe_empty_balance(&runner, BORROWED, "model-a", PLAIN_KEY).await;
    relist_key(&harness, PLAIN_KEY, "unrelated-vault-write", |_| {});
    assert_key_refused(&runner, "same-version", BORROWED, "model-a", PLAIN_KEY).await;

    relist_key(&harness, PLAIN_KEY, "v3", |row| row.record_version = 3);
    let admitted = runner
        .call(
            "route.account_for",
            &admit("new-version", BORROWED, "model-a", PLAIN_KEY),
        )
        .await;
    assert_eq!(result(admitted)["account"]["credential_id"], PLAIN_KEY);
    assert!(harness
        .store()
        .credential_entitlement_fences()
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn replaced_api_key_ends_pool_billing_wall() {
    let _clock = crate::InjectedClock::set(1_800_000_000_000);
    let harness = harness_with_routed_accounts(Some(&["apikey"]));
    relist_key(&harness, POOL_KEY, "v2", |row| row.record_version = 2);
    let runner = harness.bind(reserved("zeta-runner"), None).await;
    observe_empty_balance(&runner, POOL, POOL_MODEL_SHORT, POOL_KEY).await;
    relist_key(&harness, POOL_KEY, "unrelated-vault-write", |_| {});
    assert_key_refused(&runner, "same-version", POOL, POOL_MODEL_SHORT, POOL_KEY).await;

    relist_key(&harness, POOL_KEY, "v3", |row| row.record_version = 3);
    let admitted = runner
        .call(
            "route.account_for",
            &admit("new-version", POOL, POOL_MODEL_SHORT, POOL_KEY),
        )
        .await;
    assert_eq!(result(admitted)["account"]["credential_id"], POOL_KEY);
    assert!(harness
        .store()
        .pool_key_states(POOL, crate::now_ms() as i64)
        .unwrap()[POOL_KEY]
        .walled_until_ms
        .is_none());
}

#[tokio::test]
async fn replaced_api_key_ends_legacy_pool_wall_only_after_first_sight() {
    let _clock = crate::InjectedClock::set(1_800_000_000_000);
    let harness = harness_with_routed_accounts(Some(&["apikey"]));
    let now = crate::now_ms() as i64;
    harness
        .store()
        .pool_wall(
            POOL,
            POOL_KEY,
            PoolWallKind::Billing,
            now + ONE_HOUR,
            "billing_exhausted",
            now,
        )
        .unwrap();
    relist_key(&harness, POOL_KEY, "v2", |row| row.record_version = 2);
    let runner = harness.bind(reserved("zeta-runner"), None).await;
    assert_key_refused(&runner, "first-sight", POOL, POOL_MODEL_SHORT, POOL_KEY).await;

    relist_key(&harness, POOL_KEY, "v3", |row| row.record_version = 3);
    let admitted = runner
        .call(
            "route.account_for",
            &admit("new-version", POOL, POOL_MODEL_SHORT, POOL_KEY),
        )
        .await;
    assert_eq!(result(admitted)["account"]["credential_id"], POOL_KEY);
}

#[tokio::test]
async fn replaced_api_key_ends_legacy_entitlement_fence_only_after_first_sight() {
    let _clock = crate::InjectedClock::set(1_800_000_000_000);
    let harness = harness_with_routed_accounts(Some(&["apikey"]));
    relist_key(&harness, PLAIN_KEY, "v2", |row| {
        row.record_version = 2;
        row.incarnation = Some("original-key".into());
    });
    let crate::broca_credentials::ListingLookup::Listed(legacy) = harness
        .credentials()
        .lock()
        .unwrap()
        .listing_fingerprint(PLAIN_KEY)
    else {
        panic!("the fixture must list the key");
    };
    harness
        .store()
        .record_credential_entitlement_fence(
            &CredentialRefusal {
                provider_id: BORROWED.into(),
                credential_id: PLAIN_KEY.into(),
                code: "ENTITLEMENT_ERROR".into(),
            },
            Some(&legacy),
            crate::now_ms() as i64,
        )
        .unwrap();
    let runner = harness.bind(reserved("zeta-runner"), None).await;
    assert_key_refused(&runner, "first-sight", BORROWED, "model-a", PLAIN_KEY).await;

    relist_key(&harness, PLAIN_KEY, "recreated-v2", |row| {
        row.incarnation = Some("recreated-key".into());
    });
    let admitted = runner
        .call(
            "route.account_for",
            &admit("recreated", BORROWED, "model-a", PLAIN_KEY),
        )
        .await;
    assert_eq!(result(admitted)["account"]["credential_id"], PLAIN_KEY);
}

/// Renewing a sign-in doesn't change the account that the provider refuses.
/// Signing in with another account under the same name does.
#[tokio::test]
async fn another_account_under_the_same_name_ends_the_refusal() {
    let _clock = crate::InjectedClock::set(1_800_000_000_000);
    let harness = harness_with_routed_accounts(Some(&["apikey"]));
    relist_key(&harness, PLAIN_KEY, "first-account", |row| {
        row.credential_type = "oauth".into();
        row.auth_method = Some("oauth".into());
        row.account_id = Some("first-account".into());
        row.record_version = 2;
    });
    let crate::broca_credentials::ListingLookup::Listed(listed) = harness
        .credentials()
        .lock()
        .unwrap()
        .refusal_fingerprint(PLAIN_KEY)
    else {
        panic!("the fixture must list the sign-in");
    };
    // An earlier version of routing didn't note the account.
    let (earlier, _) = listed.split_once(";account=first-account").unwrap();
    harness
        .store()
        .record_credential_entitlement_fence(
            &CredentialRefusal {
                provider_id: BORROWED.into(),
                credential_id: PLAIN_KEY.into(),
                code: "ENTITLEMENT_ERROR".into(),
            },
            Some(earlier),
            crate::now_ms() as i64,
        )
        .unwrap();
    let refused = || {
        !crate::credential_fences::live_with_eligibility(
            harness.store(),
            &harness.credentials(),
            true,
        )
        .unwrap()
        .is_empty()
    };
    assert!(refused(), "a refusal noted by an earlier version");
    relist_key(&harness, PLAIN_KEY, "renewed", |row| row.record_version = 3);
    assert!(refused(), "a renewed sign-in");
    relist_key(&harness, PLAIN_KEY, "second-account", |row| {
        row.account_id = Some("second-account".into());
        row.record_version = 4;
    });
    assert!(!refused(), "another account");
}

#[tokio::test]
async fn replaced_api_key_ends_reported_pool_billing_wall_not_rate_limit() {
    let _clock = crate::InjectedClock::set(1_800_000_000_000);
    let harness = harness_with_routed_accounts(Some(&["apikey"]));
    relist_key(&harness, POOL_KEY, "v2", |row| row.record_version = 2);
    let now = crate::now_ms() as i64;
    let listed = harness
        .credentials()
        .lock()
        .unwrap()
        .pool_billing_fingerprint(POOL_KEY);
    for (kind, reason, listing) in [
        (
            striatum_store::PoolWallKind::Billing,
            "billing_exhausted",
            listed.as_deref(),
        ),
        (
            striatum_store::PoolWallKind::RateLimited,
            "rate_limited",
            None,
        ),
    ] {
        harness
            .store()
            .pool_wall_with_listing(POOL, POOL_KEY, kind, now + 60_000, reason, now, listing)
            .unwrap();
    }
    let states = harness.store().pool_key_states(POOL, now).unwrap();
    assert_eq!(states[POOL_KEY].walled_until_ms, Some(now + 60_000));
    assert_eq!(states[POOL_KEY].cooldown_until_ms, Some(now + 60_000));

    relist_key(&harness, POOL_KEY, "v3", |row| row.record_version = 3);
    let runner = harness.bind(reserved("zeta-runner"), None).await;
    assert_key_refused(&runner, "rate-limited", POOL, POOL_MODEL_SHORT, POOL_KEY).await;
    let states = harness.store().pool_key_states(POOL, now).unwrap();
    assert_eq!(states[POOL_KEY].walled_until_ms, None);
    assert_eq!(states[POOL_KEY].cooldown_until_ms, Some(now + 60_000));
}

#[tokio::test]
async fn credential_refused_runner_blocks_pool_and_non_pool_credentials() {
    for (provider, model, credential) in [
        (POOL, POOL_MODEL_SHORT, POOL_KEY),
        (BORROWED, "model-a", PLAIN_KEY),
    ] {
        let harness = harness_with_routed_accounts(Some(&["apikey"]));
        let runner = harness.bind(reserved("zeta-runner"), None).await;
        result(
            runner
                .call(
                    "route.account_for",
                    &admit("first", provider, model, credential),
                )
                .await,
        );
        let params = json!({"event_id":"refused", "kind":"credential_refused",
            "admission_id":"first", "provider_code":"  credit_exhausted/Vendor  ",
            "observed_at_ms":1});
        let before = crate::now_ms() as i64;
        let observation = observe(&runner, params.clone()).await;
        assert_eq!(observation["observation"]["bound"], true);
        let duplicate = observe(&runner, params).await;
        assert_eq!(duplicate["observation"]["duplicate"], true);
        assert_eq!(duplicate["observation"]["effects"], json!([]));
        observe(
            &runner,
            json!({"event_id":"finish", "kind":"run_finished", "admission_id":"first"}),
        )
        .await;

        // After run_finished releases the first admission's pin, affinity must
        // not hide a missing block: a fresh admission must still refuse the
        // sole requested credential.
        let after = runner
            .call(
                "route.account_for",
                &admit("after", provider, model, credential),
            )
            .await;
        assert_eq!(after.0, FrameType::Error, "{after:?}");
        if provider == POOL {
            let states = harness.store().pool_key_states(provider, before).unwrap();
            let until = states[credential].walled_until_ms.unwrap();
            assert!(until >= before + ONE_HOUR);
            assert!(until <= crate::now_ms() as i64 + ONE_HOUR);
            assert!(harness
                .store()
                .credential_entitlement_fences()
                .unwrap()
                .is_empty());
            let blocked = harness
                .store()
                .pool_acquire(&striatum_store::PoolAcquire {
                    provider,
                    session_id: "another-runner",
                    keys: &[striatum_core::key_pool::PoolKey::new(
                        credential, None, "active",
                    )],
                    now_ms: until - 1,
                    lease_ms: 60_000,
                    affinity_idle_ms: 60_000,
                })
                .unwrap();
            assert!(matches!(
                blocked,
                striatum_store::PoolAcquireOutcome::Exhausted(_)
            ));
            let reprobe = harness
                .store()
                .pool_acquire(&striatum_store::PoolAcquire {
                    provider,
                    session_id: "reprobe",
                    keys: &[striatum_core::key_pool::PoolKey::new(
                        credential, None, "active",
                    )],
                    now_ms: until,
                    lease_ms: 60_000,
                    affinity_idle_ms: 60_000,
                })
                .unwrap();
            assert!(matches!(
                reprobe,
                striatum_store::PoolAcquireOutcome::Leased(_)
            ));
        } else {
            let fences = harness.store().credential_entitlement_fences().unwrap();
            let fence = fences
                .iter()
                .find(|f| f.credential_id == credential)
                .unwrap();
            assert_eq!(fence.code, "credential_refused");
            assert!(fence.observed_at_ms >= before);
            assert!(harness
                .store()
                .pool_key_states(provider, before)
                .unwrap()
                .is_empty());
            assert!(!crate::credential_fences::probe_allowed(
                &fence.code,
                true,
                ONE_HOUR - 1
            ));
            assert!(crate::credential_fences::probe_allowed(
                &fence.code,
                true,
                ONE_HOUR + 1
            ));
        }
        let stored = harness
            .store()
            .account_read(|tx| tx.observation_by_principal_event("reserved:zeta-runner", "refused"))
            .unwrap()
            .unwrap();
        let raw: Value = serde_json::from_str(&stored.observation_json).unwrap();
        assert_eq!(raw["provider_code"], "  credit_exhausted/Vendor  ");
    }
}

#[tokio::test]
async fn credential_refused_validates_target_retry_and_runner_authority() {
    let harness = harness_with_routed_accounts(Some(&["apikey"]));
    let runner = harness.bind(reserved("zeta-runner"), None).await;
    for (params, field) in [
        (
            json!({"event_id":"missing", "kind":"credential_refused"}),
            "admission_id",
        ),
        (
            json!({"event_id":"retry", "kind":"credential_refused", "credential_id":POOL_KEY, "retry_at_ms":1}),
            "retry_at_ms",
        ),
    ] {
        let refused = runner.call("route.account_observe", &params).await;
        assert_eq!(refused.0, FrameType::Error, "{refused:?}");
        assert_eq!(refused.1["code"], "invalid_request", "{refused:?}");
        assert_eq!(refused.1["detail"]["field"], field, "{refused:?}");
    }
    let stranger = harness.bind(reserved("stranger"), None).await;
    let refused = stranger
        .call(
            "route.account_observe",
            &json!({"event_id":"foreign", "kind":"credential_refused", "credential_id":POOL_KEY}),
        )
        .await;
    assert_eq!(refused.0, FrameType::Error, "{refused:?}");
    assert_eq!(refused.1["code"], "account_not_authorized");
    assert!(harness
        .store()
        .pool_key_states(POOL, crate::now_ms() as i64)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn credential_refused_explicit_target_wins_even_when_vault_marks_it_invalid() {
    for (provider, credential, pooled) in [
        ("refused-pool", "apikey:pool-vendor:invalid", true),
        (BORROWED, "apikey:catalog:invalid", false),
    ] {
        let mut refused_key = key(
            credential,
            &[provider],
            &[if pooled { POOL_VENDOR } else { BORROWED }],
        );
        refused_key.state = "invalid".into();
        let harness = harness_with_pool_keys(Some(&["apikey"]), &[refused_key]);
        let runner = harness.bind(reserved("zeta-runner"), None).await;
        result(
            runner
                .call(
                    "route.account_for",
                    &admit("healthy", BORROWED, "model-a", PLAIN_KEY),
                )
                .await,
        );
        observe(
            &runner,
            json!({"event_id":"invalid-key", "kind":"credential_refused",
            "admission_id":"healthy", "credential_id":credential}),
        )
        .await;
        if pooled {
            assert!(harness
                .store()
                .pool_key_states(provider, crate::now_ms() as i64)
                .unwrap()[credential]
                .walled_until_ms
                .is_some());
        } else {
            assert!(harness
                .store()
                .credential_entitlement_fences()
                .unwrap()
                .iter()
                .any(|f| f.provider_id == provider && f.credential_id == credential));
        }
        // The explicit key, not the admission's healthy credential, was refused.
        observe(
            &runner,
            json!({"event_id":"healthy-finished", "kind":"run_finished", "admission_id":"healthy"}),
        )
        .await;
        result(
            runner
                .call(
                    "route.account_for",
                    &admit("healthy-again", BORROWED, "model-a", PLAIN_KEY),
                )
                .await,
        );
    }
}

#[tokio::test]
async fn credential_refused_decision_owner_blocks_only_carried_admissions() {
    for (provider, model, credential) in [
        (POOL, POOL_MODEL_SHORT, POOL_KEY),
        (BORROWED, "model-a", PLAIN_KEY),
    ] {
        let harness = harness_with_routed_accounts(Some(&["apikey"]));
        let owner = harness.bind(reserved("example-consumer"), None).await;
        let runner = harness.bind(reserved("zeta-runner"), None).await;
        let mut request = select("mason");
        request["pin"] = json!(format!("{provider}/{model}"));
        let selected = result(owner.call("route.select", &request).await);
        let decision = selected["decision_id"].clone();
        let mut admission = admit("carried", provider, model, credential);
        admission["decision_id"] = decision.clone();
        result(runner.call("route.account_for", &admission).await);
        result(
            runner
                .call(
                    "route.account_for",
                    &admit("not-carried", provider, model, credential),
                )
                .await,
        );
        let mut params = json!({"event_id":"owner-wall", "kind":"credential_refused",
            "decision_id":decision, "admission_id":"not-carried"});
        let denied = owner.call("route.account_observe", &params).await;
        assert_eq!(denied.0, FrameType::Error, "{denied:?}");
        assert_eq!(denied.1["code"], "account_not_authorized");
        params["admission_id"] = json!("carried");
        let accepted = observe(&owner, params.clone()).await;
        assert_eq!(accepted["observation"]["bound"], true);
        assert!(!accepted["observation"]["effects"]
            .as_array()
            .unwrap()
            .is_empty());
        let standing = harness
            .store()
            .account_read(|tx| tx.admission("reserved:zeta-runner", "carried"))
            .unwrap()
            .unwrap();
        assert!(standing.released_at.is_none());
        params["event_id"] = json!("owner-finish");
        params["kind"] = json!("run_finished");
        let denied = owner.call("route.account_observe", &params).await;
        assert_eq!(denied.0, FrameType::Error, "{denied:?}");
        assert_eq!(denied.1["code"], "account_not_authorized");
        observe(
            &runner,
            json!({"event_id":"finish", "kind":"run_finished", "admission_id":"carried"}),
        )
        .await;
        let after = runner
            .call(
                "route.account_for",
                &admit("owner-after", provider, model, credential),
            )
            .await;
        assert_eq!(after.0, FrameType::Error, "{after:?}");
    }
}

#[tokio::test]
async fn credential_refused_extends_never_shortens_and_operator_clears() {
    for (provider, model, credential) in [
        (POOL, POOL_MODEL_SHORT, POOL_KEY),
        (BORROWED, "model-a", PLAIN_KEY),
    ] {
        let harness = harness_with_routed_accounts(Some(&["apikey"]));
        let runner = harness.bind(reserved("zeta-runner"), None).await;
        result(
            runner
                .call(
                    "route.account_for",
                    &admit("direct", provider, model, credential),
                )
                .await,
        );
        observe(
            &runner,
            json!({"event_id":"direct-finished", "kind":"run_finished", "admission_id":"direct"}),
        )
        .await;
        let start = crate::now_ms() as i64;
        let seed = |at: i64| {
            if provider == POOL {
                harness
                    .store()
                    .pool_wall(
                        provider,
                        credential,
                        PoolWallKind::Billing,
                        at + ONE_HOUR,
                        "old",
                        at,
                    )
                    .unwrap();
            } else {
                harness
                    .store()
                    .record_credential_entitlement_fence(
                        &CredentialRefusal {
                            provider_id: provider.into(),
                            credential_id: credential.into(),
                            code: "credential_refused".into(),
                        },
                        None,
                        at,
                    )
                    .unwrap();
            }
        };
        let deadline = || {
            if provider == POOL {
                harness.store().pool_key_states(provider, start).unwrap()[credential]
                    .walled_until_ms
                    .unwrap()
            } else {
                harness
                    .store()
                    .credential_entitlement_fences()
                    .unwrap()
                    .into_iter()
                    .find(|f| f.provider_id == provider && f.credential_id == credential)
                    .unwrap()
                    .observed_at_ms
                    + ONE_HOUR
            }
        };
        seed(start - 60_000);
        let params = json!({"event_id":"extend", "kind":"credential_refused", "credential_id":credential,
            "observed_at_ms":start - 120_000, "provider_code":"billing_exhausted"});
        observe(&runner, params.clone()).await;
        assert!(deadline() >= start + ONE_HOUR);
        // A previously received wall may already reach further than this
        // delayed observation. Neither block mechanism may move it backwards.
        seed(start + 60_000);
        let longer = deadline();
        let mut delayed = params;
        delayed["event_id"] = json!("delayed");
        observe(&runner, delayed).await;
        assert_eq!(deadline(), longer);

        let operator = harness.bind(json!({"kind":"direct"}), None).await;
        let cleared = operator
            .call(
                "route.clear_cooldown",
                &json!({"routeKey":format!("{provider}/{model}")}),
            )
            .await;
        assert_eq!(cleared.0, FrameType::Response, "{cleared:?}");
        let after = runner
            .call(
                "route.account_for",
                &admit("cleared", provider, model, credential),
            )
            .await;
        assert_eq!(after.0, FrameType::Response, "{after:?}");

        // The same for a person who names the login instead of the model.
        seed(start + 60_001);
        let cleared = result(
            operator
                .call(
                    "route.clear_credential_fences",
                    &json!({"credentialId":credential}),
                )
                .await,
        );
        assert_eq!(cleared["listed"], true, "{cleared}");
        let blocks = cleared["cleared"].as_array().unwrap();
        assert_eq!(blocks.len(), 1, "{cleared}");
        assert_eq!(blocks[0]["providerId"], provider, "{cleared}");
        let after = runner
            .call(
                "route.account_for",
                &admit("cleared-login", provider, model, credential),
            )
            .await;
        assert_eq!(after.0, FrameType::Response, "{after:?}");
    }
}

/// The person tops up an empty balance, but has to replace a refused key.
#[tokio::test]
async fn an_empty_balance_is_told_apart_from_a_refused_key() {
    for (provider, model, credential) in [
        (POOL, POOL_MODEL_SHORT, POOL_KEY),
        (BORROWED, "model-a", PLAIN_KEY),
    ] {
        for (reported, empty) in [
            (Some("billing_exhausted"), true),
            (Some("credit_insufficient"), true),
            (None, false),
        ] {
            let _clock = crate::InjectedClock::set(1_800_000_000_000);
            let harness = harness_with_routed_accounts(Some(&["apikey"]));
            let runner = harness.bind(reserved("zeta-runner"), None).await;
            result(
                runner
                    .call(
                        "route.account_for",
                        &admit("first", provider, model, credential),
                    )
                    .await,
            );
            let mut refusal = json!({"event_id":"refused", "kind":"credential_refused",
                "admission_id":"first"});
            if let Some(code) = reported {
                refusal["provider_code"] = json!(code);
            }
            observe(&runner, refusal).await;
            let block = crate::account_selection::ClassContext::load(
                harness.store(),
                &harness.credentials(),
                harness.operator_config(),
                crate::ACCOUNT_QUOTA.get(),
                crate::now_ms() as i64,
            )
            .unwrap()
            .blocked_account(provider, model, false)
            .expect("the only key of the provider is blocked");
            let expected = if empty {
                "credential_billing_exhausted"
            } else {
                "credential_unentitled"
            };
            assert_eq!(
                super::super::select::blocked_pin_reason_for_test(&block),
                expected,
                "{provider}: {reported:?}"
            );
        }
    }
}
