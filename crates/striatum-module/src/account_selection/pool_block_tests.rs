use super::*;
use crate::account_selection::admission::{self, AccountForParams};
use crate::account_selection::{rfc3339, AccountSelectionFlags, OpReply};
use crate::broca_credentials::SharedBrocaCredentials;
use crate::config_overrides::{live_config, LiveConfig};
use cortexkit_claustrum_client::ScopedCredentialListing;
use cortexkit_test_support::ScratchDir;
use serde_json::{json, Value};
use std::sync::Arc;
use striatum_core::accounts::{AllocatorPolicy, ConfirmationSource, PoolScope};
use striatum_core::{FactSource, ModelFact, RouteStateStore};
use striatum_store::{AccountFenceRow, AccountPoolFenceRow, SqliteRouteStateStore};

const PROVIDER: &str = "fixture-provider";
const ALIAS: &str = "fixture-provider-platform";
const MODEL: &str = "fixture-chat";
const NOW: i64 = 1_755_000_000_000;
const RESET: i64 = NOW + 65_000;

fn blocked_until(ctx: &Ctx<'_>, provider: &str, model: &str) -> Option<i64> {
    proof(ctx, provider, model).map(|block| block.recheck_at)
}

struct Fixture {
    _scratch: ScratchDir,
    store: SqliteRouteStateStore,
    config: Arc<LiveConfig>,
    credentials: SharedBrocaCredentials,
    accounts: account_quota::SharedAccountQuota,
    policy: AllocatorPolicy,
    listing: ScopedCredentialListing,
    fact: ModelFact,
}

impl Fixture {
    fn new(walls: usize) -> Self {
        let scratch = ScratchDir::new("pool-block");
        let store = SqliteRouteStateStore::open(&striatum_store::dev_descriptor(
            "pool-block",
            scratch.path().join("routing.db").to_string_lossy(),
        ))
        .unwrap();
        let fact = crate::tests::fact(PROVIDER, MODEL);
        store.upsert_fact(&fact, FactSource::Override).unwrap();
        let config_path = scratch.path().join("routing.jsonc");
        crate::test_config::write(
            &config_path,
            r#"{"providers":{"fixture-provider":{"subscription":true}}}"#,
        )
        .unwrap();
        let mut fixture = Self {
            _scratch: scratch,
            store,
            config: live_config(&config_path),
            credentials: Default::default(),
            accounts: Default::default(),
            policy: Default::default(),
            listing: ScopedCredentialListing {
                view: "fixture-vault".into(),
                credentials: (0..7).map(subscription).collect(),
                ..Default::default()
            },
            fact,
        };
        fixture.publish_listing();
        for index in 0..7 {
            fixture.set_reading(index, |entry| {
                let reset = RESET + index as i64 * 1000;
                *entry = json!({
                    "provider": "fixture-usage", "apiProvider": PROVIDER,
                    "account": account(index), "credentialRef": subscription(index).id,
                    "fetchedAt": rfc3339(NOW),
                    "usage": {"secondary": weekly(reset, 100)}
                });
            });
        }
        for index in 0..walls {
            fixture.wall(index, PoolKey::general(GeneralWindow::SevenDay));
        }
        fixture
    }

    fn publish_listing(&mut self) {
        let mut quota = self.accounts.lock().unwrap();
        account_quota::apply_roster_listing(&mut quota, &self.listing, NOW);
        let mut credentials = self.credentials.lock().unwrap();
        credentials.apply_listing(&self.listing, NOW as u64);
        credentials.refresh_serving_methods(&quota, &[self.fact.clone()], NOW, &[]);
    }

    fn set_reading(&self, index: usize, edit: impl FnOnce(&mut Value)) {
        let id = account(index);
        let mut quota = self.accounts.lock().unwrap();
        let reading = quota
            .readings
            .readings
            .entry(("fixture-usage".into(), id.clone()))
            .or_insert(account_quota::StoredReading {
                provider: "fixture-usage".into(),
                account_id: id,
                entry: Value::Null,
                received_at_ms: NOW,
                tombstoned_at_ms: None,
            });
        edit(&mut reading.entry);
    }

    fn wall(&self, index: usize, pool: PoolKey) {
        self.wall_observed_at(index, pool, NOW - 1_000);
    }

    fn wall_observed_at(&self, index: usize, pool: PoolKey, observed_at_ms: i64) {
        let fence = Fence {
            account_id: account(index),
            pool: Some(pool.clone()),
            recovery_set: Vec::new(),
            observed_at_ms,
            reset: if index == 0 {
                ResetTime::Missing
            } else {
                ResetTime::At(RESET + 20_000)
            },
            retry_hint_ms: None,
            source: ConfirmationSource::BrocaAccountLimit,
        };
        self.store
            .account_transaction(|tx| {
                tx.insert_pool_fence(&AccountPoolFenceRow {
                    evidence: AccountFenceRow {
                        fence_id: format!("fixture-wall-{index}-{pool:?}"),
                        provider: PROVIDER.into(),
                        account_id: fence.account_id.clone(),
                        scope_json: json!(pool).to_string(),
                        fence_json: json!(fence).to_string(),
                        source: "broca_account_limit".into(),
                        observed_at: observed_at_ms,
                        principal: "fixture-runner".into(),
                        admission_id: None,
                        observation_id: None,
                        created_at: observed_at_ms,
                        cleared_at: None,
                        cleared_reason: None,
                    },
                    pool_key: Some(pool),
                    recovery_set: Vec::new(),
                })
            })
            .unwrap();
    }

    fn context(&self, now: i64) -> Ctx<'_> {
        let catalog = self.store.get_facts_with_generation().unwrap();
        let sweep = super::super::dry_run::Sweep::capture(&self.store).unwrap();
        let classes = ClassContext::read_for_sweep(
            &self.store,
            &self.credentials,
            self.config.clone(),
            Some(&self.accounts),
            &catalog,
            now,
            Some(&sweep),
        )
        .unwrap();
        Ctx {
            store: &self.store,
            accounts: Some(&self.accounts),
            flags: AccountSelectionFlags::default(),
            policy: &self.policy,
            now_ms: now,
            classes: Some(classes),
        }
    }

    fn check(&self, now: i64) -> Option<i64> {
        blocked_until(&self.context(now), PROVIDER, MODEL)
    }
}

fn account(index: usize) -> String {
    format!("fixture-account:{index}")
}

fn subscription(index: usize) -> ListedCredential {
    ListedCredential {
        id: format!("oauth:fixture:subscription-{index}"),
        account_id: Some(account(index)),
        refresh_adapter: Some("fixture-usage".into()),
        provider_ids: vec![PROVIDER.into()],
        serves: vec![PROVIDER.into()],
        credential_type: "oauth".into(),
        auth_method: Some("oauth".into()),
        categories: vec!["llm-provider".into()],
        state: "active".into(),
        ..Default::default()
    }
}

fn weekly(reset: i64, percent: u8) -> Value {
    json!({"windowMinutes": 10_080, "windowKind": "weekly", "resetsAt": rfc3339(reset),
        "usedPercent": percent})
}

fn restricted_params(admission_id: &str) -> AccountForParams {
    let mut params = admission::parse_account_for(&json!({
        "provider": PROVIDER, "model": MODEL, "caller": {"runner": "fixture-runner"},
        "admission_id": admission_id, "conversation_key": "fixture-thread"
    }))
    .unwrap();
    params.cost_restriction = Some(admission::cost::CostFact::explicit(
        cortexkit_role_routing::cost::Cost::NothingExtra,
    ));
    params
}

fn grant(fixture: &Fixture, params: AccountForParams) -> OpReply {
    let mut ctx = fixture.context(NOW);
    ctx.flags.enabled = true;
    admission::account_for_parsed(params, "fixture-runner", ctx, None, None, None)
}

#[path = "cost_refusal_tests.rs"]
mod cost_refusal_tests;

#[test]
fn restricted_allocation_checks_retained_and_renewed_logins_not_only_new_ones() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = Fixture::new(0);
    fixture.listing.view = "single-login".into();
    fixture.listing.credentials = vec![subscription(1)];
    fixture.publish_listing();
    fixture.set_reading(1, |entry| entry["usage"]["secondary"] = weekly(RESET, 20));
    let first = match grant(&fixture, restricted_params("first")) {
        OpReply::Result(result) => result,
        refusal => panic!("expected a covered grant, got {refusal:?}"),
    };
    assert_eq!(first["account"]["credential_id"], subscription(1).id);

    fixture.set_reading(1, |entry| {
        entry["fetchedAt"] = json!(rfc3339(NOW - 60 * 60_000));
        entry["usage"]["secondary"] = weekly(RESET, 100);
    });
    assert_eq!(
        grant(&fixture, restricted_params("retained")).code(),
        Some("account_pool_exhausted")
    );
    let mut renewal = admission::parse_account_for(&json!({
        "provider": PROVIDER, "model": MODEL, "caller": {"runner": "fixture-runner"},
        "admission_id": "renew", "conversation_key": "fixture-thread", "mode": "renew",
        "expected_pin": {"id": first["pin"]["id"], "generation": first["pin"]["generation"]}
    }))
    .unwrap();
    renewal.cost_restriction = Some(admission::cost::CostFact::explicit(
        cortexkit_role_routing::cost::Cost::NothingExtra,
    ));
    let refused = grant(&fixture, renewal);
    assert_eq!(
        refused.code(),
        Some("account_pool_exhausted"),
        "{refused:?}"
    );
}

#[test]
fn restricted_allocation_never_uses_an_opened_probe_and_keeps_real_reset_times() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = Fixture::new(0);
    fixture.listing.view = "single-login".into();
    fixture.listing.credentials = vec![subscription(1)];
    fixture.publish_listing();
    let wall_at = NOW - 1_000_000;
    fixture.set_reading(1, |entry| {
        entry["fetchedAt"] = json!(rfc3339(wall_at - 1_000));
        entry["usage"]["secondary"] = weekly(RESET, 20);
        entry["spend"] =
            json!([{"id":"credits","remaining":{"minor":100,"exponent":0,"unit":"credit"}}]);
    });
    fixture.wall_observed_at(1, PoolKey::general(GeneralWindow::SevenDay), wall_at);
    let before = fixture.store.fence_rechecks().unwrap();
    assert!(before
        .iter()
        .any(|origin| origin.quota && origin.due_at() <= NOW));

    let mut ctx = fixture.context(NOW);
    ctx.flags.enabled = true;
    let preflight = admission::preflight_without_extra_cost(&ctx, &fixture.fact, false, None)
        .err()
        .expect("an older reading cannot clear the quota wall");
    assert_eq!(preflight.code, "quota_exhausted");
    assert_eq!(preflight.reset_at_ms, Some(RESET + 20_000));

    let mut opened = restricted_params("opened");
    opened.opened.at_limit.insert(account(1));
    opened.opened.at_limit_opened_at = Some(wall_at);
    assert_eq!(
        grant(&fixture, restricted_params("blocked")).code(),
        Some("account_pool_exhausted")
    );
    assert!(matches!(
        grant(&fixture, opened.clone()),
        OpReply::Error { .. }
    ));
    assert_eq!(fixture.store.fence_rechecks().unwrap(), before);

    fixture.set_reading(1, |entry| entry["fetchedAt"] = json!(rfc3339(NOW)));
    assert!(
        matches!(grant(&fixture, opened), OpReply::Result(_)),
        "new current headroom clears the quota-only block"
    );
}

#[test]
fn restricted_allocation_does_not_clear_a_credential_refusal_with_quota() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let mut fixture = Fixture::new(0);
    let blocked = subscription(1);
    fixture.listing.view = "single-login".into();
    fixture.listing.credentials = vec![blocked.clone()];
    fixture.publish_listing();
    let id = blocked.id.clone();
    let fingerprint = crate::broca_credentials::refusal_fingerprint_of(&blocked);
    crate::account_writer::repair(&fixture.store, move |tx| {
        tx.record_credential_refusal(
            &striatum_core::route_state_store::CredentialRefusal {
                provider_id: PROVIDER.into(),
                credential_id: id.clone(),
                code: cortexkit_role_routing::account_continue::BILLING_EXHAUSTED.into(),
            },
            Some(&fingerprint),
            None,
            NOW - 2 * 3_600_000,
        )
    })
    .unwrap();
    let before = fixture.store.fence_rechecks().unwrap();
    fixture.set_reading(1, |entry| entry["usage"]["secondary"] = weekly(RESET, 20));
    let mut ctx = fixture.context(NOW);
    ctx.flags.enabled = true;
    assert!(ctx
        .classes
        .as_ref()
        .unwrap()
        .probe_eligible(PROVIDER, MODEL, &blocked.id));
    let preview = admission::preflight_without_extra_cost(&ctx, &fixture.fact, false, None)
        .err()
        .expect("billing refusal still stands");
    assert_eq!(preview.reset_at_ms, None);
    assert_eq!(
        grant(&fixture, restricted_params("billing-block")).code(),
        Some("account_unservable")
    );

    fixture.listing.view = "two-logins".into();
    fixture.listing.credentials.push(subscription(2));
    fixture.publish_listing();
    fixture.set_reading(2, |entry| entry["usage"]["secondary"] = weekly(RESET, 20));
    match grant(&fixture, restricted_params("billing-alternate")) {
        OpReply::Result(result) => {
            assert_eq!(result["account"]["credential_id"], subscription(2).id)
        }
        refusal => panic!("expected the other covered login, got {refusal:?}"),
    }
    assert_eq!(fixture.store.fence_rechecks().unwrap(), before);
}

#[test]
fn seven_confirmed_weekly_walls_prove_the_earliest_reset_without_state_changes() {
    let fixture = Fixture::new(7);
    let ctx = fixture.context(NOW);
    let before = crate::account_state::snapshot(&fixture.store).unwrap();
    let before_readings = fixture.accounts.lock().unwrap().readings.clone();
    let trace = fixture.store.trace_account_reads_for_test().unwrap();
    assert!(
        ctx.policy.paid_credits,
        "a policy switch is not a paid balance"
    );
    assert_eq!(blocked_until(&ctx, PROVIDER, MODEL), Some(RESET));
    assert_eq!(blocked_until(&ctx, PROVIDER, MODEL), Some(RESET));
    let reads = trace.take();
    assert!(reads.reader.is_empty() && reads.writer.is_empty());
    assert!(Arc::ptr_eq(
        &before,
        &crate::account_state::snapshot(&fixture.store).unwrap()
    ));
    assert_eq!(fixture.accounts.lock().unwrap().readings, before_readings);
}

#[test]
fn one_missing_wall_or_reading_only_is_not_a_proof() {
    assert_eq!(Fixture::new(6).check(NOW), None);
    assert_eq!(Fixture::new(0).check(NOW), None);
    let fixture = Fixture::new(7);
    fixture
        .accounts
        .lock()
        .unwrap()
        .readings
        .readings
        .remove(&("fixture-usage".into(), account(6)));
    assert_eq!(fixture.check(NOW), None);
}

#[test]
fn old_last_good_contradicted_or_rolled_over_readings_do_not_bind() {
    let fixture = Fixture::new(7);
    assert_eq!(
        fixture.check(RESET),
        None,
        "a dated reading cannot outlive its reset"
    );
    for (field, value) in [
        ("stale", json!({"class":"upstream_failed"})),
        ("fetchedAt", json!(rfc3339(NOW - 1_001))),
        ("apiProvider", json!(ALIAS)),
        ("usage", json!({"secondary": weekly(RESET, 99)})),
        ("usage", json!({"secondary": weekly(RESET, 0)})),
    ] {
        let original = fixture.accounts.lock().unwrap().readings.clone();
        fixture.set_reading(0, |entry| entry[field] = value.clone());
        assert_eq!(fixture.check(NOW), None, "{field}={value}");
        fixture.accounts.lock().unwrap().readings = original;
    }
    assert_eq!(fixture.check(NOW + account_quota::FULL_BAND_MS), None);
}

#[test]
fn alias_membership_is_exact_and_request_case_is_ignored_only_without_ambiguity() {
    let mut fixture = Fixture::new(7);
    fixture.listing.view = "with-distinct-api-alias".into();
    fixture.listing.credentials.push(ListedCredential {
        id: "apikey:fixture:platform".into(),
        provider_ids: vec![ALIAS.into()],
        serves: vec![PROVIDER.into()],
        account_id: None,
        credential_type: "apikey".into(),
        auth_method: Some("apikey".into()),
        ..subscription(7)
    });
    fixture.publish_listing();
    let mut ctx = fixture.context(NOW);
    assert!(ctx
        .classes
        .as_ref()
        .unwrap()
        .facts()
        .any(|fact| fact.provider_id == ALIAS));
    assert_eq!(
        blocked_until(&ctx, " FIXTURE-PROVIDER ", "Fixture-ChAt"),
        Some(RESET)
    );
    assert_eq!(blocked_until(&ctx, ALIAS, MODEL), None);
    assert_eq!(blocked_until(&ctx, PROVIDER, "unknown"), None);
    let mut collision = fixture.fact.clone();
    collision.model_id = "Fixture-Chat".into();
    let classes = ctx.classes.as_mut().unwrap();
    let facts = classes.facts().cloned().chain([collision]).collect();
    classes.catalog = classes.catalog.with_facts(facts);
    // A changed catalog comes with a context of its own.
    ctx.classes = Some(classes.clone());
    assert_eq!(blocked_until(&ctx, PROVIDER, MODEL), Some(RESET));
    assert_eq!(blocked_until(&ctx, PROVIDER, "FIXTURE-CHAT"), None);
}

#[test]
fn general_windows_cannot_borrow_from_scoped_or_named_pools() {
    let fixture = Fixture::new(6);
    fixture.wall(
        6,
        PoolKey {
            scope: PoolScope::Models([MODEL.into()].into()),
            ..PoolKey::general(GeneralWindow::SevenDay)
        },
    );
    assert_eq!(
        fixture.check(NOW),
        None,
        "a model-scoped fence is not general"
    );

    let fixture = Fixture::new(7);
    fixture.set_reading(6, |entry| {
        entry["usage"] =
            json!({"extraRateWindows": [{"id":"fixture-scoped", "window":weekly(RESET, 100)}]});
    });
    assert_eq!(
        fixture.check(NOW),
        None,
        "a scoped reading does not corroborate a general fence"
    );
    fixture.set_reading(6, |entry| {
        entry["usage"] = json!({"secondary": weekly(RESET, 100), "extraRateWindows": [
            {"id":"gemini-weekly", "window":weekly(RESET, 100)}
        ]});
    });
    assert_eq!(
        fixture.check(NOW),
        None,
        "pooled quota does not borrow aggregate windows"
    );
}

#[test]
fn the_first_login_needs_both_its_windows_to_reset() {
    let fixture = Fixture::new(7);
    fixture.set_reading(0, |entry| {
        entry["usage"]["primary"] = json!({
            "windowMinutes":300,"windowKind":"five_hour",
            "resetsAt":rfc3339(RESET + 2_000),"usedPercent":100
        });
    });
    fixture.wall(0, PoolKey::general(GeneralWindow::FiveHour));
    // Login zero's week ends first but its five-hour limit lasts longer.
    // Login one becomes usable first. Its provider reset is not the recheck.
    assert_eq!(
        proof(&fixture.context(NOW), PROVIDER, MODEL),
        Some(Block {
            recheck_at: RESET,
            resets_at: RESET + 1_000,
            window: GeneralWindow::SevenDay,
        })
    );
}

#[test]
fn a_five_hour_wall_uses_the_earlier_date_from_its_own_window() {
    let fixture = Fixture::new(1);
    for index in 1..7 {
        fixture.set_reading(index, |entry| {
            entry["usage"]["primary"] = json!({
                "windowMinutes":300,"windowKind":"five_hour",
                "resetsAt":rfc3339(RESET + 30_000),"usedPercent":100
            });
        });
        fixture.wall(index, PoolKey::general(GeneralWindow::FiveHour));
    }
    fixture.set_reading(0, |entry| {
        entry["usage"]["secondary"] = weekly(RESET + 45_000, 100);
    });
    assert_eq!(fixture.check(NOW), Some(RESET + 20_000));
    assert_eq!(
        proof(&fixture.context(NOW), PROVIDER, MODEL),
        Some(Block {
            recheck_at: RESET + 20_000,
            resets_at: RESET + 30_000,
            window: GeneralWindow::FiveHour,
        })
    );
    fixture.set_reading(6, |entry| {
        entry["usage"]["primary"]["usedPercent"] = json!(99)
    });
    assert_eq!(
        fixture.check(NOW),
        None,
        "a full weekly reading cannot bind a five-hour fence"
    );
}

#[test]
fn split_seats_need_separate_matching_readings() {
    let mut fixture = Fixture::new(7);
    let workspace = "fixture-account";
    fixture.listing.view = "split-workspace".into();
    for (index, row) in fixture.listing.credentials[..2].iter_mut().enumerate() {
        row.account_id = Some(workspace.into());
        row.person_id = Some(index.to_string());
    }
    fixture.publish_listing();
    assert_eq!(fixture.check(NOW), Some(RESET));

    let mut quota = fixture.accounts.lock().unwrap();
    let mut reading = quota
        .readings
        .readings
        .remove(&("fixture-usage".into(), account(1)))
        .unwrap();
    reading.account_id = workspace.into();
    reading.entry["account"] = json!(workspace);
    reading.entry["credentialRef"] = Value::Null;
    quota
        .readings
        .readings
        .insert(("fixture-usage".into(), workspace.into()), reading);
    drop(quota);
    assert_eq!(
        fixture.check(NOW),
        None,
        "a workspace reading does not stand in for one seat"
    );
}

#[test]
fn paid_path_and_incomplete_vault_are_inconclusive() {
    let mut fixture = Fixture::new(7);
    for id in ["credits", "extra_usage"] {
        fixture.set_reading(6, |entry| {
            entry["spend"] = json!([{"id":id,"remaining":{"minor":1,"exponent":2,"unit":"usd"}}]);
        });
        assert_eq!(fixture.check(NOW), None, "open {id}");
        fixture.set_reading(6, |entry| entry["spend"][0]["spendable"] = json!(false));
        assert_eq!(fixture.check(NOW), Some(RESET), "closed {id}");
    }
    fixture.listing.view = "with-unmapped-credential".into();
    let mut unblocked = subscription(7);
    unblocked.provider_ids.clear();
    fixture.listing.credentials.push(unblocked);
    fixture.publish_listing();
    assert_eq!(
        fixture.check(NOW),
        Some(RESET),
        "an unmapped sign-in cannot open the provider's pool"
    );
    fixture.listing.view = "with-unblocked-credential".into();
    fixture.listing.credentials.last_mut().unwrap().provider_ids = vec![PROVIDER.into()];
    fixture.publish_listing();
    assert_eq!(
        fixture.check(NOW),
        None,
        "the assigned sign-in has no reading"
    );
    fixture.listing.view = "empty-vault".into();
    fixture.listing.credentials.clear();
    fixture.publish_listing();
    assert_eq!(fixture.check(NOW), None);
}
