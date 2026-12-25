use super::*;
use crate::account_quota::{AccountQuotaState, RosterIdentity, StoredReading, VaultRoster};
use crate::fusiform_catalog::PlanConcurrencyCatalog;
use serde_json::{json, Value};

const T: i64 = 1_790_683_200_000;

#[test]
fn selection_cap_presence_is_conservative_without_supplying_limits() {
    let input = inputs(
        "account",
        json!({
            "models":{"special/m1":{"limit":2},"special/m2":{"limit":"none"},"google/m1":{"limit":"none"}},
            "accounts":{"account-only/a":{"limit":1},"google/a":{"limit":6}}
        }),
    );
    let caps = &input.resolved;
    assert!(caps.any_caps());
    assert!(!caps.provider_can_cap("uncapped"));
    assert!(caps.provider_can_cap("account-only"));
    assert!(caps.model_can_cap("account-only", "unknown-model"));
    assert_eq!(
        caps.cap("account-only", "not-a", "unknown-model").limit,
        None
    );
    assert!(caps.model_can_cap("special", "m1"));
    assert!(!caps.model_can_cap("special", "m2"));
    assert!(!caps.model_can_cap("special", "other"));
    assert!(caps.model_can_cap("google", "m1"));
    assert_eq!(caps.cap("google", "a", "m1").limit, Some(6));
    assert!(!CapInputs::default().resolved.any_caps());
}

#[test]
fn selection_cap_cache_shares_snapshots_and_invalidates_publications_and_reload() {
    let mut input = inputs("account", json!({}));
    let settings = CapSettings::default();
    let first = input.resolved_for_settings(&settings);
    assert!(Arc::ptr_eq(&first, &input.resolved_for_settings(&settings)));
    assert!(Arc::ptr_eq(
        &first,
        &input.clone().resolved_for_settings(&settings)
    ));
    let changed: CapSettings =
        serde_json::from_value(json!({"models":{"google/m1":{"limit":4}}})).unwrap();
    let reload = input.resolved_for_settings(&changed);
    assert!(!Arc::ptr_eq(&first, &reload));
    assert_eq!(reload.cap("google", "a", "m1").limit, Some(4));
    assert!(Arc::ptr_eq(&reload, &input.resolved_for_settings(&changed)));
    input.publish_catalog(&prices("account", json!(5)), T);
    let catalog = input.resolved_for_settings(&changed);
    assert!(!Arc::ptr_eq(&reload, &catalog));
    assert_eq!(catalog.cap("google", "a", "m2").limit, Some(5));
    input.publish_roster(&roster(None));
    let roster = input.resolved_for_settings(&changed);
    assert!(!Arc::ptr_eq(&catalog, &roster));
    assert_eq!(roster.cap("google", "a", "m2").limit, None);
    input.publish_settings(&changed);
    assert!(!Arc::ptr_eq(
        &roster,
        &input.resolved_for_settings(&changed)
    ));
}

#[test]
fn concurrency_enforcement_switch_defaults_on_and_preserves_resolved_caps() {
    let defaults = serde_json::to_value(CapSettings::default()).unwrap();
    assert_eq!(defaults["enforcement_enabled"], json!(true));
    let off = inputs("account_model", json!({"enforcement_enabled":false}));
    let on = inputs("account_model", json!({"enforcement_enabled":true}));
    assert_eq!(off.resolved, on.resolved);
    assert_eq!(
        serde_json::to_value(on.settings).unwrap()["enforcement_enabled"],
        json!(true)
    );
}

fn prices(scope: &str, limit: Value) -> Value {
    json!({"prices":[{"provider_id":"google","tier":"ultra","concurrency":{
        "scope":scope,"limit":limit,"review_by_ms":T+1
    }}]})
}

fn roster(tier: Option<&str>) -> AccountQuotaState {
    let mut state = AccountQuotaState::default();
    state.roster = Some(VaultRoster {
        view: "view".into(),
        fetched_at_ms: T,
        grants: vec![],
        identities: vec![RosterIdentity {
            refresh_adapter: "antigravity".into(),
            account_id: "a".into(),
            credential_ids: vec!["cred".into()],
            active_credential_ids: vec!["cred".into()],
            first_seen_ms: T,
            plan_tier: tier.map(str::to_owned),
        }],
    });
    let reading = StoredReading {
        provider: "antigravity".into(),
        account_id: "a".into(),
        entry: json!({"apiProvider":"google"}),
        received_at_ms: T,
        tombstoned_at_ms: None,
    };
    state.readings.readings.insert(
        (reading.provider.clone(), reading.account_id.clone()),
        reading,
    );
    state
}

pub(crate) fn inputs(scope: &str, settings: Value) -> CapInputs {
    let mut input = CapInputs::default();
    input.publish_catalog(&prices(scope, json!(3)), T);
    input.publish_roster(&roster(Some("ultra")));
    input.publish_settings(&serde_json::from_value(settings).unwrap());
    input
}

pub(crate) fn per_model_prices() -> Value {
    serde_json::from_str(include_str!(
        "../fixtures/concurrency-per-model-plan-prices.json"
    ))
    .unwrap()
}

fn per_model_inputs() -> CapInputs {
    let mut input = CapInputs::default();
    input.accounts.insert(
        ("synthetic-plans".into(), "a".into()),
        Some("per-model".into()),
    );
    input.publish_catalog(&per_model_prices(), T);
    input
}

#[test]
fn cap_per_model_fixture_limits_scopes_and_whole_overrides() {
    let mut input = per_model_inputs();
    assert_eq!(
        input.resolved.cap("synthetic-plans", "a", "model-a").limit,
        Some(2)
    );
    assert_eq!(
        input.resolved.cap("synthetic-plans", "a", "model-b").limit,
        Some(3)
    );
    assert_eq!(
        input.resolved.cap_count("synthetic-plans", "a", "model-a"),
        crate::account_state::InflightScope::AccountModel("model-a")
    );
    for (kind, key) in [
        ("providers", "synthetic-plans"),
        ("plans", "synthetic-plans/per-model"),
        ("models", "synthetic-plans/model-a"),
        ("accounts", "synthetic-plans/a"),
    ] {
        for limit in [json!(4), json!("none")] {
            let mut settings = json!({});
            settings[kind][key] = json!({"limit":limit});
            input.publish_settings(&serde_json::from_value(settings).unwrap());
            assert_eq!(
                input.resolved.cap("synthetic-plans", "a", "model-a"),
                EffectiveCap {
                    limit: limit.as_u64(),
                    scope: CapScope::AccountModel
                },
                "{kind}/{key} must replace the catalog model limit"
            );
            assert_eq!(
                input.resolved.cap("synthetic-plans", "a", "model-b").limit,
                if kind == "models" {
                    Some(3)
                } else {
                    limit.as_u64()
                }
            );
        }
    }
    input.publish_settings(&CapSettings::default());
    let mut prices = per_model_prices();
    prices["prices"][0]["concurrency"]["scope"] = json!("account");
    input.publish_catalog(&prices, T);
    for model in ["model-a", "model-b"] {
        assert_eq!(
            input.resolved.cap("synthetic-plans", "a", model),
            EffectiveCap {
                limit: Some(3),
                scope: CapScope::Account
            }
        );
    }
}

#[test]
fn cap_per_model_keys_share_settings_admission_identity_matching() {
    let mut input = CapInputs::default();
    input.accounts.insert(
        ("anthropic-platform".into(), "a".into()),
        Some("per-model".into()),
    );
    let mut prices = per_model_prices();
    prices["prices"][0]["provider_id"] = json!("anthropic-platform");
    prices["prices"][0]["concurrency"]["per_model"] = json!({
        "anthropic-platform/model-a":2,
        "anthropic/model-b":1
    });
    input.publish_catalog(&prices, T);
    for settings in [
        json!({}),
        json!({"models":{"anthropic-platform/model-a":{"limit":2}}}),
    ] {
        input.publish_settings(&serde_json::from_value(settings).unwrap());
        assert_eq!(
            input
                .resolved
                .cap("anthropic-platform", "a", "model-a")
                .limit,
            Some(2)
        );
        for model in [
            "model-b",
            "anthropic-platform/model-a",
            "model-a[variant]",
            "model-a/pool",
            " Model-A ",
        ] {
            assert_eq!(
                input.resolved.cap("anthropic-platform", "a", model).limit,
                Some(3)
            );
        }
        assert_eq!(input.resolved.cap("anthropic", "a", "model-a").limit, None);
    }
}

/// A cap applies to the model it names, however the entry is spelled. The
/// entry spelled like the catalog wins over another one for the same model,
/// and where two models differ in case alone each has its own.
#[test]
fn cap_model_entries_are_brought_into_the_catalogs_spelling() {
    let facts = |models: &[&str]| -> Vec<_> {
        models
            .iter()
            .map(|model| crate::tests::fact("synthetic", model))
            .collect()
    };
    let limit = |input: &CapInputs, model: &str| input.resolved.cap("synthetic", "a", model).limit;
    let mut input = inputs(
        "account",
        json!({"models":{
            "synthetic/hf:zai-org/glm-5.3":{"limit":1},
            "synthetic/HF:zai-org/GLM-5.3":{"limit":2}
        }}),
    );
    input.publish_models(&facts(&["other"]));
    assert_eq!(limit(&input, "hf:zai-org/GLM-5.3"), None);

    input.publish_models(&facts(&["hf:zai-org/GLM-5.3"]));
    assert!(limit(&input, "hf:zai-org/GLM-5.3").is_some());
    assert!(input
        .resolved
        .model_can_cap("synthetic", "hf:zai-org/GLM-5.3"));

    input.publish_models(&facts(&["HF:zai-org/GLM-5.3"]));
    assert_eq!(limit(&input, "HF:zai-org/GLM-5.3"), Some(2));

    input.publish_models(&facts(&["hf:zai-org/glm-5.3", "HF:zai-org/GLM-5.3"]));
    assert_eq!(limit(&input, "hf:zai-org/glm-5.3"), Some(1));
    assert_eq!(limit(&input, "HF:zai-org/GLM-5.3"), Some(2));
}

#[test]
fn cap_per_model_publications_replace_cached_snapshots() {
    let mut prices = per_model_prices();
    prices["prices"][0]["provider_id"] = json!("google");
    prices["prices"][0]["tier"] = json!("ultra");
    prices["prices"][0]["concurrency"]["per_model"] = json!({"google/m1":2});
    let mut input = CapInputs::default();
    input.publish_roster(&roster(Some("ultra")));
    input.publish_catalog(&prices, T);
    let settings = CapSettings::default();
    let first = input.resolved_for_settings(&settings);
    assert_eq!(first.cap("google", "a", "m1").limit, Some(2));
    assert!(Arc::ptr_eq(&first, &input.resolved_for_settings(&settings)));
    prices["prices"][0]["concurrency"]["per_model"]["google/m1"] = json!(1);
    input.publish_catalog(&prices, T);
    let changed = input.resolved_for_settings(&settings);
    assert!(!Arc::ptr_eq(&first, &changed));
    assert_eq!(changed.cap("google", "a", "m1").limit, Some(1));
    assert_eq!(first.cap("google", "a", "m1").limit, Some(2));
    input.publish_roster(&roster(None));
    assert_eq!(
        input
            .resolved_for_settings(&settings)
            .cap("google", "a", "m1")
            .limit,
        None
    );
    input.publish_roster(&roster(Some("ultra")));
    input.publish_settings(
        &serde_json::from_value(json!({"plans":{"google/ultra":{"limit":4}}})).unwrap(),
    );
    assert_eq!(input.resolved.cap("google", "a", "m1").limit, Some(4));
    input.publish_settings(&settings);
    assert_eq!(input.resolved.cap("google", "a", "m1").limit, Some(1));
}

#[test]
fn cap_catalog_validation_and_duplicate_rows_are_uncapped_once() {
    for invalid in [json!(0), json!(-1), json!(1.5), json!("6")] {
        let catalog = PlanConcurrencyCatalog::load(&prices("account", invalid), T);
        assert_eq!(catalog.cap("google", "ultra"), None);
        assert_eq!(catalog.warnings.len(), 1);
    }
    let catalog = PlanConcurrencyCatalog::load(&prices("unknown", json!(3)), T);
    assert_eq!(catalog.cap("google", "ultra"), None);
    assert_eq!(catalog.warnings.len(), 1);
    let mut duplicate = prices("account", json!(3));
    let row = duplicate["prices"][0].clone();
    duplicate["prices"].as_array_mut().unwrap().push(row);
    let catalog = PlanConcurrencyCatalog::load(&duplicate, T);
    assert_eq!(catalog.cap("google", "ultra"), None);
    assert_eq!(catalog.warnings.len(), 1);
    let mut input = CapInputs::default();
    input.publish_catalog(&duplicate, T);
    input.publish_catalog(&duplicate, T + 1);
    assert_eq!(
        input.warned.len(),
        1,
        "repeated polls must not repeat the plan warning"
    );
}

#[test]
fn cap_review_deadline_warns_once_without_disabling_the_cap() {
    let mut input = inputs("account_model", json!({}));
    input.publish_catalog(&prices("account_model", json!(3)), T + 2);
    input.publish_catalog(&prices("account_model", json!(3)), T + 3);
    assert_eq!(input.warned.len(), 1);
    assert!(input
        .warned
        .iter()
        .next()
        .unwrap()
        .contains("due for review"));
    assert_eq!(
        input.resolved.cap("google", "a", "m1"),
        EffectiveCap {
            limit: Some(3),
            scope: CapScope::AccountModel
        }
    );
}

#[test]
fn cap_roster_plan_join_and_missing_catalog_cases_keep_settings() {
    let mut input = inputs("account_model", json!({}));
    let state = roster(Some("ultra"));
    let reading = state.readings.readings.values().next().unwrap();
    let identity =
        crate::account_quota::identity_for_reading(state.roster.as_ref().unwrap(), reading);
    assert_eq!(
        crate::subscription_economics::plan_price_key(reading, identity),
        Some(("google", Some("ultra")))
    );
    for model in ["m1", "m2", "not-in-catalog"] {
        assert_eq!(input.resolved.cap("google", "a", model).limit, Some(3));
    }
    for missing in [
        json!({"prices":[]}),
        json!({"prices":[{"provider_id":"google","tier":"ultra"}]}),
        prices("account", json!(0)),
    ] {
        input.publish_catalog(&missing, T);
        assert_eq!(
            input.resolved.cap("google", "a", "m1"),
            EffectiveCap::default()
        );
        for (settings, model, limit, scope) in [
            (
                json!({"providers":{"google":{"limit":5}}}),
                "m1",
                5,
                CapScope::Account,
            ),
            (
                json!({"models":{"google/m1":{"limit":2}}}),
                "m1",
                2,
                CapScope::AccountModel,
            ),
            (
                json!({"accounts":{"google/a":{"limit":6}}}),
                "m1",
                6,
                CapScope::Account,
            ),
        ] {
            input.publish_settings(&serde_json::from_value(settings).unwrap());
            assert_eq!(
                input.resolved.cap("google", "a", model),
                EffectiveCap {
                    limit: Some(limit),
                    scope
                }
            );
        }
        input.publish_settings(&CapSettings::default());
    }
    input.publish_catalog(&prices("account_model", json!(3)), T);
    for tier in [None, Some("missing")] {
        input.publish_roster(&roster(tier));
        assert_eq!(
            input.resolved.cap("google", "a", "m1"),
            EffectiveCap::default()
        );
        for (kind, key, expected_scope) in [
            ("providers", "google", CapScope::Account),
            ("models", "google/m1", CapScope::AccountModel),
            ("accounts", "google/a", CapScope::Account),
        ] {
            let mut settings = json!({});
            settings[kind][key] = json!({"limit":5});
            input.publish_settings(&serde_json::from_value(settings).unwrap());
            assert_eq!(
                input.resolved.cap("google", "a", "m1"),
                EffectiveCap {
                    limit: Some(5),
                    scope: expected_scope
                }
            );
        }
        input.publish_settings(&CapSettings::default());
    }
    input.publish_settings(
        &serde_json::from_value(json!({"providers":{"google":{"limit":5}}})).unwrap(),
    );
    assert_eq!(input.resolved.cap("google", "a", "m1").limit, Some(5));
}

#[test]
fn cap_override_precedence_is_whole_for_every_pair_and_scope() {
    let entries = [
        ("providers", "google", 1),
        ("plans", "google/ultra", 4),
        ("models", "google/m1", 2),
        ("accounts", "google/a", 6),
    ];
    for (scope_name, scope) in [
        ("account", CapScope::Account),
        ("account_model", CapScope::AccountModel),
    ] {
        for low in 0..entries.len() {
            for high in low + 1..entries.len() {
                let mut settings = json!({});
                for index in [low, high] {
                    let (kind, key, limit) = entries[index];
                    settings[kind][key] = json!({"limit":limit});
                    // A losing setting's explicit scope must not be inherited.
                    if index == low && kind != "models" {
                        settings[kind][key]["scope"] = json!(if scope_name == "account" {
                            "account_model"
                        } else {
                            "account"
                        });
                    }
                }
                let input = inputs(scope_name, settings);
                assert_eq!(
                    input.resolved.cap("google", "a", "m1"),
                    EffectiveCap {
                        limit: Some(entries[high].2),
                        scope: if high == 2 {
                            CapScope::AccountModel
                        } else {
                            scope
                        },
                    },
                    "overlap {low}/{high} under {scope_name}"
                );
            }
        }
        for kind in ["providers", "plans", "accounts"] {
            let key = match kind {
                "providers" => "google",
                "plans" => "google/ultra",
                _ => "google/a",
            };
            let mut settings = json!({});
            settings[kind][key] = json!({"limit":"none"});
            assert_eq!(
                inputs(scope_name, settings)
                    .resolved
                    .cap("google", "a", "m1"),
                EffectiveCap { limit: None, scope }
            );
        }
    }
}

#[test]
fn cap_scope_defaults_and_input_publication_replace_snapshots() {
    let mut input = inputs(
        "account_model",
        json!({"plans":{"google/ultra":{"limit":4}}}),
    );
    let old = input.resolved.clone();
    for model in ["m1", "m2"] {
        assert_eq!(
            old.cap("google", "a", model),
            EffectiveCap {
                limit: Some(4),
                scope: CapScope::AccountModel
            }
        );
    }
    input.publish_settings(
        &serde_json::from_value(json!({"accounts":{"google/a":{"limit":6,"scope":"account"}}}))
            .unwrap(),
    );
    assert_eq!(
        input.resolved.cap("google", "a", "m1"),
        EffectiveCap {
            limit: Some(6),
            scope: CapScope::Account
        }
    );
    assert_eq!(old.cap("google", "a", "m1").limit, Some(4));
    input.publish_settings(&CapSettings::default());
    input.publish_catalog(&prices("account", json!(7)), T);
    assert_eq!(
        input.resolved.cap("google", "a", "m1"),
        EffectiveCap {
            limit: Some(7),
            scope: CapScope::Account
        }
    );
    input.publish_catalog(&json!({"prices":[]}), T);
    input.publish_settings(
        &serde_json::from_value(json!({"plans":{"google/ultra":{"limit":4}}})).unwrap(),
    );
    assert_eq!(
        input.resolved.cap("google", "a", "m1"),
        EffectiveCap {
            limit: Some(4),
            scope: CapScope::Account
        }
    );
}

#[test]
fn cap_settings_load_rejects_zero_and_model_scope() {
    let validate = |caps: Value| {
        crate::config_overrides::validate_document(&json!({"concurrency":caps}).to_string())
    };
    validate(json!({"models":{"anthropic-platform/m1":{"limit":"none"}}})).unwrap();
    for (kind, key) in [
        ("providers", "google"),
        ("plans", "google/ultra"),
        ("models", "google/m1"),
        ("accounts", "google/a"),
    ] {
        let mut settings = json!({});
        settings[kind][key] = json!({"limit":0});
        let error = validate(settings).unwrap_err();
        assert!(error.contains("exclusion rules"), "{error}");
    }
    assert!(
        validate(json!({"models":{"google/m1":{"limit":2,"scope":"account_model"}}}))
            .unwrap_err()
            .contains("scope")
    );
    for limit in [json!(-1), json!(2.5), json!("unlimited")] {
        assert!(validate(json!({"providers":{"google":{"limit":limit}}})).is_err());
    }
}

#[test]
fn cap_paid_provider_keys_and_model_names_are_exact() {
    let input = inputs(
        "account",
        json!({"models":{
            "anthropic-platform/m1":{"limit":2}, "anthropic/m2":{"limit":1}
        }}),
    );
    assert_eq!(
        input.resolved.cap("anthropic-platform", "key", "m1"),
        EffectiveCap {
            limit: Some(2),
            scope: CapScope::AccountModel
        }
    );
    for model in ["m2", "anthropic/m1", "m1[variant]", "m1/pool", " M1 ", "M1"] {
        assert_eq!(
            input.resolved.cap("anthropic-platform", "key", model),
            EffectiveCap::default()
        );
    }
}

#[test]
fn cap_credential_publications_keep_snapshot_policy() {
    let _clock = crate::InjectedClock::set(T as u64);
    let mut credentials = crate::BrocaCredentials::default();
    credentials.publish_plan_prices(&prices("account_model", json!(3)));
    credentials.refresh_serving_methods(&roster(Some("ultra")), &[], T, &[]);
    let old = credentials.snapshot();
    assert_eq!(
        old.concurrency_caps.resolved.cap("google", "a", "m1").limit,
        Some(3)
    );
    credentials.publish_plan_prices(&prices("account", json!(7)));
    assert_eq!(
        credentials
            .concurrency_caps
            .resolved
            .cap("google", "a", "m1"),
        EffectiveCap {
            limit: Some(7),
            scope: CapScope::Account
        }
    );
    credentials.refresh_serving_methods(&roster(None), &[], T, &[]);
    assert_eq!(
        credentials
            .concurrency_caps
            .resolved
            .cap("google", "a", "m1"),
        EffectiveCap::default()
    );
    assert_eq!(
        old.concurrency_caps.resolved.cap("google", "a", "m1"),
        EffectiveCap {
            limit: Some(3),
            scope: CapScope::AccountModel
        }
    );
}
