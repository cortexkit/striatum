use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use cortexkit_claustrum_client::{ChargeBasis, ListedCredential, ScopedCredentialListing};
use serde_json::{json, Value};
use striatum_core::billing::{BillingPlane, BillingRate};
use striatum_core::{FactSource, RouteStateStore};
use striatum_store::SqliteRouteStateStore;

use super::{ClassContext, ModelFact, RouteClass};
use crate::broca_credentials::BrocaCredentials;

const PROVIDER: &str = "fixture-provider";
const ALIAS: &str = "fixture-alias";
const MODEL: &str = "fixture-model";

fn row(id: &str, kind: &str, method: Option<&str>, charge_basis: ChargeBasis) -> ListedCredential {
    ListedCredential {
        id: id.into(),
        account_id: Some("fixture-account".into()),
        provider_ids: vec![PROVIDER.into()],
        categories: vec![if method == Some("gateway") {
            "llm-gateway".into()
        } else {
            "llm-provider".into()
        }],
        state: "active".into(),
        credential_type: kind.into(),
        auth_method: method.map(str::to_string),
        charge_basis,
        ..Default::default()
    }
}

fn context(fact: &ModelFact, rows: Vec<ListedCredential>, settings: Value) -> ClassContext {
    let scratch = cortexkit_test_support::ScratchDir::new("coverage-identity");
    let store = SqliteRouteStateStore::open(&striatum_store::dev_descriptor(
        "coverage-identity",
        scratch.path().join("routing.db").to_string_lossy(),
    ))
    .unwrap();
    store.upsert_fact(fact, FactSource::Override).unwrap();
    let path = scratch.path().join("routing.jsonc");
    crate::test_config::write(&path, &settings.to_string()).unwrap();

    let now = crate::now_ms();
    let mut credentials = BrocaCredentials::default();
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "coverage-identity".into(),
            credentials: rows,
            ..Default::default()
        },
        now,
    );
    ClassContext::load(
        &store,
        &Arc::new(Mutex::new(credentials)),
        crate::config_overrides::live_config(&path),
        None,
        now as i64,
    )
    .unwrap()
}

fn ids(class: RouteClass<'_>) -> BTreeSet<&str> {
    class.rows.into_iter().map(|row| row.id.as_str()).collect()
}

#[test]
fn only_the_serving_credential_can_prove_its_payer() {
    use ChargeBasis::{MeteredApi, SubscriptionIncluded, Unknown};

    let rows = vec![
        row("sign-in", "oauth", Some("chatgpt"), Unknown),
        row("plan-key", "apikey", Some("apikey"), SubscriptionIncluded),
        row("metered-key", "apikey", Some("apikey"), MeteredApi),
        row("missing-basis", "apikey", None, Unknown),
        row(
            "plan-gateway",
            "apikey",
            Some("gateway"),
            SubscriptionIncluded,
        ),
        row("unknown-gateway", "apikey", Some("gateway"), Unknown),
        row("unknown-payer", "unknown", Some("unknown"), Unknown),
    ];
    let mut fact = crate::tests::fact(PROVIDER, MODEL);
    fact.input_rate = Some(0.0);
    fact.cost_per_m_tok_out = Some(0.0);
    fact.billing_plane = Some(BillingPlane {
        provider_id: PROVIDER.into(),
        auth_method: "chatgpt".into(),
        kind: "quota_proxy".into(),
        selection_reason: "fixture".into(),
        rates: [("rate.output".into(), BillingRate::NotBilled)].into(),
    });
    let context = context(
        &fact,
        rows.clone(),
        json!({"providers": {(PROVIDER): {"subscription": true}}}),
    );

    let restricted = context.nothing_extra_class(&fact, false);
    assert!(restricted.subscription);
    assert_eq!(
        ids(restricted),
        BTreeSet::from(["sign-in", "plan-key", "plan-gateway"])
    );
    assert!(context.class_memo.lock().unwrap().is_empty());

    let ordinary = context.class(&fact, false);
    assert!(ordinary.subscription);
    assert_eq!(
        ids(ordinary),
        rows.iter().map(|row| row.id.as_str()).collect()
    );
    assert!(context.nothing_extra_class(&fact, true).rows.is_empty());
}

#[test]
fn serving_overrides_can_remove_coverage_that_does_not_need_a_billing_plane() {
    use ChargeBasis::{SubscriptionIncluded, Unknown};

    let rows = vec![
        row("sign-in", "oauth", Some("chatgpt"), Unknown),
        row("plan-key", "apikey", Some("apikey"), SubscriptionIncluded),
    ];
    let fact = crate::tests::fact(PROVIDER, MODEL);
    let mut unmarked = context(&fact, rows.clone(), json!({}));
    assert_eq!(
        ids(unmarked.nothing_extra_class(&fact, false)),
        BTreeSet::from(["sign-in", "plan-key"])
    );
    unmarked.media_route = true;
    assert!(unmarked.nothing_extra_class(&fact, false).rows.is_empty());

    let key = format!("{PROVIDER}/{MODEL}");
    let excluded = context(
        &fact,
        rows,
        json!({"providers": {(PROVIDER): {"subscription": true}}, "models": {(key): {"subscription": false}}}),
    );
    assert!(excluded.nothing_extra_class(&fact, false).rows.is_empty());
}

#[test]
fn a_borrowed_catalog_does_not_transfer_coverage() {
    use ChargeBasis::{MeteredApi, SubscriptionIncluded};

    let native = row(
        "native-plan-key",
        "apikey",
        Some("apikey"),
        SubscriptionIncluded,
    );
    let alias = |id, basis| ListedCredential {
        provider_ids: vec![ALIAS.into()],
        serves: vec![PROVIDER.into()],
        ..row(id, "apikey", Some("apikey"), basis)
    };
    let fact = crate::tests::fact(PROVIDER, MODEL);
    let context = context(
        &fact,
        vec![
            native,
            alias("alias-plan-key", SubscriptionIncluded),
            alias("alias-paid", MeteredApi),
        ],
        json!({"providers": {(PROVIDER): {"subscription": true}}}),
    );
    assert_eq!(
        context.catalog.targets.get(ALIAS).map(String::as_str),
        Some(PROVIDER)
    );
    let borrowed = context
        .facts()
        .find(|fact| fact.provider_id == ALIAS)
        .unwrap();
    assert_eq!(
        ids(context.nothing_extra_class(borrowed, false)),
        BTreeSet::from(["alias-plan-key"])
    );
    assert_eq!(
        ids(context.nothing_extra_class(&fact, false)),
        BTreeSet::from(["native-plan-key"])
    );
    let no_login = crate::tests::fact("fixture-unmapped", MODEL);
    assert!(context
        .nothing_extra_class(&no_login, false)
        .rows
        .is_empty());
}

#[test]
fn coverage_stays_visible_during_ordinary_metered_fallback() {
    use ChargeBasis::{MeteredApi, Unknown};

    let fact = crate::tests::fact(PROVIDER, MODEL);
    let mut context = context(
        &fact,
        vec![
            row("sign-in", "oauth", Some("oauth"), Unknown),
            row("paid", "apikey", Some("apikey"), MeteredApi),
        ],
        json!({"providers": {(PROVIDER): {"accounts": {"metered_fallback": true}}}}),
    );
    context
        .eligibility
        .push(striatum_store::AccountEligibilityFact {
            provider: PROVIDER.into(),
            credential_id: "sign-in".into(),
            model: MODEL.into(),
            listing_fingerprint: None,
            code: "fixture-unavailable".into(),
            observed_at: context.now_ms,
        });
    let ordinary = context.class(&fact, false);
    assert!(!ordinary.subscription);
    assert_eq!(ids(ordinary), BTreeSet::from(["paid"]));
    assert_eq!(
        ids(context.nothing_extra_class(&fact, false)),
        BTreeSet::from(["sign-in"])
    );
    assert_eq!(ids(context.class(&fact, false)), BTreeSet::from(["paid"]));

    context.continuation_credential = Some("paid".into());
    assert!(context.nothing_extra_class(&fact, false).rows.is_empty());
}
