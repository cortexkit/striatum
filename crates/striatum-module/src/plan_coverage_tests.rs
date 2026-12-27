use std::collections::{BTreeMap, HashSet};

use cortexkit_claustrum_client::{ChargeBasis, ListedCredential};
use striatum_core::provider_model_spec::CompiledSpecs;

use super::*;

fn row(id: &str, method: &str, charge_basis: ChargeBasis) -> ListedCredential {
    ListedCredential {
        id: id.into(),
        state: "active".into(),
        categories: vec!["llm-provider".into()],
        provider_ids: vec!["fixture-provider".into()],
        credential_type: if method == "oauth" { "oauth" } else { "apikey" }.into(),
        auth_method: Some(method.into()),
        charge_basis,
        ..Default::default()
    }
}

fn specs(entries: &[&str]) -> CompiledSpecs {
    CompiledSpecs::compile(
        &entries
            .iter()
            .map(|entry| entry.to_string())
            .collect::<Vec<_>>(),
    )
}

#[test]
fn an_unmarked_api_key_takes_its_class_from_its_cost_setting() {
    let key = "fixture-provider/model";
    let none = specs(&[]);
    for (basis, covered) in [
        (ChargeBasis::SubscriptionIncluded, true),
        (ChargeBasis::MeteredApi, false),
        (ChargeBasis::Unknown, false),
    ] {
        assert_eq!(
            row_plan_covered(&none, key, &row("key", "apikey", basis), false),
            covered,
            "{basis:?}"
        );
    }
    // A sign-in stays plan-covered whatever its row says.
    assert!(row_plan_covered(
        &none,
        key,
        &row("login", "oauth", ChargeBasis::MeteredApi),
        false,
    ));
}

#[test]
fn a_subscription_mark_overrides_the_keys_cost_setting() {
    let key = "fixture-provider/model";
    let included = row("key", "apikey", ChargeBasis::SubscriptionIncluded);
    let metered = row("key", "apikey", ChargeBasis::MeteredApi);
    assert!(!row_plan_covered(
        &specs(&["-fixture-provider"]),
        key,
        &included,
        false,
    ));
    assert!(!row_plan_covered(
        &specs(&["-fixture-provider/model"]),
        key,
        &included,
        false,
    ));
    assert!(row_plan_covered(
        &specs(&["fixture-provider"]),
        key,
        &metered,
        false,
    ));
    assert!(row_plan_covered(
        &specs(&["-fixture-provider", "fixture-provider/model"]),
        key,
        &metered,
        false,
    ));
    assert!(route_plan_covered(None, true));
    assert!(!route_plan_covered(None, false));
    assert!(!route_plan_covered(Some(false), true));
    assert!(route_plan_covered(Some(true), false));
}

#[test]
fn a_borrowed_route_uses_its_own_marks_for_keys_and_gateways() {
    let key = "fixture-alias/model";
    let upstream_only = specs(&["fixture-provider"]);
    let marked = specs(&["fixture-alias"]);
    for method in ["apikey", "gateway"] {
        let included = row("key", method, ChargeBasis::SubscriptionIncluded);
        let metered = row("sibling", method, ChargeBasis::MeteredApi);
        let unknown = row("unknown", method, ChargeBasis::Unknown);
        assert!(row_plan_covered(&upstream_only, key, &included, true));
        assert!(!row_plan_covered(&upstream_only, key, &metered, true));
        assert!(!row_plan_covered(&upstream_only, key, &unknown, true));
        assert!(row_plan_covered(&marked, key, &metered, true));
        assert!(!row_plan_covered(
            &specs(&["fixture-alias", "-fixture-alias/model"]),
            key,
            &included,
            true,
        ));
    }
    for method in ["oauth", "unknown"] {
        assert!(!row_plan_covered(
            &marked,
            key,
            &row("other", method, ChargeBasis::SubscriptionIncluded),
            true,
        ));
    }
}

#[test]
fn whole_route_coverage_follows_the_serving_keys_and_the_marks() {
    let fact = crate::tests::fact("fixture-provider", "model");
    let borrowed = crate::tests::fact("fixture-alias", "model");
    let mut credentials = crate::broca_credentials::BrocaCredentials::default();
    let mut alias_key = row("alias-key", "apikey", ChargeBasis::SubscriptionIncluded);
    alias_key.provider_ids = vec!["fixture-alias".into()];
    credentials.apply_listing(
        &cortexkit_claustrum_client::ScopedCredentialListing {
            view: "plan-coverage".into(),
            credentials: vec![
                row("key", "apikey", ChargeBasis::SubscriptionIncluded),
                alias_key,
            ],
            ..Default::default()
        },
        crate::now_ms(),
    );
    let targets = BTreeMap::from([("fixture-alias".to_string(), "fixture-provider".to_string())]);
    let covered = key_plan_covered_routes(&credentials, &[fact, borrowed], &targets, None);
    assert_eq!(
        covered
            .exact()
            .map(RouteId::legacy_route_key)
            .collect::<HashSet<_>>(),
        HashSet::from([
            "fixture-provider/model".to_string(),
            "fixture-alias/model".to_string()
        ])
    );

    let mut keys = RouteSet::default();
    extend_subscription_keys(&mut keys, &specs(&["-fixture-provider"]), &covered);
    assert_eq!(
        keys,
        RouteSet::from_iter([RouteId::from_parts("fixture-alias", "model", None)])
    );
    extend_subscription_keys(&mut keys, &specs(&[]), &covered);
    assert_eq!(keys, covered);
}

#[test]
fn availability_identity_plan_coverage_attaches_to_the_serving_route() {
    let mut credentials = crate::broca_credentials::BrocaCredentials::default();
    credentials.apply_listing(
        &cortexkit_claustrum_client::ScopedCredentialListing {
            view: "plan-coverage".into(),
            credentials: vec![row("key", "apikey", ChargeBasis::SubscriptionIncluded)],
            ..Default::default()
        },
        crate::now_ms(),
    );
    let mut effort = crate::tests::fact("fixture-provider", "team");
    effort.variant = Some("small".into());
    let slash = crate::tests::fact("fixture-provider", "team/small");
    for (mut covered, mut uncovered) in [(slash.clone(), effort.clone()), (effort, slash)] {
        covered.auth_methods = Some(vec!["apikey".into()]);
        uncovered.auth_methods = Some(vec!["oauth".into()]);
        let rows = [covered, uncovered];
        let plans = key_plan_covered_routes(&credentials, &rows, &BTreeMap::new(), None);
        assert!(crate::select_policy::subscription_covered(
            false,
            &plans,
            rows[0].route_id()
        ));
        assert!(!crate::select_policy::subscription_covered(
            false,
            &plans,
            rows[1].route_id()
        ));
    }
}

#[test]
fn availability_identity_subscription_base_still_covers_a_negated_effort() {
    let base = crate::tests::fact("p", "m");
    let mut high = base.clone();
    high.variant = Some("high".into());
    let policy = striatum_core::launch_policy::CompiledRoutingPolicy::compile(
        striatum_core::ModelRoutingPolicyInput {
            subscription: vec!["p/m".into(), "-p/m/high".into()],
            ..Default::default()
        },
    );
    let covered = striatum_core::launch_policy::catalog_subscription_routes(
        [base.route_id(), high.route_id()],
        &policy,
        &Default::default(),
        &Default::default(),
    );
    assert!(!covered.contains_exact(high.route_id()));
    assert!(crate::select_policy::subscription_covered(
        false,
        &covered,
        high.route_id()
    ));
}
