//! An API key's vault cost setting gives the picker its billing label and
//! decides whether the key's model needs a pin, unless a subscription mark in
//! the routing settings says otherwise.

use cortexkit_claustrum_client::{ChargeBasis, ScopedCredentialListing};
use serde_json::json;

use super::{fixture, query, API_KEY_RUNNER};

/// The fixture's one API key, relisted with `basis` as its cost setting.
fn key_with_basis(basis: ChargeBasis) -> std::sync::Arc<super::Harness> {
    let (harness, mut credentials) = fixture();
    let mut rows = credentials.listed_credentials().to_vec();
    rows.iter_mut()
        .find(|row| row.id == "xai-key")
        .unwrap()
        .charge_basis = basis;
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: format!("head-choices-charge-basis-{basis:?}"),
            credentials: rows,
            ..Default::default()
        },
        crate::now_ms(),
    );
    harness.set_credentials(credentials);
    harness
}

async fn billing_and_pin_only(harness: &std::sync::Arc<super::Harness>) -> (String, bool) {
    let reply = query(harness, API_KEY_RUNNER).await;
    assert_eq!(super::ids(&reply), ["xai/metered"], "{reply}");
    let model = &reply["models"][0];
    (
        model["billing"].as_str().unwrap().to_owned(),
        model["pin_only"].as_bool().unwrap(),
    )
}

#[tokio::test]
async fn a_subscription_included_key_lists_as_an_automatic_subscription() {
    let harness = key_with_basis(ChargeBasis::SubscriptionIncluded);
    assert_eq!(
        billing_and_pin_only(&harness).await,
        ("subscription".into(), false)
    );
}

#[tokio::test]
async fn metered_and_unknown_keys_stay_pay_per_token_and_pin_only() {
    for basis in [ChargeBasis::MeteredApi, ChargeBasis::Unknown] {
        let harness = key_with_basis(basis);
        assert_eq!(
            billing_and_pin_only(&harness).await,
            ("per_token".into(), true),
            "{basis:?}"
        );
    }
}

#[tokio::test]
async fn a_subscription_mark_overrides_the_keys_cost_setting() {
    let harness = key_with_basis(ChargeBasis::SubscriptionIncluded);
    harness.edit_config(|config| {
        config["providers"]["xai"]["subscription"] = json!(false);
    });
    assert_eq!(
        billing_and_pin_only(&harness).await,
        ("per_token".into(), true)
    );

    let harness = key_with_basis(ChargeBasis::MeteredApi);
    harness.edit_config(|config| {
        config["providers"]["xai"]["subscription"] = json!(true);
    });
    assert_eq!(
        billing_and_pin_only(&harness).await,
        ("subscription".into(), false)
    );
}
