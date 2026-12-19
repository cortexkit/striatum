//! An API key whose vault cost setting says a subscription includes its usage
//! is plan-covered when no subscription mark in the routing settings names its
//! route: an ordinary consumer can get it without a pin, and route.account_for
//! admits it without asking the Spending Tracker. A mark either way overrides
//! the key's own setting; metered and unknown keys stay pay-per-use.

use super::*;
use cortexkit_claustrum_client::ChargeBasis;

const PROVIDER: &str = fixture::SUBSCRIPTION_PROVIDER;

/// Relists every key of the pay-per-use fixture provider with `basis` as its
/// cost setting.
fn set_charge_basis(harness: &Harness, basis: ChargeBasis) {
    let shared = harness.credentials();
    let mut credentials = shared.lock().unwrap();
    let mut rows = credentials.listed_credentials().to_vec();
    let mut changed = 0;
    for row in rows
        .iter_mut()
        .filter(|row| row.provider_ids.iter().any(|id| id == PROVIDER))
    {
        assert_eq!(row.auth_method.as_deref(), Some("apikey"), "{row:?}");
        row.charge_basis = basis;
        changed += 1;
    }
    assert!(changed > 0);
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: format!("fixture-charge-basis-{basis:?}"),
            credentials: rows,
            ..Default::default()
        },
        crate::now_ms(),
    );
}

/// What routing did with the provider's pay-per-use route.
#[derive(Debug, PartialEq)]
struct Observed {
    /// An unpinned request limited to that route got it.
    automatic: bool,
    /// Spending checks route.account_for asked for.
    verdicts: usize,
}

async fn observe(case: &str, basis: ChargeBasis, mark: Option<bool>) -> Observed {
    let (subject, runner) = setup(true, true).await;
    let harness = subject.harness();
    set_charge_basis(&harness, basis);
    harness.edit_config(|config| {
        // The kit's fixture opts every provider out of the built-in pin-only
        // rule for pay-per-use routes; this check needs that rule back.
        config["providers"][PROVIDER]
            .as_object_mut()
            .unwrap()
            .remove("pin_only");
        if let Some(mark) = mark {
            config["providers"][PROVIDER]["subscription"] = json!(mark);
        }
    });
    let (provider, model) = fixture::HOLD_FIRST.split_once('/').unwrap();
    let caller = harness.bind(reserved(fixture::CONSUMER), None).await;
    let (ty, selected) = caller
        .call(
            "route.select",
            &json!({"consumer":fixture::SUMMARY, "requirements":{"iq":50}, "task_ref":case,
                "eligible_routes":[{"provider":provider,"model":model}]}),
        )
        .await;
    let automatic = ty == FrameType::Response;
    if automatic {
        assert_eq!(
            selected["result"]["route"]["provider"], PROVIDER,
            "{case}: {selected}"
        );
        assert_eq!(
            selected["result"]["route"]["model"], model,
            "{case}: {selected}"
        );
    }
    let owner = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
    let (ty, admitted) = runner
        .call("route.account_for", &request(&format!("{case}-admission")))
        .await;
    assert_eq!(ty, FrameType::Response, "{case}: {admitted}");
    assert_eq!(
        admitted["result"]["account"]["method"], "apikey",
        "{case}: {admitted}"
    );
    let verdicts = owner
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|call| call["method"] == "budget.verdict")
        .count();
    Observed {
        automatic,
        verdicts,
    }
}

const PLAN_COVERED: Observed = Observed {
    automatic: true,
    verdicts: 0,
};
const PAY_PER_USE: Observed = Observed {
    automatic: false,
    verdicts: 1,
};

#[tokio::test]
async fn a_subscription_included_key_is_automatic_and_skips_the_spending_check() {
    assert_eq!(
        observe("included", ChargeBasis::SubscriptionIncluded, None).await,
        PLAN_COVERED
    );
}

#[tokio::test]
async fn metered_and_unknown_keys_stay_pay_per_use() {
    assert_eq!(
        observe("metered", ChargeBasis::MeteredApi, None).await,
        PAY_PER_USE
    );
    assert_eq!(
        observe("unknown", ChargeBasis::Unknown, None).await,
        PAY_PER_USE
    );
}

#[tokio::test]
async fn a_subscription_mark_overrides_the_keys_cost_setting() {
    assert_eq!(
        observe(
            "included-marked-false",
            ChargeBasis::SubscriptionIncluded,
            Some(false)
        )
        .await,
        PAY_PER_USE
    );
    assert_eq!(
        observe("metered-marked-true", ChargeBasis::MeteredApi, Some(true)).await,
        PLAN_COVERED
    );
}
