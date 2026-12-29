use super::*;
use cortexkit_claustrum_client::ChargeBasis;
use cortexkit_role_routing::{
    account_continue::BILLING_EXHAUSTED, capabilities::ACCOUNT_CONTINUE_BILLING,
};

const PLAN: &str = "fixture-plan";
const SPARE: &str = "third-metered-example";
const RUN: &str = "fixture-paid-run";

fn publish_keys(rig: &Rig, plan_available: bool) {
    let shared = rig.harness.credentials();
    let mut credentials = shared.lock().unwrap();
    let mut rows = credentials.listed_credentials().to_vec();
    for row in &mut rows {
        if row.id == credential(PLAN) {
            row.state = if plan_available { "active" } else { "inactive" }.into();
            row.charge_basis = ChargeBasis::SubscriptionIncluded;
        } else {
            row.charge_basis = ChargeBasis::MeteredApi;
        }
    }
    assert!(credentials.apply_listing(
        &ScopedCredentialListing {
            view: format!("fixture-plan-available-{plan_available}"),
            credentials: rows,
            ..Default::default()
        },
        crate::now_ms(),
    ));
}

fn result(reply: (FrameType, Value)) -> Value {
    assert_eq!(reply.0, FrameType::Response, "{reply:?}");
    reply.1["result"].clone()
}

async fn quota_continuation(plan_method: &str, moved: bool, spare: bool) -> Value {
    let _clock = crate::InjectedClock::set(NOW);
    let mut accounts = vec![SECOND, PLAN];
    if moved {
        accounts.push(FIRST);
    }
    if spare {
        accounts.push(SPARE);
    }
    let rig = Rig::with_catalog(
        &accounts,
        // Let the listing, not a model-wide override, decide which keys a plan pays for.
        |catalog| catalog.models[0].priced_per_token = true,
        |catalog| {
            for row in &mut catalog.accounts {
                row.method = if row.account_id == PLAN {
                    plan_method
                } else {
                    "apikey"
                }
                .into();
            }
        },
    )
    .await;
    rig.harness.edit_config(|config| {
        config["providers"][PROVIDER]["accounts"]["metered_fallback"] = json!(true);
    });
    rig.switch("by_hand");
    publish_keys(&rig, false);

    let initial = if moved { FIRST } else { SECOND };
    let mut admission = rig.request(RUN);
    admission["warm_credential"] = json!(credential(initial));
    let admitted = rig.ask(&admission).await;
    given(&admitted, initial);
    rig.start(RUN).await;
    let mut question = json!({
        "mode":"continue", "run_id":RUN, "admission_id":RUN, "conversation_key":RUN,
        "previous_decision_id":admitted.1["result"]["reason"]["decision_id"],
        "selection_id":"billing-refusal",
        "exhausted":{"credential_id":credential(FIRST),"account":FIRST,
            "limit_window":BILLING_EXHAUSTED,"observed_at_ms":NOW}
    });
    if moved {
        let offered = result(
            crate::routing_v1::describe::with_candidate_capabilities(
                &[ACCOUNT_CONTINUE_BILLING],
                rig.ask(&question),
            )
            .await,
        );
        assert_eq!(offered["kind"], "offer", "{offered}");
        assert_eq!(offered["account"], SECOND, "{offered}");
        rig.observe(
            json!({"event_id":"use-paid-offer", "kind":"admission_started",
            "admission_id":RUN,"run_id":RUN,"served_account_id":SECOND,
            "credential_id":credential(SECOND)}),
        )
        .await;
        question["previous_decision_id"] = offered["decision_id"].clone();
    }

    let _later = crate::InjectedClock::set(NOW + MINUTE);
    publish_keys(&rig, true);
    question["selection_id"] = json!("quota-refusal");
    question["exhausted"] = json!({"credential_id":credential(SECOND), "account":SECOND,
        "limit_window":"seven_day", "observed_at_ms":NOW + MINUTE, "resets_at_ms":RESET});
    let continued = result(rig.ask(&question).await);
    // The continuation's payment choice must not change the choice for new work.
    given(&rig.ask_id("new-plan-run").await, PLAN);
    continued
}

fn offers_spare(continued: Value) {
    assert_eq!(continued["kind"], "offer", "{continued}");
    assert_eq!(continued["account"], SPARE, "{continued}");
    assert_eq!(continued["credential_id"], credential(SPARE), "{continued}");
}

fn holds_for_current_reset(continued: Value) {
    assert_eq!(continued["kind"], "hold", "{continued}");
    assert_eq!(
        continued["routing_code"], "account_pool_exhausted",
        "{continued}"
    );
    assert_eq!(continued["until_ms"], RESET, "{continued}");
    assert_eq!(
        continued["pool_reset"],
        json!({
            "accounts": 1, "resets_at_ms": RESET, "limit_window": "seven_day"
        }),
        "{continued}"
    );
}

#[tokio::test]
async fn api_plan_does_not_hide_the_spare() {
    offers_spare(quota_continuation("apikey", false, true).await);
}

#[tokio::test]
async fn oauth_plan_does_not_hide_the_spare() {
    offers_spare(quota_continuation("oauth", false, true).await);
}

#[tokio::test]
async fn api_plan_does_not_hide_the_spare_after_a_billing_move() {
    offers_spare(quota_continuation("apikey", true, true).await);
}

#[tokio::test]
async fn oauth_plan_does_not_hide_the_spare_after_a_billing_move() {
    offers_spare(quota_continuation("oauth", true, true).await);
}

#[tokio::test]
async fn api_plan_does_not_hide_the_reset() {
    holds_for_current_reset(quota_continuation("apikey", false, false).await);
}

#[tokio::test]
async fn oauth_plan_does_not_hide_the_reset() {
    holds_for_current_reset(quota_continuation("oauth", false, false).await);
}

#[tokio::test]
async fn api_plan_does_not_hide_the_reset_after_a_billing_move() {
    holds_for_current_reset(quota_continuation("apikey", true, false).await);
}

#[tokio::test]
async fn oauth_plan_does_not_hide_the_reset_after_a_billing_move() {
    holds_for_current_reset(quota_continuation("oauth", true, false).await);
}
