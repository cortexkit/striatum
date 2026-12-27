//! Plans whose accounts say little about them: one that only its price page marks
//! as a plan, and one whose weekly quota is used up.

use super::super::super::conformance_tests::{without_recorded_defaults, Harness};
use super::draft_effects_tests::{MASON, NOW};
use super::paid_choice_tests::{computer, job, Login, NOVA, PAID_ONE};
use super::*;

const SIMULATE: &str = "route.settings_simulate";
const DAY_MS: i64 = 86_400_000;
pub(super) const RESET: i64 = NOW as i64 + 3 * DAY_MS;
pub(super) const ONLY_PLAN: Login = Login {
    provider: "openai",
    method: "oauth",
    models: &["gpt-6.2-sol"],
};

/// Report the weekly window of every account of `provider` as used up.
pub(super) fn use_up_the_week(harness: &Harness, provider: &str) {
    let now = NOW as i64;
    let credentials = harness.credentials();
    let mut credentials = credentials.lock().unwrap();
    let mut rows = credentials.listed_credentials().to_vec();
    for row in &mut rows {
        // Only a login that can be refreshed has an account to read quota of.
        row.refresh_adapter = Some(provider.into());
    }
    let listing = cortexkit_claustrum_client::ScopedCredentialListing {
        view: "example-weekly-view".into(),
        credentials: rows,
        ..Default::default()
    };
    credentials.apply_listing(&listing, NOW);
    let mut state = crate::account_quota::AccountQuotaState::default();
    crate::account_quota::apply_roster_listing(&mut state, &listing, now);
    let entries: Vec<_> = listing
        .credentials
        .iter()
        .filter(|row| row.provider_ids.iter().any(|id| id == provider))
        .map(|row| {
            json!({"provider": "codex", "apiProvider": provider, "account": row.account_id,
                "source": "vault", "fetchedAt": crate::account_selection::rfc3339(now - 30_000),
                "usage": {"primary": {"usedPercent": 40.0, "windowMinutes": 300,
                    "resetsAt": crate::account_selection::rfc3339(now + DAY_MS / 8)},
                "secondary": {"usedPercent": 100.0, "windowMinutes": 10_080,
                    "resetsAt": crate::account_selection::rfc3339(RESET)}}})
        })
        .collect();
    assert!(!entries.is_empty());
    let reply = json!({"result": entries, "completeProviders": ["codex"]});
    crate::account_quota::apply_provider_reply(
        &mut state,
        "codex",
        &serde_json::to_vec(&reply).unwrap(),
        now,
    )
    .unwrap();
    *crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap() = state;
}

/// A plan with a known price is also judged by the quota its accounts share.
/// With nothing left there, an account that recovers still couldn't take a job,
/// so the refusal of selection alone doesn't name the account.
fn used_up_pool(provider: &str) -> impl Drop {
    use striatum_core::subscription::{QuotaAccount, SubscriptionPlan, SubscriptionPool};
    crate::subscription_economics::test_pools(std::collections::HashMap::from([(
        provider.into(),
        SubscriptionPool {
            provider: provider.into(),
            now_ms: NOW as i64,
            plans: vec![SubscriptionPlan {
                tier: None,
                plan: None,
                measured: None,
                fee_usd: 200.0,
                accounts: vec![QuotaAccount {
                    weekly_used: 100.0,
                    weekly_remaining_fraction: 0.4,
                    hours_to_reset: 72.0,
                    short_walled: false,
                    short_windows: vec![],
                    banked_resets: 0,
                    banked_expires_at_ms: None,
                    banked_credit_expiries_ms: vec![],
                    banked_kind_expiries_ms: Vec::new(),
                    scoped_windows: Vec::new(),
                    prepaid_credits: false,
                }],
            }],
            ..Default::default()
        },
    )]))
}

pub(super) fn simulated_job(page: &Value) -> Value {
    json!({"base": page["base"], "edits": [], "task": MASON, "iq": 40, "eq": 20})
}

async fn simulate(route: &Route, page: &Value) -> Value {
    let (frame, reply) = route.call(SIMULATE, &simulated_job(page)).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    reply["result"].clone()
}

/// Selection takes an API key for a plan when the key's price page says that it
/// uses up a plan's quota, also before the vault has said how the key is billed.
/// The page and the question about paid keys have to agree.
#[tokio::test]
async fn a_key_priced_from_plan_quota_is_a_plan_and_opens_no_question() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, person, module) = computer(&[PAID_ONE], &[]).await;
    let asked = call(&person, json!({})).await;
    assert_eq!(find(&asked["plans"], NOVA)["billing"], "pay_per_token");
    assert!(asked["paid_choice"].is_object());
    {
        let credentials = harness.credentials();
        let mut credentials = credentials.lock().unwrap();
        assert!(credentials
            .listed_credentials()
            .iter()
            .all(|row| { row.charge_basis == cortexkit_claustrum_client::ChargeBasis::Unknown }));
        let models: serde_json::Map<_, _> = PAID_ONE
            .models
            .iter()
            .map(|name| {
                let rate = json!({"state": "priced", "currency": "USD", "units": 2, "exponent": 0});
                let row = json!({"existence": "present", "rate.input": rate, "rate.output": rate});
                (format!("{NOVA}/{name}"), row)
            })
            .collect();
        let plane = json!({
            "plane": {"provider_id": NOVA, "auth_method": "apikey", "kind": "quota_proxy"},
            "models": models,
        });
        let billing = credentials
            .billing_catalog
            .clone()
            .with_test_plane(plane.to_string().as_bytes());
        credentials.publish_billing_catalog(billing);
    }
    let shown = call(&person, json!({})).await;
    let plan = find(&shown["plans"], NOVA);
    assert_eq!(plan["billing"], "subscription");
    assert_eq!(plan["paid_automatic"], Value::Null);
    assert!(
        shown.get("paid_choice").is_none(),
        "{}",
        shown["paid_choice"]
    );
    let simulated = simulate(&person, &shown).await;
    assert_eq!(simulated["pick"]["billing"], "subscription", "{simulated}");

    // A refused job doesn't ask for the key either.
    let mut large = super::paid_choice_tests::job(MASON);
    large["requirements"]["context_window"] = json!(900_000);
    let (frame, reply) = module.call("route.select", &large).await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert!(reply["detail"].get("paid_choice").is_none(), "{reply}");
}

#[tokio::test]
async fn a_used_up_week_is_named_before_the_settings() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, person, module) = computer(&[ONLY_PLAN], &[]).await;
    let page = call(&person, json!({})).await;
    let simulated = simulate(&person, &page).await;
    assert_eq!(simulated["refused"], Value::Null, "{simulated}");

    use_up_the_week(&harness, ONLY_PLAN.provider);
    let expected = json!({"code": "out_of_quota", "resets_at_ms": RESET});
    let _pool = used_up_pool(ONLY_PLAN.provider);
    let shown = call(&person, json!({})).await;
    let account = &find(&shown["plans"], ONLY_PLAN.provider)["accounts"][0];
    assert_eq!(account["resets_at_ms"], RESET, "{account}");
    let simulated = simulate(&person, &page).await;
    assert_eq!(simulated["refused"], expected, "{simulated}");
    let (frame, reply) = module
        .call("route.select", &super::paid_choice_tests::job(MASON))
        .await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert!(
        reply["detail"]["causes"]
            .as_array()
            .into_iter()
            .flatten()
            .all(|cause| cause["code"] != "quota_reserved"),
        "{reply}"
    );

    // The same for a task that follows an order.
    settings(&harness, |config| {
        config["consumers"][MASON] = json!({"mode": "ladder", "ladder": ["openai/gpt-6.2-sol"]});
    });
    let ordered = call(&person, json!({})).await;
    let simulated = simulate(&person, &ordered).await;
    assert_eq!(simulated["refused"], expected, "{simulated}");

    // Settings that forbid the plan stay the reason, whatever its quota.
    settings(&harness, |config| {
        config["consumers"] = json!({});
        config["providers"] = json!({"openai": {"not_for": [MASON]}});
    });
    let forbidden = call(&person, json!({})).await;
    let simulated = simulate(&person, &forbidden).await;
    assert_eq!(
        simulated["refused"],
        json!({"code": "no_model_allowed"}),
        "{simulated}"
    );
}

/// A paid key that tasks may use by themselves still waits for the plans, also
/// when it is cheaper, until none of them can do the job.
#[tokio::test]
async fn an_allowed_paid_key_comes_after_the_plans() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, person, module) = computer(&[PAID_ONE, ONLY_PLAN], &[]).await;
    let allow = |config: &mut Value| {
        without_recorded_defaults(config);
        config["providers"] = json!({NOVA: {"pin_only": false}});
    };
    settings(&harness, allow);
    let picked = |params: Value| {
        let module = &module;
        async move {
            let (frame, reply) = module.call("route.select", &params).await;
            assert_eq!(frame, FrameType::Response, "{reply}");
            reply["result"].clone()
        }
    };
    let mut asked = job(MASON);
    asked["detail"] = json!(true);
    let pick = picked(asked.clone()).await;
    assert_eq!(pick["route"]["provider"], ONLY_PLAN.provider, "{pick}");
    let decision = harness
        .store()
        .get_decision_by_id(pick["decision_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let why = decision.explanation_json.unwrap();
    assert!(
        why.contains("paid_keys: after_plans): example-ai/nova"),
        "{why}"
    );

    let what_if = json!({"consumer": MASON, "iqs": [40], "eq": 20});
    let (_, reply) = person.call("route.what_if", &what_if).await;
    let row = &reply["result"]["results"][0];
    let passed = row["excluded"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["route"] == format!("{NOVA}/nova"))
        .unwrap_or_else(|| panic!("{row}"));
    assert_eq!(passed["reason"], "after_plans");
    assert_eq!(passed["setting"], "/paid_keys");

    // The page, its simulation and its switch show the same.
    let page = call(&person, json!({})).await;
    assert_eq!(
        page["paid_keys"],
        json!({"value": "after_plans", "source": {"from": "built_in"},
            "options": ["after_plans", "by_price"], "locked": null})
    );
    let simulated = simulate(&person, &page).await;
    assert_eq!(simulated["pick"]["plan"], ONLY_PLAN.provider, "{simulated}");
    assert_eq!(simulated["if_plan_runs_out"]["plan"], NOVA, "{simulated}");
    let change = json!({"base": page["base"], "edits": [],
        "change": {"kind": "paid_keys", "value": "by_price"}});
    let changed = call(&person, change).await;
    assert_eq!(
        changed["edits"],
        json!([set_edit("/paid_keys", json!("by_price"))])
    );
    assert_eq!(
        changed["changes"]["settings"],
        json!([{"kind": "paid_keys", "before": "after_plans", "after": "by_price"}])
    );
    assert_ne!(
        task(&changed, MASON)["ranges"],
        task(&page, MASON)["ranges"]
    );

    settings(&harness, |config| {
        allow(config);
        config["paid_keys"] = json!("by_price");
        config["overqualification"] = json!({"mode": "additive"});
    });
    let pick = picked(asked.clone()).await;
    assert_eq!(pick["route"]["provider"], NOVA, "it is cheaper: {pick}");

    // An order and a named model are a person's own choice.
    settings(&harness, |config| {
        allow(config);
        config["consumers"] = json!({MASON: {"mode": "ladder",
            "ladder": ["example-ai/nova", "openai/gpt-6.2-sol"]}});
    });
    let pick = picked(asked.clone()).await;
    assert_eq!(pick["route"]["provider"], NOVA, "{pick}");
    settings(&harness, |config| {
        allow(config);
        config["consumers"] = json!({});
    });
    let mut named = asked.clone();
    named["pin"] = json!("example-ai/nova");
    assert_eq!(picked(named).await["route"]["provider"], NOVA);

    // Without quota in the plan, the paid key does the job.
    exhaust(&harness, ONLY_PLAN.provider, NOW as i64);
    let pick = picked(asked).await;
    assert_eq!(pick["route"]["provider"], NOVA, "{pick}");
}
