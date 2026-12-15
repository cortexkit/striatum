use std::sync::Arc;

use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use serde::Deserialize;
use serde_json::{json, value::RawValue, Value};
use sha2::{Digest, Sha256};
use striatum_core::accounts::{Fence, GeneralWindow, PoolKey, ResetTime};
use subc_protocol::FrameType;

use super::super::account_classes_tests::{account_fact, catalog_fact};
use super::super::conformance_tests::{publish_fixture_models, reserved, Harness, Route};
use crate::broca_credentials::BrocaCredentials;
use crate::fusiform_catalog::PlaneCatalog;

const LIMIT: &[u8] = include_bytes!(
    "../../../fixtures/thalamus-chatgpt-usage-limit-routing-v1/account-observe-limit.json"
);
const FINISHED: &[u8] = include_bytes!(
    "../../../fixtures/thalamus-chatgpt-usage-limit-routing-v1/account-observe-run-finished.json"
);
const CONTINUE: &[u8] = include_bytes!(
    "../../../fixtures/thalamus-chatgpt-usage-limit-routing-v1/account-for-continue.json"
);
const NOW: u64 = 1_797_337_737_875;
const RESET: i64 = 1_797_653_100_000;
const RUNNER: &str = "thalamus-harness";
const PRINCIPAL: &str = "reserved:thalamus-harness";
const ADMISSION: &str = "48a22d92-303d-4d5b-bf47-38fae52b5ead";
const CONVERSATION: &str = "195525b9a0da4dd28bb9ce4e999404ce";
const RUN: &str = "run_3e23cafd5945de8e60b80dbb";
const MODELS: [&str; 2] = ["gpt-6-luna", "gpt-6.1-sol"];
const EXHAUSTED: (&str, &str) = ("a", "c");
const SPARE: (&str, &str) = ("second-login", "chatgpt:second");

#[derive(Deserialize)]
struct Capture<'a> {
    #[serde(borrow)]
    op: &'a str,
    #[serde(borrow)]
    params: &'a RawValue,
}

async fn replay(route: &Route, bytes: &[u8], replacements: &[(&str, &str)]) -> Value {
    let capture: Capture<'_> = serde_json::from_slice(bytes).unwrap();
    let mut params = capture.params.get().to_owned();
    for (old, new) in replacements {
        let old = serde_json::to_string(old).unwrap();
        assert_eq!(params.matches(&old).count(), 1, "{params}");
        params = params.replacen(&old, &serde_json::to_string(new).unwrap(), 1);
    }
    let (kind, body) = route.call_raw_params(capture.op, params.as_bytes()).await;
    let reply: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        kind,
        FrameType::Response,
        "{} {params}: {reply}",
        capture.op
    );
    reply["result"].clone()
}

fn result(reply: (FrameType, Value)) -> Value {
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    reply.1["result"].clone()
}

async fn setup(with_spare: bool) -> (Arc<Harness>, Route, Route) {
    let harness = Harness::new("thalamus-chatgpt-limit");
    let facts = MODELS.map(|model| {
        let mut fact = account_fact("openai");
        fact.model_id = model.into();
        fact.auth_methods = Some(vec!["chatgpt".into()]);
        fact.login_methods_documented = true;
        let plane = fact.billing_plane.as_mut().unwrap();
        plane.auth_method = "chatgpt".into();
        plane.kind = "subscription".into();
        fact
    });
    harness.install_facts(&facts);
    for fact in &facts {
        catalog_fact(&harness, fact);
    }
    let mut credentials = BrocaCredentials::default();
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "chatgpt-sign-ins".into(),
            credentials: [Some(EXHAUSTED), with_spare.then_some(SPARE)]
                .into_iter()
                .flatten()
                .map(|(account, credential)| ListedCredential {
                    id: credential.into(),
                    account_id: Some(account.into()),
                    state: "active".into(),
                    categories: vec!["llm-provider".into()],
                    provider_ids: vec!["openai".into()],
                    serves: vec!["openai".into()],
                    credential_type: "oauth".into(),
                    auth_method: Some("chatgpt".into()),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        },
        NOW,
    );
    credentials.refresh_serving_methods(&Default::default(), &facts, NOW as i64, &[]);
    credentials.publish_billing_catalog(PlaneCatalog::ordinary_test_catalog(&facts));
    credentials.publish_plan_prices(&json!({"prices": []}));
    publish_fixture_models(&mut credentials, RUNNER, &facts, true);
    harness.set_credentials(credentials);
    harness.edit_config(|config| {
        config["providers"]["openai"]["subscription"] = json!(true);
        config["runners"] = json!([{"module":RUNNER,"via_vault":true}]);
        config["consumers"]["mason"] = json!({"owner":"prefrontal","mode":"demand"});
    });
    let runner = harness.bind(reserved(RUNNER), None).await;
    let consumer = harness.bind(reserved("prefrontal"), None).await;
    (harness, runner, consumer)
}

fn account_request(model: &str, id: &str, conversation: &str) -> Value {
    json!({"provider":"openai", "model":model, "admission_id":id,
        "conversation_key":conversation, "warm_credential":EXHAUSTED.1})
}

fn select_request(model: &str) -> Value {
    json!({"consumer":"mason", "available_routes":[format!("openai/{model}")],
        "requirements":{"iq":0,"eq":0}})
}

fn assert_login(account: &Value, expected: (&str, &str)) {
    assert_eq!(account["account_id"], expected.0, "{account}");
    assert_eq!(account["credential_id"], expected.1, "{account}");
    assert_eq!(account["method"], "chatgpt", "{account}");
}

async fn start(runner: &Route) -> String {
    let admitted = result(
        runner
            .call(
                "route.account_for",
                &account_request(MODELS[0], ADMISSION, CONVERSATION),
            )
            .await,
    );
    assert_login(&admitted["account"], EXHAUSTED);
    let started = result(runner.call("route.account_observe", &json!({
        "event_id":"started", "kind":"admission_started", "admission_id":ADMISSION, "run_id":RUN,
    })).await);
    assert_eq!(started["observation"]["bound"], true, "{started}");
    admitted["reason"]["decision_id"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn assert_single_weekly_block(harness: &Harness) {
    let blocks = harness
        .store()
        .account_read(|tx| tx.active_pool_fences("openai"))
        .unwrap();
    assert_eq!(
        blocks.len(),
        1,
        "expected one active weekly block: {blocks:?}"
    );
    let block = &blocks[0];
    assert_eq!(block.evidence.admission_id.as_deref(), Some(ADMISSION));
    assert_eq!(
        block.pool_key,
        Some(PoolKey::general(GeneralWindow::SevenDay))
    );
    let fence: Fence = serde_json::from_str(&block.evidence.fence_json).unwrap();
    assert_eq!(fence.account_id, EXHAUSTED.0);
    assert_eq!(fence.reset, ResetTime::At(RESET));
    assert_eq!(fence.retry_hint_ms, None);
}

async fn observe_limit(runner: &Route) -> Value {
    let reply = replay(runner, LIMIT, &[]).await;
    assert_eq!(reply["observation"]["bound"], true, "{reply}");
    assert_eq!(reply["observation"]["duplicate"], false, "{reply}");
    reply
}

#[test]
fn chatgpt_usage_limit_captures_match_the_published_manifest() {
    for (bytes, hash) in [
        (
            LIMIT,
            "f98c359df3a1c0eb7dedfd2553312c064e44415e05a37f7fc878b45df22e067e",
        ),
        (
            FINISHED,
            "dbc247e87d12c196b8d26d5d81b090f9ba9d7e3f1798c5b3161afbc0ff97fd1f",
        ),
        (
            CONTINUE,
            "78693f5ec9d512343300ae7c67c4b9e8b0bc2a811877f4a5b1460e01210e7dc1",
        ),
    ] {
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), hash);
    }
}

#[tokio::test]
async fn chatgpt_weekly_limit_survives_run_finished_and_spares_the_other_login() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, runner, consumer) = setup(true).await;
    start(&runner).await;
    observe_limit(&runner).await;
    assert_single_weekly_block(&harness);

    let admission = || {
        harness
            .store()
            .account_read(|tx| tx.admission(PRINCIPAL, ADMISSION))
            .unwrap()
            .unwrap()
    };
    assert_eq!(admission().state, "started");
    let finished = replay(&runner, FINISHED, &[]).await;
    assert_eq!(finished["observation"]["bound"], true, "{finished}");
    assert_eq!(finished["observation"]["duplicate"], false, "{finished}");
    assert_eq!(admission().state, "finished");
    assert_single_weekly_block(&harness);

    for model in MODELS {
        let next = result(
            runner
                .call(
                    "route.account_for",
                    &account_request(model, &format!("fresh-{model}"), &format!("fresh-{model}")),
                )
                .await,
        );
        assert_login(&next["account"], SPARE);

        let selected = result(consumer.call("route.select", &select_request(model)).await);
        assert_eq!(selected["route"]["model"], model, "{selected}");
        assert_eq!(selected["runner"]["module"], RUNNER, "{selected}");
        let mut request = account_request(model, &format!("selected-{model}"), CONVERSATION);
        request["decision_id"] = selected["decision_id"].clone();
        let admitted = result(runner.call("route.account_for", &request).await);
        assert_login(&admitted["account"], SPARE);
    }
}

async fn continue_after_limit(runner: &Route, decision: &str) -> Value {
    // Both samples refer to the same test admission. Keep the captured run,
    // conversation, selection, and exhausted members unchanged.
    replay(
        runner,
        CONTINUE,
        &[
            ("fc6f2ea9-fd61-80ed-85c4-53b9416e7a83", ADMISSION),
            ("account-d1", decision),
        ],
    )
    .await
}

#[tokio::test]
async fn chatgpt_weekly_continue_offers_the_other_login() {
    let _clock = crate::InjectedClock::set(NOW);
    let (_harness, runner, _) = setup(true).await;
    let decision = start(&runner).await;
    observe_limit(&runner).await;
    let offer = continue_after_limit(&runner, &decision).await;
    assert_eq!(offer["kind"], "offer", "{offer}");
    assert_eq!(offer["account"], SPARE.0, "{offer}");
    assert_eq!(offer["credential_id"], SPARE.1, "{offer}");
}

#[tokio::test]
async fn chatgpt_weekly_continue_holds_when_no_other_login_is_usable() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, runner, consumer) = setup(false).await;
    let decision = start(&runner).await;
    for model in MODELS {
        let selected = result(consumer.call("route.select", &select_request(model)).await);
        assert_eq!(selected["route"]["model"], model, "{selected}");
    }
    observe_limit(&runner).await;
    assert_single_weekly_block(&harness);
    for model in MODELS {
        let (kind, refused) = consumer.call("route.select", &select_request(model)).await;
        assert_eq!(kind, FrameType::Error, "{refused}");
        assert_eq!(refused["code"], "no_route", "{refused}");
        assert_eq!(refused["detail"]["reason"], "accounts_blocked", "{refused}");
        assert_eq!(refused["detail"]["limit_window"], "seven_day", "{refused}");
    }
    let hold = continue_after_limit(&runner, &decision).await;
    assert_eq!(hold["kind"], "hold", "{hold}");
    assert_eq!(hold["routing_code"], "account_pool_exhausted", "{hold}");
    assert_eq!(hold["until_ms"], RESET, "{hold}");
    assert_eq!(hold["detail"]["limit_window"], "seven_day", "{hold}");
    assert!(hold.get("account").is_none(), "{hold}");
    assert!(hold.get("credential_id").is_none(), "{hold}");
}

#[tokio::test]
async fn chatgpt_weekly_plugin_and_relay_reports_leave_one_block() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, runner, _) = setup(false).await;
    start(&runner).await;

    // Both the OpenCode sign-in plugin and the relay report through Thalamus.
    // They describe one refusal on the same admitted run with separate event IDs.
    let plugin = replay(
        &runner,
        LIMIT,
        &[(
            "48a22d92-303d-4d5b-bf47-38fae52b5ead:end:account_limit_exhausted",
            "plugin-limit",
        )],
    )
    .await;
    assert_eq!(plugin["observation"]["bound"], true, "{plugin}");
    assert_eq!(plugin["observation"]["duplicate"], false, "{plugin}");
    assert_single_weekly_block(&harness);

    let relay = observe_limit(&runner).await;
    let repeated = replay(&runner, LIMIT, &[]).await;
    assert_eq!(repeated["observation"]["bound"], true, "{repeated}");
    assert_eq!(repeated["observation"]["duplicate"], true, "{repeated}");
    assert_eq!(
        repeated["observation"]["id"], relay["observation"]["id"],
        "{repeated}"
    );
    assert_single_weekly_block(&harness);
}
