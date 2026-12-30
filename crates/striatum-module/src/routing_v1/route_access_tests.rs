//! Who may call what, checked through the real request loop.
//!
//! [`REVIEWED`] is written by hand and lists every operation in the manifest
//! once per request shape. A new operation fails the first test until somebody
//! has decided who may use it.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use cortexkit_role_routing_conformance::fixture;
use serde_json::{json, Value};
use striatum_core::RouteStateStore;
use subc_protocol::FrameType;

use super::conformance_tests::{reserved, Harness, Route};
use super::dispatch_tests::configured;
use crate::route_access::RULES;

const EMAIL: &str = "person@example.com";
const STRANGER: &str = "stranger-module";

/// What each caller gets: `None` when the operation serves it, else the code
/// of the refusal. A served request may still fail for its content.
struct Reviewed {
    operation: &'static str,
    params: fn() -> Value,
    /// An unrelated module, an agent's own connection, a flow, the person.
    answers: [Option<&'static str>; 4],
}

const CALLERS: [&str; 4] = ["unrelated module", "agent", "flow", "person"];
const FLOW: Option<&str> = Some("flow_scope_not_supported");
const CLOSED: Option<&str> = Some("not_permitted");
const NOT_A_RUNNER: Option<&str> = Some("account_not_authorized");
const UNKNOWN: Option<&str> = Some("unknown_decision");
const FOREIGN: Option<&str> = Some("consumer_not_owned");
const UNDECLARED: Option<&str> = Some("engine_not_declared_by_caller");

const fn reviewed(
    operation: &'static str,
    params: fn() -> Value,
    answers: [Option<&'static str>; 4],
) -> Reviewed {
    Reviewed {
        operation,
        params,
        answers,
    }
}

fn nothing() -> Value {
    json!({})
}
fn llm_job() -> Value {
    json!({"consumer":fixture::SUMMARY,"requirements":{"iq":50}})
}
fn panel_job() -> Value {
    json!({"consumer":fixture::SUMMARY,"class":"audit"})
}
fn voice_job() -> Value {
    json!({"consumer":fixture::SUMMARY,"kind":"transcribe","requirements":{},"privacy":"remote_allowed"})
}
fn consumer() -> Value {
    json!({"consumer":fixture::SUMMARY})
}
fn media_choices() -> Value {
    json!({"consumer":fixture::SUMMARY,"kind":"image"})
}
fn foreign_report() -> Value {
    json!({"decision_id":"somebody-elses","outcome":"completed"})
}
fn foreign_quote() -> Value {
    json!({"decisions":["somebody-elses"]})
}
fn foreign_decision() -> Value {
    json!({"decision_id":"somebody-elses"})
}
fn older_foreign_decision() -> Value {
    json!({"decisionID":"somebody-elses"})
}
fn engine_report() -> Value {
    json!({"decision_id":"somebody-elses","kind":"transcribe","outcome":"completed",
           "engine":{"provider":"media-vendor","model":"model"},"wall_ms":100,
           "first_output_ms":10,"input":{"duration_ms":10,"bytes":100,"chars":20}})
}
fn engine_evaluation() -> Value {
    json!({"kind":"transcribe","engine":{"provider":"media-vendor","model":"model"},
           "metric":"wer","score":0.1,"set":{"id":"set","items":20},"measured_at_ms":1})
}
fn admission() -> Value {
    json!({"provider":fixture::SUBSCRIPTION_PROVIDER,"model":"model-c",
           "conversation_key":"reviewed","admission_id":"reviewed"})
}
fn older_admission() -> Value {
    let mut params = admission();
    params["caller"] = json!({"runner":STRANGER});
    params
}
fn observation() -> Value {
    json!({"event_id":"reviewed","kind":"credential_refused","admission_id":"reviewed",
           "provider_code":"invalid_api_key"})
}
fn older_observation() -> Value {
    json!({"event_id":"reviewed-older","kind":"credential_refused","credential_id":"credential-1",
           "provider_code":"invalid_api_key","caller":{"runner":STRANGER}})
}
fn release() -> Value {
    json!({"admission_id":"reviewed"})
}
fn account() -> Value {
    json!({"provider":fixture::SUBSCRIPTION_PROVIDER,"account_id":"account-1"})
}
fn pair() -> Value {
    json!({"provider":fixture::SUBSCRIPTION_PROVIDER,"model":"model-c"})
}
fn head_runner() -> Value {
    json!({"runner_module":fixture::RUNNER_ONE})
}
fn credential() -> Value {
    json!({"credentialId":"credential-1"})
}
fn paused_route() -> Value {
    json!({"routeKey":format!("{}/model-c", fixture::SUBSCRIPTION_PROVIDER)})
}
fn outcome() -> Value {
    json!({"decisionID":"somebody-elses","outcome":"error"})
}
fn cooldown() -> Value {
    let route = format!("{}/model-c", fixture::SUBSCRIPTION_PROVIDER);
    json!({"routeKey":route,"capacityKey":route,"providerWide":true,"cooldownUntil":9.0e15})
}

const REVIEWED: &[Reviewed] = &[
    reviewed(
        "route.personal_model",
        nothing,
        [CLOSED, CLOSED, CLOSED, CLOSED],
    ),
    reviewed("role.describe", nothing, [None, None, FLOW, None]),
    reviewed("route.select", llm_job, [FOREIGN, FOREIGN, FLOW, FOREIGN]),
    reviewed(
        "route.select_panel",
        panel_job,
        [FOREIGN, FOREIGN, FLOW, FOREIGN],
    ),
    reviewed(
        "route.select_engine",
        voice_job,
        [FOREIGN, FOREIGN, FLOW, FOREIGN],
    ),
    reviewed(
        "route.consumer_models",
        consumer,
        [FOREIGN, FOREIGN, FLOW, FOREIGN],
    ),
    reviewed(
        "route.media_choices",
        media_choices,
        [FOREIGN, FOREIGN, FLOW, FOREIGN],
    ),
    reviewed(
        "route.pinnable_models",
        consumer,
        [FOREIGN, FOREIGN, FLOW, FOREIGN],
    ),
    reviewed(
        "route.report",
        foreign_report,
        [UNKNOWN, UNKNOWN, FLOW, UNKNOWN],
    ),
    reviewed(
        "route.budget_quote",
        foreign_quote,
        [UNKNOWN, UNKNOWN, FLOW, UNKNOWN],
    ),
    reviewed(
        "route.explain",
        foreign_decision,
        [UNKNOWN, UNKNOWN, FLOW, UNKNOWN],
    ),
    // The person may read every decision; this one doesn't exist.
    reviewed(
        "route.explain",
        older_foreign_decision,
        [UNKNOWN, UNKNOWN, FLOW, None],
    ),
    reviewed(
        "route.engine_report",
        engine_report,
        [UNDECLARED, UNDECLARED, FLOW, UNDECLARED],
    ),
    reviewed(
        "route.engine_eval",
        engine_evaluation,
        [UNDECLARED, UNDECLARED, FLOW, UNDECLARED],
    ),
    // An agent's own session may ask for the account of its own conversation.
    reviewed(
        "route.account_for",
        admission,
        [NOT_A_RUNNER, None, FLOW, NOT_A_RUNNER],
    ),
    reviewed(
        "route.account_for",
        older_admission,
        [NOT_A_RUNNER, NOT_A_RUNNER, FLOW, NOT_A_RUNNER],
    ),
    reviewed(
        "route.account_observe",
        observation,
        [NOT_A_RUNNER, None, FLOW, NOT_A_RUNNER],
    ),
    reviewed(
        "route.account_observe",
        older_observation,
        [NOT_A_RUNNER, NOT_A_RUNNER, FLOW, NOT_A_RUNNER],
    ),
    reviewed(
        "route.account_release",
        release,
        [NOT_A_RUNNER, NOT_A_RUNNER, FLOW, NOT_A_RUNNER],
    ),
    reviewed(
        "route.account_status",
        account,
        [None, NOT_A_RUNNER, FLOW, None],
    ),
    reviewed("route.head_choices", head_runner, [None, None, FLOW, None]),
    reviewed(
        "route.pool_block",
        pair,
        [NOT_A_RUNNER, NOT_A_RUNNER, FLOW, NOT_A_RUNNER],
    ),
    reviewed(
        "diagnostics.findings",
        nothing,
        [CLOSED, None, None, CLOSED],
    ),
    reviewed(
        "route.account_choices",
        nothing,
        [CLOSED, CLOSED, FLOW, None],
    ),
    reviewed(
        "route.ladder_choices",
        consumer,
        [CLOSED, CLOSED, FLOW, None],
    ),
    reviewed("route.settings_page", nothing, [CLOSED, CLOSED, FLOW, None]),
    reviewed(
        "route.settings_simulate",
        nothing,
        [CLOSED, CLOSED, FLOW, None],
    ),
    reviewed("route.what_if", consumer, [CLOSED, CLOSED, FLOW, None]),
    reviewed(
        "route.clear_credential_fences",
        credential,
        [CLOSED, CLOSED, FLOW, None],
    ),
    reviewed(
        "route.clear_cooldown",
        paused_route,
        [CLOSED, CLOSED, FLOW, None],
    ),
    reviewed(
        "route.catalog_targets",
        nothing,
        [CLOSED, CLOSED, FLOW, None],
    ),
    reviewed(
        "route.set_decision_outcome",
        outcome,
        [CLOSED, CLOSED, FLOW, CLOSED],
    ),
    reviewed(
        "route.record_usage",
        nothing,
        [CLOSED, CLOSED, FLOW, CLOSED],
    ),
    reviewed(
        "route.record_cooldown",
        cooldown,
        [CLOSED, CLOSED, FLOW, CLOSED],
    ),
];

/// A route under a scope of Agent Coordination: an agent's own connection, or
/// a flow's when `flow` is set.
async fn scoped(harness: &Arc<Harness>, principal: Value, flow: bool) -> Route {
    let channel = harness.reserve_channel();
    let mut scope = json!({"owner":reserved("prefrontal"),"ref":format!("scope-{channel}"),
        "scope_epoch":1,"kind":"head","owner_authorized":true});
    if flow {
        scope["attributes"] = json!({"flow_id":"example-flow"});
    }
    harness
        .bind_frame(
            json!({
                "op":"route.bind","route_channel":channel,"epoch":1,
                "target":{"kind":"management_surface","module_id":crate::DEFAULT_MODULE_ID},
                "identity":{"project_root":cortexkit_test_support::scratch_root(),
                            "harness":"route-access","session":format!("session-{channel}")},
                "principal":principal,"scope":scope,
            }),
            channel,
            1,
        )
        .await
}

async fn callers(harness: &Arc<Harness>) -> [Route; 4] {
    // Agent Coordination hosts agents, so its head sessions count as such.
    super::consumers::replace_catalog(&json!([
        {"module_id":"prefrontal","nonce_verified":true,"provides":["agent-host/v1"]}
    ]));
    [
        harness.bind(reserved(STRANGER), None).await,
        scoped(harness, json!({"kind":"direct"}), false).await,
        scoped(harness, reserved("broca"), true).await,
        harness.bind(json!({"kind":"direct"}), None).await,
    ]
}

/// Codes that say "not for this caller", as opposed to a fault in the request.
const REFUSALS: [&str; 6] = [
    "not_permitted",
    "account_not_authorized",
    "unknown_decision",
    "consumer_not_owned",
    "engine_not_declared_by_caller",
    "flow_scope_not_supported",
];

/// Everything stored except the call counts, which also count refused calls.
fn stored(harness: &Harness) -> impl PartialEq + std::fmt::Debug {
    let mut rows = super::what_if_tests::rows(harness);
    rows.retain(|table, _| !table.contains("routing_call_count"));
    rows
}

#[tokio::test]
async fn every_served_operation_answers_each_caller_as_reviewed() {
    let served: BTreeSet<String> = crate::served_operations()
        .into_iter()
        .map(|operation| operation.name)
        .collect();
    let reviewed: BTreeSet<String> = REVIEWED
        .iter()
        .map(|row| row.operation.to_owned())
        .collect();
    assert_eq!(served, reviewed, "review who may call a new operation here");
    let ruled: Vec<&str> = RULES.iter().map(|rule| rule.operation).collect();
    assert_eq!(
        ruled
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<BTreeSet<_>>(),
        served
    );
    assert_eq!(ruled.len(), served.len(), "one rule for each operation");

    let mut wrong = Vec::new();
    for row in REVIEWED {
        let (harness, _) = configured().await;
        let callers = callers(&harness).await;
        let mut before = stored(&harness);
        for (index, route) in callers.iter().enumerate() {
            let (ty, reply) = route.call(row.operation, &(row.params)()).await;
            let refused = (ty == FrameType::Error)
                .then(|| reply["code"].as_str().unwrap().to_owned())
                .filter(|code| REFUSALS.contains(&code.as_str()));
            if refused.as_deref() != row.answers[index] {
                wrong.push(format!(
                    "{} {} for {}: {refused:?} instead of {:?}: {reply}",
                    row.operation,
                    (row.params)(),
                    CALLERS[index],
                    row.answers[index]
                ));
            }
            let after = stored(&harness);
            if refused.is_some() {
                assert_eq!(
                    after, before,
                    "{} changed the store although it refused the {}",
                    row.operation, CALLERS[index]
                );
            }
            before = after;
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Before the operation went, `route.account_quota_status` showed every
/// account's address to any caller.
#[tokio::test]
async fn no_module_or_agent_reads_an_account_address() {
    let (harness, _) = configured().await;
    let quota = crate::ACCOUNT_QUOTA
        .get_or_init(|| Arc::new(Mutex::new(Default::default())))
        .clone();
    let body = serde_json::to_vec(&json!({"result":[{
        "provider":"claude","apiProvider":"anthropic","account":"account-one",
        "accountInfo":{"email":EMAIL},"source":"vault",
        "usage":{"primary":{"usedPercent":10.0,"windowMinutes":300}}
    }],"completeProviders":["claude"]}))
    .unwrap();
    crate::account_quota::apply_provider_reply(
        &mut quota.lock().unwrap(),
        "claude",
        &body,
        crate::now_ms() as i64,
    )
    .unwrap();
    let [stranger, agent, ..] = callers(&harness).await;
    let removed = [("route.account_quota_status", nothing as fn() -> Value)];
    for (operation, params) in REVIEWED
        .iter()
        .map(|row| (row.operation, row.params))
        .chain(removed)
    {
        for route in [&stranger, &agent] {
            let (_, reply) = route.call(operation, &params()).await;
            assert!(!reply.to_string().contains(EMAIL), "{operation}: {reply}");
        }
    }
    let (_, reply) = stranger
        .call("route.account_quota_status", &json!({}))
        .await;
    assert_eq!(reply["code"], "unknown_method");
}

/// Everybody may ask for the description, and an account id can be the email
/// address of the person who signed in.
#[tokio::test]
async fn role_describe_names_no_account_of_a_configured_order() {
    let (harness, _) = configured().await;
    harness.edit_config(|config| {
        config["providers"][fixture::SUBSCRIPTION_PROVIDER]["accounts"] =
            json!({"strategy":"ordered","order":[EMAIL, "account-1"]});
    });
    let [stranger, agent, _, person] = callers(&harness).await;
    for route in [&stranger, &agent, &person] {
        let (ty, reply) = route.call("role.describe", &json!({})).await;
        assert_eq!(ty, FrameType::Response, "{reply}");
        let policy = &reply["result"]["account_policies"][fixture::SUBSCRIPTION_PROVIDER];
        assert_eq!(policy["strategy"], "ordered");
        for name in [EMAIL, "account-1", "account_request_principals"] {
            assert!(!reply.to_string().contains(name), "{name}: {reply}");
        }
    }
}

#[tokio::test]
async fn account_status_serves_modules_and_the_person_but_no_agent() {
    let (harness, _, runner) = coordination().await;
    let [stranger, agent, _, person] = callers(&harness).await;
    let coordination = harness.bind(reserved("prefrontal"), None).await;
    let paired_device = harness.bind(reserved("callosum"), None).await;
    // Both ask on the route of the work they do, too.
    let runner_for_a_run = scoped(&harness, reserved(fixture::RUNNER_ONE), false).await;
    let coordination_for_a_task = scoped(&harness, reserved("prefrontal"), false).await;
    for (caller, route) in [
        ("runner", &runner),
        ("runner under a scope", &runner_for_a_run),
        ("Agent Coordination", &coordination),
        ("Agent Coordination under a scope", &coordination_for_a_task),
        ("another module", &stranger),
        ("person", &person),
        ("paired device", &paired_device),
    ] {
        let (ty, reply) = route.call("route.account_status", &account()).await;
        assert_eq!(ty, FrameType::Response, "{caller}: {reply}");
        assert_eq!(reply["result"]["account_id"], "account-1", "{caller}");
    }
    let relayed_agent = scoped(&harness, reserved("bridge-relay"), false).await;
    let unverified = harness.bind(json!({"kind":"unverified"}), None).await;
    for (caller, route) in [
        ("agent", &agent),
        ("agent through a module", &relayed_agent),
        ("unverified", &unverified),
    ] {
        let (ty, reply) = route.call("route.account_status", &account()).await;
        assert_eq!(ty, FrameType::Error, "{caller}: {reply}");
        assert_eq!(reply["code"], "account_not_authorized", "{caller}: {reply}");
    }
}

/// Agent Coordination with a consumer of its own, and a runner.
async fn coordination() -> (Arc<Harness>, Route, Route) {
    let (harness, _) = configured().await;
    harness.edit_config(|config| {
        config["consumers"][fixture::SUMMARY] = json!({"owner":"prefrontal"});
    });
    let coordination = harness.bind(reserved("prefrontal"), None).await;
    let runner = harness.bind(reserved(fixture::RUNNER_ONE), None).await;
    (harness, coordination, runner)
}

fn admit(id: &str) -> Value {
    json!({"provider":fixture::SUBSCRIPTION_PROVIDER,"model":"model-c",
           "conversation_key":id,"admission_id":id})
}

#[tokio::test]
async fn an_unrelated_module_cannot_block_the_persons_accounts() {
    let (harness, _, runner) = coordination().await;
    let stranger = harness.bind(reserved(STRANGER), None).await;
    for credential in ["credential-1", "credential-2"] {
        for (operation, params) in [
            (
                "route.account_observe",
                json!({"event_id":credential,"kind":"credential_refused","credential_id":credential,
                       "provider_code":"invalid_api_key","caller":{"runner":STRANGER}}),
            ),
            (
                "route.set_decision_outcome",
                json!({"decisionID":"no-such-decision","outcome":"error","providerOutcome":{
                    "accountRef":"account","credentialRefusal":{
                        "providerId":fixture::SUBSCRIPTION_PROVIDER,"credentialId":credential,
                        "code":"ENTITLEMENT_ERROR"}}}),
            ),
            ("route.record_cooldown", cooldown()),
        ] {
            let (ty, reply) = stranger.call(operation, &params).await;
            assert_eq!(ty, FrameType::Error, "{operation}: {reply}");
        }
    }
    assert!(harness
        .store()
        .credential_entitlement_fences()
        .unwrap()
        .is_empty());
    let (ty, admitted) = runner.call("route.account_for", &admit("after")).await;
    assert_eq!(ty, FrameType::Response, "{admitted}");
}

#[tokio::test]
async fn an_unrelated_module_gets_no_account_and_lifts_no_pause() {
    let (harness, coordination, _) = coordination().await;
    let stranger = harness.bind(reserved(STRANGER), None).await;
    let (ty, reply) = coordination
        .call("route.record_cooldown", &cooldown())
        .await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    let paused = || {
        harness
            .store()
            .build_snapshot(crate::now_ms() as f64)
            .unwrap()
            .route_state(striatum_core::RouteId::from_parts(
                fixture::SUBSCRIPTION_PROVIDER,
                "model-c",
                None,
            ))
            .and_then(|state| state.cooldown_until)
            .is_some()
    };
    assert!(paused());
    let (_, reply) = stranger.call("route.clear_cooldown", &paused_route()).await;
    assert_eq!(reply["code"], "not_permitted");
    assert!(paused(), "a refused request lifted the pause");

    let mut older = admit("taken");
    older["caller"] = json!({"runner":STRANGER});
    let (_, reply) = stranger.call("route.account_for", &older).await;
    assert_eq!(reply["code"], "account_not_authorized");
    assert!(!reply.to_string().contains("credential-"), "{reply}");
}

#[tokio::test]
async fn only_the_selecting_module_and_the_person_reach_a_decision_in_the_older_shape() {
    let (harness, coordination, _) = coordination().await;
    let (ty, selected) = coordination.call("route.select", &llm_job()).await;
    assert_eq!(ty, FrameType::Response, "{selected}");
    let decision = selected["result"]["decision_id"].clone();
    let stored = |harness: &Harness| {
        harness
            .store()
            .get_decision_by_id(decision.as_str().unwrap())
            .unwrap()
            .unwrap()
    };
    let [stranger, agent, _, person] = callers(&harness).await;
    let explain = json!({"decisionID":decision});
    let invented = json!({"decisionID":decision,"outcome":"error","lastError":"invented"});
    for route in [&stranger, &agent] {
        let (_, reply) = route.call("route.explain", &explain).await;
        assert_eq!(reply["code"], "unknown_decision", "{reply}");
        // The same words as for a decision that doesn't exist.
        let (_, missing) = route
            .call("route.explain", &json!({"decisionID":"no-such-decision"}))
            .await;
        assert_eq!(reply, missing);
        let (_, reply) = route.call("route.set_decision_outcome", &invented).await;
        assert_eq!(reply["code"], "not_permitted", "{reply}");
        assert_eq!(stored(&harness).outcome, None);
    }
    let (ty, reply) = person.call("route.explain", &explain).await;
    assert_eq!(ty, FrameType::Response, "{reply}");

    // The module selected without a project and asks on a route of one.
    let elsewhere = harness
        .bind(reserved("prefrontal"), Some("another-project"))
        .await;
    let (ty, reply) = elsewhere.call("route.explain", &explain).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    assert_eq!(reply["result"]["decisionID"], decision);
    let (_, reply) = elsewhere
        .call(
            "route.set_decision_outcome",
            &json!({"decisionID":"no-such-decision","outcome":"launch_failed"}),
        )
        .await;
    assert_eq!(reply["code"], "unknown_decision", "{reply}");
    // The run never began, so no admission belongs to the decision.
    let (ty, reply) = elsewhere
        .call(
            "route.set_decision_outcome",
            &json!({"decisionID":decision,"outcome":"launch_failed"}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    assert_eq!(stored(&harness).outcome.as_deref(), Some("launch_failed"));
}

#[tokio::test]
async fn an_agent_cannot_lift_a_block_that_the_person_can() {
    let (harness, _, _) = coordination().await;
    let block = || {
        crate::credential_fences::record(
            harness.store(),
            &harness.credentials(),
            &striatum_core::route_state_store::CredentialRefusal {
                provider_id: fixture::SUBSCRIPTION_PROVIDER.into(),
                credential_id: "credential-1".into(),
                code: "ENTITLEMENT_ERROR".into(),
            },
            crate::now_ms() as i64,
        )
        .unwrap();
    };
    let blocks = || {
        harness
            .store()
            .credential_entitlement_fences()
            .unwrap()
            .len()
    };
    let agent = scoped(&harness, json!({"kind":"direct"}), false).await;
    let shell = harness.bind(json!({"kind":"direct"}), None).await;
    let paired_device = harness.bind(reserved("callosum"), None).await;
    for person in [&shell, &paired_device] {
        block();
        for operation in ["route.clear_credential_fences", "route.what_if"] {
            let params = if operation == "route.what_if" {
                json!({"consumer":fixture::SUMMARY,"iqs":[50]})
            } else {
                credential()
            };
            let (_, reply) = agent.call(operation, &params).await;
            assert_eq!(reply["code"], "not_permitted", "{operation}: {reply}");
            assert_eq!(blocks(), 1);
            let (ty, reply) = person.call(operation, &params).await;
            assert_eq!(ty, FrameType::Response, "{operation}: {reply}");
            if operation == "route.clear_credential_fences" {
                assert_eq!(blocks(), 0);
                block();
            }
        }
        shell
            .call("route.clear_credential_fences", &credential())
            .await;
    }
}

/// A runner with no entry in the settings is known only from what it declares
/// to the daemon. Runners treat `account_not_authorized` as a lost sign-in and
/// stop working, so only a module that runs without the role may get it.
#[tokio::test]
async fn a_runner_is_asked_to_come_back_until_its_declaration_is_read() {
    const RUNNER: &str = "self-enrolled-runner";
    let (harness, _) = configured().await;
    let runner = harness.bind(reserved(RUNNER), None).await;
    let older = |mut params: Value| {
        params["caller"] = json!({"runner":RUNNER});
        params
    };
    let resume = json!({"mode":"continue","run_id":"run","admission_id":"reviewed",
        "conversation_key":"reviewed","previous_decision_id":"decision","selection_id":"selection"});
    let requests = [
        ("route.account_for", admission()),
        ("route.account_for", resume),
        ("route.account_observe", observation()),
        ("route.account_for", older(admission())),
        ("route.account_observe", older(older_observation())),
        ("route.account_release", release()),
    ];
    let mut cache = super::runners::DescribeCache::default();
    let mut read = |modules: Value| {
        cache.catalog(
            &modules,
            &harness.operator_config().v1_runners(),
            &mut harness.credentials().lock().unwrap(),
            crate::now_ms() as i64,
        );
    };
    let listed = |state: &str, slot: Value| {
        json!([{"module_id":RUNNER,"nonce_verified":true,"state":state,
            "role_declarations":{cortexkit_role_routing::ROLE_DECLARATIONS_KEY:slot}}])
    };

    let unread = [
        ("routing has read no list", None),
        ("the module was started later", Some(json!([]))),
        (
            "the module is starting",
            Some(json!([{"module_id":RUNNER,"state":"starting"}])),
        ),
        (
            "its declaration can't be read",
            Some(listed("running", json!({"runner":"unreadable"}))),
        ),
    ];
    for (case, modules) in unread {
        match modules {
            Some(modules) => read(modules),
            None => harness
                .credentials()
                .lock()
                .unwrap()
                .modules_without_runner
                .clear(),
        }
        for (operation, params) in &requests {
            let before = stored(&harness);
            let (ty, reply) = runner.call(operation, params).await;
            assert_eq!(
                ty,
                FrameType::Error,
                "{case}: {operation} {params}: {reply}"
            );
            assert_eq!(
                reply["code"], "account_selection_unavailable",
                "{case}: {operation} {params}: {reply}"
            );
            assert_eq!(reply["detail"]["cause"], "runner_declaration_not_read");
            assert_eq!(reply["detail"]["retry_after_ms"], 3_000);
            assert_eq!(stored(&harness), before, "{case}: {operation}");
        }
    }

    // It runs and declares another role only.
    read(listed("running", json!({})));
    for (operation, params) in &requests {
        let (_, reply) = runner.call(operation, params).await;
        assert_eq!(
            reply["code"], "account_not_authorized",
            "{operation} {params}: {reply}"
        );
    }

    read(listed(
        "running",
        json!({"runner":{"follows_account_choice":true,"tool_capabilities":[]}}),
    ));
    let (ty, reply) = runner.call("route.account_for", &admit("enrolled")).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    let (ty, reply) = runner
        .call("route.account_for", &older(admit("enrolled-older")))
        .await;
    assert_eq!(ty, FrameType::Response, "{reply}");

    // The runner restarts, so the list doesn't name it for a moment.
    read(json!([]));
    let (_, reply) = runner.call("route.account_for", &admit("restarting")).await;
    assert_eq!(reply["code"], "account_selection_unavailable", "{reply}");
    let (ty, reply) = runner
        .call("route.account_for", &older(admit("restarting-older")))
        .await;
    assert_eq!(ty, FrameType::Response, "{reply}");
}

/// The caller chooses the name it sends, so each new name must not add a row.
#[tokio::test]
async fn calls_to_operations_that_dont_exist_share_one_count() {
    let (harness, _) = configured().await;
    let stranger = harness.bind(reserved(STRANGER), None).await;
    let before = harness.store().routing_call_counts().unwrap().counts.len();
    let mut names: Vec<String> = (0..200).map(|n| format!("route.invented_{n}")).collect();
    names.push("x".repeat(20_000));
    for name in &names {
        let (_, reply) = stranger.call(name, &json!({})).await;
        assert_eq!(reply["code"], "unknown_method");
    }
    let counts = harness.store().routing_call_counts().unwrap().counts;
    assert_eq!(counts.len(), before + 1);
    let row = counts.iter().find(|row| row.method == "unserved").unwrap();
    assert_eq!(row.calls, names.len() as u64);
    assert_eq!(row.principal, "reserved:stranger-module");
}
