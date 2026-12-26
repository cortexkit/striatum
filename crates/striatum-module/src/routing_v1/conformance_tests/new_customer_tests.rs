//! What a new customer gets: no settings file and one login.
//!
//! The people who build routing have long settings files, which hide what the
//! built-in defaults do. Each customer here has at most one credential, and the
//! same jobs are asked for through the real handlers. The last three customers
//! have a second one, a pay-per-use key that they allowed. [`EXPECTED`] holds every
//! answer, so changing a default shows up as changed lines.
//!
//! Grades, prices, limits and login methods come from recorded catalog rows:
//! the Antigravity rows from the model catalog's served payloads, all others
//! from the routing baseline. No recording holds the catalog's marks that keep
//! a model from a kind of work, so [`large`] sets them by one rule: models that
//! cost at least 10 dollars per million output tokens take neither lookups nor
//! quick one-shot calls. The runner's declaration, capabilities and consumer
//! are recorded, too. Its list of served providers is extended by those it
//! didn't serve then and by one model that needs no login.

use cortexkit_claustrum_client::{
    ChargeBasis, ChargeBasisSource, ListedCredential, ScopedCredentialListing,
};

use super::*;
use crate::routing_v1::{consumers, runners::DescribeCache};
use crate::settings_page::test_support_tests::{view, MODULE};

pub(super) const NOW: u64 = 1_800_000_000_000;
pub(super) const RUNNER: &str = "broca";
pub(super) const WORKER: &str = "prefrontal.mason";
/// A plan whose fee includes the usage, so the catalog lists every model at
/// zero. The recorded catalog shows the Kimi plan like that.
const ZERO_PLAN: &str = "example-zero-plan";
/// A plan with one model that costs nothing beside the ones that use it up.
const MIXED_PLAN: &str = "example-mixed-plan";
const FREE_MODEL: &str = "k3-contributor";
const PANEL: &str = "prefrontal.athena";

pub(super) struct Customer {
    pub(super) name: &'static str,
    /// Provider, login method and the providers whose models the login serves.
    pub(super) login: Option<(&'static str, &'static str, &'static str)>,
    pub(super) basis: (ChargeBasis, ChargeBasisSource),
    /// Whether the catalog has a price page for the login.
    pub(super) priced: bool,
    /// Settings of a customer who allowed a pay-per-use OpenAI key and has it
    /// beside the login. Empty for a customer without a settings file.
    pub(super) allows_paid_key: &'static str,
}

const UNKNOWN: (ChargeBasis, ChargeBasisSource) =
    (ChargeBasis::Unknown, ChargeBasisSource::Unknown);

pub(super) const fn customer(
    name: &'static str,
    provider: &'static str,
    method: &'static str,
    serves: &'static str,
    basis: (ChargeBasis, ChargeBasisSource),
) -> Customer {
    Customer {
        name,
        login: Some((provider, method, serves)),
        basis,
        priced: true,
        allows_paid_key: "",
    }
}

pub(super) const PLAN_BY_METHOD: (ChargeBasis, ChargeBasisSource) =
    (ChargeBasis::SubscriptionIncluded, ChargeBasisSource::Method);
const PLAN_BY_PERSON: (ChargeBasis, ChargeBasisSource) = (
    ChargeBasis::SubscriptionIncluded,
    ChargeBasisSource::Override,
);
pub(super) const METERED: (ChargeBasis, ChargeBasisSource) =
    (ChargeBasis::MeteredApi, ChargeBasisSource::Method);

pub(super) const CUSTOMERS: [Customer; 14] = [
    customer("ChatGPT sign-in", "openai", "chatgpt", "openai", UNKNOWN),
    customer("Claude sign-in", "anthropic", "oauth", "anthropic", UNKNOWN),
    customer(
        "Google Antigravity sign-in",
        "google",
        "antigravity",
        "google",
        UNKNOWN,
    ),
    customer("xAI sign-in", "xai", "oauth", "xai", UNKNOWN),
    customer(
        "Kimi plan key",
        "kimi-code-plan-global",
        "apikey",
        "kimi-code-plan-global",
        PLAN_BY_METHOD,
    ),
    customer(
        "OpenCode Go key",
        "opencode-go",
        "apikey",
        "opencode-go",
        PLAN_BY_PERSON,
    ),
    customer(
        "Ollama Cloud key",
        "ollama-cloud",
        "apikey",
        "ollama-cloud",
        PLAN_BY_PERSON,
    ),
    Customer {
        priced: false,
        ..customer(
            "plan listed at zero",
            ZERO_PLAN,
            "apikey",
            ZERO_PLAN,
            PLAN_BY_METHOD,
        )
    },
    customer(
        "plan with a free model",
        MIXED_PLAN,
        "apikey",
        MIXED_PLAN,
        PLAN_BY_METHOD,
    ),
    customer(
        "OpenAI pay-per-use key",
        "openai",
        "apikey",
        "openai",
        METERED,
    ),
    Customer {
        name: "no credential",
        login: None,
        basis: UNKNOWN,
        priced: false,
        allows_paid_key: "",
    },
    Customer {
        allows_paid_key: r#"{"providers": {"openai": {"pin_only": false}}}"#,
        ..customer(
            "Kimi plan key and an allowed OpenAI key",
            "kimi-code-plan-global",
            "apikey",
            "kimi-code-plan-global",
            PLAN_BY_METHOD,
        )
    },
    Customer {
        allows_paid_key: r#"{"providers": {"openai": {"pin_only": false}}, "paid_keys": "by_price"}"#,
        ..customer(
            "the same, compared by price",
            "kimi-code-plan-global",
            "apikey",
            "kimi-code-plan-global",
            PLAN_BY_METHOD,
        )
    },
    Customer {
        allows_paid_key: r#"{"providers": {"openai": {"pin_only": false}}}"#,
        ..customer(
            "Google plan and an allowed OpenAI key",
            "google",
            "antigravity",
            "google",
            UNKNOWN,
        )
    },
];

/// The row, the module that asks, its consumer and the demand:
/// the reasoning (IQ) and collaboration (EQ) levels, 0 to 100.
const JOBS: [(&str, &str, &str, (u8, u8)); 9] = [
    ("worker, difficulty 10", "prefrontal", WORKER, (10, 20)),
    ("worker, difficulty 50", "prefrontal", WORKER, (50, 20)),
    ("worker, difficulty 70", "prefrontal", WORKER, (70, 20)),
    ("worker, difficulty 90", "prefrontal", WORKER, (90, 20)),
    ("lookup", "prefrontal", "prefrontal.sidekick", (30, 0)),
    (
        "chat summary",
        "magic-context",
        "magic-context.summary",
        (50, 0),
    ),
    (
        "night work",
        "magic-context",
        "magic-context.dream.curate",
        (50, 0),
    ),
    (
        "panel's writer",
        "prefrontal",
        "prefrontal.athena.synthesizer",
        (90, 0),
    ),
    ("one-shot call", RUNNER, "broca.complete", (60, 20)),
];

/// Every answer, one line per job. `why` is routing's own explanation of the
/// pick, or the refusal's code and reason.
const EXPECTED: &str = include_str!("new_customer_table.txt");

fn modules() -> Value {
    let runner: Value = serde_json::from_slice(include_bytes!(
        "../../../fixtures/broca-consumer-labels-1222/routing-slot.json"
    ))
    .unwrap();
    json!([
        {"module_id": RUNNER, "nonce_verified": true, "incarnation": "daemon-a", "spawn": 7,
            "role_declarations": {"routing/v1": runner}},
        {"module_id": "prefrontal", "nonce_verified": true, "role_declarations": {"routing/v1": {
            "consumers": [
                {"name": WORKER, "iq": 50, "eq": 20, "workload": "code"},
                {"name": "prefrontal.sidekick", "iq": 30, "workload": "lookup"},
                {"name": PANEL, "iq": 90, "workload": "reason"},
                {"name": "prefrontal.athena.synthesizer", "iq": 90, "workload": "synthesize"},
            ]}}},
        {"module_id": "magic-context", "nonce_verified": true, "role_declarations": {
            "routing/v1": {"consumers": [
                {"name": "magic-context.summary", "iq": 50},
                {"name": "magic-context.dream.curate", "iq": 50, "priority": "background"},
            ]}}},
    ])
}

fn wire(provider: &str) -> &'static str {
    match provider {
        "anthropic" => "anthropic.messages",
        "openai" | "xai" => "openai.responses",
        "google" => "google.code_assist",
        _ => "openai.chat_completions",
    }
}

/// See the module's documentation.
fn large(output_rate: f64) -> bool {
    output_rate >= 10.0
}

/// The catalog as the model catalog's module would deliver it.
fn catalog() -> Value {
    let mut models = serde_json::Map::new();
    let mut methods = Vec::new();
    let mut add = |key: String, mut row: Value, output: f64, auth: &Value| {
        if large(output) {
            for workload in ["lookup", "quick"] {
                row[format!("workload.{workload}.excluded")] = json!(true);
            }
        }
        methods.push(json!({"model": key, "auth_methods": auth}));
        models.insert(key, row);
    };
    let baseline: Value = serde_json::from_slice(include_bytes!(
        "../../../fixtures/routing-baseline-2026-10-24.json"
    ))
    .unwrap();
    for row in baseline["catalog"]["rows"].as_array().unwrap() {
        let provider = row["provider"].as_str().unwrap();
        if provider == "google" {
            continue;
        }
        let rate = |field: &str| {
            let units = (row[field].as_f64().unwrap() * 1e6).round() as u64;
            json!({"state": "priced", "currency": "USD", "units": units, "exponent": 6})
        };
        let mut facts = json!({
            "existence": "present", "model.type": "chat", "model.lineage": row["family"],
            "quality.elo": row["elo"], "quality.eq": row["eq"],
            "capability.tool_call": row["supports_tool_use"],
            "capability.structured_output": true,
            "limit.context": row["context_window"], "limit.output": row["max_output_tokens"],
            "wire.family": wire(provider), "wire.api": "https://llm.example.com/v1",
            "rate.input": rate("input_rate"), "rate.output": rate("output_rate"),
        });
        if row["reasoning_efforts"].is_array() {
            facts["capability.reasoning_options"] =
                json!([{"type": "effort", "values": row["reasoning_efforts"]}]);
        }
        add(
            format!("{provider}/{}", row["model"].as_str().unwrap()),
            facts,
            row["output_rate"].as_f64().unwrap(),
            &row["auth_methods"],
        );
    }
    let served: Value = serde_json::from_slice(include_bytes!(
        "../../../fixtures/served-payloads-62368b98.json"
    ))
    .unwrap();
    for case in [
        "catalog.get — a curated alias",
        "catalog.get — Claude Opus alias login methods",
        "catalog.get — Claude Sonnet alias tier wire ids",
    ] {
        let reply = &served[case]["response"];
        for (key, row) in reply["models"].as_object().unwrap() {
            let rate = &row["rate.output"];
            let output = rate["units"].as_f64().unwrap()
                / 10_f64.powi(rate["exponent"].as_i64().unwrap() as i32);
            add(key.clone(), row.clone(), output, &json!(["antigravity"]));
        }
    }
    // The two example plans take the grades and limits of the Kimi plan.
    let zero = json!({"state": "stated_zero"});
    for (provider, name, of, free) in [
        (ZERO_PLAN, "k3", "k3", true),
        (ZERO_PLAN, "k3.1-pro", "k3.1-pro", true),
        (MIXED_PLAN, "k3", "k3", false),
        (MIXED_PLAN, FREE_MODEL, "k3.1-pro", true),
    ] {
        let mut row = models[&format!("kimi-code-plan-global/{of}")].clone();
        if free {
            row["rate.input"] = zero.clone();
            row["rate.output"] = zero.clone();
        }
        let key = format!("{provider}/{name}");
        methods.push(json!({"model": key, "auth_methods": ["apikey"]}));
        models.insert(key, row);
    }
    json!({
        "catalog_version": 1, "resolved_at_ms": NOW, "models": models,
        "quality_scores": {"graded_by": "operator", "graded_at_ms": NOW},
        "login_methods": methods,
    })
}

/// The price page of one login. Sign-ins and plan keys use up a plan's quota.
fn plane(catalog: &Value, provider: &str, method: &str, basis: ChargeBasis) -> Value {
    let kind = if method != "apikey" || basis == ChargeBasis::SubscriptionIncluded {
        "quota_proxy"
    } else {
        "upstream"
    };
    let start = format!("{provider}/");
    let models: serde_json::Map<_, _> = catalog["models"]
        .as_object()
        .unwrap()
        .iter()
        .filter(|(key, _)| key.starts_with(&start))
        .map(|(key, row)| (key.clone(), row.clone()))
        .collect();
    json!({
        "plane": {"provider_id": provider, "auth_method": method, "kind": kind},
        "models": models,
    })
}

const PAID_KEY: ((&str, &str, &str), (ChargeBasis, ChargeBasisSource)) =
    (("openai", "apikey", "openai"), METERED);

fn computer(customer: &Customer) -> Arc<Harness> {
    computer_with(customer, |_| {})
}

/// `edit` changes the catalog before the computer reads it.
pub(super) fn computer_with(customer: &Customer, edit: impl FnOnce(&mut Value)) -> Arc<Harness> {
    let harness = Harness::without_settings("new-customer");
    assert!(!harness.config_path_for_test().exists());
    let mut settings = None;
    let mut logins: Vec<_> = customer
        .login
        .map(|login| (login, customer.basis))
        .into_iter()
        .collect();
    if !customer.allows_paid_key.is_empty() {
        harness.edit_config(|config| {
            *config = serde_json::from_str(customer.allows_paid_key).unwrap();
        });
        settings = Some(std::fs::read_to_string(harness.config_path_for_test()).unwrap());
        logins.push(PAID_KEY);
    }
    let credentials = logins
        .iter()
        .map(|&((provider, method, serves), basis)| ListedCredential {
            id: format!("{method}:{provider}"),
            credential_type: if method == "apikey" {
                "apikey"
            } else {
                "oauth"
            }
            .into(),
            auth_method: Some(method.into()),
            refresh_adapter: (method != "apikey").then(|| provider.into()),
            account_id: (method != "apikey").then(|| "00000000-0000-4000-8000-000000000001".into()),
            categories: vec!["llm-provider".into()],
            provider_ids: vec![provider.into()],
            serves: vec![serves.into()],
            state: "active".into(),
            charge_basis: basis.0,
            charge_basis_source: basis.1,
            ..Default::default()
        });
    let listing = ScopedCredentialListing {
        view: format!("example-vault-{}", customer.name),
        credentials: credentials.collect(),
        ..Default::default()
    };
    crate::account_quota::apply_roster_listing(
        &mut crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap(),
        &listing,
        NOW as i64,
    );
    let mut catalog = catalog();
    edit(&mut catalog);
    let snapshot =
        crate::fusiform_catalog::decode_catalog_get(catalog.to_string().as_bytes()).unwrap();
    let shared = harness.credentials();
    {
        let mut credentials = shared.lock().unwrap();
        credentials.apply_listing(&listing, NOW);
        enroll_runner(&mut credentials);
    }
    crate::fusiform_catalog::apply_mapped_catalog(harness.store(), &snapshot, Some(&shared), None)
        .unwrap();
    crate::account_quota::refresh_serving_methods(
        crate::ACCOUNT_QUOTA.get().unwrap(),
        harness.store(),
        &shared,
        &harness.config_path_for_test(),
    );
    let mut credentials = shared.lock().unwrap();
    for &((provider, method, _), basis) in logins.iter().filter(|_| customer.priced) {
        let plane = plane(&catalog, provider, method, basis.0);
        let billing = credentials
            .billing_catalog
            .clone()
            .with_test_plane(plane.to_string().as_bytes());
        credentials.publish_billing_catalog(billing);
    }
    credentials.stamp_trust(Some("example-catalog"));
    drop(credentials);
    let path = harness.config_path_for_test();
    crate::settings_page::hold(&path, MODULE, &view(1, settings.as_deref(), None));
    harness
}

/// Enroll the runner from what it declares and answers, as the daemon's module
/// list and `role.describe` deliver it.
fn enroll_runner(credentials: &mut BrocaCredentials) {
    let modules = modules();
    consumers::replace_catalog(&modules);
    let mut cache = DescribeCache::default();
    let connected = cache.catalog(&modules, &[], credentials, NOW as i64);
    assert!(connected.contains(RUNNER), "{connected:?}");
    let describe = serde_json::from_slice(include_bytes!(
        "../../../fixtures/broca-one-harness-1203/role-describe.json"
    ))
    .unwrap();
    let mut serves: Value = serde_json::from_slice(include_bytes!(
        "../../../fixtures/broca-one-harness-1203/role-describe-serves.json"
    ))
    .unwrap();
    for provider in [
        "xai",
        "kimi-code-plan-global",
        "ollama-cloud",
        "deepseek",
        ZERO_PLAN,
        MIXED_PLAN,
    ] {
        push_served(&mut serves, json!({"provider": provider, "models": "all"}));
    }
    let free = json!({"provider": "opencode", "models": ["big-pickle"], "login": "none"});
    push_served(&mut serves, free);
    assert!(!cache.reply(RUNNER, Some(&describe), credentials, NOW as i64));
    assert!(cache.reply(RUNNER, Some(&serves), credentials, NOW as i64));
}

fn push_served(reply: &mut Value, entry: Value) {
    reply["serves"]["harnesses"][RUNNER]
        .as_array_mut()
        .expect("the recorded reply lists what its harness serves")
        .push(entry);
}

fn route(route: &Value) -> String {
    let text = |field: &str| route[field].as_str().unwrap_or("?").to_owned();
    let variant = route["variant"]
        .as_str()
        .map(|variant| format!(":{variant}"))
        .unwrap_or_default();
    format!("{}/{}{variant}", text("provider"), text("model"))
}

fn refusal(reply: &Value) -> String {
    let detail = &reply["detail"];
    let mut told = reply["code"].as_str().unwrap().to_owned();
    if let Some(reason) = detail["reason"].as_str() {
        told.push_str(&format!(" ({reason})"));
    }
    if let Some(plans) = detail["paid_choice"]["plans"].as_array() {
        let plans: Vec<_> = plans.iter().filter_map(Value::as_str).collect();
        told.push_str(&format!(
            "; asks about the paid key of {}",
            plans.join(", ")
        ));
    }
    format!("refused: {told}")
}

async fn answers(harness: &Arc<Harness>) -> Vec<(String, String)> {
    let mut answers = Vec::new();
    for (name, module, consumer, (iq, eq)) in JOBS {
        let caller = harness.bind(reserved(module), None).await;
        let (frame, reply) = caller
            .call(
                "route.select",
                &json!({"consumer": consumer, "requirements": {"iq": iq, "eq": eq}}),
            )
            .await;
        let answer = if frame == FrameType::Error {
            refusal(&reply)
        } else {
            let explanation = reply["result"]["explanation"].as_str().unwrap();
            let why = explanation
                .split_once(", chosen by ")
                .map_or(explanation, |(_, why)| why);
            format!("{} | {why}", route(&reply["result"]["route"]))
        };
        answers.push((name.to_owned(), answer));
    }
    let caller = harness.bind(reserved("prefrontal"), None).await;
    let (frame, reply) = caller
        .call(
            "route.select_panel",
            &json!({"class": "audit", "consumer": PANEL, "seed": "fixed"}),
        )
        .await;
    let answer = if frame == FrameType::Error {
        refusal(&reply)
    } else {
        let result = &reply["result"];
        let seats: Vec<_> = result["seats"]
            .as_array()
            .unwrap()
            .iter()
            .map(|seat| route(&seat["answer"]["route"]))
            .collect();
        let missing = result["shortfall"]["code"]
            .as_str()
            .map(|code| format!(" | {code}"))
            .unwrap_or_default();
        format!("{} seats: {}{missing}", seats.len(), seats.join(", "))
    };
    answers.push(("audit panel".into(), answer));
    answers
}

#[tokio::test]
async fn every_new_customer_gets_the_answers_of_the_table() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut table = String::new();
    for customer in &CUSTOMERS {
        let harness = computer(customer);
        table.push_str(&format!("{}\n", customer.name));
        for (job, answer) in answers(&harness).await {
            table.push_str(&format!("  {job:<22} {answer}\n"));
        }
        assert_eq!(
            harness.config_path_for_test().exists(),
            !customer.allows_paid_key.is_empty()
        );
    }
    if table != EXPECTED {
        println!("{table}");
    }
    assert!(
        table == EXPECTED,
        "a new customer gets other answers; the new table is printed above"
    );
}

/// The settings page and its simulation describe the same customer as
/// selection serves.
#[tokio::test]
async fn the_page_tells_a_new_customer_what_selection_does() {
    let _clock = crate::InjectedClock::set(NOW);
    for customer in &CUSTOMERS {
        let harness = computer(customer);
        let person = harness.bind(json!({"kind": "direct"}), None).await;
        let (frame, reply) = person.call("route.settings_page", &json!({})).await;
        assert_eq!(frame, FrameType::Response, "{}: {reply}", customer.name);
        let page = &reply["result"];
        let paid = customer.basis.0 == ChargeBasis::MeteredApi;
        if let Some((provider, _, _)) = customer.login {
            let plan = page["plans"]
                .as_array()
                .unwrap()
                .iter()
                .find(|plan| plan["id"] == provider)
                .unwrap_or_else(|| panic!("{}: {}", customer.name, page["plans"]));
            let billing = if paid {
                "pay_per_token"
            } else {
                "subscription"
            };
            assert_eq!(plan["billing"], billing, "{}", customer.name);
            assert_eq!(
                plan["paid_automatic"].is_object(),
                paid,
                "{}",
                customer.name
            );
        }
        assert_eq!(page["paid_choice"].is_object(), paid, "{}", customer.name);
        if customer.name == "plan with a free model" {
            let free = format!("{MIXED_PLAN}/{FREE_MODEL}");
            let models = page["models"].as_array().unwrap();
            let row = models.iter().find(|row| row["id"] == free).unwrap();
            let cell = &row["tasks"][WORKER];
            assert_eq!(cell["state"], "named", "{cell}");
            assert_eq!(cell["source"], json!({"from": "built_in"}), "{cell}");
        }

        for (job, module, consumer, (iq, eq)) in JOBS {
            let (frame, simulated) = person
                .call(
                    "route.settings_simulate",
                    &json!({"base": page["base"], "edits": [], "task": consumer, "iq": iq, "eq": eq}),
                )
                .await;
            let case = format!("{}, {job}", customer.name);
            assert_eq!(frame, FrameType::Response, "{case}: {simulated}");
            let caller = harness.bind(reserved(module), None).await;
            let request = json!({"consumer": consumer, "requirements": {"iq": iq, "eq": eq}});
            let (frame, selected) = caller.call("route.select", &request).await;
            let picked = &simulated["result"]["pick"];
            if frame == FrameType::Error {
                assert!(picked.is_null(), "{case}: {simulated} / {selected}");
                continue;
            }
            let route = &selected["result"]["route"];
            let model = format!(
                "{}/{}",
                route["provider"].as_str().unwrap(),
                route["model"].as_str().unwrap()
            );
            assert_eq!(picked["model"], model, "{case}");
            if model.starts_with(customer.login.map_or("-", |(provider, _, _)| provider)) {
                assert_eq!(
                    picked["billing"] == "pay_per_token",
                    paid,
                    "{case}: {picked}"
                );
            }
        }
    }
}

/// Broca sends a dollar cap with every one-shot call, and refuses to send
/// without a price. No plan here has a measured value, so the price is the one
/// that the catalog states for the model. The cap changes no pick, and never
/// moves the call from the plan to a paid key.
#[tokio::test]
async fn a_dollar_cap_changes_no_pick_and_states_the_catalogs_price() {
    let _clock = crate::InjectedClock::set(NOW);
    let catalog = catalog();
    for customer in &CUSTOMERS {
        let harness = computer(customer);
        let caller = harness.bind(reserved(RUNNER), None).await;
        let mut request = json!({"consumer": "broca.complete", "runners": [RUNNER], "requirements":
            {"iq": 60, "eq": 20, "max_output_tokens": 500, "input_tokens": 535}});
        let (frame, free) = caller.call("route.select", &request).await;
        request["requirements"]["max_cost_usd"] = json!(0.5);
        let (capped_frame, capped) = caller.call("route.select", &request).await;
        assert_eq!(frame, capped_frame, "{}: {capped}", customer.name);
        if frame == FrameType::Error {
            assert_eq!(refusal(&free), refusal(&capped), "{}", customer.name);
            continue;
        }
        let picked = &capped["result"]["route"];
        assert_eq!(&free["result"]["route"], picked, "{}", customer.name);
        let model = format!(
            "{}/{}",
            picked["provider"].as_str().unwrap(),
            picked["model"].as_str().unwrap()
        );
        let stated = |key: &str| {
            let rate = &catalog["models"][&model][key];
            if rate["state"] == "stated_zero" {
                return 0.0;
            }
            rate["units"].as_f64().unwrap() / 10_f64.powi(rate["exponent"].as_i64().unwrap() as i32)
        };
        let price = &capped["result"]["price"];
        assert_eq!(price["basis"], "metered", "{}: {capped}", customer.name);
        assert!(price.get("multiplier").is_none(), "{price}");
        for (role, key) in [("input", "rate.input"), ("output", "rate.output")] {
            assert_eq!(
                price["rates_per_mtok"][role].as_f64(),
                Some(stated(key)),
                "{}, {model}: {price}",
                customer.name
            );
        }
    }
}

/// Every customer here has a model that costs nothing, which only a request that
/// names it may use. The refusal must still say that the cap excluded the paid
/// models, not that no model is available.
#[tokio::test]
async fn a_cap_below_every_paid_model_is_named() {
    let _clock = crate::InjectedClock::set(NOW);
    for customer in &CUSTOMERS {
        let harness = computer(customer);
        let caller = harness.bind(reserved(RUNNER), None).await;
        let request = json!({"consumer": "broca.complete", "runners": [RUNNER], "requirements":
            {"iq": 60, "eq": 20, "input_tokens": 535, "max_cost_usd": 0.000_000_1}});
        let (frame, reply) = caller.call("route.select", &request).await;
        if customer.name == "plan listed at zero" {
            assert_eq!(frame, FrameType::Response, "{reply}");
            continue;
        }
        assert_eq!(frame, FrameType::Error, "{}: {reply}", customer.name);
        let named = reply["message"].as_str().unwrap().contains("max_cost_usd");
        assert_eq!(
            named,
            customer.login.is_some(),
            "{}: {reply}",
            customer.name
        );
        if named {
            assert_eq!(
                refusal(&reply),
                "refused: no_route (all_inadequate)",
                "{reply}"
            );
        }
    }
}
