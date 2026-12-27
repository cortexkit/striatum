//! The question about a paid key on the page, and the refused jobs that point
//! to it, through the real frame handlers.

use super::super::super::conformance_tests::{install_catalog, reserved};
use super::draft_effects_tests::{click, MASON, NOW, SOL};
use super::*;

pub(super) const NOVA: &str = "example-ai";
pub(super) const ATLAS: &str = "example-lab";
const LOOKUP: &str = "prefrontal.sidekick";

/// A key or sign-in with the models it serves.
pub(super) struct Login {
    pub provider: &'static str,
    pub method: &'static str,
    pub models: &'static [&'static str],
}

pub(super) const PAID_ONE: Login = Login {
    provider: NOVA,
    method: "apikey",
    models: &["nova", "nova-mini"],
};
pub(super) const PAID_TWO: Login = Login {
    provider: ATLAS,
    method: "apikey",
    models: &["atlas"],
};
const SUBSCRIPTION: Login = Login {
    provider: "openai",
    method: "oauth",
    models: &["gpt-6.2-sol"],
};

/// The tasks that Agent Coordination registers, with invented texts.
pub(super) fn declare_tasks() {
    declare(&[(
        "prefrontal",
        json!([
            {"name": MASON, "iq": 30, "eq": 20, "title": "Delegated work", "description": "Work handed off by a Fonso"},
            {"name": LOOKUP, "iq": 20, "title": "Lookups", "description": "Short questions about the code"},
        ]),
    )]);
}

/// A computer with only these logins and no settings about them. `free` are
/// models the runner serves without a login. Returns the person's route and
/// that of the module that asks for picks.
pub(super) async fn computer(
    logins: &[Login],
    free: &[(&str, &str)],
) -> (Arc<Harness>, Route, Route) {
    let harness = Harness::new("settings-paid-choice");
    let mut catalog = fixture::catalog();
    let (model, account) = (catalog.models[0].clone(), catalog.accounts[0].clone());
    let keyed = logins.iter().flat_map(|login| {
        let paid = login.method != "oauth";
        login
            .models
            .iter()
            .map(move |name| (login.provider, *name, paid))
    });
    catalog.models = keyed
        .chain(free.iter().map(|(provider, name)| (*provider, *name, true)))
        .enumerate()
        .map(|(rank, (provider, name, paid))| {
            let mut row = model.clone();
            row.provider = provider.into();
            row.model = name.into();
            row.iq = 100 - 20 * u8::try_from(rank).unwrap();
            row.priced_per_token = paid;
            row
        })
        .collect();
    catalog.accounts = logins
        .iter()
        .map(|login| {
            let mut row = account.clone();
            row.provider = login.provider.into();
            row.serves = vec![login.provider.into()];
            row.account_id = format!("account-{}", login.provider);
            row.credential_id = format!("key-{}", login.provider);
            row.method = login.method.into();
            row
        })
        .collect();
    // One runner can't serve a provider both with and without a login, so the
    // free models have a runner of their own.
    catalog
        .runners
        .truncate(if free.is_empty() { 1 } else { 2 });
    let keys: Vec<String> = catalog.models.iter().map(|row| row.route_key()).collect();
    let (keyed, keyless) = keys.split_at(keys.len() - free.len());
    for (runner, keys) in catalog.runners.iter_mut().zip([keyed, keyless]) {
        runner.route_keys = keys.to_vec();
    }
    install_catalog(&harness, &catalog);
    if !free.is_empty() {
        let entries: Vec<Value> = free
            .iter()
            .map(
                |(provider, name)| json!({"provider": provider, "models": [name], "login": "none"}),
            )
            .collect();
        harness.publish_runner_serves(
            fixture::RUNNER_TWO,
            &json!({"generation": "free", "entries": entries}),
        );
    }
    {
        let credentials = harness.credentials();
        let mut credentials = credentials.lock().unwrap();
        let mut rows = credentials.listed_credentials().to_vec();
        // The harness lists a key for every model; these need none.
        rows.retain(|row| logins.iter().any(|login| row.id.ends_with(login.provider)));
        for row in &mut rows {
            row.org_name = Some("Personal".into());
        }
        credentials.apply_listing(
            &cortexkit_claustrum_client::ScopedCredentialListing {
                view: "example-vault".into(),
                credentials: rows,
                ..Default::default()
            },
            NOW,
        );
        let models: serde_json::Map<_, _> = catalog
            .models
            .iter()
            .map(|row| {
                let facts = json!({
                    "existence": "present", "model.name": format!("Example {}", row.model),
                    "capability.tool_call": true, "limit.context": 200_000, "limit.output": 32_000
                });
                (row.route_key(), facts)
            })
            .collect();
        let snapshot = json!({"catalog_version": 7, "resolved_at_ms": NOW, "models": models});
        credentials.catalog_snapshot = Some(
            crate::fusiform_catalog::decode_catalog_get(serde_json::to_vec(&snapshot).unwrap())
                .unwrap(),
        );
        credentials.stamp_trust(Some("example-paid-catalog"));
    }
    declare_tasks();
    settings(&harness, |config| {
        config["consumers"] = json!({});
        config["providers"] = json!({});
    });
    let person = direct(&harness).await;
    let module = harness.bind(reserved("prefrontal"), None).await;
    (harness, person, module)
}

fn question(plans: &[&str], jobs_refused: bool) -> Value {
    let plans: Vec<Value> = plans
        .iter()
        .map(|plan| json!({"id": plan, "locked": null}))
        .collect();
    json!({"plans": plans, "jobs_refused": jobs_refused})
}

pub(super) fn answer(plan: &str, on: bool) -> Value {
    json!({"kind": "paid_choice", "plan": plan, "on": on})
}

pub(super) fn job(task: &str) -> Value {
    json!({"consumer": task, "requirements": {"iq": 40, "eq": 20}})
}

/// Save a draft the way the settings file would hold it.
pub(super) fn save(harness: &Harness, page: &Value) {
    settings(harness, |config| {
        let mut text = config.to_string();
        for edit in serde_json::from_value::<Vec<Edit>>(page["edits"].clone()).unwrap() {
            let keys: Vec<String> = edit.path[1..]
                .split('/')
                .map(|part| part.replace("~1", "/").replace("~0", "~"))
                .collect();
            let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
            match edit.set {
                Some(value) => subc_jsonc::set_member(&mut text, &keys, &value).unwrap(),
                None => assert!(subc_jsonc::remove_member(&mut text, &keys).unwrap()),
            }
        }
        *config = serde_json::from_str(&text).unwrap();
    });
}

async fn picked(module: &Route, params: Value) -> Value {
    let (frame, reply) = module.call("route.select", &params).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    reply["result"]["route"].clone()
}

async fn refused(module: &Route, params: Value) -> Value {
    let (frame, reply) = module.call("route.select", &params).await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "no_route", "{reply}");
    reply
}

/// A company's gateway is paid per use like an API key, so a person whose only
/// login it is gets the same question and the same sentence.
#[tokio::test]
async fn a_company_gateway_key_waits_for_the_same_answer() {
    let _clock = crate::InjectedClock::set(NOW);
    let gateway = Login {
        provider: "example-gw-acme",
        method: "gateway",
        models: &["nova"],
    };
    let (_harness, person, module) = computer(&[gateway], &[]).await;
    let page = call(&person, json!({})).await;
    assert_eq!(page["paid_choice"], question(&["example-gw-acme"], true));
    let reply = refused(&module, job(MASON)).await;
    assert_eq!(
        reply["detail"]["paid_choice"],
        json!({"plans": ["example-gw-acme"]}),
        "{reply}"
    );
}

#[tokio::test]
async fn one_answer_opens_the_jobs_and_the_other_closes_the_question() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, person, module) = computer(&[PAID_ONE], &[]).await;
    let page = call(&person, json!({})).await;
    assert_eq!(page["paid_choice"], question(&[NOVA], true));
    let reply = refused(&module, job(MASON)).await;
    assert_eq!(reply["detail"]["paid_choice"], json!({"plans": [NOVA]}));
    let reply = crate::causes::common::tests::paired(
        "paid_only",
        reply,
        json!([
            {"code":"paid_use_not_allowed","group":"permission","values":{"provider":{"id":NOVA}}}
        ]),
        false,
    );
    let message = reply["message"].as_str().unwrap();
    assert!(
        message.starts_with("no route meets the request: ")
            && message.ends_with(
                ". The pay-per-use key for \"example-ai\" could take this job, but it is used only \
                 when a model is named; this can be allowed in the AI Model Routing settings."
            ),
        "{message}"
    );

    let no = call(&person, click(&page, answer(NOVA, false))).await;
    assert!(no.get("paid_choice").is_none(), "{no}");
    assert_eq!(
        no["edits"],
        json!([set_edit(
            &format!("/providers/{NOVA}/automatic_for"),
            json!([])
        )])
    );
    for member in ["tasks", "panels", "rules", "other"] {
        assert_eq!(no["changes"][member], json!([]), "{member}");
    }
    let yes = call(&person, click(&no, answer(NOVA, true))).await;
    assert!(yes.get("paid_choice").is_none(), "{yes}");
    let undone = call(&person, json!({"base": page["base"], "edits": []})).await;
    assert_eq!(undone["paid_choice"], page["paid_choice"]);

    save(&harness, &no);
    let declined = refused(&module, job(MASON)).await;
    let declined = crate::causes::common::tests::paired(
        "paid_declined",
        declined,
        json!([
            {"code":"no_suitable_model","group":"other"}
        ]),
        false,
    );
    assert!(
        declined["detail"].get("paid_choice").is_none(),
        "{declined}"
    );
    assert!(message.starts_with(declined["message"].as_str().unwrap()));
    let mut without = reply["detail"].clone();
    without.as_object_mut().unwrap().remove("paid_choice");
    assert_eq!(declined["detail"], without, "the other members stay");

    let page = call(&person, json!({})).await;
    assert!(page.get("paid_choice").is_none());
    let yes = call(&person, click(&page, answer(NOVA, true))).await;
    save(&harness, &yes);
    for task in [MASON, LOOKUP] {
        assert_eq!(picked(&module, job(task)).await["provider"], NOVA, "{task}");
    }
}

#[tokio::test]
async fn paid_alone_does_not_explain_a_missing_requirement() {
    let _clock = crate::InjectedClock::set(NOW);
    let (_, _, module) = computer(&[PAID_ONE], &[]).await;
    for (field, value) in [
        ("context_window", json!(900_000)),
        ("tool_capabilities", json!(["test:absent/v1"])),
    ] {
        let mut request = job(MASON);
        request["requirements"][field] = value;
        let reply = refused(&module, request).await;
        assert!(
            reply["detail"].get("paid_choice").is_none(),
            "{field}: {reply}"
        );
        assert_ne!(
            reply["detail"]["causes"][0]["code"], "paid_use_not_allowed",
            "{field}: {reply}"
        );
    }
}

#[tokio::test]
async fn unsuitable_paid_alternative_does_not_change_the_proved_remedy() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _, module) = computer(&[PAID_ONE, PAID_TWO], &[]).await;
    harness
        .store()
        .with_writer_for_test(|conn| {
            conn.execute(
                "UPDATE model_facts SET context_window = 1000 WHERE provider_id = ?1",
                [ATLAS],
            )
        })
        .unwrap();
    {
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        let mut models = serde_json::Map::new();
        for login in [PAID_ONE, PAID_TWO] {
            for name in login.models {
                models.insert(
                    format!("{}/{name}", login.provider),
                    json!({
                        "existence":"present", "capability.tool_call":true,
                        "limit.context":if login.provider == NOVA { 200_000 } else { 1_000 },
                        "limit.output":1_000,
                    }),
                );
            }
        }
        let catalog = json!({"catalog_version":8,"resolved_at_ms":NOW,"models":models});
        credentials.catalog_snapshot = Some(
            crate::fusiform_catalog::decode_catalog_get(serde_json::to_vec(&catalog).unwrap())
                .unwrap(),
        );
        credentials.stamp_trust(Some("example-context-catalog"));
    }
    let mut request = job(MASON);
    request["requirements"]["context_window"] = json!(2_000);
    let reply = refused(&module, request).await;
    let old = crate::causes::common::tests::paired(
        "paid_with_unsuitable_alternative",
        reply,
        json!([
            {"code":"paid_use_not_allowed","group":"permission","values":{"provider":{"id":NOVA}}}
        ]),
        false,
    );
    assert_eq!(old["detail"]["paid_choice"], json!({"plans":[NOVA]}));
}

#[tokio::test]
async fn a_subscription_with_used_up_quota_opens_no_question() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, person, module) = computer(&[SUBSCRIPTION, PAID_ONE], &[]).await;
    assert_eq!(picked(&module, job(MASON)).await["provider"], "openai");
    exhaust(&harness, "openai", NOW as i64);
    let page = call(&person, json!({})).await;
    assert_eq!(
        find(&page["plans"], "openai")["accounts"][0]["state"],
        "out_of_quota"
    );
    assert!(page.get("paid_choice").is_none(), "{page}");
    let reply = refused(&module, job(MASON)).await;
    assert!(reply["detail"].get("paid_choice").is_none(), "{reply}");

    // Switched off, it does no job. The question and the refusal agree.
    settings(&harness, |config| {
        config["providers"]["openai"]["pin_only"] = json!(true);
    });
    let page = call(&person, json!({})).await;
    assert_eq!(page["paid_choice"], question(&[NOVA], true));
    let reply = refused(&module, job(MASON)).await;
    assert_eq!(reply["detail"]["paid_choice"], json!({"plans": [NOVA]}));

    // Kept from one task only, it still does the others.
    settings(&harness, |config| {
        config["providers"]["openai"] = json!({"not_for": [MASON]});
    });
    let page = call(&person, json!({})).await;
    assert!(page.get("paid_choice").is_none(), "{page}");
    let reply = refused(&module, job(MASON)).await;
    assert_eq!(reply["detail"]["paid_choice"], json!({"plans": [NOVA]}));
    let reply = refused(&module, job(LOOKUP)).await;
    assert!(reply["detail"].get("paid_choice").is_none(), "{reply}");
}

#[tokio::test]
async fn a_second_key_is_asked_about_but_refuses_no_job() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, person, module) = computer(&[PAID_ONE, PAID_TWO], &[]).await;
    let page = call(&person, json!({})).await;
    assert_eq!(page["paid_choice"], question(&[NOVA, ATLAS], true));
    let reply = refused(&module, job(MASON)).await;
    assert_eq!(
        reply["detail"]["paid_choice"],
        json!({"plans": [NOVA, ATLAS]})
    );
    let message = reply["message"].as_str().unwrap();
    assert!(
        message.contains("keys for \"example-ai\", \"example-lab\""),
        "{message}"
    );
    let yes = call(&person, click(&page, answer(NOVA, true))).await;
    assert_eq!(yes["paid_choice"], question(&[ATLAS], false));
    let no = call(&person, click(&page, answer(NOVA, false))).await;
    assert_eq!(no["paid_choice"], question(&[ATLAS], true));
    save(&harness, &no);
    let reply = refused(&module, job(MASON)).await;
    assert_eq!(reply["detail"]["paid_choice"], json!({"plans": [ATLAS]}));
}

/// A provider can serve models without any login next to those of its paid key.
#[tokio::test]
async fn no_to_a_paid_key_keeps_the_free_models_of_its_provider() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, person, module) = computer(&[PAID_ONE], &[(NOVA, "nova-free")]).await;
    let free = format!("{NOVA}/nova-free");
    // Without a word from a person, a free model does no job by itself. It is no
    // paid model either, so it isn't part of the question.
    let page = call(&person, json!({})).await;
    assert_eq!(page["paid_choice"], question(&[NOVA], true));
    let shown = cell(&page, &free, MASON);
    assert_eq!(shown["state"], "named");
    assert_eq!(shown["source"], json!({"from": "built_in"}));
    let reply = refused(&module, job(MASON)).await;
    assert_eq!(reply["detail"]["paid_choice"], json!({"plans": [NOVA]}));
    let allow = json!({"kind": "rule", "task": MASON, "target": free, "state": "automatic"});
    let allowed = call(&person, click(&page, allow)).await;
    assert_eq!(cell(&allowed, &free, MASON)["state"], "automatic");

    settings(&harness, |config| {
        config["models"] = json!({&free: {"pin_only": false}});
    });
    let page = call(&person, json!({})).await;
    assert_eq!(find(&page["plans"], NOVA)["billing"], "pay_per_token");
    assert_eq!(page["paid_choice"], question(&[NOVA], false));
    assert_eq!(cell(&page, &free, MASON)["state"], "automatic");
    assert_eq!(picked(&module, job(MASON)).await["model"], "nova-free");

    let no = call(&person, click(&page, answer(NOVA, false))).await;
    assert!(no.get("paid_choice").is_none(), "{no}");
    assert_eq!(cell(&no, &free, MASON)["state"], "automatic");
    assert_eq!(cell(&no, &format!("{NOVA}/nova"), MASON)["state"], "named");
    assert_eq!(no["tasks"], page["tasks"], "no pick changes");
    save(&harness, &no);
    assert_eq!(picked(&module, job(MASON)).await["model"], "nova-free");
}

#[tokio::test]
async fn keys_without_a_model_for_tasks_and_an_unread_catalog_open_no_question() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, person, module) = computer(&[PAID_TWO], &[]).await;
    let credentials = harness.credentials();
    let opened = call(&person, json!({})).await;
    assert_eq!(opened["paid_choice"], question(&[ATLAS], true));
    let snapshot = credentials.lock().unwrap().catalog_snapshot.take();
    let page = call(&person, json!({})).await;
    assert_eq!(page["catalog"]["state"], "not_loaded");
    assert!(page.get("paid_choice").is_none());
    credentials.lock().unwrap().catalog_snapshot = snapshot;

    for (reason, model_type, named_only) in [
        ("speech", Some("speech"), false),
        ("named only", None, true),
    ] {
        // Writing the facts of a known model keeps its old marks, so change
        // them where they are stored.
        harness
            .store()
            .with_writer_for_test(|conn| {
                conn.execute(
                    "UPDATE model_facts SET model_type = ?1, named_only = ?2 WHERE provider_id = ?3",
                    rusqlite::params![model_type, named_only, ATLAS],
                )
            })
            .unwrap();
        let page = call(&person, json!({})).await;
        assert!(page.get("paid_choice").is_none(), "{reason}: {page}");
        let reply = refused(&module, job(MASON)).await;
        assert!(
            reply["detail"].get("paid_choice").is_none(),
            "{reason}: {reply}"
        );
    }
    credentials.lock().unwrap().catalog_trust.restore(true);
    let page = call(&person, json!({})).await;
    assert_eq!(page["catalog"]["state"], "withdrawn");
    assert!(page.get("paid_choice").is_none());
}

#[tokio::test]
async fn a_refusal_names_a_key_only_when_it_could_take_this_job() {
    let _clock = crate::InjectedClock::set(NOW);
    let (harness, _, module) = computer(&[PAID_ONE, PAID_TWO], &[]).await;
    let plans = |reply: Value| reply["detail"]["paid_choice"]["plans"].clone();
    let with = |member: &str, value: Value| {
        let mut params = job(MASON);
        params[member] = value;
        params
    };
    let without_nova = with("exclude_providers", json!([NOVA]));
    assert_eq!(plans(refused(&module, without_nova).await), json!([ATLAS]));
    let without_both = with("exclude_providers", json!([NOVA, ATLAS]));
    assert_eq!(plans(refused(&module, without_both).await), json!(null));
    let mut large = job(MASON);
    large["requirements"]["context_window"] = json!(900_000);
    let (frame, reply) = module.call("route.select", &large).await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(plans(reply), json!(null));

    // An order says which models the task may use, and this one names none that
    // can run.
    settings(&harness, |config| {
        config["consumers"] =
            json!({MASON: {"mode": "ladder", "ladder": [SOL]}, LOOKUP: {"pin": {"model": SOL}}});
    });
    assert_eq!(plans(refused(&module, job(MASON)).await), json!(null));
    // The settings name this task's model.
    let (frame, reply) = module.call("route.select", &job(LOOKUP)).await;
    assert_eq!(frame, FrameType::Error, "{reply}");
    assert_eq!(plans(reply), json!(null));
}
