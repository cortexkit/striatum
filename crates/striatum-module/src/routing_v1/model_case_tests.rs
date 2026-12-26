//! Models whose ids have capital letters, slashes and colons work like any other.
//!
//! Such an id reaches the account handlers as the catalog spells it, and each
//! stored row keeps that spelling. A lookup that changes the letters finds
//! neither the model nor its blocks.

use std::sync::Arc;

use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use serde_json::{json, Value};
use striatum_core::billing::BillingRate;
use striatum_store::AccountAdmissionRow;
use subc_protocol::FrameType;

use super::account_classes_tests::{account_fact, setup, NOW, OWNER, RUNNER};
use super::conformance_tests::{reserved, Harness, Route};

mod parity_tests;
mod reported_limit_tests;
mod route_key_tests;

const PROVIDER: &str = "synthetic";
const MODEL: &str = "hf:zai-org/GLM-5.3";
const OTHER: &str = "hf:moonshotai/Kimi-K3";

type Login = (&'static str, &'static str, &'static str);
const PLAN: Login = ("oauth:test", "oauth-account", "oauth");
const SPARE: Login = ("oauth:spare", "spare-account", "oauth");
const KEY: Login = ("apikey:test", "apikey-account", "apikey");

struct World {
    harness: Arc<Harness>,
    owner: Route,
    runner: Route,
    operator: Route,
}

fn key(model: &str) -> String {
    format!("{PROVIDER}/{model}")
}

/// A provider with `models`, the strongest first, each of its own family, and
/// the vault's `logins` for it.
async fn world(models: &[&str], logins: &[Login]) -> World {
    let (harness, mut credentials) = setup(PROVIDER, false);
    let facts: Vec<_> = models
        .iter()
        .enumerate()
        .map(|(rank, model)| {
            let mut fact = account_fact(PROVIDER);
            fact.model_id = (*model).into();
            fact.variant = None;
            fact.family = Some(["claude", "gpt", "gemini", "grok"][rank].into());
            fact.scores.elo -= 40.0 * rank as f64;
            fact.context_window = Some(200_000.0);
            fact.max_output_tokens = Some(32_000);
            fact
        })
        .collect();
    harness.install_facts(&facts);
    let rows: serde_json::Map<String, Value> = facts
        .iter()
        .map(|fact| {
            let row = json!({
                "existence":"present", "model.lineage":fact.family,
                "model.name":format!("Example {}", fact.family.as_ref().unwrap()),
                "capability.tool_call":true, "limit.context":200_000, "limit.output":32_000,
                "capability.reasoning_options":[{"type":"effort","values":["low","high"]}],
            });
            (key(&fact.model_id), row)
        })
        .collect();
    let snapshot = crate::fusiform_catalog::decode_catalog_get(
        &serde_json::to_vec(&json!({"catalog_version":900, "resolved_at_ms":NOW, "models":rows}))
            .unwrap(),
    )
    .unwrap();
    harness
        .store()
        .apply_fusiform_catalog(snapshot.parts().0, snapshot.parts().1)
        .unwrap();
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "example-vault".into(),
            credentials: logins
                .iter()
                .map(|(id, account, method)| ListedCredential {
                    id: (*id).into(),
                    account_id: Some((*account).into()),
                    state: "active".into(),
                    categories: vec!["llm-provider".into()],
                    provider_ids: vec![PROVIDER.into()],
                    serves: vec![PROVIDER.into()],
                    credential_type: (*method).into(),
                    auth_method: Some((*method).into()),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        },
        NOW,
    );
    credentials.refresh_serving_methods(&Default::default(), &facts, NOW as i64, &[]);
    let mut planes = facts.clone();
    for fact in &facts {
        let mut plan = fact.clone();
        let plane = plan.billing_plane.as_mut().unwrap();
        plane.auth_method = "oauth".into();
        plane.kind = "subscription".into();
        plane
            .rates
            .insert("rate.output".into(), BillingRate::Priced { rate: 1.0 });
        planes.push(plan);
    }
    credentials.publish_billing_catalog(
        crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&planes),
    );
    credentials.catalog_snapshot = Some(snapshot);
    harness.set_credentials(credentials);
    // The shared fixture brings a model of its own, which isn't meant here.
    harness.edit_config(|config| config["models"][key("model")] = json!({"pin_only":true}));
    let readings: Vec<_> = logins
        .iter()
        .filter(|(_, _, method)| *method == "oauth")
        .map(|(_, account, _)| {
            json!({"provider":"test-source", "apiProvider":PROVIDER, "account":account,
                "source":"vault", "fetchedAt":crate::account_selection::rfc3339(NOW as i64),
                "usage":{"primary":{"usedPercent":10.0, "windowMinutes":300,
                    "resetsAt":crate::account_selection::rfc3339(NOW as i64 + 3_600_000)}}})
        })
        .collect();
    let mut state = crate::account_quota::AccountQuotaState::default();
    crate::account_quota::apply_provider_reply(
        &mut state,
        "test-source",
        &serde_json::to_vec(&json!({"result":readings, "completeProviders":["test-source"]}))
            .unwrap(),
        NOW as i64,
    )
    .unwrap();
    *crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap() = state;
    World {
        owner: harness.bind(reserved(OWNER), None).await,
        runner: harness.bind(reserved(RUNNER), None).await,
        operator: harness.bind(json!({"kind":"direct"}), None).await,
        harness,
    }
}

fn result(reply: (FrameType, Value)) -> Value {
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    reply.1["result"].clone()
}

fn refused(reply: (FrameType, Value)) -> Value {
    assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
    reply.1
}

fn pin(consumer: &str, model: &str) -> Value {
    json!({"consumer":consumer, "requirements":{"iq":30}, "pin":key(model)})
}

fn request(model: &str, id: &str) -> Value {
    json!({"provider":PROVIDER, "model":model, "conversation_key":format!("talk-{id}"),
        "admission_id":id})
}

impl World {
    async fn select(&self, model: &str) -> (FrameType, Value) {
        self.owner.call("route.select", &pin("mason", model)).await
    }

    async fn admit(&self, body: &Value) -> (FrameType, Value) {
        self.runner.call("route.account_for", body).await
    }

    async fn observe(&self, body: Value) -> Value {
        result(self.runner.call("route.account_observe", &body).await)["observation"].clone()
    }

    async fn start(&self, id: &str) {
        let started = self
            .observe(
                json!({"event_id":format!("{id}-start"), "kind":"admission_started",
                "admission_id":id, "run_id":format!("run-{id}")}),
            )
            .await;
        assert_eq!(started["bound"], true, "{started}");
    }

    async fn finish(&self, id: &str) {
        let finished = self
            .observe(
                json!({"event_id":format!("{id}-end"), "kind":"run_finished",
                "admission_id":id, "run_id":format!("run-{id}")}),
            )
            .await;
        assert_eq!(finished["bound"], true, "{finished}");
    }

    /// The route that a task without a named model would get now.
    async fn automatic(&self) -> Value {
        let answer = result(
            self.operator
                .call("route.what_if", &json!({"consumer":"mason", "iqs":[30]}))
                .await,
        );
        answer["results"][0]["pick"]["route"].clone()
    }

    fn admission(&self, id: &str) -> AccountAdmissionRow {
        self.harness
            .store()
            .account_read(|tx| tx.admission(&format!("reserved:{RUNNER}"), id))
            .unwrap()
            .unwrap()
    }
}

/// The walk of a person who signs in with a key and starts a chat: the model is
/// offered, chosen, admitted, started and finished.
#[tokio::test]
async fn a_model_with_capitals_is_offered_chosen_admitted_and_finished() {
    for (consumer, login) in [("mason", PLAN), ("codemode", KEY)] {
        let _clock = crate::InjectedClock::set(NOW);
        let world = world(&[MODEL], &[login]).await;
        let offered = result(
            world
                .owner
                .call("route.head_choices", &json!({"runner_module":RUNNER}))
                .await,
        );
        assert!(
            offered["models"]
                .as_array()
                .unwrap()
                .iter()
                .any(|choice| choice["provider"] == PROVIDER && choice["model"] == MODEL),
            "{offered}"
        );
        let selected = result(
            world
                .owner
                .call("route.select", &pin(consumer, MODEL))
                .await,
        );
        assert_eq!(selected["route"]["model"], MODEL, "{selected}");

        let mut body = request(MODEL, "chat");
        body["decision_id"] = selected["decision_id"].clone();
        let admitted = result(world.admit(&body).await);
        assert_eq!(admitted["account"]["credential_id"], login.0, "{admitted}");
        assert_eq!(world.admission("chat").model, MODEL);
        world.start("chat").await;
        assert_eq!(world.admission("chat").state, "started");
        world.finish("chat").await;
        assert_eq!(world.admission("chat").state, "finished");
    }
}

/// What the next choice, admission and preview say after one report about
/// `model`, and what they say about the other model.
async fn after_report(kind: &str, model: &str) -> Vec<(&'static str, String)> {
    let _clock = crate::InjectedClock::set(NOW);
    let world = world(&[model, OTHER], &[PLAN]).await;
    assert_eq!(world.automatic().await, key(model), "{kind}");
    result(world.admit(&request(model, "first")).await);
    world.start("first").await;
    let mut report = match kind {
        "credit" => json!({"kind":"account_limit_exhausted", "limit_window":"credit",
            "retry_at_ms":NOW + 600_000}),
        "limit" => json!({"kind":"account_limit_exhausted", "limit_window":"five_hour",
            "resets_at_ms":NOW + 600_000, "resets_at_source":"body"}),
        "missing" => json!({"kind":"scoped_not_found", "credential_id":PLAN.0,
            "view_digest":"example-vault"}),
        "retired" => json!({"kind":"model_retired", "provider":PROVIDER, "model":model,
            "provider_code":"ModelDeprecated", "status":410}),
        "pause" => json!({"kind":"transient_backoff", "retry_at_ms":NOW + 600_000,
            "served_account_id":PLAN.1, "credential_id":PLAN.0}),
        _ => unreachable!("{kind}"),
    };
    report["event_id"] = json!("report");
    report["admission_id"] = json!("first");
    let observed = world.observe(report).await;
    assert_eq!(observed["bound"], true, "{kind}: {observed}");
    assert_ne!(observed["effects"], json!([]), "{kind}: {observed}");

    let said = |reply: (FrameType, Value)| {
        let reply = reply.1;
        match reply["code"].as_str() {
            Some(code) => format!("{code} {}", reply["detail"]["reason"]),
            None => "yes".into(),
        }
    };
    vec![
        ("chosen", said(world.select(model).await)),
        (
            "admitted",
            said(world.admit(&request(model, "second")).await),
        ),
        (
            "previewed",
            match world.automatic().await.as_str() {
                Some(route) if route == key(model) => "itself",
                Some(route) if route == key(OTHER) => "the other",
                _ => "none",
            }
            .into(),
        ),
        ("other chosen", said(world.select(OTHER).await)),
        (
            "other admitted",
            said(world.admit(&request(OTHER, "other")).await),
        ),
    ]
}

/// Whatever a runner reports about a model with capitals blocks it exactly as
/// it blocks a model without them: for the next choice, the next admission and
/// the preview, and without touching another model.
#[tokio::test]
async fn reports_about_a_model_with_capitals_block_that_model() {
    for kind in ["credit", "limit", "missing", "retired", "pause"] {
        let said = after_report(kind, MODEL).await;
        assert_eq!(
            said,
            after_report(kind, &MODEL.to_ascii_lowercase()).await,
            "{kind}"
        );
        assert_ne!(said[1].1, "yes", "{kind}: {said:?}");
        assert_ne!(said[2].1, "itself", "{kind}: {said:?}");
        // A limit makes a named model wait at its admission, not here.
        if !matches!(kind, "credit" | "limit") {
            assert_ne!(said[0].1, "yes", "{kind}: {said:?}");
        }
    }
}

#[tokio::test]
async fn renewal_fork_and_continuation_keep_a_model_with_capitals() {
    let _clock = crate::InjectedClock::set(NOW);
    let world = world(&[MODEL], &[PLAN, SPARE]).await;
    world.harness.edit_config(|config| {
        config["providers"][PROVIDER]["accounts"] =
            json!({"strategy":"ordered", "order":[PLAN.1, SPARE.1]});
    });
    let first = result(world.admit(&request(MODEL, "first")).await);
    assert_eq!(first["account"]["account_id"], PLAN.1);
    world.start("first").await;

    let mut renewal = request(MODEL, "renewed");
    renewal["conversation_key"] = json!("talk-first");
    renewal["mode"] = json!("renew");
    renewal["expected_pin"] =
        json!({"id":first["pin"]["id"], "generation":first["pin"]["generation"]});
    let renewed = result(world.admit(&renewal).await);
    assert_eq!(renewed["account"], first["account"]);
    assert_eq!(renewed["pin"]["id"], first["pin"]["id"]);

    let mut fork = request(MODEL, "fork");
    fork["fork_of"] = json!({"admission_id":"first"});
    let forked = result(world.admit(&fork).await);
    assert_eq!(forked["account"], first["account"]);

    let offer = result(
        world
            .admit(
                &json!({"mode":"continue", "run_id":"run-first", "admission_id":"first",
                "conversation_key":"talk-first", "selection_id":"move",
                "previous_decision_id":first["reason"]["decision_id"],
                "exhausted":{"credential_id":PLAN.0, "account":PLAN.1,
                    "limit_window":"five_hour", "observed_at_ms":NOW,
                    "resets_at_ms":NOW + 300_000}}),
            )
            .await,
    );
    assert_eq!(offer["kind"], "offer", "{offer}");
    assert_eq!(offer["account"], SPARE.1, "{offer}");
    crate::account_state::assert_published_equals_fresh_load(world.harness.store(), "continued");
}

/// The cap counts whether the settings spell the model like the catalog or not.
#[tokio::test]
async fn a_concurrency_cap_counts_a_model_with_capitals() {
    for setting in [MODEL.to_owned(), MODEL.to_ascii_lowercase()] {
        let _clock = crate::InjectedClock::set(NOW);
        let world = world(&[MODEL, OTHER], &[PLAN]).await;
        world.harness.edit_config(|config| {
            config["concurrency"] =
                json!({"enforcement_enabled":true, "models":{key(&setting):{"limit":1}}});
        });
        result(world.admit(&request(MODEL, "first")).await);
        world.start("first").await;
        for reply in [
            world.admit(&request(MODEL, "second")).await,
            world.select(MODEL).await,
        ] {
            let full = refused(reply);
            assert_eq!(full["detail"]["reason"], "concurrency_full", "{full}");
        }
        assert_ne!(world.automatic().await, key(MODEL));
        result(world.admit(&request(OTHER, "other")).await);
        world.finish("first").await;
        result(world.select(MODEL).await);
        // The place goes to the conversation that has waited for it.
        let mut again = request(MODEL, "second-again");
        again["conversation_key"] = json!("talk-second");
        result(world.admit(&again).await);
    }
}

/// A caller that writes a model with other capitals still gets that model, on
/// both request forms, and what is stored has the catalog's spelling.
#[tokio::test]
async fn another_spelling_of_a_model_is_that_model() {
    let small = "example/small-model";
    let _clock = crate::InjectedClock::set(NOW);
    let world = world(&[MODEL, small], &[PLAN]).await;
    for (index, (sent, catalog)) in [
        ("HF:ZAI-ORG/glm-5.3", MODEL),
        ("Example/Small-Model", small),
    ]
    .into_iter()
    .enumerate()
    {
        for legacy in [false, true] {
            let id = format!("chat-{index}-{legacy}");
            let selected = result(world.select(catalog).await);
            let mut body = request(sent, &id);
            body["decision_id"] = selected["decision_id"].clone();
            if legacy {
                body["caller"] = json!({"runner":RUNNER});
            }
            let admitted = result(world.admit(&body).await);
            assert_eq!(world.admission(&id).model, catalog);
            assert_eq!(result(world.admit(&body).await), admitted, "a repeat");
        }
    }
    let retired = world
        .observe(
            json!({"event_id":"retired", "kind":"model_retired", "admission_id":"chat-0-false",
            "provider":PROVIDER, "model":"hf:ZAI-org/glm-5.3", "provider_code":"ModelDeprecated"}),
        )
        .await;
    let effects = retired["effects"].to_string();
    assert!(effects.contains(MODEL), "{retired}");
    refused(world.select(MODEL).await);
    result(world.select(small).await);
}

/// Two models of one provider can differ in case alone. Each has its own
/// admissions and blocks, and a name spelled like neither is no model.
#[tokio::test]
async fn models_that_differ_only_in_case_stay_apart() {
    let _clock = crate::InjectedClock::set(NOW);
    let (large, small) = ("example/Twin-Model", "example/twin-model");
    let world = world(&[large, small], &[PLAN]).await;
    let chosen = result(world.select(large).await);
    let mut body = request(small, "wrong-decision");
    body["decision_id"] = chosen["decision_id"].clone();
    let refusal = refused(world.admit(&body).await);
    assert_eq!(refusal["code"], "unknown_decision", "{refusal}");

    for (id, model) in [("large", large), ("small", small)] {
        result(world.admit(&request(model, id)).await);
        assert_eq!(world.admission(id).model, model);
        world.start(id).await;
    }
    refused(world.admit(&request("EXAMPLE/TWIN-MODEL", "neither")).await);

    world
        .observe(
            json!({"event_id":"credit", "kind":"account_limit_exhausted", "admission_id":"large",
            "limit_window":"credit", "retry_at_ms":NOW + 600_000}),
        )
        .await;
    refused(world.admit(&request(large, "large-again")).await);
    result(world.admit(&request(small, "small-again")).await);

    world
        .observe(
            json!({"event_id":"retired", "kind":"model_retired", "admission_id":"small",
            "provider":PROVIDER, "model":small, "provider_code":"ModelDeprecated"}),
        )
        .await;
    refused(world.select(small).await);
    result(world.select(large).await);
}

/// The other of two such models under an id that is taken is another request.
/// A `route.account_for` that names its `caller` is recognised as a repeated one
/// by a fingerprint with the model's name in small letters; without `caller`,
/// the whole body is compared.
#[tokio::test]
async fn a_taken_admission_id_never_answers_for_another_model() {
    let _clock = crate::InjectedClock::set(NOW);
    let (large, small) = ("example/Twin-Model", "example/twin-model");
    let world = world(&[large, small], &[PLAN]).await;
    for (older, ended) in [(true, false), (true, true), (false, false)] {
        let id = format!("taken-{older}-{ended}");
        let body = |model: &str| {
            let mut body = request(model, &id);
            if older {
                body["caller"] = json!({"runner":RUNNER});
            }
            body
        };
        let admitted = result(world.admit(&body(large)).await);
        if ended {
            world.start(&id).await;
            world.finish(&id).await;
        }
        let refusal = refused(world.admit(&body(small)).await);
        assert_eq!(refusal["code"], "admission_conflict", "{id}: {refusal}");
        let repeated = result(world.admit(&body(large)).await);
        for member in ["account", "pin", "reason"] {
            assert_eq!(repeated[member], admitted[member], "{id}");
        }
        assert_eq!(world.admission(&id).model, large);
    }
}

/// Settings that name the model by its catalog key apply to it.
#[tokio::test]
async fn settings_apply_to_a_model_with_capitals() {
    let _clock = crate::InjectedClock::set(NOW);
    let world = world(&[MODEL, OTHER], &[PLAN]).await;
    world.harness.edit_config(|config| {
        config["model_limits"] = json!({key(MODEL):{"context_tokens":50_000}});
    });
    let limited = result(world.admit(&request(MODEL, "limited")).await);
    assert_eq!(limited["limits"]["context_tokens"], 50_000, "{limited}");
    let free = result(world.admit(&request(OTHER, "free")).await);
    assert_eq!(free["limits"]["context_tokens"], 200_000, "{free}");

    assert_eq!(world.automatic().await, key(MODEL));
    world.harness.edit_config(|config| {
        config["models"][key(MODEL)] = json!({"pin_only":true});
    });
    assert_eq!(world.automatic().await, key(OTHER));
    result(world.select(MODEL).await);
    world.harness.edit_config(|config| {
        config["models"]
            .as_object_mut()
            .unwrap()
            .remove(&key(MODEL));
        config["consumers"]["mason"]["mode"] = json!("ladder");
        config["consumers"]["mason"]["ladder"] =
            json!([key(OTHER), format!("{}:high", key(MODEL))]);
    });
    let climb = json!({"consumer":"mason", "requirements":{"iq":30}});
    let first = result(world.owner.call("route.select", &climb).await);
    assert_eq!(first["route"]["model"], OTHER, "{first}");
    world.harness.edit_config(|config| {
        config["consumers"]["mason"]["ladder"] =
            json!([format!("{}:high", key(MODEL)), key(OTHER)]);
    });
    let second = result(world.owner.call("route.select", &climb).await);
    assert_eq!(second["route"]["model"], MODEL, "{second}");
    assert_eq!(second["route"]["variant"], "high", "{second}");
}
