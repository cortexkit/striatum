use super::PersonalModelHarness;
use crate::config_overrides::{compile_unpublished, validate_document};
use serde_json::{json, Value};
use striatum_core::personal_models::{ModelChoice, SummaryChoice};
use subc_config::{Layer, RefusalCode, Schema, ValidationContext};

fn profile(choices: Value) -> Value {
    json!({"harness": "pi", "profile_id": "daily", "choices": choices})
}

fn order(consumer: &str, items: Value) -> Value {
    json!({"consumer": consumer, "order": items})
}

#[test]
fn personal_orders_are_isolated_by_harness_profile_and_project() {
    let value = json!({"personal_models": [
        {"harness": "opencode2", "profile_id": "daily", "choices": [
            {"consumer": "magic-context.summary", "order": [
                {"model": "example/series/model", "effort": "low"},
                {"chat_model": true},
                {"model": "example/series/model", "effort": "high"}
            ]},
            {"consumer": "magic-context.dream", "order": [{"model": "example/general"}]},
            {"consumer": "magic-context.dream.curate", "order": [{"model": "example/curate"}]},
            {"consumer": "magic-context.dream.curate.deep", "order": [{"model": "example/deep"}]}
        ], "projects": [
            {"project_id": "folder-1", "choices": [
                {"consumer": "magic-context.dream.curate", "order": [{"model": "example/project"}]}
            ]}
        ]},
        {"harness": "pi", "profile_id": "daily", "choices": [
            {"consumer": "magic-context.summary", "order": [{"model": "example/pi"}]}
        ]}
    ]});
    crate::managed_settings::validate_user_file(crate::DEFAULT_MODULE_ID, Some(&value.to_string()))
        .unwrap();
    let config = compile_unpublished(&value).unwrap();
    let opencode = PersonalModelHarness::Opencode2;
    let orders = config.personal_model_orders(opencode, "daily", Some("folder-1"));
    let (profile, project) = orders.as_policy();
    let project = project.unwrap();
    let [SummaryChoice::Model(first), SummaryChoice::ChatModel, SummaryChoice::Model(last)] =
        profile.summary.unwrap()
    else {
        panic!("expected model, chat, model in the configured order");
    };
    assert_eq!(
        *first,
        ModelChoice {
            provider: "example",
            model: "series/model",
            effort: Some("low")
        }
    );
    assert_eq!(
        *last,
        ModelChoice {
            effort: Some("high"),
            ..*first
        }
    );
    assert_eq!(profile.dream.unwrap()[0].model, "general");
    assert_eq!(profile.nightly_tasks["curate"][0].model, "curate");
    assert_eq!(profile.nightly_tasks["curate.deep"][0].model, "deep");
    assert!(project.summary.is_none() && project.dream.is_none());
    assert_eq!(project.nightly_tasks.len(), 1);
    assert_eq!(project.nightly_tasks["curate"][0].model, "project");

    let pi = config.personal_model_orders(PersonalModelHarness::Pi, "daily", Some("folder-1"));
    let (profile, project) = pi.as_policy();
    assert!(matches!(
        profile.summary,
        Some([SummaryChoice::Model(ModelChoice { model: "pi", .. })])
    ));
    assert!(project.is_none());
    assert!(config
        .personal_model_orders(opencode, "daily", Some("folder-2"))
        .as_policy()
        .1
        .is_none());
    let unknown = config.personal_model_orders(opencode, "other", Some("folder-1"));
    let (profile, project) = unknown.as_policy();
    assert!(
        profile.summary.is_none() && profile.dream.is_none() && profile.nightly_tasks.is_empty()
    );
    assert!(project.is_none());
}

#[test]
fn personal_models_refuse_non_user_layers() {
    let schema = Schema::new(crate::managed_settings::emitted_schema().clone()).unwrap();
    let context = ValidationContext::new(crate::DEFAULT_MODULE_ID, None);
    let value = json!({"personal_models": [profile(json!([]))]});
    schema
        .validate_layer(Layer::User, &value, &context)
        .unwrap();
    for layer in [Layer::Fleet, Layer::Workspace, Layer::Project] {
        let refusal = schema.validate_layer(layer, &value, &context).unwrap_err();
        assert_eq!(refusal.code, RefusalCode::LayerForbidden, "{layer:?}");
        assert_eq!(refusal.path, "/personal_models");
    }
}

#[test]
fn personal_models_schema_keeps_json_records_closed() {
    let schema = Schema::new(crate::managed_settings::emitted_schema().clone()).unwrap();
    let context = ValidationContext::new(crate::DEFAULT_MODULE_ID, None);
    let mut profile = profile(json!([order(
        "magic-context.summary",
        json!([{"model": "example/model"}, {"chat_model": true}]),
    )]));
    profile["projects"] = json!([{"project_id": "folder-1", "choices": []}]);
    let valid = json!({"personal_models": [profile]});
    schema
        .validate_layer(Layer::User, &valid, &context)
        .unwrap();

    for path in [
        "/personal_models/0",
        "/personal_models/0/projects/0",
        "/personal_models/0/choices/0/order/0",
        "/personal_models/0/choices/0/order/1",
    ] {
        let mut unknown_key = valid.clone();
        unknown_key.pointer_mut(path).unwrap()["unknown"] = json!(true);
        let refusal = schema
            .validate_layer(Layer::User, &unknown_key, &context)
            .unwrap_err();
        assert_eq!(refusal.code, RefusalCode::ValueInvalid, "{path}");
        assert_eq!(refusal.path, "/personal_models", "{path}");
    }
}

#[test]
fn personal_orders_preserve_explicitly_empty_project_and_profile_task_orders() {
    let value = json!({"personal_models": [{
        "harness": "pi",
        "profile_id": "daily",
        "choices": [
            {"consumer": "magic-context.dream", "order": [{"model": "example/general"}]},
            {"consumer": "magic-context.dream.reflect-events", "order": []}
        ],
        "projects": [{"project_id": "folder-1", "choices": [
            {"consumer": "magic-context.summary", "order": []},
            {"consumer": "magic-context.dream", "order": []},
            {"consumer": "magic-context.dream.curate", "order": []}
        ]}]
    }]});
    crate::managed_settings::validate_user_file(crate::DEFAULT_MODULE_ID, Some(&value.to_string()))
        .unwrap();
    let config = compile_unpublished(&value).unwrap();
    let orders = config.personal_model_orders(PersonalModelHarness::Pi, "daily", Some("folder-1"));
    let (profile, project) = orders.as_policy();
    assert!(profile.summary.is_none());
    assert_eq!(profile.dream.unwrap()[0].model, "general");
    assert_eq!(
        profile.nightly_tasks.get("reflect-events").copied(),
        Some([].as_slice())
    );
    let project = project.unwrap();
    assert!(matches!(project.summary, Some([])));
    assert_eq!(project.dream, Some([].as_slice()));
    assert_eq!(
        project.nightly_tasks.get("curate").copied(),
        Some([].as_slice())
    );
}

#[test]
fn personal_models_reject_the_same_bad_shapes_in_routing_and_the_schema() {
    let schema = Schema::new(crate::managed_settings::emitted_schema().clone()).unwrap();
    let context = ValidationContext::new(crate::DEFAULT_MODULE_ID, None);
    let model = json!([{"model": "example/model"}]);
    let bad_orders = [
        order("magic-context.summary", json!([])),
        order("magic-context.dream", json!([])),
        order("magic-context.summary", json!([{"chat_model": false}])),
        order(
            "magic-context.summary",
            json!([{"chat_model": true, "model": "example/model"}]),
        ),
        order(
            "magic-context.summary",
            json!([{"chat_model": true, "effort": "high"}]),
        ),
        order(
            "magic-context.summary",
            json!([{"model": "example/model", "extra": true}]),
        ),
        order(
            "magic-context.summary",
            json!([{"model": "example/model", "effort": null}]),
        ),
        order(
            "magic-context.summary",
            json!([{"model": "example/model", "effort": ""}]),
        ),
        order("magic-context.summary", json!([{"model": "example/"}])),
        order("magic-context.summary", json!([{"model": "/model"}])),
        order("magic-context.summary", json!([{"model": "example"}])),
        order("magic-context.dream", json!([{"chat_model": true}])),
        order("magic-context.dream.curate", json!([{"chat_model": true}])),
        order("magic-context.dream..curate", model.clone()),
        order("magic-context.dream.", model.clone()),
        order("magic-context.summary.extra", model.clone()),
        order("elsewhere.dream", model),
        json!({"consumer": "magic-context.summary", "order": [{"chat_model": true}], "extra": true}),
    ];
    let orders = bad_orders
        .into_iter()
        .map(|choice| profile(json!([choice])));
    let profiles = [
        json!({"harness": "opencode", "profile_id": "daily", "choices": []}),
        json!({"harness": "pi", "profile_id": "", "choices": []}),
        json!({"harness": "pi", "profile_id": "other profile", "choices": []}),
        json!({"harness": "pi", "profile_id": "\u{7f}", "choices": []}),
        json!({"harness": "pi", "profile_id": "daily", "choices": [], "extra": true}),
        json!({"harness": "pi", "profile_id": "daily", "choices": [], "projects": [
            {"project_id": " ", "choices": []}
        ]}),
        json!({"harness": "pi", "profile_id": "daily", "choices": [], "projects": [
            {"project_id": "folder-1", "choices": [], "extra": true}
        ]}),
        json!({"harness": "pi", "profile_id": "daily", "choices": [], "projects": [
            {"project_id": "folder-1", "choices": [{"consumer": "magic-context.dream.curate", "order": [{"chat_model": true}]}]}
        ]}),
    ];
    for profile in orders.chain(profiles) {
        let input = json!({"personal_models": [profile]});
        assert!(validate_document(&input.to_string()).is_err(), "{input}");
        let refusal = schema
            .validate_layer(Layer::User, &input, &context)
            .unwrap_err();
        assert_eq!(refusal.code, RefusalCode::ValueInvalid, "{input}");
        assert_eq!(refusal.path, "/personal_models", "{input}");
    }
}

#[test]
fn personal_models_reject_duplicate_keys_at_each_level() {
    let summary = order("magic-context.summary", json!([{"chat_model": true}]));
    let other_summary = order("magic-context.summary", json!([{"model": "example/model"}]));
    let set = profile(json!([summary]));
    let project = json!({"project_id": "folder-1", "choices": [summary]});
    let mut with_projects = set.clone();
    with_projects["projects"] =
        json!([project, {"project_id": "folder-1", "choices": [other_summary]}]);
    let mut with_project_choices = set.clone();
    with_project_choices["projects"] = json!([
        {"project_id": "folder-1", "choices": [summary, other_summary]}
    ]);
    for (profiles, path) in [
        (
            json!([set, profile(json!([other_summary]))]),
            "/personal_models/1: duplicate harness and profile_id",
        ),
        (
            json!([profile(json!([summary, other_summary]))]),
            "/personal_models/0/choices/1/consumer: duplicate consumer",
        ),
        (
            json!([with_projects]),
            "/personal_models/0/projects/1/project_id: duplicate project ID",
        ),
        (
            json!([with_project_choices]),
            "/personal_models/0/projects/0/choices/1/consumer: duplicate consumer",
        ),
    ] {
        let document = json!({"personal_models": profiles}).to_string();
        assert_eq!(validate_document(&document).unwrap_err(), path);
        assert_eq!(
            crate::managed_settings::validate_user_file(crate::DEFAULT_MODULE_ID, Some(&document))
                .unwrap_err(),
            path
        );
    }
}

/// Setup saves the report's choices for one profile per app. It removes `set_by`
/// and joins the entries of a project that the person and the project's own file
/// both configured.
fn as_saved_by_setup(report: &Value) -> Value {
    let choices = &report["choices"];
    let profiles: Vec<_> = choices["apps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|app| {
            let mut projects = std::collections::BTreeMap::<&str, Vec<Value>>::new();
            for project in choices["projects"].as_array().unwrap() {
                if project["app"] == app["app"] {
                    projects
                        .entry(project["project_id"].as_str().unwrap())
                        .or_default()
                        .extend(project["choices"].as_array().unwrap().iter().cloned());
                }
            }
            let projects: Vec<_> = projects
                .into_iter()
                .map(|(id, choices)| json!({"project_id": id, "choices": choices}))
                .collect();
            json!({
                "harness": app["app"],
                "profile_id": "daily",
                "choices": app["choices"],
                "projects": projects
            })
        })
        .collect();
    json!({ "personal_models": profiles })
}

#[test]
fn recorded_old_plugin_choices_keep_their_order_and_empty_overrides() {
    const REPORTS: [(&str, &str); 8] = [
        ("both apps", include_str!("../../fixtures/magic-context-old-plugin-report-v1/both-apps.json")),
        ("chat first", include_str!("../../fixtures/magic-context-old-plugin-report-v1/chat-model-first.json")),
        ("left behind", include_str!("../../fixtures/magic-context-old-plugin-report-v1/left-behind.json")),
        ("mixed", include_str!("../../fixtures/magic-context-old-plugin-report-v1/mixed-sources-and-empty-overrides.json")),
        ("nothing set", include_str!("../../fixtures/magic-context-old-plugin-report-v1/nothing-set.json")),
        ("project file", include_str!("../../fixtures/magic-context-old-plugin-report-v1/project-file-names-a-nightly-model.json")),
        ("named profile", include_str!("../../fixtures/magic-context-old-plugin-report-v1/project-uses-a-named-profile.json")),
        ("keys and offs", include_str!("../../fixtures/magic-context-old-plugin-report-v1/settings-with-keys-and-offs.json")),
    ];
    let configs: std::collections::BTreeMap<_, _> = REPORTS
        .into_iter()
        .map(|(name, report)| {
            let settings = as_saved_by_setup(&serde_json::from_str(report).unwrap());
            crate::managed_settings::validate_user_file(
                crate::DEFAULT_MODULE_ID,
                Some(&settings.to_string()),
            )
            .unwrap_or_else(|error| panic!("{name}: {error:?}"));
            (name, compile_unpublished(&settings).unwrap())
        })
        .collect();
    let opencode = PersonalModelHarness::Opencode2;

    let orders = configs["both apps"].personal_model_orders(opencode, "daily", None);
    let (profile, _) = orders.as_policy();
    let named: Vec<_> = profile
        .summary
        .unwrap()
        .iter()
        .map(|choice| match choice {
            SummaryChoice::Model(model) => (model.model, model.effort),
            SummaryChoice::ChatModel => panic!("no chat model was configured"),
        })
        .collect();
    assert_eq!(
        named,
        [
            ("claude-haiku-4-5", Some("low")),
            ("gpt-5.4-mini", None),
            ("deepseek-chat", None)
        ]
    );
    let curate: Vec<_> = profile.nightly_tasks["curate"]
        .iter()
        .map(|choice| choice.effort)
        .collect();
    assert_eq!(curate, [Some("high"), None]);

    assert!(matches!(
        configs["chat first"]
            .personal_model_orders(opencode, "daily", None)
            .as_policy()
            .0
            .summary,
        Some([SummaryChoice::ChatModel, SummaryChoice::Model(_)])
    ));

    let orders =
        configs["mixed"].personal_model_orders(opencode, "daily", Some("pj-0000000000000001"));
    let (profile, project) = orders.as_policy();
    assert_eq!(profile.dream.unwrap()[0].model, "nightly");
    assert_eq!(profile.nightly_tasks["keeper"], []);
    let project = project.unwrap();
    assert!(matches!(
        project.summary,
        Some([SummaryChoice::Model(ModelChoice {
            provider: "local",
            model: "summary",
            ..
        })])
    ));
    assert_eq!(project.dream, Some([].as_slice()));

    let orders = configs["project file"].personal_model_orders(
        opencode,
        "daily",
        Some("pj-0000000000000001"),
    );
    let nightly = orders.as_policy().1.unwrap().dream.unwrap()[0];
    assert_eq!(
        (nightly.provider, nightly.model),
        ("openrouter", "example/model-x")
    );
}
