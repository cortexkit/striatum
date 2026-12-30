use super::validate_document;

macro_rules! refuses {
    ($test:ident, $input:literal, $path:literal, $hint:literal) => {
        #[test]
        fn $test() {
            let error = validate_document($input).expect_err("old settings spelling must fail");
            assert!(error.contains($path) && error.contains($hint), "{error}");
        }
    };
}

refuses!(
    refuses_explicit_null,
    r#"{"providers":{"p":{"pin_only":null}}}"#,
    "/providers/p/pin_only",
    "omit"
);
refuses!(
    refuses_null_before_runner_conflict,
    r#"{"consumers":{"x":{"runner":"broca","runners":null}}}"#,
    "/consumers/x/runners",
    "omit"
);
refuses!(
    refuses_retention_null,
    r#"{"retention":{"account_selection_days":null}}"#,
    "/retention/account_selection_days",
    "omit"
);
refuses!(
    refuses_old_top_k,
    r#"{"panels":{"audit":{"topK":1,"by":"iq"}}}"#,
    "/panels/audit/topK",
    "top_k"
);
refuses!(
    refuses_old_extra_by,
    r#"{"panels":{"audit":{"topK":1,"by":"iq","extra":1,"extraBy":"iq"}}}"#,
    "/panels/audit/extraBy",
    "extra_by"
);
refuses!(
    refuses_old_context_window,
    r#"{"models":{"p/m":{"context_window":1024}}}"#,
    "unknown field",
    "`context_window`"
);
refuses!(
    refuses_removed_context_window_tokens,
    r#"{"models":{"p/m":{"context_window_tokens":1024}}}"#,
    "unknown field",
    "`context_window_tokens`"
);

#[test]
fn model_limits_require_positive_integer_token_counts_and_closed_entries() {
    validate_document(
        r#"{"model_limits":{"alfonsos":{"head-a":{"p/m":{
        "context_tokens":1024,"workloads":{"prefrontal.mason":{"output_tokens":512}}
    }}}}}"#,
    )
    .unwrap();
    for (field, invalid) in [
        ("context_tokens", "0"),
        ("context_tokens", "null"),
        ("output_tokens", "-1"),
        ("output_tokens", "1.5"),
        ("context_token", "1"),
    ] {
        let document = format!(r#"{{"model_limits":{{"p/m":{{"{field}":{invalid}}}}}}}"#);
        let error = validate_document(&document).unwrap_err();
        assert!(
            error.contains(field) || error.contains("nonzero"),
            "{document}: {error}"
        );
    }
}
refuses!(
    refuses_old_speed,
    r#"{"models":{"p/m":{"speed":50}}}"#,
    "/models/p~1m/speed",
    "output_tokens_per_second"
);
refuses!(
    refuses_bare_max_hold,
    r#"{"providers":{"p":{"accounts":{"max_hold":90}}}}"#,
    "/providers/p/accounts/max_hold",
    "\"90s\""
);
refuses!(
    refuses_bare_hold_threshold,
    r#"{"accounts":{"hold_when_reset_within":90}}"#,
    "/accounts/hold_when_reset_within",
    "\"90s\""
);
refuses!(
    refuses_bare_unknown_reset_retry,
    r#"{"accounts":{"unknown_reset_retry":90}}"#,
    "/accounts/unknown_reset_retry",
    "\"90s\""
);

#[test]
fn managed_settings_refuse_global_metered_fallback() {
    for document in [
        r#"{"accounts":{"metered_fallback":false}}"#,
        r#"{"accounts":{"metered_fallback":true}}"#,
    ] {
        let error = validate_document(document).expect_err("global fallback must not be accepted");
        assert!(
            error.contains("unknown field `metered_fallback`"),
            "{error}"
        );
    }
}

// The provider group keeps its fallback switch and the shared selection fields,
// and still refuses keys it doesn't know.
#[test]
fn managed_settings_keep_provider_accounts_strict() {
    validate_document(
        r#"{"providers":{"p":{"accounts":{"metered_fallback":true,"strategy":"hybrid","paid_credits":false}}}}"#,
    )
    .expect("provider fallback with selection fields validates");
    let error = validate_document(r#"{"providers":{"p":{"accounts":{"stratgy":"hybrid"}}}}"#)
        .expect_err("an unknown provider account key must be refused");
    assert!(error.contains("stratgy"), "{error}");
}

#[test]
fn managed_settings_refuse_unknown_account_strategies() {
    let rule = "strategy must be sticky, round_robin, hybrid or ordered";
    let global = validate_document(r#"{"accounts":{"strategy":"bogus"}}"#).unwrap_err();
    assert_eq!(global, rule);
    let provider =
        validate_document(r#"{"providers":{"p":{"accounts":{"strategy":"bogus"}}}}"#).unwrap_err();
    assert_eq!(provider, format!("providers.p.accounts: {rule}"));
}

#[test]
fn managed_settings_refuse_removed_account_spending_limits() {
    for (key, value) in [
        ("spend_budget_usd", 20_i64),
        ("spend_budget_reset_at_ms", 1_800_000_600_000),
    ] {
        let accounts = serde_json::json!({(key): value});
        for document in [
            serde_json::json!({"accounts": accounts}),
            serde_json::json!({"providers": {"p": {"accounts": accounts}}}),
        ] {
            let error = validate_document(&document.to_string())
                .expect_err("removed spending settings must not be accepted");
            assert!(error.contains(&format!("unknown field `{key}`")), "{error}");
        }
    }
}

/// A settings file that already names the retired setting must stay valid.
#[test]
fn the_retired_retry_delay_is_accepted_and_changes_nothing() {
    let policy = |document: &str| {
        let config = super::parse_config(document).unwrap();
        let provider = config.providers.get("p").map(|provider| &provider.accounts);
        super::allocator_policy_from(&config.accounts, provider).unwrap()
    };
    for document in [
        r#"{"accounts":{"unknown_reset_retry":"2h"}}"#,
        r#"{"providers":{"p":{"accounts":{"unknown_reset_retry":"1m"}}}}"#,
    ] {
        validate_document(document).unwrap();
        assert_eq!(policy(document), policy("{}"), "{document}");
    }

    let schema: serde_json::Value = serde_json::from_str(&super::routing_config_schema()).unwrap();
    for table in ["DefaultAccountsPolicy", "ProviderAccountsPolicy"] {
        let field = &schema["$defs"][table]["properties"]["unknown_reset_retry"];
        assert_eq!(field["deprecated"], true, "{table}: {field}");
        assert!(
            field["description"].as_str().unwrap().contains("no effect"),
            "{table}: {field}"
        );
    }
}

#[test]
fn panel_cross_field_rules_are_checked_in_settings_validation() {
    let missing =
        validate_document(r#"{"panels":{"audit":{"top_k":7,"extra":1,"by":"iq"}}}"#).unwrap_err();
    assert!(
        missing.contains("panels.audit: extra_by is required"),
        "{missing}"
    );
    let overflow = validate_document(
        r#"{"panels":{"audit":{"top_k":7,"extra":2,"by":"iq","extra_by":"eq"}}}"#,
    )
    .unwrap_err();
    assert!(
        overflow.contains("panels.audit:") && overflow.contains("top_k + extra must be <= 8"),
        "{overflow}"
    );
    validate_document(r#"{"panels":{"audit":{"top_k":7,"extra":1,"by":"iq","extra_by":"eq"},"lab":{"top_k":8,"by":"iq"}}}"#).unwrap();
}

#[test]
fn new_settings_load_as_written() {
    use serde_json::json;
    let scratch = cortexkit_test_support::scratch_root()
        .join(format!("managed-settings-{}", std::process::id()));
    std::fs::create_dir_all(&scratch).unwrap();
    let path = scratch.join("striatum.jsonc");
    let settings = json!({
        "concurrency":{"providers":{"p":{"limit":"none"}},"models":{"p/m":{"limit":1}}},
        "model_limits":{"p/m":{"context_tokens":4096}},
        "models":{"p/m":{"output_tokens_per_second":24}},
        "providers":{"p":{"accounts":{"max_hold":"90s","hold_when_reset_within":"15m","unknown_reset_retry":"6h"}}},
        "panels":{"audit":{"top_k":2,"extra":1,"by":"iq","extra_by":"eq"}}
    });
    std::fs::write(&path, settings.to_string()).unwrap();
    let result = super::check_config_offline(&path, crate::DEFAULT_MODULE_ID, None, |_| {});
    super::live_configs().lock().unwrap().remove(&path);
    std::fs::remove_dir_all(&scratch).unwrap();
    assert!(result.unwrap().contains("runner_route_rules="));
}

fn walk_schema(
    node: &serde_json::Value,
    path: &str,
    visit: &mut impl FnMut(&serde_json::Value, &str),
) {
    visit(node, path);
    for (key, child) in node["properties"].as_object().into_iter().flatten() {
        walk_schema(child, &format!("{path}/{key}"), visit);
    }
    if let Some(children) = node["patternProperties"].as_object() {
        assert_eq!(children.len(), 1, "{path}");
        walk_schema(
            children.values().next().unwrap(),
            &format!("{path}/*"),
            visit,
        );
    }
    if let Some(child) = node.get("items") {
        walk_schema(child, &format!("{path}/*"), visit);
    }
    if let Some(child) = node
        .get("additionalProperties")
        .filter(|node| node.is_object())
    {
        walk_schema(child, &format!("{path}/additionalProperties"), visit);
    }
}

#[test]
fn schema_names_the_routing_module() {
    let schema: serde_json::Value = serde_json::from_str(&super::routing_config_schema()).unwrap();
    assert_eq!(schema["title"], "Routing");
}

#[test]
fn schema_labels_every_settings_property() {
    use serde_json::Value;

    fn assert_title(node: &Value, path: &str) {
        assert!(
            node["title"].as_str().is_some_and(|title| {
                !title.trim().is_empty() && title.chars().count() <= 60 && !title.contains('_')
            }),
            "{path} needs a human title, got {}",
            node["title"]
        );
    }

    fn describes_object(node: &Value) -> bool {
        node["type"] == "object" || node["properties"].is_object()
    }

    let schema: Value = serde_json::from_str(&super::routing_config_schema()).unwrap();
    for (owner, node) in std::iter::once(("Root", &schema)).chain(
        schema["$defs"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(name, node)| (name.as_str(), node)),
    ) {
        walk_schema(node, "", &mut |node, path| {
            for (key, child) in node["properties"].as_object().into_iter().flatten() {
                assert_title(child, &format!("{owner}{path}/{key}"));
            }
            let additional = &node["additionalProperties"];
            let referenced = additional["$ref"]
                .as_str()
                .and_then(|reference| reference.strip_prefix('#'))
                .and_then(|pointer| schema.pointer(pointer));
            if describes_object(additional) || referenced.is_some_and(describes_object) {
                assert_title(additional, &format!("{owner}{path}/additionalProperties"));
            }
        });
    }
}

#[test]
fn schema_pins_field_metadata_and_omission() {
    use serde_json::{json, Value};
    let schema: Value = serde_json::from_str(&super::routing_config_schema()).unwrap();
    let mut actual = Vec::new();
    for (owner, node) in std::iter::once(("Root", &schema)).chain(
        schema["$defs"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(name, node)| (name.as_str(), node)),
    ) {
        walk_schema(node, "", &mut |node, path| {
            for keyword in ["allOf", "anyOf", "if", "then", "else"] {
                assert!(node.get(keyword).is_none(), "{owner}{path}: {keyword}");
            }
            assert_ne!(node["type"], "null", "{owner}{path}");
            assert!(
                !node["type"]
                    .as_array()
                    .is_some_and(|types| types.contains(&json!("null"))),
                "{owner}{path}"
            );
            if node["type"] == "object" {
                if path.is_empty()
                    && matches!(
                        owner,
                        "PersonalChatModel"
                            | "PersonalNamedModel"
                            | "PersonalModelProfile"
                            | "PersonalModelProject"
                    )
                {
                    assert_eq!(node["additionalProperties"], false, "{owner}{path}");
                    assert!(node.get("unevaluatedProperties").is_none(), "{owner}{path}");
                } else {
                    assert_eq!(node["unevaluatedProperties"], false, "{owner}{path}");
                }
            }
            assert!(!node["additionalProperties"].is_object(), "{owner}{path}");
            let project_layers = matches!(
                (owner, path),
                ("Root", "/consumers" | "/consumers/*")
                    | ("Root", "/model_limits")
                    | ("ModelLimits", "" | "/*")
                    | (
                        "ModelLimitRule",
                        "" | "/context_tokens" | "/output_tokens" | "/workloads" | "/workloads/*"
                    )
                    | ("TokenLimits", "" | "/context_tokens" | "/output_tokens")
                    | (
                        "ConsumerPolicy",
                        "" | "/runners"
                            | "/runners/*"
                            | "/service_tier"
                            | "/service_tiers"
                            | "/service_tiers/*"
                    )
                    | (
                        "ConsumerRunnerPolicy",
                        "" | "/module" | "/harness" | "/routes" | "/routes/*"
                    )
            );
            if project_layers || !path.is_empty() {
                let expected = if matches!(
                    (owner, path),
                    ("Root", "/delegated_providers" | "/delegated_providers/*")
                ) {
                    json!(["project"])
                } else if project_layers {
                    json!(["user", "workspace", "project"])
                } else {
                    json!(["user"])
                };
                assert_eq!(node["x-ck-layers"], expected, "{owner}{path}");
            }
            if path.is_empty() {
                return;
            }
            assert!(
                node["description"].as_str().is_some_and(|s| !s.is_empty()),
                "{owner}{path}"
            );
            assert_eq!(node["x-ck-apply"], "live", "{owner}{path}");
            match node.get("default") {
                Some(default) => {
                    fn contains_null(v: &Value) -> bool {
                        match v {
                            Value::Object(v) => v.values().any(contains_null),
                            Value::Array(v) => v.iter().any(contains_null),
                            _ => v.is_null(),
                        }
                    }
                    assert!(!contains_null(default), "{owner}{path}");
                    assert!(node.get("x-ck-required").is_none(), "{owner}{path}");
                }
                None => match node["x-ck-required"].as_bool() {
                    Some(false) => actual.push(format!("{owner}{path}")),
                    Some(true) => {}
                    None => panic!(
                        "{owner}{path} declares neither a default nor whether it is required"
                    ),
                },
            }
        });
    }
    let groups = [
        ("Root", "/consumer_priorities/* /consumers/* /delegated_providers /delegated_providers/* /head_agents/* /models/* /pin_origin_callers/* /providers/* /purchased_credit_for/* /purchased_credit_for/*/* /quality_at_100 /quota_model_pools/* /runners/* /subscription_multipliers/*"),
        ("AlfonsoModelLimitRule", "/context_tokens /output_tokens /workloads/*"),
        ("AlfonsoTokenLimits", "/context_tokens /output_tokens"),
        ("AccountPoolFloor", "/model /pool /window_minutes"),
        ("CapOverride", "/scope"),
        ("CapSettings", "/accounts/* /models/* /plans/* /providers/*"),
        ("ConsumerPolicy", "/below_bar /context_tokens /eq /iq /ladder /ladder/* /max_output_tokens /mode /owner /pay_per_token /pin /projects/* /runner /runners /runners/* /service_tier /service_tiers /service_tiers/* /tool_capabilities /tool_capabilities/* /workload"),
        ("ConsumerRunnerPolicy", "/harness /routes /routes/* /tool_capabilities/*"),
        ("DefaultAccountsPolicy", "/floors/* /hold_when_reset_within /order/* /soft_quota_remaining_percent /unknown_reset_retry"),
        ("ModelFactOverride", "/automatic_for /automatic_for/* /cost_per_mtok_out /elo /eq /not_for /not_for/* /only_for /only_for/* /output_tokens_per_second /pin_only /pin_only_for /pin_only_for/* /service_tier /speed_multiplier /subscription /subscription_multiplier /vision"),
        ("ModelLimits", "/* /alfonsos/* /alfonsos/*/*"),
        ("ModelLimitRule", "/context_tokens /output_tokens /workloads/*"),
        ("TokenLimits", "/context_tokens /output_tokens"),
        ("OverqualificationSection", "/base /doubling /threshold"),
        ("PanelPolicies", "/audit /design_review /diagnose /evaluate /explain /lab /spec"),
        ("PanelPolicy", "/extra_by /floor"),
        ("Root", "/personal_models /personal_models/*"),
        ("PersonalModelProfile", "/choices/* /projects /projects/*"),
        ("PersonalModelProject", "/choices/*"),
        ("PersonalNamedModel", "/effort"),
        ("ProviderAccountsPolicy", "/floors /floors/* /hold_when_reset_within /max_hold /order /order/* /ordered /paid_credits /soft_quota_remaining_percent /strategy /unknown_reset_retry /weekly_reserve_percent"),
        ("ProviderPolicy", "/automatic_for /automatic_for/* /models /models/* /not_for /not_for/* /only_for /only_for/* /pin_only /pin_only_for /pin_only_for/* /service_tier /subscription /subscription_multiplier"),
        ("RunnerPolicy", "/harness /routes /routes/* /tool_capabilities/*"),
        ("SynthesizerPin", "/variant"),
    ];
    let mut expected: Vec<_> = groups
        .into_iter()
        .flat_map(|(name, paths)| {
            paths
                .split_whitespace()
                .map(move |path| format!("{name}{path}"))
        })
        .collect();
    expected.sort();
    actual.sort();
    assert_eq!(actual, expected);
    let defs = &schema["$defs"];
    let pin = &defs["ConsumerPolicy"]["properties"]["pin"];
    let ladder = &defs["ConsumerPolicy"]["properties"]["ladder"];
    assert_eq!(ladder["x-ck-ordered"], true);
    assert_eq!(ladder["items"]["x-ck-kind"], "model_ref");
    assert_eq!(ladder["items"]["type"], "string");
    assert_eq!(pin["$ref"], "#/$defs/SynthesizerPin");
    let fields = &defs["SynthesizerPin"]["properties"];
    assert_eq!(fields["model"]["x-ck-kind"], "model_ref");
    assert!(fields["variant"].get("x-ck-kind").is_none());
    let caps = &defs["CapSettings"]["properties"];
    assert_eq!(caps["models"]["x-ck-key-kind"], "model_ref");
    let overrides = &schema["properties"]["models"];
    assert_eq!(overrides["x-ck-key-kind"], "model_ref");
    let allowed = &defs["ProviderPolicy"]["properties"]["models"];
    assert!(allowed["items"].get("x-ck-kind").is_none());
    for other in ["providers", "plans", "accounts"] {
        assert!(caps[other].get("x-ck-key-kind").is_none());
    }
    assert!(pin.get("x-ck-kind").is_none());
    assert!(pin.get("default").is_none());
    for panel in defs["PanelPolicies"]["properties"]
        .as_object()
        .unwrap()
        .values()
    {
        assert_eq!(panel["$ref"], "#/$defs/PanelPolicy");
        assert!(panel.get("x-ck-kind").is_none());
        assert!(panel.get("default").is_none());
    }
    assert_eq!(defs["SynthesizerPin"]["required"], json!(["model"]));
    assert_eq!(defs["PanelPolicy"]["required"], json!(["top_k", "by"]));
    for table in ["DefaultAccountsPolicy", "ProviderAccountsPolicy"] {
        for key in ["max_hold", "hold_when_reset_within", "unknown_reset_retry"] {
            let field = &schema["$defs"][table]["properties"][key];
            assert_eq!(field["type"], "string");
            assert_eq!(field["x-ck-kind"], "duration");
        }
    }
    for table in ["CapOverride", "ModelCapOverride"] {
        let limit = &schema["$defs"][table]["properties"]["limit"];
        assert_eq!(limit["type"], json!(["integer", "string"]));
        assert_eq!(limit["pattern"], "^none$");
        assert_eq!(limit["minimum"], 1);
    }
    assert!(
        schema["properties"]["min_best_effort_adequacy"]["description"]
            .as_str()
            .unwrap()
            .contains("0 to 1")
    );
}

#[test]
fn subc_accepts_the_full_routing_settings_schema() {
    let schema = serde_json::from_str(&super::routing_config_schema()).unwrap();
    if let Err(error) = subc_client_rs::config::Schema::new(schema) {
        panic!("full routing settings declaration refused: {error}");
    }
}

#[test]
fn routing_settings_schema_declares_exact_fleet_settings() {
    use serde_json::json;
    use subc_config::{RefusalCode, Schema, ValidationContext};

    let schema = Schema::new(serde_json::from_str(&super::routing_config_schema()).unwrap())
        .expect("routing settings declaration refused");
    let mut pointers = schema.fleet_settings();
    pointers.sort_unstable();
    assert_eq!(
        pointers,
        [
            "/accounts",
            "/consecutive_terminal_failure_threshold",
            "/consumer_priorities",
            "/consumers",
            "/demand_exponent",
            "/head_agents",
            "/min_best_effort_adequacy",
            "/model_limits",
            "/models",
            "/overqualification",
            "/paid_keys",
            "/panels",
            "/providers",
            "/quality_at_100",
            "/quota_model_pools",
            "/subscription_multipliers",
        ]
    );

    let context = ValidationContext::new(crate::DEFAULT_MODULE_ID, None);
    for (pointer, value) in [
        ("/models", json!({"example-provider/model": {"elo": 1800}})),
        (
            "/consumers",
            json!({"example": {"pin": {"model": "example-provider/model"}}}),
        ),
        ("/accounts", json!({"weekly_reserve_percent": 10})),
    ] {
        schema
            .review_fleet_value(pointer, &value, &context)
            .unwrap_or_else(|error| panic!("fleet value at {pointer} refused: {error}"));
    }
    for (pointer, value) in [
        ("/runners", json!([])),
        ("/concurrency", json!({"enforcement_enabled": true})),
    ] {
        let refusal = schema
            .review_fleet_value(pointer, &value, &context)
            .expect_err("computer-specific setting accepted as a fleet value");
        assert_eq!(refusal.code, RefusalCode::LayerForbidden, "{pointer}");
    }
}

#[test]
fn delegated_providers_schema_accepts_only_project_arrays_of_provider_ids() {
    use serde_json::json;
    use subc_config::{Layer, LayerValue, Schema, ValidationContext};

    let schema = Schema::new(serde_json::from_str(&super::routing_config_schema()).unwrap())
        .expect("routing settings declaration refused");
    let review = |layer, list| {
        let project_id =
            matches!(&layer, Layer::Workspace | Layer::Project).then(|| "example-project".into());
        schema.review_tuple(
            &[LayerValue::new(layer, json!({"delegated_providers": list}))],
            &ValidationContext::new(crate::DEFAULT_MODULE_ID, project_id),
        )
    };
    for list in [json!([]), json!(["9:gateway", "example", "example"])] {
        assert_eq!(
            review(Layer::Project, list.clone()).unwrap().effective["delegated_providers"],
            list
        );
        for layer in [Layer::User, Layer::Workspace] {
            assert!(review(layer, list.clone()).is_err());
        }
    }
    for value in [
        json!(false),
        json!(null),
        json!([7]),
        json!([""]),
        json!(["example/model"]),
        json!(["a b"]),
        json!(["a\u{85}b"]),
    ] {
        assert!(
            review(Layer::Project, value.clone()).is_err(),
            "accepted {value}"
        );
    }
}

#[test]
fn schema_publishes_titled_account_choices_and_inheriting_overrides() {
    use serde_json::Value;

    let schema: Value = serde_json::from_str(&super::routing_config_schema()).unwrap();
    let global = &schema["$defs"]["DefaultAccountsPolicy"]["properties"];
    let provider = &schema["$defs"]["ProviderAccountsPolicy"]["properties"];
    for fields in [global, provider] {
        for (field, expected) in [
            (
                "strategy",
                &[
                    ("sticky", "Keep conversations on their account"),
                    ("hybrid", "Keep conversations, spread new ones"),
                    ("round_robin", "Spread every run"),
                    ("ordered", "Fixed order"),
                ][..],
            ),
            (
                "ordered",
                &[
                    ("main-first", "Main accounts first"),
                    ("fallback-first", "Fallback accounts first"),
                ][..],
            ),
        ] {
            let node = &fields[field];
            assert_eq!(node["type"], "string", "{field}");
            let choices = node["oneOf"]
                .as_array()
                .unwrap_or_else(|| panic!("{field} must have a oneOf choice list"));
            assert_eq!(choices.len(), expected.len(), "{field}");
            for (choice, &(value, title)) in choices.iter().zip(expected) {
                assert_eq!(choice["const"], value, "{field}");
                assert_eq!(choice["title"], title, "{field}");
                assert!(choice["description"]
                    .as_str()
                    .is_some_and(|s| !s.is_empty()));
                if value == "ordered" {
                    assert_eq!(
                        choice["description"],
                        "Use the first available account in the list for new chats and keep each chat on its account until it must move."
                    );
                }
            }
        }
    }
    for field in global.as_object().unwrap().keys() {
        let node = &provider[field];
        assert!(node.get("default").is_none(), "{field}");
        assert_eq!(node["x-ck-required"], false, "{field}");
        assert!(
            node["deprecated"] == true
                || node["description"]
                    .as_str()
                    .unwrap()
                    .ends_with("Leave unset to use the default account setting."),
            "{field}"
        );
        assert_eq!(
            global[field].get("default").is_some(),
            !matches!(
                field.as_str(),
                "hold_when_reset_within" | "soft_quota_remaining_percent" | "unknown_reset_retry"
            ),
            "{field}"
        );
    }
    assert_eq!(provider["metered_fallback"]["default"], false);
}

#[test]
fn weekly_reserve_schema_is_live_expert_user_only_and_bounded() {
    use serde_json::{json, Value};

    let schema: Value = serde_json::from_str(&super::routing_config_schema()).unwrap();
    let field = |policy: &str| &schema["$defs"][policy]["properties"]["weekly_reserve_percent"];
    let global = field("DefaultAccountsPolicy");
    let provider = field("ProviderAccountsPolicy");
    for node in [global, provider] {
        assert_eq!(node["type"], "number");
        assert_eq!(node["minimum"].as_f64(), Some(0.0));
        assert_eq!(node["maximum"].as_f64(), Some(100.0));
        assert_eq!(node["x-ck-apply"], "live");
        assert_eq!(node["x-ck-layers"], json!(["user"]));
        assert!(node["description"].as_str().unwrap().len() < 120);
    }
    assert_eq!(global["default"].as_f64(), Some(1.0));
    assert_eq!(global["x-ck-level"], "expert");
    assert!(provider.get("default").is_none());
    assert!(provider.get("x-ck-level").is_none());
    assert_eq!(
        provider["x-ck-inherits"],
        "/accounts/weekly_reserve_percent"
    );
}

#[test]
fn provider_account_fields_declare_their_global_fallbacks() {
    let schema: serde_json::Value = serde_json::from_str(&super::routing_config_schema()).unwrap();
    let global = schema["$defs"]["DefaultAccountsPolicy"]["properties"]
        .as_object()
        .unwrap();
    let provider = schema["$defs"]["ProviderAccountsPolicy"]["properties"]
        .as_object()
        .unwrap();
    for (field, target) in global {
        let node = &provider[field];
        assert_eq!(
            node["x-ck-inherits"],
            format!("/accounts/{field}"),
            "{field}"
        );
        assert_eq!(node["x-ck-required"], false, "{field}");
        assert!(node.get("default").is_none(), "{field}");
        for key in ["type", "enum", "x-ck-ordering", "oneOf"] {
            assert_eq!(node.get(key), target.get(key), "{field}: {key}");
        }
    }
    assert!(provider["metered_fallback"].get("x-ck-inherits").is_none());
    assert_eq!(provider["metered_fallback"]["default"], false);
}

#[test]
fn settings_levels_pin_routing_display_tiers() {
    use serde_json::Value;

    let schema: Value = serde_json::from_str(&super::routing_config_schema()).unwrap();
    // Building the schema runs subc-config's level rule over every tagged
    // setting: it refuses an unknown level and a field simpler than its group.
    subc_client_rs::config::Schema::new(schema.clone())
        .expect("the tagged routing settings schema must satisfy the level rule");
    assert!(schema["$defs"]["DefaultAccountsPolicy"]["properties"]
        .get("metered_fallback")
        .is_none());

    // Read each setting the way the desktop Settings page does: the nearest
    // declared level above it, resolving the shared group definitions the
    // schema points at, defaulting to advanced when nothing is tagged.
    fn effective_level(schema: &Value, path: &str) -> String {
        fn resolve<'a>(schema: &'a Value, node: &'a Value) -> &'a Value {
            if let Some(reference) = node.get("$ref").and_then(Value::as_str) {
                let target = reference
                    .strip_prefix('#')
                    .expect("settings schema references stay local");
                return resolve(
                    schema,
                    schema
                        .pointer(target)
                        .expect("settings schema references resolve"),
                );
            }
            node
        }
        let mut node = schema;
        let mut level = "advanced".to_owned();
        for segment in path.split('.') {
            node = resolve(schema, node);
            node = node
                .get("properties")
                .and_then(|properties| properties.get(segment))
                .unwrap_or_else(|| panic!("settings schema has no setting {path}"));
            if let Some(declared) = node.get("x-ck-level").and_then(Value::as_str) {
                level = declared.to_owned();
            }
        }
        level
    }

    for (path, expected) in [
        ("accounts", "simple"),
        ("accounts.paid_credits", "simple"),
        ("accounts.order", "advanced"),
        ("accounts.ordered", "advanced"),
        ("accounts.strategy", "advanced"),
        ("accounts.floors", "expert"),
        ("accounts.soft_quota_remaining_percent", "expert"),
        ("accounts.unknown_reset_retry", "expert"),
        ("accounts.hold_when_reset_within", "expert"),
        ("accounts.max_hold", "expert"),
        ("consumers", "advanced"),
        ("models", "advanced"),
        ("providers", "advanced"),
        ("runners", "advanced"),
        ("panels", "advanced"),
        ("concurrency", "advanced"),
        ("concurrency.enforcement_enabled", "expert"),
        ("retention", "advanced"),
        ("retention.model_route_decisions_days", "advanced"),
        ("retention.model_route_decisions_full_detail_days", "expert"),
        (
            "retention.model_route_decisions_full_detail_sample_one_in",
            "expert",
        ),
        ("catalog", "expert"),
        ("catalog.poll_ms", "expert"),
        ("demand_exponent", "expert"),
        ("quality_at_100", "advanced"),
        ("overqualification", "expert"),
        ("min_best_effort_adequacy", "expert"),
        ("consecutive_terminal_failure_threshold", "expert"),
        ("pin_origin_callers", "expert"),
        ("quota_model_pools", "expert"),
        ("subscription_multipliers", "expert"),
        ("consumer_priorities", "expert"),
        ("head_agents", "expert"),
    ] {
        assert_eq!(effective_level(&schema, path), expected, "{path}");
    }
    for kind in [
        "audit",
        "design_review",
        "diagnose",
        "evaluate",
        "explain",
        "spec",
        "lab",
    ] {
        let panel = format!("panels.{kind}");
        assert_eq!(effective_level(&schema, &panel), "advanced", "{panel}");
        for field in ["by", "extra", "extra_by", "floor", "top_k"] {
            let path = format!("{panel}.{field}");
            assert_eq!(effective_level(&schema, &path), "expert", "{path}");
        }
    }
}
