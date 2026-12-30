//! Translate the Serde shape into the daemon's settings schema vocabulary.

use super::{RoutingConfigFile, DEFAULT_CATALOG_POLL_MS};
use serde_json::{json, Map, Value};
use striatum_core::accounts::AllocatorPolicy;
use striatum_core::{
    DEFAULT_CONSECUTIVE_TERMINAL_FAILURE_THRESHOLD, DEFAULT_DEMAND_EXPONENT,
    MIN_BEST_EFFORT_ADEQUACY,
};

const PROVIDER: &str = r"^[^/\s]+$";

pub(super) fn render() -> String {
    let mut schema = schemars::schema_for!(RoutingConfigFile).to_value();
    let mut defs = schema.as_object_mut().unwrap().remove("$defs").unwrap();
    let defs = defs.as_object_mut().unwrap();

    // Inline scalar definitions so the field's description and absence policy
    // apply where it appears. Keep shared record shapes in one definition.
    let scalar_defs: Map<_, _> = defs
        .iter()
        .filter(|(_, node)| node["type"] != "object")
        .map(|(name, node)| (name.clone(), node.clone()))
        .collect();
    defs.retain(|name, _| !scalar_defs.contains_key(name));
    reshape(&mut schema, &scalar_defs, "", "");
    for (name, node) in defs.iter_mut() {
        reshape(node, &scalar_defs, name, "");
    }
    allow_project_consumers(&mut schema, defs);
    allow_project_model_limits(&mut schema, defs);
    let delegated = &mut schema["properties"]["delegated_providers"];
    delegated["x-ck-layers"] = json!(["project"]);
    delegated["items"]["x-ck-layers"] = json!(["project"]);
    delegated["items"]["pattern"] = json!(PROVIDER);
    apply_levels(&mut schema, defs);
    apply_fleet_settings(&mut schema);
    schema["$defs"] = json!(defs);
    strip_unenforced_keywords(&mut schema);
    declare_personal_models(&mut schema);
    serde_json::to_string_pretty(&schema).unwrap() + "\n"
}

fn declare_personal_models(schema: &mut Value) {
    // The orders are validated as JSON, but the settings page still needs the
    // same metadata on their fields as it does on other settings.
    let mut field = super::personal_models::schema();
    let mut defs = field.as_object_mut().unwrap().remove("$defs").unwrap();
    let scalars = Map::new();
    reshape(&mut field, &scalars, "", "personal_models");
    annotate(&mut field, None, false);
    let existing = schema["$defs"].as_object_mut().unwrap();
    for (name, def) in defs.as_object_mut().unwrap() {
        reshape(def, &scalars, name, "");
        if def["type"] == "object" {
            // The settings validator's JSON grammar refuses this keyword.
            // These records already reject unknown keys with additionalProperties.
            assert_eq!(def["additionalProperties"], false, "{name}");
            def.as_object_mut().unwrap().remove("unevaluatedProperties");
        }
        assert!(
            existing.insert(name.clone(), def.take()).is_none(),
            "duplicate settings definition {name}"
        );
    }
    schema["properties"]["personal_models"] = field;
}

fn strip_unenforced_keywords(schema: &mut Value) {
    let Some(node) = schema.as_object_mut() else {
        return;
    };
    if node.get("x-ck-kind") == Some(&json!("json")) {
        return;
    }
    if node
        .get("format")
        .and_then(Value::as_str)
        .is_some_and(|format| format.starts_with("uint"))
    {
        node.entry("minimum").or_insert(json!(0));
    }
    for key in [
        "minProperties",
        "maxProperties",
        "dependentRequired",
        "dependentSchemas",
        "prefixItems",
        "contains",
        "minContains",
        "maxContains",
        "unevaluatedItems",
        "multipleOf",
        "format",
        "contentEncoding",
        "contentMediaType",
        "contentSchema",
        "readOnly",
        "writeOnly",
        "$id",
        "$anchor",
        "$dynamicAnchor",
        "$vocabulary",
        "definitions",
        "dependencies",
        "$recursiveAnchor",
        "$recursiveRef",
        "additionalItems",
    ] {
        node.remove(key);
    }
    // Only visit schema positions: defaults and property names are user data.
    for key in ["$defs", "properties", "patternProperties"] {
        if let Some(Value::Object(children)) = node.get_mut(key) {
            for child in children.values_mut() {
                strip_unenforced_keywords(child);
            }
        }
    }
    for key in [
        "items",
        "additionalProperties",
        "unevaluatedProperties",
        "propertyNames",
        "not",
        "if",
        "then",
        "else",
    ] {
        if let Some(child) = node.get_mut(key) {
            strip_unenforced_keywords(child);
        }
    }
    for key in ["allOf", "anyOf", "oneOf"] {
        if let Some(Value::Array(children)) = node.get_mut(key) {
            for child in children {
                strip_unenforced_keywords(child);
            }
        }
    }
}

fn permit(node: &mut Value) {
    node["x-ck-layers"] = json!(["user", "workspace", "project"]);
}

fn allow_project_consumers(schema: &mut Value, defs: &mut Map<String, Value>) {
    // The gate checks the layer at each step of a path. Open the containers
    // needed to reach these fields but keep policy fields inside them user-only.
    let consumers = &mut schema["properties"]["consumers"];
    permit(consumers);
    permit(&mut consumers["patternProperties"][r"^\S+$"]);
    let consumer = defs.get_mut("ConsumerPolicy").unwrap();
    permit(consumer);
    let fields = &mut consumer["properties"];
    permit(&mut fields["service_tier"]);
    permit(&mut fields["service_tiers"]);
    permit(&mut fields["service_tiers"]["patternProperties"][r"^\S+$"]);
    permit(&mut fields["runners"]);
    let item = &mut fields["runners"]["items"];
    permit(item);
    item["$ref"] = json!("#/$defs/ConsumerRunnerPolicy");

    // Global runner enrollment uses the same shape, but none of its fields
    // can be set by a workspace or project.
    let mut runner = defs["RunnerPolicy"].clone();
    permit(&mut runner);
    for field in ["module", "harness", "routes"] {
        permit(&mut runner["properties"][field]);
    }
    permit(&mut runner["properties"]["routes"]["items"]);
    defs.insert("ConsumerRunnerPolicy".into(), runner);
}

fn allow_project_model_limits(schema: &mut Value, defs: &mut Map<String, Value>) {
    fn permit_entries(node: &mut Value) {
        permit(node);
        for child in node["patternProperties"]
            .as_object_mut()
            .unwrap()
            .values_mut()
        {
            permit(child);
        }
    }

    permit(&mut schema["properties"]["model_limits"]);
    // The daemon checks layer permissions at every step, so the Alfonso
    // branch needs user-only definitions all the way down to the token fields.
    let mut alfonso_rule = defs["ModelLimitRule"].clone();
    let alfonso_workload = defs["TokenLimits"].clone();
    let workloads = alfonso_rule["properties"]["workloads"]["patternProperties"]
        .as_object_mut()
        .unwrap();
    for entry in workloads.values_mut() {
        entry["$ref"] = json!("#/$defs/AlfonsoTokenLimits");
    }
    defs.insert("AlfonsoModelLimitRule".into(), alfonso_rule);
    defs.insert("AlfonsoTokenLimits".into(), alfonso_workload);
    let limits = &mut defs["ModelLimits"];
    for alfonso in limits["properties"]["alfonsos"]["patternProperties"]
        .as_object_mut()
        .unwrap()
        .values_mut()
    {
        for entry in alfonso["patternProperties"]
            .as_object_mut()
            .unwrap()
            .values_mut()
        {
            entry["$ref"] = json!("#/$defs/AlfonsoModelLimitRule");
        }
    }
    permit_entries(limits);
    let rule = &mut defs["ModelLimitRule"];
    permit(rule);
    permit(&mut rule["properties"]["context_tokens"]);
    permit(&mut rule["properties"]["output_tokens"]);
    permit_entries(&mut rule["properties"]["workloads"]);
    let workload = &mut defs["TokenLimits"];
    permit(workload);
    permit(&mut workload["properties"]["context_tokens"]);
    permit(&mut workload["properties"]["output_tokens"]);
}

fn apply_levels(schema: &mut Value, defs: &mut Map<String, Value>) {
    // The desktop Settings page reads `x-ck-level` to place each setting under
    // its Simple, Advanced or Expert switch. A setting inherits the nearest
    // tagged group above it, so each group carries the everyday level while
    // its fields repeat that level or opt into a more technical one. A field
    // may never declare a simpler level than its group.
    for (name, level) in [
        ("accounts", "simple"),
        ("consumers", "advanced"),
        ("delegated_providers", "advanced"),
        ("model_limits", "advanced"),
        ("models", "advanced"),
        ("providers", "advanced"),
        ("runners", "advanced"),
        ("panels", "advanced"),
        ("concurrency", "advanced"),
        ("retention", "advanced"),
        ("catalog", "expert"),
        ("overqualification", "expert"),
        ("demand_exponent", "expert"),
        ("quality_at_100", "advanced"),
        ("paid_keys", "advanced"),
        ("min_best_effort_adequacy", "expert"),
        ("consecutive_terminal_failure_threshold", "expert"),
        ("pin_origin_callers", "expert"),
        ("purchased_credit_for", "expert"),
        ("quota_model_pools", "expert"),
        ("subscription_multipliers", "expert"),
        ("consumer_priorities", "expert"),
        ("head_agents", "expert"),
    ] {
        tag_setting(schema, &["properties", name], level);
    }
    for (name, level) in [
        ("paid_credits", "simple"),
        ("order", "advanced"),
        ("ordered", "advanced"),
        ("strategy", "advanced"),
        ("floors", "expert"),
        ("weekly_reserve_percent", "expert"),
        ("soft_quota_remaining_percent", "expert"),
        ("unknown_reset_retry", "expert"),
        ("hold_when_reset_within", "expert"),
        ("max_hold", "expert"),
    ] {
        tag_group_setting(defs, "DefaultAccountsPolicy", name, level);
    }
    tag_group_setting(defs, "CapSettings", "enforcement_enabled", "expert");
    for name in [
        "model_route_decisions_full_detail_days",
        "model_route_decisions_full_detail_sample_one_in",
    ] {
        tag_group_setting(defs, "RetentionSection", name, "expert");
    }
    for name in ["by", "extra", "extra_by", "floor", "top_k"] {
        tag_group_setting(defs, "PanelPolicy", name, "expert");
    }
}

fn apply_fleet_settings(schema: &mut Value) {
    let properties = schema["properties"].as_object_mut().unwrap();
    for name in [
        "accounts",
        "consecutive_terminal_failure_threshold",
        "consumer_priorities",
        "consumers",
        "demand_exponent",
        "head_agents",
        "min_best_effort_adequacy",
        "model_limits",
        "models",
        "overqualification",
        "paid_keys",
        "panels",
        "providers",
        "quality_at_100",
        "quota_model_pools",
        "subscription_multipliers",
    ] {
        let setting = properties
            .get_mut(name)
            .unwrap_or_else(|| panic!("settings schema has no {name} setting"));
        setting["x-ck-fleet"] = json!(true);
    }
}

/// Tag one named setting below the schema root, failing loudly when the path
/// is missing so a renamed setting cannot silently lose its display tier.
fn tag_setting(schema: &mut Value, path: &[&str], level: &str) {
    let mut node = schema;
    for key in path {
        node = node
            .get_mut(*key)
            .unwrap_or_else(|| panic!("settings schema has no {}", path.join(".")));
    }
    node["x-ck-level"] = json!(level);
}

/// Tag one field of a shared `$defs` group.
fn tag_group_setting(defs: &mut Map<String, Value>, group: &str, name: &str, level: &str) {
    let properties = defs
        .get_mut(group)
        .and_then(|def| def.get_mut("properties"))
        .and_then(Value::as_object_mut)
        .unwrap_or_else(|| panic!("settings schema has no {group} group"));
    let node = properties
        .get_mut(name)
        .unwrap_or_else(|| panic!("settings schema group {group} has no setting {name}"));
    node["x-ck-level"] = json!(level);
}

fn reshape(node: &mut Value, scalars: &Map<String, Value>, owner: &str, field: &str) {
    let node = node.as_object_mut().unwrap();
    if let Some(kind) = node.get_mut("type") {
        if let Some(types) = kind.as_array_mut() {
            types.retain(|kind| kind != "null");
            if types.len() == 1 {
                *kind = types.pop().unwrap();
            }
        }
    }
    if let Some(variants) = node.remove("anyOf") {
        let variants = variants.as_array().unwrap();
        assert_eq!(
            variants.len(),
            2,
            "unexpected alternatives at {owner}.{field}"
        );
        assert_eq!(
            variants[1]["type"], "null",
            "unexpected union at {owner}.{field}"
        );
        node.extend(variants[0].as_object().unwrap().clone());
    }
    if let Some(reference) = node.get("$ref").and_then(Value::as_str) {
        if let Some(scalar) = scalars.get(reference.strip_prefix("#/$defs/").unwrap()) {
            node.remove("$ref");
            for (key, value) in scalar.as_object().unwrap() {
                node.entry(key.clone()).or_insert_with(|| value.clone());
            }
        }
    }
    if node.get("default").is_some_and(Value::is_null) {
        node.remove("default");
    }
    if let Some(Value::Object(default)) = node.get_mut("default") {
        // Serde serializes unset fields of default records as null. They
        // belong in neither the declared default nor the effective settings.
        remove_unset(default);
    }
    if let Some(default) = effective_default(owner, field) {
        node.insert("default".into(), default);
    }
    if matches!(owner, "DefaultAccountsPolicy" | "ProviderAccountsPolicy") {
        account_field(node, owner, field);
    }
    match (owner, field) {
        ("SynthesizerPin", "model") => {
            node.insert("x-ck-kind".into(), json!("model_ref"));
        }
        ("" | "CapSettings", "models") => {
            node.insert("x-ck-key-kind".into(), json!("model_ref"));
        }
        _ => {}
    }
    if matches!(
        field,
        "max_hold" | "hold_when_reset_within" | "unknown_reset_retry"
    ) {
        // The duration parser accepts a leading '+' and the three unit suffixes.
        node.insert("pattern".into(), json!(r"^\+?[0-9]+[smh]$"));
        node.insert("x-ck-kind".into(), json!("duration"));
    }

    if node.get("type").is_some_and(|kind| kind == "object") {
        node.insert("unevaluatedProperties".into(), json!(false));
    }
    if node
        .get("additionalProperties")
        .is_some_and(Value::is_object)
    {
        let (pattern, description) = map_entry(owner, field);
        let mut child = node.remove("additionalProperties").unwrap();
        reshape(&mut child, scalars, owner, "*");
        annotate(&mut child, Some(description), false);
        if let Some(title) = match (owner, field) {
            ("ModelLimits", "" | "*") => Some("Provider or model limit"),
            ("ModelLimits", "alfonsos") => Some("Alfonso limits"),
            ("ModelLimitRule", "workloads") => Some("Workload limit"),
            _ => None,
        } {
            child["title"] = json!(title);
        }
        node.insert("patternProperties".into(), json!({ pattern: child }));
    }
    if let Some(item) = node.get_mut("items") {
        reshape(item, scalars, owner, "*");
        annotate(item, Some(item_description(owner, field)), false);
        if (owner, field) == ("ConsumerPolicy", "ladder") {
            item["x-ck-kind"] = json!("model_ref");
            node.insert("x-ck-ordered".into(), json!(true));
        }
    }
    let required = node.get("required").cloned().unwrap_or_default();
    if let Some(Value::Object(fields)) = node.get_mut("properties") {
        for (key, child) in fields {
            reshape(child, scalars, owner, key);
            annotate(
                child,
                None,
                required
                    .as_array()
                    .is_some_and(|keys| keys.contains(&json!(key))),
            );
        }
    }
}

fn account_field(node: &mut Map<String, Value>, owner: &str, field: &str) {
    if owner == "ProviderAccountsPolicy" && !matches!(field, "" | "*" | "metered_fallback") {
        // A missing override inherits the operator's current global setting.
        node.remove("default");
        node.insert("x-ck-inherits".into(), json!(format!("/accounts/{field}")));
        // A retired setting has no default that leaving it unset could select.
        if node.get("deprecated") != Some(&json!(true)) {
            let description = node["description"].as_str().unwrap();
            node.insert(
                "description".into(),
                json!(format!(
                    "{description} Leave unset to use the default account setting."
                )),
            );
        }
    }

    let choices: &[(&str, &str, &str)] = match field {
        "strategy" => &[
            (
                "sticky",
                "Keep conversations on their account",
                "Keep each conversation on its account and start new conversations on the account with the most headroom.",
            ),
            (
                "hybrid",
                "Keep conversations, spread new ones",
                "Keep each conversation on its account and start new ones on the account with the fewest runs in progress.",
            ),
            (
                "round_robin",
                "Spread every run",
                "Put each run on the account with the fewest runs in progress, without keeping conversations together.",
            ),
            (
                "ordered",
                "Fixed order",
                "Use the first available account in the list for new chats and keep each chat on its account until it must move.",
            ),
        ],
        "ordered" => &[
            ("main-first", "Main accounts first", "Try accounts in the preferred order."),
            ("fallback-first", "Fallback accounts first", "Try accounts in reverse preferred order."),
        ],
        _ => return,
    };
    node.insert(
        "oneOf".into(),
        Value::Array(
            choices
                .iter()
                .map(|(value, title, description)| {
                    json!({
                        "const": value, "title": title, "description": description,
                    })
                })
                .collect(),
        ),
    );
}

fn remove_unset(object: &mut Map<String, Value>) {
    object.retain(|_, value| !value.is_null());
    for value in object.values_mut() {
        if let Value::Object(child) = value {
            remove_unset(child);
        }
    }
}

fn annotate(node: &mut Value, description: Option<&str>, required: bool) {
    if let Some(description) = description {
        node["description"] = json!(description);
    }
    node["x-ck-apply"] = json!("live");
    node["x-ck-layers"] = json!(["user"]);
    if node.get("default").is_none() {
        node["x-ck-required"] = json!(required);
    }
}

// Serde preserves omissions in the accounts, catalog, and retention sections
// so routing can apply its defaults and provider overrides. Publish the resolved
// values for both the groups and their fields without changing the loader.
pub(super) fn account_defaults() -> Value {
    let policy = AllocatorPolicy::default();
    json!({
        "strategy": policy.strategy,
        "order": policy.account_order,
        "ordered": if policy.fallback_first { "fallback-first" } else { "main-first" },
        "floors": policy.pool_floors,
        "weekly_reserve_percent": policy.reserve_seven_day,
        "max_hold": format!("{}s", policy.max_hold_s),
        "paid_credits": policy.paid_credits,
    })
}

pub(super) fn catalog_defaults() -> Value {
    json!({ "poll_ms": DEFAULT_CATALOG_POLL_MS })
}

pub(super) fn retention_defaults() -> Value {
    let windows = crate::retention::RetentionWindows::default();
    json!({
        "account_selection_days": windows.account_selection_days,
        "account_observation_days": windows.account_observation_days,
        "model_route_decisions_days": windows.model_route_decisions_days,
        "model_route_decisions_full_detail_days": windows.model_route_decisions_full_detail_days,
        "model_route_decisions_full_detail_sample_one_in": windows.model_route_decisions_full_detail_sample_one_in,
        "model_route_usage_days": windows.model_route_usage_days,
    })
}

fn effective_default(owner: &str, field: &str) -> Option<Value> {
    Some(match (owner, field) {
        ("", "consecutive_terminal_failure_threshold") => {
            json!(DEFAULT_CONSECUTIVE_TERMINAL_FAILURE_THRESHOLD)
        }
        ("", "demand_exponent") => json!(DEFAULT_DEMAND_EXPONENT),
        ("", "min_best_effort_adequacy") => json!(MIN_BEST_EFFORT_ADEQUACY),
        ("", "subscription_multipliers") => json!({}),
        ("CatalogSection", field) => return catalog_defaults().get(field).cloned(),
        ("DefaultAccountsPolicy", field) => return account_defaults().get(field).cloned(),
        ("ProviderPolicy", "prompt_cache") => json!(true),
        ("ProviderPolicy", "keep_free_percent") => {
            json!(striatum_core::RoutePricing::default().keep_free_percent(""))
        }
        ("RetentionSection", field) => return retention_defaults().get(field).cloned(),
        _ => return None,
    })
}

fn map_entry(owner: &str, field: &str) -> (&'static str, &'static str) {
    const NAME: &str = r"^\S+$";
    const PROVIDER_AND_ID: &str = r"^[^/]+/.+$";
    // Match a provider or provider/model, except bare `alfonsos`. The named
    // property must not also match the rule pattern, even in validators that
    // apply both shapes to a matching key. Both regex dialects lack a shared
    // lookahead operator, so spell out the lengths and first differing letter.
    const LIMIT_KEY: &str = concat!(
        r"^(?:[^/\s]+/\S+|[^/\s]{1,7}|[^/\s]{9,}|",
        r"[^a/\s][^/\s]{7}|a[^l/\s][^/\s]{6}|al[^f/\s][^/\s]{5}|alf[^o/\s][^/\s]{4}|",
        r"alfo[^n/\s][^/\s]{3}|alfon[^s/\s][^/\s]{2}|alfons[^o/\s][^/\s]|alfonso[^s/\s])$"
    );
    match (owner, field) {
        ("", "consumer_priorities") => (NAME, "Scheduling priority for this consumer."),
        ("", "consumers") => (NAME, "Routing preferences for this consumer."),
        ("", "providers") => (PROVIDER, "Settings for this provider."),
        ("", "models") => (
            r"^[^/]*[^/\s][^/]*(?:/[^/]*[^/\s][^/]*)+$",
            "Overrides for this model or model variant.",
        ),
        ("", "subscription_multipliers") => (
            PROVIDER,
            "Positive number to divide this provider's estimated subscription cost by.",
        ),
        ("", "purchased_credit_for") => (
            PROVIDER,
            "The only tasks that may spend this provider's bought API credit, on runs that name its model. An empty list means no task.",
        ),
        ("ConsumerPolicy", "projects") => (r"^.+$", "Model preference in this project."),
        ("ConsumerPolicy", "service_tiers") => (NAME, "Service speed for this provider or model."),
        ("ModelLimits", "" | "*") => (LIMIT_KEY, "Token limits for this provider or model."),
        ("ModelLimits", "alfonsos") => (NAME, "Limits for calls attributed to this Alfonso."),
        ("ModelLimitRule", "workloads") => (
            r"^[^.\s]+(?:\.[^.\s]+)*$",
            "Token limits for this consumer and its dotted descendants.",
        ),
        ("CapSettings", "providers") => (PROVIDER, "Request limit for this provider."),
        ("CapSettings", "plans") => (PROVIDER_AND_ID, "Request limit for this plan."),
        ("CapSettings", "models") => (PROVIDER_AND_ID, "Request limit for this model."),
        ("CapSettings", "accounts") => (PROVIDER_AND_ID, "Request limit for this account."),
        _ => panic!("choose an ID pattern for {owner}.{field}"),
    }
}

fn item_description(owner: &str, field: &str) -> &'static str {
    match (owner, field) {
        ("", "personal_models") => "Model orders for one app profile.",
        ("PersonalModelProfile", "projects") => "Model orders for one project.",
        ("PersonalModelProfile" | "PersonalModelProject", "choices") => {
            "The models to try for one background task, in order."
        }
        ("", "delegated_providers") => "Exact serving provider ID, with no slash or whitespace.",
        ("", "pin_origin_callers") => "Full identity of one trusted caller.",
        ("", "head_agents") => "Name of one agent allowed to use reserved quota.",
        // The items of a root map's entries: today only `purchased_credit_for`
        // has list-valued entries.
        ("", "*") => "One task name, matched exactly; its dotted subgroups are not included.",
        ("", "quota_model_pools") => {
            "One additional quota pool and the model prefix it applies to."
        }
        ("" | "ConsumerPolicy", "runners") => "One module that can run the selected model.",
        ("ProviderAccountsPolicy" | "DefaultAccountsPolicy", "order") => {
            "One account ID in preference order."
        }
        ("ProviderAccountsPolicy" | "DefaultAccountsPolicy", "floors") => {
            "Minimum remaining quota for one pool or window."
        }
        ("ProviderPolicy", "models") => "One model this provider may serve.",
        (
            "ProviderPolicy" | "ModelFactOverride",
            "only_for" | "not_for" | "pin_only_for" | "automatic_for",
        ) => "One consumer name, including its dotted subgroups.",
        ("ConsumerPolicy", "ladder") => "Choose a model and optionally set its reasoning effort.",
        ("RunnerPolicy", "routes") => {
            "One route or group of routes, as provider, provider/model, or provider/model/variant."
        }
        ("RunnerPolicy" | "ConsumerPolicy", "tool_capabilities") => "One tool capability tag.",
        _ => panic!("describe one item of {owner}.{field}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stripping_preserves_json_values_unsigned_bounds_and_data() {
        let mut schema = json!({
            "properties": {
                "format": {"format": "uint64"},
                "bounded": {"format": "uint8", "minimum": 7},
                "json": {"x-ck-kind": "json", "format": "uint32", "properties": {
                    "nested": {"writeOnly": true}
                }},
                "kept": {"deprecated": true, "default": {"format": "value"}},
                "nested": {"items": {"format": "double"}}
            }
        });
        let json_value = schema["properties"]["json"].clone();
        strip_unenforced_keywords(&mut schema);
        assert_eq!(schema["properties"]["format"], json!({"minimum": 0}));
        assert_eq!(schema["properties"]["bounded"], json!({"minimum": 7}));
        assert_eq!(schema["properties"]["json"], json_value);
        assert_eq!(
            schema["properties"]["kept"],
            json!({
                "deprecated": true, "default": {"format": "value"}
            })
        );
        assert_eq!(schema["properties"]["nested"]["items"], json!({}));

        let mut all_keywords = json!({});
        for key in UNENFORCED_KEYWORDS {
            all_keywords[*key] = json!(true);
        }
        strip_unenforced_keywords(&mut all_keywords);
        assert_eq!(all_keywords, json!({}));
    }

    #[test]
    fn emitted_schema_has_no_unenforced_keywords_outside_json_values() {
        fn walk(value: &Value, path: &str) {
            match value {
                Value::Object(object) => {
                    if object.get("x-ck-kind") == Some(&json!("json")) {
                        return;
                    }
                    for (key, child) in object {
                        assert!(
                            !UNENFORCED_KEYWORDS.contains(&key.as_str()),
                            "unenforced keyword {key} at {path}"
                        );
                        walk(child, &format!("{path}/{key}"));
                    }
                }
                Value::Array(items) => {
                    for (index, child) in items.iter().enumerate() {
                        walk(child, &format!("{path}/{index}"));
                    }
                }
                _ => {}
            }
        }

        let schema: Value = serde_json::from_str(&render()).unwrap();
        walk(&schema, "");
    }

    #[test]
    fn object_defaults_match_child_defaults_throughout_schema() {
        fn walk(schema: &Value, node: &Value, path: &str, mismatches: &mut Vec<String>) {
            let Some(object) = node.as_object() else {
                if let Some(items) = node.as_array() {
                    for (index, item) in items.iter().enumerate() {
                        walk(schema, item, &format!("{path}/{index}"), mismatches);
                    }
                }
                return;
            };
            let shape = match node.get("$ref").and_then(Value::as_str) {
                Some(reference) => schema
                    .pointer(reference.strip_prefix('#').unwrap())
                    .unwrap(),
                None => node,
            };
            if let (Some(default), Some(fields)) =
                (node.get("default"), shape["properties"].as_object())
            {
                for (field, child) in fields {
                    let expected = child.get("default");
                    let actual = default.get(field);
                    if actual != expected {
                        mismatches.push(format!(
                            "{path}/{field}: expected {expected:?}, found {actual:?}"
                        ));
                    }
                }
            }
            for (key, child) in object {
                match key.as_str() {
                    "$defs" | "properties" | "patternProperties" => {
                        for (name, entry) in child.as_object().unwrap() {
                            walk(schema, entry, &format!("{path}/{key}/{name}"), mismatches);
                        }
                    }
                    "items"
                    | "additionalProperties"
                    | "unevaluatedProperties"
                    | "propertyNames"
                    | "not"
                    | "if"
                    | "then"
                    | "else"
                    | "allOf"
                    | "anyOf"
                    | "oneOf" => {
                        walk(schema, child, &format!("{path}/{key}"), mismatches);
                    }
                    _ => {}
                }
            }
        }

        let schema: Value = serde_json::from_str(&render()).unwrap();
        let mut mismatches = Vec::new();
        walk(&schema, &schema, "", &mut mismatches);
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    }

    const UNENFORCED_KEYWORDS: &[&str] = &[
        "minProperties",
        "maxProperties",
        "dependentRequired",
        "dependentSchemas",
        "prefixItems",
        "contains",
        "minContains",
        "maxContains",
        "unevaluatedItems",
        "multipleOf",
        "format",
        "contentEncoding",
        "contentMediaType",
        "contentSchema",
        "readOnly",
        "writeOnly",
        "$id",
        "$anchor",
        "$dynamicAnchor",
        "$vocabulary",
        "definitions",
        "dependencies",
        "$recursiveAnchor",
        "$recursiveRef",
        "additionalItems",
    ];
}
