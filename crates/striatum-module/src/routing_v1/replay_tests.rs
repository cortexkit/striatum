//! Baseline recordings pass through the real frame dispatcher. Only clocks,
//! generated IDs and scratch-directory names are controlled; replies and the
//! persistent effect tables are compared with checked-in observations.

use std::collections::BTreeMap;
use std::path::Path;

use cortexkit_role_routing_conformance::fixture;
use rusqlite::types::ValueRef;
use serde::Deserialize;
use serde_json::{json, Value};

use super::conformance_tests::{install_catalog, reserved, Harness, Route};
use super::dispatch_tests::configured;

#[path = "replay_tests/builtin_grades_delta_tests.rs"]
mod builtin_grades_delta;
#[path = "replay_tests/delayed_route_identity_tests.rs"]
mod delayed_route_identity;
#[path = "replay_tests/effort_delta_tests.rs"]
mod effort_delta;
#[path = "replay_tests/fusiform_media_wave_tests.rs"]
mod fusiform_media_wave;
#[path = "replay_tests/legacy_decode_tests.rs"]
mod legacy_decode;
#[path = "replay_tests/raw_decision_tests.rs"]
mod raw_decision;
#[path = "replay_tests/selection_identity_tests.rs"]
mod selection_identity;
#[path = "replay_tests/unresolved_outcome_tests.rs"]
mod unresolved_outcome;
pub(super) use effort_delta::cleared_catalog_fingerprint;

const NOW: i64 = 1_800_000_000_000;
const ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/fixtures/replay");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Corpus {
    cases: Vec<Case>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    name: String,
    body_source: String,
    #[serde(default)]
    config: Value,
    #[serde(default)]
    core: bool,
    #[serde(default)]
    project_id: Option<String>,
    steps: Vec<Step>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
    method: String,
    params: Value,
    #[serde(default)]
    runner: bool,
}

fn expand(value: &mut Value, bindings: &BTreeMap<String, Value>) {
    match value {
        Value::String(text) => {
            if let Some(bound) = bindings.get(text) {
                *value = bound.clone();
            } else {
                assert!(!text.starts_with('$'), "unbound replay value: {text}");
            }
        }
        Value::Array(values) => {
            for value in values {
                expand(value, bindings);
            }
        }
        Value::Object(values) => {
            for value in values.values_mut() {
                expand(value, bindings);
            }
        }
        _ => {}
    }
}

fn merge(target: &mut Value, patch: &Value) {
    if let (Some(target), Some(patch)) = (target.as_object_mut(), patch.as_object()) {
        for (key, value) in patch {
            merge(target.entry(key.clone()).or_insert(Value::Null), value);
        }
    } else {
        *target = patch.clone();
    }
}

#[path = "replay_tests/native_state/tests.rs"]
mod native_state;

pub(super) fn persistent_effects(harness: &Harness) -> Value {
    native_state::snapshot(harness)
}

pub(super) fn audit_state_writes(harness: &Harness, label: &str) -> impl Drop {
    native_state::audit_writes(harness, label)
}

pub(super) fn normalize_paths(value: Value, harness: &Harness) -> Value {
    let path = harness.store_path();
    let directory = path.parent().unwrap().to_str().unwrap();
    let scratch = cortexkit_test_support::scratch_root();
    serde_json::from_str(
        &value
            .to_string()
            .replace(directory, "<replay>")
            .replace(scratch.to_str().unwrap(), "<scratch>"),
    )
    .unwrap()
}

/// Requests in the core recording whose operations routing no longer serves,
/// with the number of recorded steps. The recorded requests and states stay as
/// they were; only the reply is compared as `unknown_method`.
const REMOVED_CORE_STEPS: &[(&str, usize)] = &[
    ("routing.available_models_text", 1),
    ("route.cooldown_status", 7),
    ("route.model_fact", 1),
    ("route.model_facts", 1),
];

fn answer_as_unknown_method(recorded: &mut Value, method: &str) -> usize {
    match recorded {
        Value::Array(values) => values
            .iter_mut()
            .map(|value| answer_as_unknown_method(value, method))
            .sum(),
        Value::Object(step) if step.get("method").is_some_and(|name| name == method) => {
            assert_eq!(step["frame_type"], "Response");
            step["frame_type"] = json!("Error");
            step["reply"] = json!({"code":"unknown_method",
                "message":format!("unknown method '{method}'")});
            1
        }
        Value::Object(members) => members
            .values_mut()
            .map(|value| answer_as_unknown_method(value, method))
            .sum(),
        _ => 0,
    }
}

async fn replay(file: &str) {
    let path = Path::new(ROOT).join(format!("{file}.requests.json"));
    let corpus: Corpus = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert!(!corpus.cases.is_empty(), "{} has no cases", path.display());
    let mut observations = Vec::new();
    let mut fingerprint = None;
    for case in corpus.cases {
        assert!(
            !case.body_source.is_empty(),
            "{} has no body source",
            case.name
        );
        assert!(!case.steps.is_empty(), "{} has no requests", case.name);
        let _clock = crate::InjectedClock::set(NOW as u64);
        let _inputs = striatum_store::replay::Inputs::new(NOW).install();
        let (harness, mut route) = configured().await;
        let _state_write_audit = (file == "report-outcomes")
            .then(|| audit_state_writes(&harness, &format!("report-outcomes-{}", case.name)));
        if case.core {
            let mut catalog = fixture::catalog();
            catalog.runners[0].module = "broca".into();
            catalog.runners[0].route_keys = catalog
                .models
                .iter()
                .map(|model| model.route_key())
                .collect();
            install_catalog(&harness, &catalog);
            harness.edit_config(|config| {
                for consumer in ["athena", "lab", "core", "mason", "sidekick"] {
                    config["consumers"][consumer] = json!({"owner": "prefrontal-core"});
                }
            });
            route = harness
                .bind(reserved("prefrontal-core"), case.project_id.as_deref())
                .await;
        }
        if !case.config.is_null() {
            harness.edit_config(|config| merge(config, &case.config));
        }
        if file == "report-outcomes" {
            let digest = cleared_catalog_fingerprint(&harness);
            assert_eq!(digest, builtin_grades_delta::CATALOG_FINGERPRINT);
            fingerprint = Some(digest);
        }
        let runner = harness.bind(reserved(fixture::RUNNER_ONE), None).await;
        let mut bindings = BTreeMap::from([("$consumer".into(), json!(fixture::SUMMARY))]);
        let mut steps = Vec::new();
        for step in case.steps {
            let mut params = step.params;
            expand(&mut params, &bindings);
            let (ty, reply) = if step.runner { &runner } else { &route }
                .call(&step.method, &params)
                .await;
            for key in ["decision_id", "decisionID"] {
                if let Some(id) = reply["result"][key].as_str() {
                    bindings.insert("$decision".into(), json!(id));
                }
            }
            if let Some(credential) = reply["result"]["account"]["credential_id"].as_str() {
                bindings.insert("$credential".into(), json!(credential));
            }
            steps.push(normalize_paths(
                json!({"method": step.method, "params": params,
                    "frame_type": format!("{ty:?}"), "reply": reply,
                    "state": persistent_effects(&harness)}),
                &harness,
            ));
        }
        observations
            .push(json!({"name": case.name, "body_source": case.body_source, "steps": steps}));
    }
    let observed = json!({"clock_ms": NOW, "cases": observations});
    assert_or_record_with_fingerprint(file, observed, fingerprint.as_deref());
}

pub(crate) fn assert_or_record(file: &str, observed: Value) {
    assert_or_record_with_fingerprint(file, observed, None);
}

pub(super) fn assert_or_record_with_fingerprint(
    file: &str,
    mut observed: Value,
    fingerprint: Option<&str>,
) {
    let native_frames = native_state::capture_for_comparison(file, &observed);
    let golden = Path::new(ROOT).join(format!("{file}.golden.json"));
    if std::env::var_os("PREFRONTAL_RECORD_ROUTING_REPLAY").is_some()
        || (file == "availability-public"
            && std::env::var_os("PREFRONTAL_RECORD_ROUTING_PUBLIC_AVAILABILITY").is_some())
        || (file == "head-choices-difference-9"
            && std::env::var_os("PREFRONTAL_RECORD_SHAPE_DIFFERENCES").is_some())
    {
        std::fs::write(
            &golden,
            format!("{}\n", serde_json::to_string_pretty(&observed).unwrap()),
        )
        .unwrap();
    } else {
        let mut expected: Value = serde_json::from_slice(&std::fs::read(&golden).unwrap()).unwrap();
        if file == "client-shapes" {
            let differences: Value = serde_json::from_slice(
                &std::fs::read(Path::new(ROOT).join("head-choices-difference-9.golden.json"))
                    .unwrap(),
            )
            .unwrap();
            for set in expected["sets"].as_array_mut().unwrap() {
                for body in set["bodies"].as_array_mut().unwrap() {
                    if body["method"] == "route.head_choices" {
                        let difference = differences
                            .as_array()
                            .unwrap()
                            .iter()
                            .find(|entry| entry["source"] == body["source"])
                            .unwrap();
                        assert_eq!(body["reply"]["code"], "not_permitted");
                        body["reply"] = difference["reply"].clone();
                        body["frame_type"] = difference["frame_type"].clone();
                    }
                }
            }
        }
        if file == "explain-spellings" {
            // This is a spelling probe, not captured client traffic. Bare
            // decision_id now names the public read, which cannot read an
            // older-surface decision. Keep the other five frozen spellings.
            let step = &mut expected["cases"][0]["steps"][3];
            assert!(step["params"]["decision_id"].is_string());
            step["frame_type"] = json!("Error");
            let refusal = cortexkit_role_routing::errors::Refusal::unknown_decision();
            step["reply"] = json!({"code":refusal.code.as_str(),"message":refusal.message,"detail":refusal.detail});
        }
        if file == "core" {
            project_removed_policy_members(&mut expected);
            for (method, steps) in REMOVED_CORE_STEPS {
                assert_eq!(
                    answer_as_unknown_method(&mut expected, method),
                    *steps,
                    "keep the recorded {method} requests"
                );
            }
        }
        if file == "client-shapes" {
            assert_eq!(
                answer_as_unknown_method(&mut expected, "route.model_facts"),
                1
            );
        }
        if file == "availability" {
            for case in expected["cases"].as_array_mut().unwrap() {
                assert!(case
                    .as_object_mut()
                    .unwrap()
                    .remove("cooldown_status")
                    .is_some());
            }
        }
        apply_report_outcome_difference(&mut expected);
        apply_fence_lifetime_difference(&mut expected);
        project_additive_shape_members(&mut observed, true);
        project_additive_shape_members(&mut expected, false);
        if file == "availability" {
            apply_availability_difference(&mut expected, false);
        }
        if let Some(frames) = native_frames {
            frames.restore_after_wire_projection(&mut observed, &mut expected);
            effort_delta::apply(
                file,
                &mut expected,
                builtin_grades_delta::before(
                    file,
                    fingerprint.expect("frozen state replay needs its catalog fingerprint"),
                ),
            );
            project_additive_pricing_members(&mut observed);
            project_additive_pricing_members(&mut expected);
        }
        project_resolved_limits(&mut observed, &expected);
        if file == "availability" {
            apply_availability_difference(&mut expected, true);
            for state in ["after_select", "state"] {
                let rows = observed["cases"][7]["launches"][2][state]["model_route_decisions"]
                    .as_array()
                    .unwrap();
                assert_eq!(rows.iter().map(|row| row["id"].as_str().unwrap()).collect::<Vec<_>>(),
                    ["dec_000000000001", "dec_000000000002", "dec_000000000003", "dec_000000000000"],
                    "catalog effort metadata must not reorder capacity-exhausted decisions in {state}");
            }
        }
        builtin_grades_delta::apply(file, &mut expected);
        if file == "report-outcomes" {
            expect_report_admission_attribution(&mut expected);
        }
        // The replayed settings state the defaults of the recording's time.
        observed = serde_json::from_str(&super::conformance_tests::with_recorded_digests(
            observed.to_string(),
        ))
        .unwrap();
        assert!(
            observed == expected,
            "routing replay differs: {file}: {}",
            first_difference("$", &observed, &expected)
        );
    }
}

fn expect_report_admission_attribution(expected: &mut Value) {
    // Both state snapshots include the admission made by the unscoped runner.
    // New admissions record that neither payer name was supplied; the capture
    // predates the member. Keep the recorded replies and other fields intact.
    let mut snapshots = 0;
    for case in expected["cases"].as_array_mut().unwrap() {
        for step in case
            .get_mut("steps")
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            for decision in step
                .get_mut("state")
                .and_then(|state| state.get_mut("account_decision"))
                .and_then(Value::as_array_mut)
                .into_iter()
                .flatten()
            {
                if decision["admission_id"] != "report-replay" {
                    continue;
                }
                let input = decision["context_json"]["continuation_input"]
                    .as_object_mut()
                    .unwrap();
                assert!(input
                    .insert("spending_attribution".into(), json!({}))
                    .is_none());
                snapshots += 1;
            }
        }
    }
    assert_eq!(snapshots, 2);
}

// Recordings without limits encode unknown output as zero or a window-sized
// value. Compare the remaining answer without rewriting the recording.
pub(super) fn project_resolved_limits(observed: &mut Value, expected: &Value) {
    match (observed, expected) {
        (Value::Array(observed), Value::Array(expected)) => {
            for (observed, expected) in observed.iter_mut().zip(expected) {
                project_resolved_limits(observed, expected);
            }
        }
        (Value::Object(observed), Value::Object(expected)) => {
            let select = observed.contains_key("route") && observed.contains_key("context_window");
            let admission = observed.contains_key("admission") && observed.contains_key("pin");
            let offer = observed.get("kind") == Some(&json!("offer"))
                && observed.contains_key("credential_id");
            if (select || admission || offer) && !expected.contains_key("limits") {
                if let Some(limits) = observed.remove("limits") {
                    let limits: cortexkit_role_routing::limits::ResolvedLimits =
                        serde_json::from_value(limits).unwrap();
                    assert!(limits.well_formed());
                    if select {
                        assert_eq!(
                            observed["context_window"],
                            json!(limits.context_tokens.unwrap_or(0))
                        );
                        assert_eq!(
                            observed["max_output_tokens"],
                            json!(limits.output_tokens.unwrap_or(0))
                        );
                        if limits.source.output_tokens.is_some_and(|source| {
                            source.from == cortexkit_role_routing::limits::LimitFrom::Fallback
                        }) {
                            if let Some(old) =
                                expected.get("max_output_tokens").and_then(Value::as_u64)
                            {
                                let window = expected.get("context_window").and_then(Value::as_u64);
                                if old == 0
                                    || window.is_some_and(|window| window > 0 && old >= window)
                                {
                                    observed.insert("max_output_tokens".into(), json!(old));
                                }
                            }
                        }
                    }
                }
            }
            for (key, observed) in observed {
                if let Some(expected) = expected.get(key) {
                    project_resolved_limits(observed, expected);
                }
            }
        }
        _ => {}
    }
}

pub(super) fn project_recorded_limits(bytes: &[u8], recording: &[u8]) -> Vec<u8> {
    let mut observed: Value = serde_json::from_slice(bytes).unwrap();
    let expected: Value = serde_json::from_slice(recording).unwrap();
    let before = observed.clone();
    project_resolved_limits(&mut observed, &expected);
    if observed == before {
        return bytes.to_vec();
    }
    assert_eq!(serde_json::to_vec(&before).unwrap(), bytes);
    serde_json::to_vec(&observed).unwrap()
}

// The frozen describe reply recorded members that had no effect, spending caps
// and the retry delay for an unknown reset, and two that can name a person's
// accounts and callers. Remove only those from the expected policies; the actual
// reply must omit them.
fn project_removed_policy_members(expected: &mut Value) {
    let mut projected = 0;
    for case in expected["cases"].as_array_mut().unwrap() {
        for step in case["steps"].as_array_mut().unwrap() {
            if step["method"] != "role.describe" {
                continue;
            }
            for policy in step["reply"]["result"]["account_policies"]
                .as_object_mut()
                .unwrap()
                .values_mut()
            {
                let policy = policy.as_object_mut().unwrap();
                assert_eq!(policy.remove("spend_budget"), Some(Value::Null));
                assert_eq!(policy.remove("spend_budget_reset_at_ms"), Some(Value::Null));
                assert!(policy
                    .remove("unknown_reset_retry_ms")
                    .is_some_and(|delay| delay.is_i64()));
                assert!(policy.remove("account_order").is_some());
                assert!(policy.remove("account_request_principals").is_some());
                projected += 1;
            }
        }
    }
    assert_eq!(projected, 4);
}

/// Keep captured requests and replies frozen, while declaring the changed
/// default diagnostic policy values. Actual admission timing is covered by
/// independent quota and per-kind atomic-probe regressions.
fn apply_fence_lifetime_difference(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            if fields.get("name").and_then(Value::as_str) == Some("failed-future-reset") {
                // This capture reports reset evidence against fresh headroom.
                // It now belongs to the independent non-quota table, covered
                // by account-class regressions, not the old quota-only table.
                for step in fields
                    .get_mut("steps")
                    .and_then(Value::as_array_mut)
                    .into_iter()
                    .flatten()
                {
                    if step["method"] == "route.report" {
                        step["state"]["account_route_fence"] = json!([]);
                    }
                }
            }
            if let Some(Value::Object(policies)) = fields.get_mut("account_policies") {
                for policy in policies.values_mut() {
                    if policy["principal_exclusion_max_ms"] == json!(86_400_000) {
                        policy["principal_exclusion_max_ms"] = json!(3_600_000);
                    }
                }
            }
            for value in fields.values_mut() {
                apply_fence_lifetime_difference(value);
            }
        }
        Value::Array(values) => {
            for value in values {
                apply_fence_lifetime_difference(value);
            }
        }
        _ => {}
    }
}

/// Apply the historical wire corrections before replacing the state frames.
/// Add runner diagnostics afterward: those members are new on both the wire
/// and the persisted refusal, so neither of the historical recordings has them.
fn apply_availability_difference(expected: &mut Value, add_runner_diagnostics: bool) {
    let differences: Value = serde_json::from_str(include_str!(
        "../../fixtures/replay/availability-difference.json"
    ))
    .unwrap();
    for difference in differences.as_array().unwrap() {
        let case = expected["cases"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|case| case["name"] == difference["row"])
            .unwrap();
        for patch in difference["changes"].as_array().unwrap() {
            let path = patch["path"].as_str().unwrap();
            if add_runner_diagnostics {
                let Some(runners) = difference.get("runner_diagnostics") else {
                    continue;
                };
                if let Some(parent) = path.strip_suffix("/detail/reason") {
                    let detail = case
                        .pointer_mut(&format!("{parent}/detail"))
                        .and_then(Value::as_object_mut)
                        .unwrap();
                    assert_eq!(detail["reason"], "harness_unavailable", "{path}");
                    assert!(
                        detail.insert("runners".into(), runners.clone()).is_none(),
                        "{path}"
                    );
                }
                continue;
            }
            let value = case.pointer_mut(path).unwrap();
            if patch["op"] == "append" {
                let rows = value.as_array_mut().unwrap();
                assert_eq!(rows.len(), patch["before"].as_u64().unwrap() as usize);
                rows.extend(patch["after"].as_array().unwrap().iter().cloned());
                continue;
            }
            assert_eq!(
                *value, patch["before"],
                "availability difference before: {}",
                patch["path"]
            );
            *value = patch["after"].clone();
        }
    }
}

/// The four declared caller-side outcomes keep affinity and no longer record
/// a provider error. All other recorded replies and effects remain unchanged
/// in the replay expectation.
fn apply_report_outcome_difference(value: &mut Value) {
    let differences: Value = serde_json::from_str(include_str!(
        "../../fixtures/replay/report-outcomes-difference-8.json"
    ))
    .unwrap();
    fn apply(value: &mut Value, differences: &Value) {
        match value {
            Value::Array(values) => values.iter_mut().for_each(|v| apply(v, differences)),
            Value::Object(object) => {
                if object.get("method").and_then(Value::as_str) == Some("route.report") {
                    let params = object.get("params").cloned().unwrap_or(Value::Null);
                    if let Some(difference) = differences
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|d| d["outcome"] == params["outcome"])
                    {
                        if let Some(rows) = object
                            .get_mut("state")
                            .and_then(|s| s.get_mut("model_route_decisions"))
                            .and_then(Value::as_array_mut)
                        {
                            for row in rows.iter_mut().filter(|r| r["id"] == params["decision_id"])
                            {
                                assert_eq!(row["outcome"], difference["before_ledger"]);
                                row["outcome"] = difference["after_ledger"].clone();
                                assert_eq!(row["outcome_error"], params["outcome"]);
                                row["outcome_error"] = Value::Null;
                            }
                        }
                        if let Some(rows) = object
                            .get_mut("state")
                            .and_then(|s| s.get_mut("routing_v1_affinity"))
                            .and_then(Value::as_array_mut)
                        {
                            for row in rows
                                .iter_mut()
                                .filter(|r| r["decision_id"] == params["decision_id"])
                            {
                                assert!(row["ended_at_ms"].is_number());
                                row["ended_at_ms"] = Value::Null;
                            }
                        }
                    }
                }
                object.values_mut().for_each(|v| apply(v, differences));
            }
            _ => {}
        }
    }
    apply(value, &differences);
}

/// Compare the golden response members; dedicated read tests check the new
/// immutable snapshot and additive public status/discovery members.
fn project_additive_shape_members(value: &mut Value, live: bool) {
    match value {
        Value::Array(values) => values
            .iter_mut()
            .for_each(|value| project_additive_shape_members(value, live)),
        Value::Object(object) => {
            remove_additive_pricing_members(object);
            native_state::project_empty_newer_tables(object);
            // Retry clocks and scoped success proofs are internal persistence,
            // checked by per-kind migration and admission tests. Do not rewrite
            // historical recordings merely to add their table/column census.
            for table in [
                "fence_recheck",
                "fence_recheck_route_clear",
                "fence_success_pool",
                "fence_probe_authorization",
                "fence_retired_origin",
                "account_non_quota_route_fence",
                "account_non_quota_size_refusal",
                // Compaction's scan position, covered by the retention tests.
                "model_route_decision_detail_cursor",
            ] {
                object.remove(table);
            }
            for (table, columns) in [
                (
                    "model_route_state",
                    &["wall_observed_at", "failure_observed_at", "wall_unscoped"][..],
                ),
                (
                    "provider_cooldown_state",
                    &["wall_observed_at", "wall_unscoped"][..],
                ),
                (
                    "pool_key_state",
                    &["wall_observed_at", "cooldown_observed_at"][..],
                ),
                ("pool_key_lease", &["fence_probe"][..]),
                (
                    "account_admission",
                    &["input_size_class", "model_decision_id", "last_observed_at"][..],
                ),
                // When retention dropped the row's detail; recordings predate it.
                ("model_route_decisions", &["detail_stripped_at"][..]),
            ] {
                if let Some(rows) = object.get_mut(table).and_then(Value::as_array_mut) {
                    for row in rows {
                        if let Some(row) = row.as_object_mut() {
                            for column in columns {
                                row.remove(*column);
                            }
                        }
                    }
                }
            }
            // Transient route evidence moved to its independent kind so it
            // cannot overwrite quota evidence. Per-kind admission tests cover
            // that store; retain quota rows in this frozen state comparison.
            if let Some(rows) = object
                .get_mut("account_route_fence")
                .and_then(Value::as_array_mut)
            {
                rows.retain(|row| row["wall_class"] != "transient");
            }
            // Delivery identities are additive persistence, checked by the
            // tests for usage deduplication and crash recovery, not the pre-add snapshot.
            object.remove("routing_v1_report_delivery");
            // route.explain's added record of whether a decision still holds
            // full scoring detail; covered by the explain and retention tests.
            object.remove("detailRetention");
            // Decision rows record quota signals after account eligibility, so a
            // model the account allocator found unavailable for that request
            // appears in the list as exhausted, and
            // route.explain serves the stored snapshot. The codex availability
            // tests check those signals; the recordings predate them.
            if let Some(snapshot) = object
                .get_mut("quotaSignalSnapshot")
                .and_then(Value::as_object_mut)
            {
                snapshot.remove("signals");
            }
            if let Some(rows) = object
                .get_mut("model_route_decisions")
                .and_then(Value::as_array_mut)
            {
                for row in rows {
                    if let Some(signal) = row
                        .get_mut("quota_signal_json")
                        .and_then(Value::as_object_mut)
                    {
                        signal.remove("signals");
                    }
                }
            }
            if let Some(rows) = object
                .get_mut("routing_v1_decision")
                .and_then(Value::as_array_mut)
            {
                for row in rows {
                    let row = row.as_object_mut().unwrap();
                    row.remove("selection_json");
                    // Older recordings predate engine report deduplication.
                    // Omit only its neutral default, not a recorded report effect.
                    if row.get("engine_reported") == Some(&json!(0)) {
                        row.remove("engine_reported");
                    }
                }
            }
            if object.get("method").and_then(Value::as_str) == Some("role.describe") {
                if let Some(result) = object
                    .get_mut("reply")
                    .and_then(|reply| reply.get_mut("result"))
                {
                    if live {
                        super::describe::project_account_for_other_key_for_history(
                            result["capabilities"].as_array_mut().unwrap(),
                        );
                    }
                    for (field, added) in [
                        (
                            "capabilities",
                            &[
                                "explain",
                                "budget_quote",
                                "account_status",
                                "head_choices",
                                "report_outcomes",
                                "report_usage_run_id",
                                "select_pin_slot",
                                "select_pin_origin",
                                "select_available_routes",
                                "select_eligible_routes",
                                "consumer_declarations",
                                "consumer_priority",
                                "select_prefer_prompt_cache",
                                "select_settings",
                                "observe_backoff",
                                "observe_credential_refused",
                                "observe_model_retired",
                                "select_panel",
                                "select_panel_estimate",
                                "consumer_models",
                                "media_choices",
                                "select_engine",
                                "engine_reports",
                                "engine_evals",
                                "account_continue_resume",
                                "account_continue_signed_out",
                                cortexkit_role_routing::capabilities::ACCOUNT_CONTINUE_BILLING,
                                "select_price",
                                "resolved_limits",
                                "runner_harness_facts",
                                "report_attempt_outcomes",
                                "account_observe_success",
                                "account_head_turn",
                                "account_fork_of",
                                "decision_harness",
                                "select_kind",
                                "select_media",
                                "select_search",
                                "route_fact_stream",
                            ][..],
                        ),
                        (
                            "ops",
                            &[
                                "route.explain",
                                "route.budget_quote",
                                "route.account_status",
                                "route.head_choices",
                                "route.select_panel",
                                "route.consumer_models",
                                "route.media_choices",
                                "route.select_engine",
                                "route.engine_report",
                                "route.engine_eval",
                            ][..],
                        ),
                        // Classifier selection (routing 0.7.4) reads these.
                        (
                            "requirement_fields",
                            &[
                                "questions",
                                "input_tokens",
                                "max_cost_usd",
                                "language",
                                "voice",
                                "format",
                                "duration_ms",
                                "input_bytes",
                                "input_characters",
                                "reference_formats",
                                "bias",
                                "size",
                                "resolution",
                                "quality",
                                "latency_class",
                                "metric",
                                "output_duration_ms",
                                "aspect_ratio",
                                "audio",
                                "metric_limit",
                            ][..],
                        ),
                    ] {
                        result[field]
                            .as_array_mut()
                            .unwrap()
                            .retain(|entry| !added.contains(&entry.as_str().unwrap_or("")));
                    }
                    // The historical describe predates media selection. Its
                    // top-level kind list is checked directly against production
                    // rather than added to this unchanged recording.
                    result.as_object_mut().unwrap().remove("kinds");
                }
            }
            if object.get("method").and_then(Value::as_str) == Some("route.account_status") {
                if let Some(result) = object
                    .get_mut("reply")
                    .and_then(|reply| reply.get_mut("result"))
                    .and_then(Value::as_object_mut)
                {
                    result.remove("limit_state");
                    result.remove("reset_at_ms");
                }
            }
            object
                .values_mut()
                .for_each(|value| project_additive_shape_members(value, live));
        }
        _ => {}
    }
}

fn project_additive_pricing_members(value: &mut Value) {
    match value {
        Value::Array(values) => values.iter_mut().for_each(project_additive_pricing_members),
        Value::Object(object) => {
            remove_additive_pricing_members(object);
            object
                .values_mut()
                .for_each(project_additive_pricing_members);
        }
        _ => {}
    }
}

fn remove_additive_pricing_members(object: &mut serde_json::Map<String, Value>) {
    // Frozen decisions predate the two pressure inputs. Keep all other
    // pricing members in the whole-recording comparison.
    for field in ["taskPricing", "subscriptionPricing"] {
        if let Some(pricing) = object.get_mut(field).and_then(Value::as_object_mut) {
            for added in ["weeklyPressure", "shortWindowPressure"] {
                pricing.remove(added);
            }
        }
    }
}

#[test]
fn additive_pricing_projection_ignores_only_the_two_pressure_inputs() {
    let observed = json!({"objective":{
        "taskPricing":{"pressure":1.0,"weeklyPressure":1.0,
            "shortWindowPressure":0.4,"finalCostUsd":4.0},
        "subscriptionPricing":{"planPressure":1.0,"weeklyPressure":1.0,
            "shortWindowPressure":0.4,"keepFreePercent":0.0}
    }});
    let expected = json!({"objective":{
        "taskPricing":{"pressure":1.0,"finalCostUsd":4.0},
        "subscriptionPricing":{"planPressure":1.0,"keepFreePercent":0.0}
    }});
    let mut projected = observed;
    let mut expected = expected;
    project_additive_pricing_members(&mut projected);
    project_additive_pricing_members(&mut expected);
    assert_eq!(projected, expected);

    for field in ["taskPricing", "subscriptionPricing"] {
        let mut unknown = projected.clone();
        unknown["objective"][field]["unlistedPricingMember"] = json!(true);
        project_additive_pricing_members(&mut unknown);
        assert_ne!(unknown, expected, "{field} accepted an unknown member");
    }
}

#[test]
fn additive_engine_projection_preserves_report_effects_and_existing_describe_members() {
    let mut observed = json!({
        "routing_v1_decision":[
            {"decision_id":"old", "engine_reported":0},
            {"decision_id":"reported", "engine_reported":1}
        ],
        "describe":{"method":"role.describe", "reply":{"result":{
            "capabilities":["select", "engine_reports", "engine_evals", "consumer_priority"],
            "ops":["role.describe", "route.engine_report", "route.engine_eval"],
            "requirement_fields":[]
        }}},
        "unrelated":{"engine_reported":0}
    });
    project_additive_shape_members(&mut observed, false);
    assert_eq!(
        observed,
        json!({
            "routing_v1_decision":[
                {"decision_id":"old"},
                {"decision_id":"reported", "engine_reported":1}
            ],
            "describe":{"method":"role.describe", "reply":{"result":{
                "capabilities":["select"], "ops":["role.describe"], "requirement_fields":[]
            }}},
            "unrelated":{"engine_reported":0}
        })
    );
}

#[test]
fn additive_resume_projection_preserves_continuation_and_serving_identity() {
    let mut observed = json!({"method":"role.describe","reply":{"result":{
        "capabilities":["account_continue", "account_continue_resume"],
        "ops":[],"requirement_fields":[],
        "account":{"account_id":"current-account","credential_id":"current-credential"}
    }}});
    project_additive_shape_members(&mut observed, false);
    assert_eq!(
        observed,
        json!({"method":"role.describe","reply":{"result":{
            "capabilities":["account_continue"],"ops":[],"requirement_fields":[],
            "account":{"account_id":"current-account","credential_id":"current-credential"}
        }}})
    );
}

#[test]
fn additive_signed_out_projection_keeps_legacy_capabilities_and_sign_in_evidence() {
    let evidence = json!({"method":"route.account_for","params":{
        "mode":"continue","exhausted":{"credential_id":"signed-out","limit_window":"signed_out"}
    }});
    let mut observed = json!({
        "describe":{"method":"role.describe","reply":{"result":{
            "capabilities":["account_continue","account_continue_signed_out"],
            "ops":[],"requirement_fields":[]
        }}},
        "continuation":evidence
    });
    project_additive_shape_members(&mut observed, false);
    assert_eq!(
        observed["describe"]["reply"]["result"]["capabilities"],
        json!(["account_continue"])
    );
    assert_eq!(observed["continuation"], evidence);
}

#[test]
fn additive_billing_projection_preserves_legacy_capabilities_and_request_evidence() {
    let evidence = json!({"method":"route.account_for","params":{
        "mode":"continue", "exhausted":{"credential_id":"fixture-spent", "account":"fixture-paid",
            "limit_window":"billing_exhausted", "observed_at_ms":NOW}
    }});
    let mut observed = json!({
        "describe":{"method":"role.describe","reply":{"result":{
            "capabilities":["account_continue", "account_continue_billing", "account_continue_billing_example"],
            "ops":[],"requirement_fields":[]
        }}},
        "continuation":evidence
    });
    project_additive_shape_members(&mut observed, false);
    assert_eq!(
        observed["describe"]["reply"]["result"]["capabilities"],
        json!(["account_continue", "account_continue_billing_example"])
    );
    assert_eq!(observed["continuation"], evidence);
}

fn first_difference(path: &str, actual: &Value, expected: &Value) -> String {
    match (actual, expected) {
        (Value::Object(actual), Value::Object(expected)) => {
            for key in actual.keys().chain(expected.keys()) {
                if actual.get(key) != expected.get(key) {
                    return first_difference(
                        &format!("{path}.{key}"),
                        actual.get(key).unwrap_or(&Value::Null),
                        expected.get(key).unwrap_or(&Value::Null),
                    );
                }
            }
        }
        (Value::Array(actual), Value::Array(expected)) => {
            if actual.len() != expected.len() {
                return format!(
                    "{path}: array lengths {} != {}",
                    actual.len(),
                    expected.len()
                );
            }
            for (index, (actual, expected)) in actual.iter().zip(expected).enumerate() {
                if actual != expected {
                    return first_difference(&format!("{path}[{index}]"), actual, expected);
                }
            }
        }
        _ => {}
    }
    format!("{path}: actual {actual}, expected {expected}")
}

#[tokio::test]
async fn replay_report_outcomes() {
    replay("report-outcomes").await;
}

async fn broca_decision_tier_pool_admit() -> (std::sync::Arc<Harness>, Route, Value) {
    let mut params: Value =
        serde_json::from_slice(
            &std::fs::read(Path::new(ROOT).join(
                "clients/broca/02-broca-route.account_for-admit-decision-tier-pool-hint.json",
            ))
            .unwrap(),
        )
        .unwrap();
    let harness = Harness::new("broca-candidate-refusal");
    install_client_catalog(&harness, "broca");
    harness.edit_config(|config| {
        config["consumers"]["core"] = json!({"owner":"prefrontal-core"});
    });
    let owner = harness.bind(reserved("prefrontal-core"), None).await;
    let (ty, selected) = owner
        .call(
            "route.select",
            &json!({"consumer":"core", "requirements":{"iq":50},
                "pin":"openai/gpt-6.1-sol", "runners":["broca"]}),
        )
        .await;
    assert_eq!(ty, subc_protocol::FrameType::Response, "{selected}");
    params["decision_id"] = selected["result"]["decision_id"].clone();
    let runner = harness.bind(reserved("broca"), None).await;
    (harness, runner, params)
}

#[tokio::test]
async fn broca_foreign_candidates_are_unservable_with_credential_ids() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let (_harness, runner, params) = broca_decision_tier_pool_admit().await;
    crate::take_operator_warnings();
    let (ty, reply) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, subc_protocol::FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "account_unservable", "{reply}");
    let reply = crate::causes::common::tests::paired(
        "replay-disjoint",
        reply,
        json!([{"code":"account_lists_differ","group":"settings"}]),
        false,
    );
    assert_eq!(
        reply["detail"],
        json!({"reason":"candidates_disjoint",
            "offered_credential_ids":["oauth:anthropic:example-a", "oauth:anthropic:example-b"],
            "offered_credential_count":2,
            "eligible_credential_ids":["oauth:openai:example-a"],
            "eligible_credential_count":1}),
        "{reply}"
    );
    let lines = crate::take_operator_warnings();
    assert_eq!(lines.len(), 1, "{lines:?}");
    let fields: Value = serde_json::from_str(
        lines[0]
            .strip_prefix("routing refused an account call: ")
            .unwrap(),
    )
    .unwrap();
    assert_eq!(fields["reason"], "candidates_filter");
    assert_eq!(
        fields["eligible_credential_ids"],
        json!(["oauth:openai:example-a"])
    );
    assert_eq!(fields["eligible_credential_count"], 1);
    assert_eq!(
        fields["offered_credential_ids"],
        json!(["oauth:anthropic:example-a", "oauth:anthropic:example-b",])
    );
    assert_eq!(fields["offered_credential_count"], 2);
    assert_eq!(
        fields["exclusions"],
        "acct-openai-a:not_in_runner_candidates"
    );
    assert_eq!(fields["op"], "route.account_for");
    assert_eq!(fields["principal"], "reserved:broca");
    assert_eq!(fields["provider"], "openai");
    assert_eq!(fields["model"], "gpt-6.1-sol");
    assert_eq!(fields["hold_wait_max_s"], 300);
    assert_eq!(
        fields["offered_candidate_credential_ids"],
        json!(["oauth:anthropic:example-a", "oauth:anthropic:example-b",])
    );
    for field in [
        "decision_id_present",
        "candidates_present",
        "requested_account_present",
        "conversation_key_present",
    ] {
        assert_eq!(fields[field], true, "{fields}");
    }
    assert!(!lines[0].contains("core-session:"));
    assert!(!lines[0].contains("chatgpt:openai:example-a"));
}

#[tokio::test]
async fn refused_observation_logs_one_reason_without_header_or_credential_material() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let (_harness, runner, _) = broca_decision_tier_pool_admit().await;
    crate::take_operator_warnings();
    let (ty, reply) = runner
        .call(
            "route.account_observe",
            &json!({
                "caller":{"runner":"broca"}, "event_id":"", "kind":"attempt",
                "headers":{"authorization":"Bearer secret-header-value"},
                "unexpected_secret":"secret-request-value",
            }),
        )
        .await;
    assert_eq!(ty, subc_protocol::FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "invalid_request");
    let lines = crate::take_operator_warnings();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains("observation_event_id"), "{lines:?}");
    assert!(!lines[0].contains("secret-header-value"));
    assert!(!lines[0].contains("secret-request-value"));
    assert!(!lines[0].contains("authorization"));
}

#[tokio::test]
async fn broca_existing_credential_refused_candidate_is_exhausted() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let (_harness, runner, mut params) = broca_decision_tier_pool_admit().await;
    params["candidates"]["accounts"] = json!([{
        "account_id":"acct-openai-a", "credential_id":"oauth:openai:example-a",
    }]);
    params["requested_account"] = json!({"credential_id":"oauth:openai:example-a"});
    let (ty, observed) = runner
        .call(
            "route.account_observe",
            &json!({
                "event_id":"broca-key-refused", "kind":"credential_refused",
                "credential_id":"oauth:openai:example-a",
            }),
        )
        .await;
    assert_eq!(ty, subc_protocol::FrameType::Response, "{observed}");
    let (ty, reply) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, subc_protocol::FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "account_pool_exhausted", "{reply}");
}

#[tokio::test]
async fn broca_foreign_candidates_do_not_require_login_when_real_account_is_blocked() {
    let _clock = crate::InjectedClock::set(NOW as u64);
    let (_harness, runner, params) = broca_decision_tier_pool_admit().await;
    let (ty, observed) = runner
        .call(
            "route.account_observe",
            &json!({
                "event_id":"broca-key-refused", "kind":"credential_refused",
                "credential_id":"oauth:openai:example-a",
            }),
        )
        .await;
    assert_eq!(ty, subc_protocol::FrameType::Response, "{observed}");
    let (ty, reply) = runner.call("route.account_for", &params).await;
    assert_eq!(ty, subc_protocol::FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "account_selection_unavailable", "{reply}");
    assert_eq!(
        reply["detail"]["exclusions"],
        json!([{
            "account_id":"acct-openai-a", "reason":"not_in_runner_candidates",
        }]),
        "{reply}"
    );
}

fn install_client_catalog(harness: &Harness, client: &str) {
    let mut catalog = fixture::catalog();
    let routes = [
        ("anthropic", "claude-opus-5"),
        ("anthropic", "claude-opus-5-5"),
        ("openai", "gpt-6.1-sol"),
        ("openai", "gpt-6-luna"),
    ];
    for (model, (provider, name)) in catalog.models.iter_mut().zip(routes) {
        model.provider = provider.into();
        model.model = name.into();
        model.priced_per_token = false;
    }
    if client == "routing-consumer" {
        let mut model = catalog.models[3].clone();
        model.model = "gpt-5.5".into();
        catalog.models.push(model.clone());
        model.model = "gpt-5.4".into();
        catalog.models.push(model);
    }
    for (account, suffix) in catalog.accounts.iter_mut().zip(["a", "b"]) {
        account.provider = "anthropic".into();
        account.account_id = format!("acct-example-{suffix}");
        account.credential_id = format!("oauth:anthropic:example-{suffix}");
        account.method = "oauth".into();
    }
    let mut openai = catalog.accounts[0].clone();
    openai.provider = "openai".into();
    openai.account_id = "acct-openai-a".into();
    openai.credential_id = "oauth:openai:example-a".into();
    catalog.accounts.push(openai);
    let runner = catalog.runners[0].clone();
    catalog.runners = ["broca", "thalamus-harness", "thalamus-pi"]
        .into_iter()
        .map(|module| {
            let mut runner = runner.clone();
            runner.module = module.into();
            runner.route_keys = catalog
                .models
                .iter()
                .map(|model| model.route_key())
                .collect();
            runner
        })
        .collect();
    install_catalog(harness, &catalog);
    // These replays exercise account/candidate contracts after discovery.
    // Record that each runner answered without service-tier support, so a fresh
    // fast request may fall back to standard instead of waiting for discovery.
    for runner in &catalog.runners {
        harness.publish_runner_serves(
            &runner.module,
            &super::conformance_tests::test_serves(
                &runner.route_keys,
                runner.harnesses.as_deref(),
                "replay-client-fixture",
            ),
        );
    }
    if client == "ckdesk" {
        super::conformance_tests::install_head_snapshot(harness);
    }
}

#[test]
fn replay_budget_limits() {
    use striatum_core::package_ceiling::seat_package_ceiling;
    let rows: Vec<_> = [
        ("ordinary", Some(200_000), Some(32_000)),
        ("zero-output", Some(200_000), Some(0)),
        ("placeholder-output", Some(200_000), Some(200_000)),
        ("missing-output", Some(200_000), None),
        ("missing-context", None, Some(32_000)),
    ]
    .into_iter()
    .map(|(name, context, output)| {
        json!({"name": name, "context_window": context, "max_output_tokens": output,
            "package": seat_package_ceiling(name, context, output)})
    })
    .collect();
    assert_or_record(
        "budgets",
        json!({"source":"prefrontal-routing-core::package_ceiling::seat_package_ceiling", "rows": rows}),
    );
}

// Keep the original reply and state comparisons intact. An explicitly named
// model and a fallback can be refused for different reasons in the same case.
fn availability_causes(scenario: &str, kind: &str) -> Option<Value> {
    let provider = json!({"id":"example-subscription"});
    let pause = |provider| {
        json!([{"code":"model_paused","group":"wait",
        "values":{"delay":600_000,"provider":provider}}])
    };
    let quota = |when: Option<i64>| {
        let mut values = json!({"provider":provider});
        if let Some(when) = when {
            values["when"] = json!(when);
        }
        json!([{"code":"quota_exhausted","group":"limit","values":values}])
    };
    Some(match (scenario, kind) {
        ("unsupported-runner", _) => json!([{"code":"runner_unavailable","group":"settings"}]),
        ("all-routes-timed-unavailable", "fallback") => pause(json!({"id":"example-provider"})),
        ("all-routes-untimed-unavailable", "fallback") => {
            json!([{"code":"no_suitable_model","group":"other"}])
        }
        (_, "fallback") => return None,
        ("route-cooldown" | "all-routes-timed-unavailable", _) => pause(provider),
        ("quota-wall" | "provider-wall" | "credential-fence" | "unknown-reset", _) => quota(None),
        ("no-eligible-account", "probe") => quota(Some(NOW + 600_000)),
        ("all-accounts-held", "probe") => quota(Some(NOW + 5_000)),
        ("unsupported-pin", _) => json!([{"code":"model_missing","group":"not_found"}]),
        _ => return None,
    })
}

#[tokio::test]
async fn replay_availability_cases() {
    let mut cases = Vec::new();
    let mut fingerprint = None;
    for scenario in [
        "available",
        "route-cooldown",
        "quota-wall",
        "provider-wall",
        "credential-fence",
        "no-eligible-account",
        "all-accounts-held",
        "capacity-exhausted",
        "unsupported-pin",
        "unsupported-runner",
        "unknown-reset",
        "all-routes-timed-unavailable",
        "all-routes-untimed-unavailable",
    ] {
        let _clock = crate::InjectedClock::set(NOW as u64);
        let _inputs = striatum_store::replay::Inputs::new(NOW).install();
        let (harness, route) = configured().await;
        let coordination = harness.bind(reserved("prefrontal"), None).await;
        let digest = cleared_catalog_fingerprint(&harness);
        assert_eq!(digest, builtin_grades_delta::CATALOG_FINGERPRINT);
        fingerprint = Some(digest);
        let _state_write_audit = audit_state_writes(&harness, &format!("availability-{scenario}"));
        let key = "example-subscription/model-c";
        let affinity_request = json!({"consumer":fixture::SUMMARY,"requirements":{"iq":50},"affinity":"existing-live-affinity"});
        let (_, affinity) = route.call("route.select", &affinity_request).await;
        let mut setup = Value::Null;
        if scenario == "all-routes-timed-unavailable" {
            let mut updates = Vec::new();
            for model in fixture::catalog().models {
                let params = json!({"routeKey":model.route_key(),"capacityKey":model.route_key(),"cooldownUntil":NOW+600_000});
                let (_, reply) = coordination.call("route.record_cooldown", &params).await;
                updates.push(json!({"params":params,"reply":reply}));
            }
            setup = json!(updates);
        }
        if ["route-cooldown", "quota-wall", "provider-wall"].contains(&scenario) {
            let params = json!({"routeKey":key, "capacityKey":key,
                "cooldownUntil": if scenario == "route-cooldown" {json!(NOW+600_000)} else {Value::Null},
                "quotaExhaustedUntil": if scenario != "route-cooldown" {json!(NOW+600_000)} else {Value::Null},
                "providerWide":scenario == "provider-wall", "wallClass":"quota"});
            let (_, reply) = coordination.call("route.record_cooldown", &params).await;
            setup = json!({"params":params, "reply":reply});
        }
        if scenario == "credential-fence" {
            for account in fixture::catalog().accounts {
                harness
                    .store()
                    .record_account_route_fence(&striatum_store::AccountRouteFence {
                        provider: "example-subscription".into(),
                        model: "model-c".into(),
                        credential_id: account.credential_id,
                        until_ms: NOW + 600_000,
                        decision_id: "prior-decision".into(),
                        recorded_at: NOW,
                    })
                    .unwrap();
            }
        }
        if ["no-eligible-account", "all-accounts-held", "unknown-reset"].contains(&scenario) {
            let mut quota = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
            let mut readings = Vec::new();
            for reading in quota.readings.readings.values_mut() {
                reading.received_at_ms = NOW;
                reading.entry["fetchedAt"] = json!(crate::account_selection::rfc3339(NOW));
                for name in ["primary", "secondary"] {
                    if let Some(window) = reading.entry["usage"][name].as_object_mut() {
                        window.insert("usedPercent".into(), json!(100.0));
                        if scenario == "unknown-reset" {
                            window.remove("resetsAt");
                        } else {
                            let reset = NOW
                                + if scenario == "all-accounts-held" {
                                    5_000
                                } else {
                                    600_000
                                };
                            window.insert(
                                "resetsAt".into(),
                                json!(crate::account_selection::rfc3339(reset)),
                            );
                        }
                    }
                }
                readings.push(reading.entry.clone());
            }
            setup = json!({"quota_readings": readings});
        }
        let mut launches = Vec::new();
        for kind in ["fallback", "no-fallback", "probe"] {
            let mut request =
                json!({"consumer":fixture::SUMMARY, "requirements":{"iq":50}, "pin":key});
            if kind == "fallback" {
                request["pin_fallback"] = json!("route");
            }
            if kind == "probe" {
                request["hold_ok"] = json!(false);
                request["hold_wait_max_s"] = json!(0);
            }
            if scenario == "unsupported-pin" {
                request["pin"] = json!("missing/model");
            }
            if scenario == "unsupported-runner" {
                request["runners"] = json!(["missing-runner"]);
            }
            if scenario == "all-routes-untimed-unavailable" {
                request["exclude"] = json!(fixture::catalog()
                    .models
                    .iter()
                    .map(|model| model.route_key())
                    .collect::<Vec<_>>());
            }
            if scenario == "capacity-exhausted" && kind != "probe" {
                request["concurrency_slots"] =
                    json!([{"key":key, "running":1, "limit":1, "queued":1}]);
            }
            let (ty, reply) = route.call("route.select", &request).await;
            let reply = if let Some(expected) = availability_causes(scenario, kind) {
                crate::causes::common::tests::paired(scenario, reply, expected, false)
            } else {
                assert!(reply["detail"].get("causes").is_none(), "{scenario} {kind}");
                reply
            };
            let after_select = persistent_effects(&harness);
            let settled = if kind == "probe" {
                if let Some(id) = reply["result"]["decision_id"].as_str() {
                    let params = json!({"decision_id":id, "outcome":"cancelled"});
                    let (_, report) = route.call("route.report", &params).await;
                    json!({"params":params, "reply":report})
                } else {
                    Value::Null
                }
            } else {
                Value::Null
            };
            launches.push(
                json!({"kind":kind, "params":request, "frame_type":format!("{ty:?}"),
                "reply":reply, "after_select":after_select, "settlement":settled,
                "state":persistent_effects(&harness)}),
            );
        }
        cases.push(normalize_paths(
            json!({"name":scenario, "setup":setup, "prior_affinity":{"params":affinity_request,"reply":affinity},
            "launches":launches}),
            &harness,
        ));
    }
    assert_or_record(
        "availability-public",
        json!({"clock_ms":NOW, "body_source":"public routing/v1 route.select replies through the real frame handler; availability table scenarios",
            "cases":cases.iter().map(|case| json!({"name":case["name"], "launches":case["launches"].as_array().unwrap().iter().map(|launch|
                json!({"kind":launch["kind"],"params":launch["params"],"frame_type":launch["frame_type"],"reply":launch["reply"]})
            ).collect::<Vec<_>>() })).collect::<Vec<_>>() }),
    );
    if std::env::var_os("PREFRONTAL_RECORD_ROUTING_PUBLIC_AVAILABILITY").is_some() {
        return;
    }
    assert_or_record_with_fingerprint(
        "availability",
        json!({"clock_ms":NOW,
        "body_source":"routing_v1/select_options_tests.rs pin/fallback bodies; core::route_is_cooled; explicit policy probes for each availability-table cause",
         "cases":cases}),
        fingerprint.as_deref(),
    );
}
