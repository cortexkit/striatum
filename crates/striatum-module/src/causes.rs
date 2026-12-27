//! Registration and reply assembly for typed routing causes.

use std::sync::OnceLock;

use cortexkit_causes::{
    compatible, Cause, CauseDefinition, CauseList, Causes, StaticCauseDefinition, Value,
    MAX_CAUSES, MAX_SAFE_INTEGER,
};
use serde_json::Value as JsonValue;

use crate::DEFAULT_MODULE_ID;

pub(crate) mod accounts;
pub(crate) mod common;
pub(crate) mod selection;
pub(crate) mod spending;
#[cfg(test)]
mod tests;

const DOMAINS: &[&[StaticCauseDefinition]] = &[
    accounts::DEFINITIONS,
    common::DEFINITIONS,
    spending::PLACEMENT_DEFINITIONS,
    selection::DEFINITIONS,
    spending::DEFINITIONS,
];
pub(crate) const MAX_ENCODED_CAUSE_BYTES: usize = 4_096;

pub(crate) fn registered_list() -> &'static CauseList {
    static LIST: OnceLock<CauseList> = OnceLock::new();
    LIST.get_or_init(|| {
        CauseList::new(DEFAULT_MODULE_ID).with_causes(
            DOMAINS
                .iter()
                .flat_map(|definitions| definitions.iter().map(CauseDefinition::from)),
        )
    })
}

pub(crate) fn published_json() -> Result<String, String> {
    let list = registered_list();
    check_baseline(include_str!("../causes-baseline.json"), list)?;
    Ok(list.to_json())
}

fn check_baseline(baseline: &str, list: &CauseList) -> Result<(), String> {
    list.check()
        .map_err(|error| format!("invalid cause definitions: {error}"))?;
    if baseline.trim_matches([' ', '\n', '\r', '\t']) == "null" {
        return Ok(());
    }
    let old = CauseList::parse(baseline)
        .map_err(|error| format!("invalid causes-baseline.json: {error}"))?;
    let problems = compatible(&old, list);
    if problems.is_empty() {
        Ok(())
    } else {
        let details = problems
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ");
        Err(format!("incompatible with causes-baseline.json: {details}"))
    }
}

pub(crate) fn exact_time(unix_ms: u64) -> Option<Value> {
    (unix_ms <= MAX_SAFE_INTEGER).then(|| Value::time(unix_ms))
}

pub(crate) fn local_cause(
    definition: &StaticCauseDefinition,
    values: impl IntoIterator<Item = (&'static str, Value)>,
) -> Option<Cause> {
    defined_cause(registered_list(), definition, values)
}

fn defined_cause(
    list: &CauseList,
    definition: &StaticCauseDefinition,
    values: impl IntoIterator<Item = (&'static str, Value)>,
) -> Option<Cause> {
    let cause = values.into_iter().fold(
        Cause::new(definition.code, definition.group),
        |entry, (name, value)| entry.with_value(name, value),
    );
    list.allows(&cause).ok()?;
    Some(cause)
}

/// Keeps local consequences before origin facts, including when not all entries fit.
pub(crate) fn merge(
    local: impl IntoIterator<Item = Cause>,
    origin: Option<(&str, Causes)>,
) -> Option<Causes> {
    let relayed = origin.into_iter().flat_map(|(module, causes)| {
        causes.into_iter().map(move |mut entry| {
            entry.module.get_or_insert_with(|| module.to_owned());
            entry
        })
    });
    let mut entries = Vec::new();
    let mut bytes = 2; // The surrounding JSON brackets.
    for entry in local.into_iter().chain(relayed) {
        if entry.check().is_err() || entries.iter().any(|first| same_fact(first, &entry)) {
            continue;
        }
        if entries.len() == MAX_CAUSES {
            break;
        }
        let added = serde_json::to_vec(&entry).ok()?.len() + usize::from(!entries.is_empty());
        if bytes + added > MAX_ENCODED_CAUSE_BYTES {
            // A small later entry cannot displace an earlier, more important one.
            break;
        }
        bytes += added;
        entries.push(entry);
    }
    Causes::new(entries).ok()
}

fn same_fact(a: &Cause, b: &Cause) -> bool {
    a.module.as_deref().unwrap_or(DEFAULT_MODULE_ID)
        == b.module.as_deref().unwrap_or(DEFAULT_MODULE_ID)
        && a.code == b.code
        && a.group == b.group
        && a.values == b.values
        && a.started == b.started
}

pub(crate) fn attach_to_detail(
    detail: Option<JsonValue>,
    causes: Option<&Causes>,
) -> Option<JsonValue> {
    if let Some(causes) = causes {
        // The shared writer would replace a scalar detail, which some routing
        // replies already use to carry information for their existing readers.
        if detail.as_ref().is_none_or(JsonValue::is_object) {
            return Some(causes.add_to_detail(detail));
        }
    }
    detail
}

pub(crate) fn attach_to_fields(
    detail: &mut serde_json::Map<String, JsonValue>,
    causes: Option<&Causes>,
) {
    if let Some(array) = causes.and_then(|causes| serde_json::to_value(causes).ok()) {
        detail.insert("causes".into(), array);
    }
}

/// Older account readers can tolerate only a small extension. An incomplete
/// list could change the remedy they show, so omit the whole list if too large.
pub(crate) fn limit_account_detail(
    detail: &mut serde_json::Map<String, JsonValue>,
    reads_causes: bool,
) {
    const LEGACY_ACCOUNT_CAUSE_BYTES: usize = 256;
    if !reads_causes
        && detail.get("causes").is_some_and(|array| {
            serde_json::to_vec(array).map_or(true, |bytes| bytes.len() > LEGACY_ACCOUNT_CAUSE_BYTES)
        })
    {
        detail.remove("causes");
    }
}
