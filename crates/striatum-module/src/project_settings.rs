//! Only the parts of a daemon view that may alter project routing.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde_json::{Map, Value};
use subc_protocol::config::{ConfigView, Layer};

use crate::{config_overrides::ModelLimits, tier_settings::Consumer};

#[derive(Default)]
pub(crate) struct Overrides {
    pub(crate) consumers: Arc<BTreeMap<String, Consumer>>,
    pub(crate) model_limits: Arc<ModelLimits>,
    pub(crate) names: BTreeSet<String>,
    pub(crate) applied: bool,
    pub(crate) ignored_policy: bool,
}

impl Overrides {
    pub(crate) fn same_routing_preferences(&self, other: &Self) -> bool {
        self.consumers == other.consumers && self.model_limits == other.model_limits
    }

    pub(crate) fn has_scoped_layer(view: &ConfigView) -> bool {
        view.sources
            .values()
            .any(|layer| matches!(layer, Layer::Workspace | Layer::Project))
            || view.layers.iter().any(|layer| {
                layer.bytes.is_some()
                    && matches!(
                        layer.layer.known_layer(),
                        Some(Layer::Workspace | Layer::Project)
                    )
            })
    }

    pub(crate) fn read(global: &Value, view: &ConfigView) -> Result<Self, Vec<String>> {
        let fail = || vec!["config.get returned invalid project routing settings".into()];
        let effective = view.effective.as_object().ok_or_else(fail)?;
        let global = global.as_object().ok_or_else(fail)?;
        let consumers = consumer_map(effective).ok_or_else(fail)?;
        let global_consumers = consumer_map(global).ok_or_else(fail)?;
        let mut result = Self::default();
        result.applied = Self::has_scoped_layer(view);
        // Compare global-only settings without copying the document or treating a
        // removed runner item as a change to the user's enrollment policy.
        result.ignored_policy = effective.iter().any(|(key, value)| {
            !matches!(key.as_str(), "consumers" | "model_limits") && global.get(key) != Some(value)
        }) || global.keys().any(|key| {
            !matches!(key.as_str(), "consumers" | "model_limits") && !effective.contains_key(key)
        });
        if scoped_source(&view.sources, "/model_limits/alfonsos", true) {
            return Err(vec![
                "model_limits.alfonsos is only allowed in global settings".into(),
            ]);
        }
        result.ignored_policy |= effective
            .get("model_limits")
            .and_then(|value| value.get("alfonsos"))
            != global
                .get("model_limits")
                .and_then(|value| value.get("alfonsos"));
        if let Some(limits) = effective.get("model_limits") {
            let limits: ModelLimits = serde_json::from_value(limits.clone())
                .map_err(|error| vec![format!("model_limits: {error}")])?;
            limits.validate().map_err(|error| vec![error])?;
            // Scoped values can outlive the global snapshot they arrived with.
            // Keep only leaves this workspace or project actually supplied.
            result.model_limits = Arc::new(limits.scoped(|pointer| {
                let mut path = pointer;
                loop {
                    if let Some(source) = view.sources.get(path) {
                        break Some(source.clone());
                    }
                    let Some((parent, _)) = path.rsplit_once('/') else {
                        break None;
                    };
                    path = parent;
                }
            }));
        }
        let mut projected = BTreeMap::new();
        for (name, entry) in consumers.into_iter().flatten() {
            let entry = entry.as_object().ok_or_else(fail)?;
            let global_entry = global_consumers
                .and_then(|entries| entries.get(name))
                .and_then(Value::as_object);
            let pointer = format!("/consumers/{}", pointer_token(name));
            if global_entry.is_none() && scoped_source(&view.sources, &pointer, true) {
                result.names.insert(name.clone());
            }
            result.ignored_policy |= entry.iter().any(|(key, value)| {
                !scoped_field(key) && global_entry.and_then(|entry| entry.get(key)) != Some(value)
            }) || global_entry.is_some_and(|entry_before| {
                entry_before
                    .keys()
                    .any(|key| !scoped_field(key) && !entry.contains_key(key))
            });
            let mut fields = Map::new();
            for key in ["runners", "service_tier", "service_tiers"] {
                let Some(value) = entry.get(key) else {
                    continue;
                };
                let pointer = format!("{pointer}/{key}");
                // Keep only what a workspace or project layer set. A value the
                // view inherited from a global layer must keep following
                // routing's global settings, which may change later without
                // this project's view being fetched again.
                let value = if key == "service_tiers" {
                    let tiers = value.as_object().ok_or_else(fail)?;
                    let whole = scoped_source(&view.sources, &pointer, false);
                    let scoped: Map<_, _> = tiers
                        .iter()
                        .filter(|(route, _)| {
                            whole
                                || scoped_source(
                                    &view.sources,
                                    &format!("{pointer}/{}", pointer_token(route)),
                                    true,
                                )
                        })
                        .map(|(route, tier)| (route.clone(), tier.clone()))
                        .collect();
                    if scoped.is_empty() {
                        continue;
                    }
                    Value::Object(scoped)
                } else if !scoped_source(&view.sources, &pointer, true) {
                    continue;
                } else {
                    value.clone()
                };
                let value = if key == "runners" {
                    let mut list = Vec::new();
                    for item in value.as_array().ok_or_else(fail)? {
                        let item = item.as_object().ok_or_else(fail)?;
                        let mut choice = Map::new();
                        for (key, value) in item {
                            if matches!(key.as_str(), "module" | "harness" | "routes") {
                                choice.insert(key.clone(), value.clone());
                            } else {
                                result.ignored_policy = true;
                            }
                        }
                        list.push(Value::Object(choice));
                    }
                    Value::Array(list)
                } else {
                    value
                };
                fields.insert(key.into(), value);
            }
            if !fields.is_empty() {
                let policy: Consumer =
                    serde_json::from_value(Value::Object(fields)).map_err(|_| fail())?;
                policy
                    .validate_runners(name)
                    .map_err(|reason| vec![reason])?;
                projected.insert(name.clone(), policy);
            }
        }
        result.ignored_policy |= global_consumers.into_iter().flatten().any(|(name, entry)| {
            !consumers.is_some_and(|entries| entries.contains_key(name))
                && entry
                    .as_object()
                    .is_some_and(|entry| entry.keys().any(|key| !scoped_field(key)))
        });
        result.applied |= !result.names.is_empty() || !projected.is_empty();
        result.consumers = Arc::new(projected);
        Ok(result)
    }
}

fn consumer_map(object: &Map<String, Value>) -> Option<Option<&Map<String, Value>>> {
    match object.get("consumers") {
        Some(value) => value.as_object().map(Some),
        None => Some(None),
    }
}

fn pointer_token(key: &str) -> String {
    key.replace('~', "~0").replace('/', "~1")
}

/// Check the runner lists a workspace or project layer sets with the same
/// rules as a global runner list, naming the offending list. Enrollment is not
/// checked here: it belongs to the global settings and is applied per request.
pub(crate) fn validate_scoped_runner_lists(
    effective: &Value,
    sources: &BTreeMap<String, Layer>,
) -> Result<(), (String, String)> {
    let consumers = effective.get("consumers").and_then(Value::as_object);
    for (name, entry) in consumers.into_iter().flatten() {
        let Some(runners) = entry.get("runners") else {
            continue;
        };
        let pointer = format!("/consumers/{}/runners", pointer_token(name));
        if !scoped_source(sources, &pointer, true) {
            continue;
        }
        let policy = Consumer {
            runners: Some(
                serde_json::from_value(runners.clone())
                    .map_err(|error| (pointer.clone(), error.to_string()))?,
            ),
            ..Consumer::default()
        };
        policy
            .validate_runners(name)
            .map_err(|reason| (pointer, reason))?;
    }
    Ok(())
}

/// Whether a workspace or project layer supplied the value at `pointer`, or,
/// with `nested`, any value below it.
fn scoped_source(sources: &BTreeMap<String, Layer>, pointer: &str, nested: bool) -> bool {
    let scoped = |layer: &Layer| matches!(layer, Layer::Workspace | Layer::Project);
    let prefix = format!("{pointer}/");
    sources.get(pointer).is_some_and(scoped)
        || nested
            && sources
                .range(prefix.clone()..)
                .take_while(|(key, _)| key.starts_with(&prefix))
                .any(|(_, layer)| scoped(layer))
}

fn scoped_field(key: &str) -> bool {
    matches!(key, "runners" | "service_tier" | "service_tiers")
}
