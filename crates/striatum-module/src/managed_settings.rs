//! Routing's settings hooks and the channel-0 session that drives them.

mod problem;
mod projects;
mod repeated_key;
mod session;
#[cfg(test)]
#[path = "managed_settings/test_daemon/tests.rs"]
pub(crate) mod test_daemon;
#[cfg(test)]
mod tests;
pub(super) use problem::{problem, set_problem, Problem, RETRY_AFTER_S};
pub(super) use projects::{cached_project_view, project_view, RequestViews};
pub(super) use session::{is_settings_frame, Session, PROJECTS_CAPABILITY, WAITING};

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use serde_json::Value;
use subc_client_rs::config::{
    parse_layer, ApplyKind, ConfigDeclareRequest, ConfigLayerSnapshot, ConfigReviewRefusal,
    ConfigReviewReply, ConfigReviewRequest, ConfigStatus, ConfigView, FieldChange, Layer,
    LayerValue, RecordedValue, Schema, ValidationContext,
};

use crate::{config_overrides, startup_settings::check_config_at, ModuleError};

struct Settings {
    module_id: String,
    path: PathBuf,
}

pub(super) fn emitted_schema() -> &'static Value {
    static SCHEMA: OnceLock<Value> = OnceLock::new();
    SCHEMA.get_or_init(|| {
        serde_json::from_str(&config_overrides::routing_config_schema())
            .expect("the routing settings schema is generated JSON")
    })
}

pub(super) fn parse_layer_document(document: &str) -> Result<Value, String> {
    let json = subc_jsonc::jsonc_to_json(document)?;
    serde_json::from_str(&json).map_err(|error| error.to_string())
}

/// Read a settings file by the rules of the CortexKit service, which refuses more
/// than a plain JSON reader does. Its error names no place, so look for one.
fn parse_as_the_service(document: &str) -> Result<Value, String> {
    let value = parse_layer_document(document)?;
    parse_layer(document.as_bytes()).map_err(|error| {
        subc_jsonc::jsonc_to_json(document)
            .ok()
            .and_then(|json| repeated_key::find(&json))
            .map_or_else(
                || error.to_string(),
                |path| format!("{path} stands twice; keep one of the two"),
            )
    })?;
    Ok(value)
}

fn is_global_fleet_snapshot(snapshot: &ConfigLayerSnapshot) -> bool {
    snapshot.path.is_none() && snapshot.project_id.is_none() && snapshot.workspace_id.is_none()
}

/// Validate the local file offline, without a fleet snapshot from the daemon.
pub(super) fn validate_user_file(module_id: &str, document: Option<&str>) -> Result<(), String> {
    let user_layer = document
        .map(parse_as_the_service)
        .transpose()?
        .map(|value| LayerValue::new(Layer::User, value));
    let tuple = Schema::new(emitted_schema().clone())
        .map_err(|error| error.to_string())?
        .review_tuple(
            user_layer.as_slice(),
            &ValidationContext::new(module_id, None),
        )
        .map_err(|error| error.to_string())?;
    // The managed view includes schema defaults, so check that routing can
    // also load the merged settings it would get from the daemon.
    let effective = serde_json::to_string(&tuple.effective).map_err(|error| error.to_string())?;
    config_overrides::validate_review_document(&effective).map_err(|(_, reason)| reason)
}

impl Settings {
    fn config_declaration(&self) -> Result<ConfigDeclareRequest, ModuleError> {
        let path = self.path.to_str().ok_or_else(|| {
            ModuleError::Message("the routing settings path is not valid UTF-8".into())
        })?;
        Ok(ConfigDeclareRequest::new(
            emitted_schema().clone(),
            path,
            vec![],
        ))
    }

    fn config_review(&self, request: ConfigReviewRequest) -> ConfigReviewReply {
        static SCHEMA: OnceLock<Result<Schema, ConfigReviewRefusal>> = OnceLock::new();
        match SCHEMA.get_or_init(|| {
            Schema::new(emitted_schema().clone()).map_err(|error| {
                ConfigReviewRefusal::new(
                    "schema_invalid",
                    vec![error.path.clone()],
                    vec![error.to_string()],
                )
            })
        }) {
            Ok(schema) => review(schema, &self.module_id, request),
            Err(error) => ConfigReviewReply::new(vec![], vec![error.clone()]),
        }
    }

    fn config_apply(&self, view: &ConfigView) -> Result<bool, Vec<String>> {
        if view.project_id.is_some()
            || !matches!(
                view.status,
                ConfigStatus::Active | ConfigStatus::Pending | ConfigStatus::Unstamped
            )
            || view.layers.iter().any(|layer| {
                layer.module_id != self.module_id
                    || match layer.layer.known_layer() {
                        Some(Layer::Fleet) => !is_global_fleet_snapshot(layer),
                        Some(Layer::User) | None => {
                            layer.project_id.is_some() || layer.workspace_id.is_some()
                        }
                        _ => true,
                    }
            })
        {
            return Err(vec![
                "config.get returned an invalid global routing settings view".into(),
            ]);
        }
        // The daemon already merged the view, including any layers routing
        // doesn't recognize. Don't re-merge the snapshots for delivery.
        config_overrides::apply_managed(&self.path, &view.effective).map_err(|error| vec![error])
    }

    fn config_files(path: &Path) -> Result<(), ModuleError> {
        check_config_at(path)
    }
}

fn review(schema: &Schema, module_id: &str, request: ConfigReviewRequest) -> ConfigReviewReply {
    match review_layers(schema, module_id, request) {
        Ok(fields) => ConfigReviewReply::new(fields, vec![]),
        Err(refusal) => ConfigReviewReply::new(vec![], vec![refusal]),
    }
}

pub(super) fn review_layers(
    schema: &Schema,
    module_id: &str,
    request: ConfigReviewRequest,
) -> Result<Vec<FieldChange>, ConfigReviewRefusal> {
    let mut layers = Vec::new();
    let mut raw_user = None;
    let mut raw_fleet = Vec::new();
    let project = request
        .layers
        .iter()
        .find_map(|layer| layer.project_id.clone());
    let refuse = |code, paths, reason| {
        let mut refusal = ConfigReviewRefusal::new(code, paths, vec![reason]);
        refusal.project_id.clone_from(&project);
        refusal
    };
    let invalid_document = |reason| refuse("value_invalid", vec![String::new()], reason);
    let unsupported_layer = |snapshot: &ConfigLayerSnapshot| {
        // Omitting a layer would make the candidate tuple and its field
        // changes incomplete. A refusal prevents the daemon approving it.
        refuse(
            "layer_forbidden",
            vec![String::new()],
            format!(
                "routing is too old to review settings layer {:?}",
                snapshot.layer.as_str()
            ),
        )
    };
    if let Some(snapshot) = request
        .base
        .iter()
        .flat_map(|view| &view.layers)
        .find(|snapshot| snapshot.layer.known_layer().is_none())
    {
        return Err(unsupported_layer(snapshot));
    }
    for snapshot in request.layers {
        let layer = snapshot.layer.known_layer();
        let scope = snapshot.project_id.as_deref();
        let scope_ok = match layer {
            Some(Layer::Fleet) => is_global_fleet_snapshot(&snapshot),
            _ => {
                scope == project.as_deref()
                    && match layer {
                        Some(Layer::User) => snapshot.workspace_id.is_none(),
                        Some(Layer::Workspace) => {
                            scope.is_some() && snapshot.workspace_id.is_some()
                        }
                        Some(Layer::Project) => scope.is_some(),
                        None => true,
                        _ => false,
                    }
            }
        };
        if snapshot.module_id != module_id || !scope_ok {
            return Err(refuse(
                "layer_forbidden",
                vec![String::new()],
                "routing settings snapshots disagree on module, project, or layer scope".into(),
            ));
        }
        let layer = layer.ok_or_else(|| unsupported_layer(&snapshot))?;
        if let Some(bytes) = snapshot.bytes {
            let document =
                String::from_utf8(bytes).map_err(|error| invalid_document(error.to_string()))?;
            let value = if layer == Layer::Fleet {
                serde_json::from_str(&document)
                    .map_err(|error| invalid_document(error.to_string()))?
            } else {
                parse_layer_document(&document).map_err(invalid_document)?
            };
            layers.push(LayerValue::new(layer, value));
            match layer {
                Layer::User => raw_user = Some(document),
                Layer::Fleet => raw_fleet.push(document),
                _ => {}
            }
        }
    }
    let tuple = schema
        .review_tuple(&layers, &ValidationContext::new(module_id, project.clone()))
        .map_err(|error| refuse("value_invalid", vec![error.path.clone()], error.to_string()))?;
    let old = request.base.as_ref();
    // Use the SDK's field boundaries, including arrays that are replaced as a
    // unit. Include old source paths so removed fields can also be reported.
    let paths: BTreeSet<_> = tuple
        .sources
        .keys()
        .chain(old.into_iter().flat_map(|view| view.sources.keys()))
        .collect();
    let fields: Vec<_> = paths
        .into_iter()
        .filter_map(|path| {
            let before = old.and_then(|view| view.effective.pointer(path));
            let after = tuple.effective.pointer(path);
            let old_source = source_at(old.map(|view| &view.sources), path);
            let new_source = source_at(Some(&tuple.sources), path);
            if before == after && old_source == new_source {
                return None;
            }
            let mut field = FieldChange::new(
                module_id,
                path.as_str(),
                RecordedValue::new(before.cloned().unwrap_or(Value::Null)),
                RecordedValue::new(after.cloned().unwrap_or(Value::Null)),
                ApplyKind::Live,
            );
            field.project_id.clone_from(&project);
            field.old_source = old_source;
            field.new_source = new_source;
            Some(field)
        })
        .collect();
    let validate_document = |document: &str, is_source: fn(Layer) -> bool| {
        config_overrides::validate_review_document(document).map_err(|(mut paths, reason)| {
            if paths.is_empty() {
                paths.extend(
                    fields
                        .iter()
                        .filter(|field| is_source(field.new_source) || is_source(field.old_source))
                        .map(|field| field.path.clone()),
                );
            }
            refuse("value_invalid", paths, reason)
        })
    };
    // Validate the original text so repeated keys cannot disappear in the
    // merge. Fleet values are global, even during review of a project tuple.
    for document in &raw_fleet {
        validate_document(document, |layer| layer == Layer::Fleet)?;
    }
    // A project list cannot change global runner enrollment, but its own
    // entries must still be well formed.
    if project.is_some() {
        crate::project_settings::validate_scoped_consumers(&tuple.effective, &tuple.sources)
            .map_err(|(path, reason)| refuse("value_invalid", vec![path], reason))?;
        return Ok(fields);
    }
    let effective = serde_json::to_string(&tuple.effective)
        .map_err(|error| invalid_document(error.to_string()))?;
    if let Some(document) = &raw_user {
        validate_document(document, |layer| layer == Layer::User)?;
    }
    // Merged defaults can interact with fields the operator supplied.
    validate_document(&effective, |layer| {
        matches!(layer, Layer::Fleet | Layer::User)
    })?;
    Ok(fields)
}

fn source_at(sources: Option<&BTreeMap<String, Layer>>, path: &str) -> Layer {
    sources
        .and_then(|sources| sources.get(path))
        .copied()
        .unwrap_or(Layer::Default)
}
