//! Reject outdated settings spellings and name the current ones.

use serde_json::Value;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Site {
    Root,
    Panels,
    Panel,
    Models,
    Model,
    Providers,
    Provider,
    Accounts,
    Other,
}

impl Site {
    fn child(self, key: &str) -> Self {
        match (self, key) {
            (Self::Root, "panels") => Self::Panels,
            (Self::Root, "models") => Self::Models,
            (Self::Root, "providers") => Self::Providers,
            (Self::Panels, _) => Self::Panel,
            (Self::Models, _) => Self::Model,
            (Self::Providers, _) => Self::Provider,
            (Self::Root | Self::Provider, "accounts") => Self::Accounts,
            _ => Self::Other,
        }
    }

    fn renames(self) -> &'static [(&'static str, &'static str)] {
        match self {
            Self::Panel => &[("extraBy", "extra_by"), ("topK", "top_k")],
            Self::Model => &[("speed", "output_tokens_per_second")],
            _ => &[],
        }
    }

    fn duration(self, key: &str, value: &Value) -> Option<String> {
        (self == Self::Accounts
            && matches!(
                key,
                "max_hold" | "hold_when_reset_within" | "unknown_reset_retry"
            ))
        .then(|| value.as_number().map(|n| format!("{n}s")))
        .flatten()
    }
}

pub(crate) fn pointer(path: &str, key: &str) -> String {
    format!("{path}/{}", key.replace('~', "~0").replace('/', "~1"))
}

pub(super) fn validate(value: &Value) -> Result<(), String> {
    visit(value, Site::Root, "")?;
    let fields = value.as_object().into_iter().flatten();
    // Agent names are compared without the spaces around them, so such a name
    // in this list does what it says.
    for (key, child) in fields.filter(|(key, _)| *key != "head_agents") {
        refuse_padded_name(key, &pointer("", key))
            .and_then(|()| refuse_padded_names(child, &pointer("", key)))
            .map_err(|(path, reason)| format!("invalid routing config: {path}: {reason}"))?;
    }
    Ok(())
}

/// Refuse a name that starts or ends with a space, among the keys of `value` and
/// inside its lists. Names are compared exactly, so nothing has such a name and
/// a rule under it would load without ever applying, also one that is meant to
/// limit spending. Returns the path and the reason.
pub(crate) fn refuse_padded_names(value: &Value, path: &str) -> Result<(), (String, String)> {
    match value {
        Value::Object(fields) => fields.iter().try_for_each(|(key, child)| {
            let path = pointer(path, key);
            refuse_padded_name(key, &path)?;
            refuse_padded_names(child, &path)
        }),
        Value::Array(items) => items.iter().enumerate().try_for_each(|(index, item)| {
            let path = pointer(path, &index.to_string());
            match item {
                Value::String(name) => refuse_padded_name(name, &path),
                _ => refuse_padded_names(item, &path),
            }
        }),
        _ => Ok(()),
    }
}

/// The same for one name at `path`. The parts of a route are names of their own.
pub(crate) fn refuse_padded_name(name: &str, path: &str) -> Result<(), (String, String)> {
    if name.split('/').all(|part| part.trim() == part) {
        return Ok(());
    }
    Err((
        path.to_owned(),
        format!("a name in {name:?} starts or ends with a space; remove the space"),
    ))
}

pub(super) fn null_error(path: &str) -> String {
    if path.is_empty() {
        "invalid routing config: expected an object, not null".into()
    } else {
        format!("invalid routing config: invalid type at {path}: null is not allowed; omit the field instead")
    }
}

fn visit(value: &Value, site: Site, path: &str) -> Result<(), String> {
    match value {
        Value::Object(fields) => {
            for &(old, new) in site.renames() {
                if fields.contains_key(old) {
                    return Err(format!(
                        "old routing config key {}; use {}",
                        pointer(path, old),
                        pointer(path, new)
                    ));
                }
            }
            for (key, child) in fields {
                let child_path = pointer(path, key);
                if let Some(text) = site.duration(key, child) {
                    return Err(format!(
                        "{child_path} must use a duration string; use {text:?}"
                    ));
                }
                visit(child, site.child(key), &child_path)?;
            }
        }
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                visit(item, Site::Other, &pointer(path, &index.to_string()))?;
            }
        }
        Value::Null => return Err(null_error(path)),
        _ => {}
    }
    Ok(())
}
