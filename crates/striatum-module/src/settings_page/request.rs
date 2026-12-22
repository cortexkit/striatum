//! The part of a request that both operations of the settings page share: the
//! settings a draft was made from, and the edits it holds.

use std::path::Path;

use cortexkit_role_routing::errors::{Refusal as WireRefusal, RefusalCode};
use serde::de::DeserializeOwned;
use serde_json::Value;
use subc_protocol::ErrorBody;

use super::{held, Base, Draft, Edit, Refusal};

impl From<Refusal> for WireRefusal {
    fn from(refusal: Refusal) -> Self {
        let body = ErrorBody::from(refusal);
        Self {
            code: RefusalCode::parse(&body.code),
            message: body.message,
            detail: match body.detail {
                Some(Value::Object(detail)) => detail,
                _ => Default::default(),
            },
        }
    }
}

/// Open the draft that a request's `base` and `edits` describe, on the user
/// settings routing holds for `path`. Without edits the draft is the saved
/// settings.
///
/// Edits mean nothing without the settings they were made from, so they need a
/// `base`. `base_required` asks for one in every request.
pub(crate) fn open_draft(
    params: &Value,
    path: &Path,
    base_required: bool,
) -> Result<Draft, WireRefusal> {
    let base: Option<Base> = member(params, "base")?;
    let edits: Vec<Edit> = member(params, "edits")?.unwrap_or_default();
    if base.is_none() && (base_required || !edits.is_empty()) {
        return Err(WireRefusal::invalid_request(
            "base",
            "base must name the settings these edits were made from",
        ));
    }
    let saved = held(path)?;
    Ok(match base {
        Some(base) => Draft::open(&saved, &base, &edits)?,
        None => Draft::unedited(&saved),
    })
}

fn member<T: DeserializeOwned>(params: &Value, name: &str) -> Result<Option<T>, WireRefusal> {
    params
        .get(name)
        .map(|value| {
            serde_json::from_value(value.clone())
                .map_err(|error| WireRefusal::invalid_request(name, format!("{name}: {error}")))
        })
        .transpose()
}
