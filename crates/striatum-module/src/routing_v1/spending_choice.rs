use std::borrow::Cow;

use cortexkit_role_routing::errors::{Refusal, RefusalCode, SpendingChoice, SpendingUnsettled};
use serde_json::Value;

use super::Caller;

/// Leave the request shape that the existing admission and replay parsers know.
/// A separate value lets the handler defer errors until after authorization.
pub(crate) fn separate(params: &Value) -> (Cow<'_, Value>, Option<&Value>) {
    let Some(fields) = params.as_object() else {
        return (Cow::Borrowed(params), None);
    };
    let Some(choice) = fields.get("choice") else {
        return (Cow::Borrowed(params), None);
    };
    let remaining = fields
        .iter()
        .filter(|(name, _)| *name != "choice")
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect();
    (Cow::Owned(Value::Object(remaining)), Some(choice))
}

pub(crate) fn parse(
    value: Option<&Value>,
    caller: &Caller,
) -> Result<Option<SpendingChoice>, Refusal> {
    let Some(value) = value else { return Ok(None) };
    if !caller.spending_unsettled {
        return Err(Refusal::invalid_request(
            "choice",
            "This route did not declare support for repeating unsettled spending checks.",
        ));
    }
    value
        .as_str()
        .and_then(|text| SpendingChoice::new(text).ok())
        .map(Some)
        .ok_or_else(|| {
            // Report the format, not a malformed value the caller supplied.
            Refusal::invalid_request("choice", "choice must be 1–256 printable ASCII bytes")
        })
}

pub(crate) fn unsettled(retry_after_ms: Option<i64>, choice: SpendingChoice) -> Refusal {
    Refusal::with(
        RefusalCode::SpendingUnsettled,
        "The spending check is not settled yet. Retry the same account request with this choice.",
        &SpendingUnsettled::new(retry_after_ms, choice),
    )
}

/// A supplied choice is not permission to spend. Until the allocator can
/// compare the terms and obtain a fresh verdict, only recorded answers replay.
pub(crate) fn retry(choice: &SpendingChoice) -> Refusal {
    unsettled(Some(1000), choice.clone())
}
