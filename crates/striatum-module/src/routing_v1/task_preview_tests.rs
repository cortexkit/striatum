//! The task preview must agree with `route.what_if`.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Mutex;

use serde_json::{json, Value};

use super::select::ProfileLookup;
use super::task_preview::{preview, DemandPoint, PointOutcome, TaskRequest};
use super::{Caller, Deps};

/// Demands compared so far, by settings path.
static COMPARED: Mutex<BTreeMap<PathBuf, usize>> = Mutex::new(BTreeMap::new());

/// The parts of a `route.what_if` row that a preview answers.
fn row_outcome(row: &Value) -> Value {
    match row["pick"].as_object() {
        Some(pick) => json!({
            "route": pick["route"], "variant": pick["variant"], "billing": pick["billing"],
        }),
        None => json!({
            "code": row["refusal"]["code"], "reason": row["refusal"]["detail"]["reason"],
        }),
    }
}

fn outcome(outcome: &PointOutcome) -> Value {
    match outcome {
        Ok(picked) => json!({
            "route": picked.route.route_key, "variant": picked.route.variant,
            "billing": picked.route.billing,
        }),
        Err(refusal) => json!({"code": refusal.code, "reason": refusal.reason}),
    }
}

/// Answer the demands of a finished `route.what_if` sweep again through the
/// preview, in one call, and compare every row.
pub(super) async fn assert_agrees(
    request: TaskRequest<'_>,
    eq: Option<f64>,
    rows: &[Value],
    caller: &Caller,
    deps: &Deps<'_>,
    profile_lookup: &ProfileLookup,
) {
    if rows.is_empty() || crate::account_selection::Sweep::hooked(deps.routing_config_path) {
        return;
    }
    let points: Vec<_> = rows
        .iter()
        .map(|row| DemandPoint {
            iq: row["iq"].as_f64().unwrap(),
            eq,
        })
        .collect();
    let consumer = request.consumer;
    let answer = Box::pin(preview(
        TaskRequest {
            points: &points,
            ..request
        },
        caller,
        deps,
        profile_lookup,
    ))
    .await
    .unwrap();
    for (at, row) in rows.iter().enumerate() {
        assert_eq!(
            outcome(answer.at(at)),
            row_outcome(row),
            "{consumer} at iq {} eq {eq:?}",
            points[at].iq
        );
        *COMPARED
            .lock()
            .unwrap()
            .entry(deps.routing_config_path.to_path_buf())
            .or_default() += 1;
    }
}
