//! `model.variant_of`: the catalog's mark on a model id that sells another
//! model's interruptible or region-bound service.

use std::collections::HashSet;
use std::sync::{Mutex, OnceLock};

use serde_json::Value;

/// Whether the catalog marks this model as a variant.
///
/// That `model.variant_of` is present is the whole rule. Its members only
/// describe the variant, so an unknown base, level or future member never lifts the mark.
/// A malformed value also marks the row: refusing one automatic pick is safer
/// than starting a run that can stop mid-reply or leave its region.
pub(super) fn decode(provider: &str, model: &str, entry: &Value) -> bool {
    let Some(mark) = entry.get("model.variant_of").filter(|mark| !mark.is_null()) else {
        return false;
    };
    if !mark.is_object() && first_report(provider, model) {
        eprintln!("[striatum] malformed model.variant_of on {provider}/{model}: expected an object; the model still runs only when named");
    }
    true
}

/// Whether this model's malformed mark hasn't been reported yet. Every catalog
/// refresh decodes the same row again.
fn first_report(provider: &str, model: &str) -> bool {
    static WARNED: OnceLock<Mutex<HashSet<(String, String)>>> = OnceLock::new();
    WARNED
        .get_or_init(Default::default)
        .lock()
        .is_ok_and(|mut warned| warned.insert((provider.to_owned(), model.to_owned())))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::fusiform_catalog::decode_catalog_get;

    #[test]
    fn variant_mark_is_decoded_by_presence_alone() {
        for (value, marked) in [
            (
                json!({"model_id":"absent", "levels":["spot"], "region":null}),
                true,
            ),
            (
                json!({"model_id":null, "levels":["spot"], "region":"us"}),
                true,
            ),
            (
                json!({"model_id":"base", "levels":["overnight"], "region":"mars", "future":1}),
                true,
            ),
            (json!({}), true),
            (json!("spot"), true),
            (json!(false), true),
            (json!([]), true),
            (json!(null), false),
        ] {
            let snapshot = decode_catalog_get(
                json!({"catalog_version":42, "resolved_at_ms":123, "models":{
                    "p/marked":{"existence":"present", "model.variant_of":value},
                    "p/plain-spot":{"existence":"present"}
                }})
                .to_string(),
            )
            .unwrap();
            let (facts, _) = snapshot.parts();
            let named_only = |model: &str| {
                facts
                    .iter()
                    .find(|fact| fact.model_id == model)
                    .unwrap()
                    .named_only
            };
            assert_eq!(named_only("marked"), marked, "{value}");
            assert!(!named_only("plain-spot"), "ids are never parsed");
        }
    }

    #[test]
    fn malformed_variant_mark_is_reported_once_per_model() {
        assert!(first_report("variant-mark-test", "a"));
        assert!(!first_report("variant-mark-test", "a"));
        assert!(first_report("variant-mark-test", "b"));
    }
}
