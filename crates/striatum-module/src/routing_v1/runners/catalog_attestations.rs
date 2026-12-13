use std::collections::BTreeMap;

use serde_json::{Map, Value};

const LIVE_MARKS: [&str; 4] = ["nonce_verified", "first_party", "incarnation", "spawn"];

/// Keeps the last live trust marks and expected route target while the daemon
/// lists a module's installed row instead of its live registration.
#[derive(Default)]
pub(super) struct CatalogAttestations {
    last_running: BTreeMap<String, Map<String, Value>>,
}

impl CatalogAttestations {
    pub(super) fn apply(&mut self, modules: &mut Value) {
        let Some(entries) = modules.as_array_mut() else {
            return;
        };
        // A missing or gone row ends continuity. Only running rows and
        // transitions from an observed running row carry marks forward.
        let mut previous = std::mem::take(&mut self.last_running);
        for entry in entries.iter_mut().filter_map(Value::as_object_mut) {
            let Some(module) = entry
                .get("module_id")
                .and_then(Value::as_str)
                .map(str::to_owned)
            else {
                continue;
            };
            match entry.get("state").map(Value::as_str) {
                // Older daemons omit state on their live-only catalog rows.
                None | Some(Some("running")) => {
                    let marks = LIVE_MARKS.into_iter().filter_map(|key| {
                        entry.get(key).map(|value| (key.to_owned(), value.clone()))
                    });
                    self.last_running.insert(module, marks.collect());
                }
                Some(Some("restarting" | "starting")) => {
                    for key in LIVE_MARKS {
                        entry.remove(key);
                    }
                    if let Some(marks) = previous.remove(&module) {
                        entry.extend(marks.clone());
                        self.last_running.insert(module, marks);
                    }
                }
                Some(_) => {}
            }
        }
    }
}

#[cfg(test)]
#[path = "catalog_attestations_tests.rs"]
mod tests;
