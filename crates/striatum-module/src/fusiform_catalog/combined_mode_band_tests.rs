use super::{decode::CatalogPage, decode_plane_get, CatalogSnapshot, PlaneReply};
use serde_json::{json, Value};
use std::sync::Arc;
use striatum_core::BillingRate;

const SOL: &str = "openai/gpt-6.2-sol";
const ASTRA: &str = "openai/gpt-6.2-astra";

pub(crate) struct Sample {
    pub(crate) route: &'static str,
    bytes: &'static [u8],
}

pub(crate) const SOL_CURRENT: Sample = Sample {
    route: SOL,
    bytes: include_bytes!("../../fixtures/combined-mode-band-v1/sol-current.json"),
};
pub(crate) const ASTRA_CURRENT: Sample = Sample {
    route: ASTRA,
    bytes: include_bytes!("../../fixtures/combined-mode-band-v1/astra-current.json"),
};
pub(crate) const SOL_DATED_BEFORE: Sample = Sample {
    route: SOL,
    bytes: include_bytes!("../../fixtures/combined-mode-band-v1/sol-dated-before.json"),
};
pub(crate) const SOL_DATED_AFTER: Sample = Sample {
    route: SOL,
    bytes: include_bytes!("../../fixtures/combined-mode-band-v1/sol-dated-after.json"),
};

fn is_combined(key: &str) -> bool {
    let mut parts = key.split('.');
    parts.next() == Some("rate")
        && parts.next().is_some()
        && parts.next() == Some("above_context")
        && parts
            .next()
            .is_some_and(|tokens| tokens.parse::<u64>().is_ok())
        && parts.next() == Some("mode")
        && parts.next().is_some()
        && parts.next().is_none()
}

impl Sample {
    pub(crate) fn reply(&self, with_combined: bool) -> Value {
        let mut reply: Value = serde_json::from_slice(self.bytes).unwrap();
        let row = reply["models"][self.route].as_object_mut().unwrap();
        assert_eq!(row.keys().filter(|key| is_combined(key)).count(), 8);
        if !with_combined {
            row.retain(|key, _| !is_combined(key));
        }
        reply
    }
}

pub(crate) fn read_catalog(reply: &Value) -> Arc<CatalogSnapshot> {
    CatalogPage::read(&serde_json::to_vec(reply).unwrap(), true)
        .unwrap()
        .finish()
        .unwrap()
}

pub(crate) fn api_plane_for(reply: &Value) -> Vec<u8> {
    // The exported replies were not auth-specific. Wrap the same rows in a
    // synthetic metered plane so the API-key path uses the captured rates.
    serde_json::to_vec(&json!({
        "plane": {"provider_id":"openai", "auth_method":"apikey", "kind":"upstream"},
        "models": reply["models"],
    }))
    .unwrap()
}

#[test]
fn catalog_and_billing_plane_accept_combined_keys_without_changing_components() {
    for (sample, band, fast, ultrafast, combined) in [
        (SOL_CURRENT, 4.0, 4.0, 6.0, 12.0),
        (ASTRA_CURRENT, 16.0, 16.0, 24.0, 48.0),
        (SOL_DATED_BEFORE, 4.0, 4.0, 6.0, 12.0),
        (SOL_DATED_AFTER, 4.0, 4.0, 12.0, 24.0),
    ] {
        let route = sample.route;
        let read = |with_combined| {
            let mut reply = sample.reply(with_combined);
            // A rate-filtered reply omits existence, which the ordinary
            // catalog reader needs to distinguish a live row from a withdrawal.
            assert!(reply["models"][route].get("existence").is_none());
            reply["models"][route]["existence"] = json!("present");
            let snapshot = read_catalog(&reply);
            assert_eq!(snapshot.parts().0.len(), 1);
            assert!(snapshot.model(route).unwrap().present);
            // Every unreadable well-formed model key would be retained and
            // sent to the unreadable-entry warning path instead of installed.
            assert!(snapshot.retained.is_empty(), "{route}");
            let PlaneReply::Served(plane) = decode_plane_get(&api_plane_for(&reply)).unwrap()
            else {
                panic!("{route}: billing plane was refused");
            };
            assert_eq!(plane.rates, snapshot.rates);
            snapshot
        };

        let with = read(true);
        let without = read(false);
        assert_eq!(with.cursor, without.cursor);
        assert_eq!(with.facts, without.facts);
        let mut all = with.rates[route].rates.clone();
        for (key, rate) in [
            ("rate.input.above_context.272000", band),
            ("rate.input.mode.fast", fast),
            ("rate.input.mode.ultrafast", ultrafast),
            ("rate.input.above_context.272000.mode.ultrafast", combined),
        ] {
            assert_eq!(all[key], BillingRate::Priced { rate }, "{route}: {key}");
        }
        let total = all.len();
        all.retain(|key, _| !is_combined(key));
        assert_eq!(total - all.len(), 8, "{route}: decoded combined keys");
        assert_eq!(all, without.rates[route].rates, "{route}: existing rates");
    }
}
