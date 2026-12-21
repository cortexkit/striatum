use std::{collections::BTreeMap, sync::Arc};

use serde::Deserialize;
use serde_json::value::RawValue;
use striatum_core::BillingRate;

use super::{decode::CatalogPage, CatalogSnapshot, PlaneCatalog};

pub(crate) const PROVIDER: &str = "fireworks-ai";
pub(crate) const BASE: &str = "accounts/fireworks/models/deepseek-v4p1-flash-1214";
pub(crate) const SPOT: &str = "accounts/fireworks/routers/deepseek-v4p1-flash-1214-spot";

pub(crate) fn snapshot() -> Arc<CatalogSnapshot> {
    #[derive(Deserialize)]
    struct Case<'a> {
        #[serde(borrow)]
        response: &'a RawValue,
    }

    let cases: BTreeMap<String, Case<'_>> =
        serde_json::from_str(include_str!("../../fixtures/fireworks-1221.json")).unwrap();
    let page =
        |label: &str| CatalogPage::read(cases[label].response.get().as_bytes(), true).unwrap();
    // Validate the twin against the base after both replies have been read.
    let mut snapshot = page("catalog.get — speed twin Fireworks DeepSeek Flash 1214 Spot twin");
    snapshot
        .append(page(
            "catalog.get — speed twin Fireworks DeepSeek Flash 1214 base",
        ))
        .unwrap();
    snapshot.finish().unwrap()
}

#[test]
fn fireworks_base_decodes_all_mode_rates_without_borrowing_from_the_spot_twin() {
    let snapshot = snapshot();
    let catalog = PlaneCatalog {
        base: snapshot.rates.clone(),
        ..Default::default()
    };
    let base = format!("{PROVIDER}/{BASE}");
    let twin = format!("{PROVIDER}/{SPOT}");
    for (mode, input, output, cache_read) in [
        ("priority", 0.1875, 0.75, 0.00375),
        ("flex", 0.075, 0.6, 0.0),
        ("spot", 0.075, 0.3, 0.0015),
        ("ultrafast", 0.375, 1.5, 0.0075),
    ] {
        assert_eq!(
            catalog.mode_rates(&base, None, mode),
            BTreeMap::from([
                ("rate.input".into(), BillingRate::Priced { rate: input }),
                ("rate.output".into(), BillingRate::Priced { rate: output }),
                (
                    "rate.cache_read".into(),
                    BillingRate::Priced { rate: cache_read }
                ),
            ]),
            "base rates for {mode}"
        );
        assert!(catalog.mode_rates(&twin, None, mode).is_empty());
    }
}
