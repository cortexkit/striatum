use std::{collections::BTreeMap, sync::Arc};

use serde::Deserialize;
use serde_json::{value::RawValue, Value};
use striatum_core::BillingRate;

use super::{decode::CatalogPage, CatalogSnapshot, PlaneCatalog};

pub(crate) const PROVIDER: &str = "fireworks-ai";
pub(crate) const BASE: &str = "accounts/fireworks/models/deepseek-v4p1-flash-1214";
pub(crate) const SPOT: &str = "accounts/fireworks/routers/deepseek-v4p1-flash-1214-spot";

/// Rows the catalog marks with `model.variant_of`: two with a base, one without.
pub(crate) const VARIANTS: [&str; 3] = [
    "accounts/fireworks/routers/deepseek-v4p1-flash-1214-flex-spot",
    "accounts/fireworks/routers/deepseek-v4p1-flash-1214-us-spot",
    "accounts/fireworks/routers/missing-spot",
];

pub(crate) const SAMPLES: &str = include_str!("../../fixtures/service-levels-58f75bc4.json");

/// A metered login uses the imported list rates when the catalog has no login-specific prices.
pub(crate) fn metered_catalog(
    snapshot: &CatalogSnapshot,
    facts: &[striatum_core::ModelFact],
) -> PlaneCatalog {
    let mut catalog = PlaneCatalog::ordinary_test_catalog(facts);
    catalog.base = snapshot.rates.clone();
    catalog
}

/// All five sample replies as one catalog, with `edit` applied to each row.
pub(crate) fn every_row(edit: impl Fn(&mut Value)) -> Arc<CatalogSnapshot> {
    let cases: BTreeMap<String, Value> = serde_json::from_str(SAMPLES).unwrap();
    assert_eq!(cases.len(), 5);
    let mut pages = cases.into_values().map(|mut case| {
        let reply = &mut case["response"];
        reply["models"]
            .as_object_mut()
            .unwrap()
            .values_mut()
            .for_each(&edit);
        CatalogPage::read(reply.to_string().as_bytes(), true).unwrap()
    });
    let mut catalog = pages.next().unwrap();
    for page in pages {
        catalog.append(page).unwrap();
    }
    catalog.finish().unwrap()
}

pub(crate) fn snapshot() -> Arc<CatalogSnapshot> {
    #[derive(Deserialize)]
    struct Case<'a> {
        #[serde(borrow)]
        response: &'a RawValue,
    }

    let cases: BTreeMap<String, Case<'_>> = serde_json::from_str(SAMPLES).unwrap();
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
