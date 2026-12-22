//! The stored mark for models the catalog calls interruptible or regional variants.

use cortexkit_test_support::ScratchDir;
use striatum_core::{FactSource, ModelFact, RouteStateStore};
use striatum_store::{
    dev_descriptor, FusiformCatalogCursor, FusiformFactUpdate, SqliteRouteStateStore,
};

use super::route_state_store::fact;

fn update(model: &str, named_only: bool) -> FusiformFactUpdate {
    FusiformFactUpdate {
        provider_id: "test".into(),
        model_id: model.into(),
        auth_methods: None,
        login_methods_documented: false,
        present: true,
        context_window: Some(64_000.0),
        max_output_tokens: None,
        cost_tier: None,
        cost_per_mtok_out: None,
        input_rate: None,
        cache_read_rate: None,
        cache_write_rate: None,
        reasoning_rate: None,
        supports_vision: None,
        supports_tool_use: Some(true),
        reasoning_efforts: None,
        catalog_efforts: None,
        canonical_id: None,
        upstream_status: None,
        lineage: None,
        model_type: None,
        model_kind: None,
        mode_of: None,
        named_only,
    }
}

#[test]
fn named_only_mark_follows_the_catalog_across_reopens() {
    let scratch = ScratchDir::new("named-only");
    let descriptor = dev_descriptor(
        "striatum",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let open = || SqliteRouteStateStore::open(&descriptor).unwrap();
    open()
        .upsert_fact(&fact("test", "old"), FactSource::Override)
        .unwrap();
    let marks = |store: &SqliteRouteStateStore| {
        let mut rows: Vec<_> = store
            .get_facts()
            .unwrap()
            .into_iter()
            .filter(|fact| fact.provider_id == "test")
            .map(|fact| (fact.model_id, fact.variant, fact.named_only))
            .collect();
        rows.sort();
        rows
    };
    assert_eq!(marks(&open()), [("old".into(), None, false)]);

    let apply = |version, named_only| {
        open()
            .apply_fusiform_catalog(
                &[update("old", named_only), update("new", named_only)],
                FusiformCatalogCursor {
                    catalog_version: version,
                    resolved_at_ms: version,
                    trust_id: None,
                },
            )
            .unwrap();
    };
    apply(1, true);
    // An operator score edit or a new reasoning variant can't lift the mark.
    for variant in [None, Some("high")] {
        let edited = ModelFact {
            variant: variant.map(str::to_owned),
            ..fact("test", "new")
        };
        assert!(!edited.named_only);
        open().upsert_fact(&edited, FactSource::Override).unwrap();
    }
    let rows = |marked| {
        [
            ("new".into(), None, marked),
            ("new".into(), Some("high".into()), marked),
            ("old".into(), None, marked),
        ]
    };
    assert_eq!(marks(&open()), rows(true));
    let fingerprint = open().catalog_fingerprint().unwrap();
    apply(2, false);
    assert_eq!(marks(&open()), rows(false));
    assert_ne!(open().catalog_fingerprint().unwrap(), fingerprint);
}
