use crate::account_selection::ClassContext;
use crate::config_overrides::LiveConfig;
use striatum_core::ModelFact;

pub(super) fn use_priced_windows(
    facts: &mut [ModelFact],
    classes: Option<&ClassContext>,
    live_config: &LiveConfig,
) {
    let Some(catalog) = classes.map(|classes| &classes.credentials.billing_catalog) else {
        return;
    };
    live_config.apply_plane_context_windows(facts, |fact| {
        let plane = fact.billing_plane.as_ref()?;
        // The priced plane names the catalog provider, even for a route that
        // borrows its model facts from another provider. A missing plane limit
        // leaves the ordinary window in place.
        let model = format!("{}/{}", plane.provider_id, fact.model_id);
        catalog
            .context_window(&model, &plane.auth_method)
            .map(|window| window as f64)
    });
}
