use striatum_core::model_router::NAMED_ONLY_DETAIL;

use super::*;

#[test]
fn named_only_models_join_a_panel_only_through_an_explicit_roster() {
    let mut marked = fact("marked", 1900.0, Some("marked-lineage"));
    marked.named_only = true;
    let facts = vec![marked, fact("plain", 1500.0, Some("plain-lineage"))];
    let members = |panel: &striatum_core::SelectedPanel| -> Vec<String> {
        panel
            .members
            .iter()
            .map(|member| member.route_key.rsplit('/').next().unwrap().to_owned())
            .collect()
    };
    let automatic = select_panel(n_pick_input(
        facts.clone(),
        spec(2, 0.0, PanelDiversity::None),
    ))
    .unwrap();
    assert_eq!(members(&automatic), ["plain"]);
    let cause = automatic
        .rejected_causes
        .iter()
        .find(|cause| cause.model.ends_with("/marked"))
        .unwrap();
    assert_eq!(cause.reason, PanelCauseReason::ExcludedByOperator);
    assert_eq!(cause.detail.as_deref(), Some(NAMED_ONLY_DETAIL));

    let named = select_panel(panel_input(facts, spec(2, 0.0, PanelDiversity::None))).unwrap();
    assert_eq!(members(&named), ["marked", "plain"]);
}
