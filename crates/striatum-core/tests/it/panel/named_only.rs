use striatum_core::model_router::NAMED_ONLY_DETAIL;

use super::*;

#[test]
fn named_only_models_never_join_a_panel() {
    let mut marked = fact("marked", 1900.0, Some("marked-lineage"));
    marked.named_only = true;
    let facts = vec![marked, fact("plain", 1500.0, Some("plain-lineage"))];
    let panel = select_panel(panel_input(facts)).unwrap();
    assert_eq!(panel.members.len(), 1);
    assert_eq!(panel.members[0].legacy_route_key(), "p/plain");
    let cause = panel
        .rejected_causes
        .iter()
        .find(|cause| cause.subject.legacy_model().ends_with("/marked"))
        .unwrap();
    assert_eq!(cause.reason, PanelCauseReason::ExcludedByOperator);
    assert_eq!(cause.detail.as_deref(), Some(NAMED_ONLY_DETAIL));
}
