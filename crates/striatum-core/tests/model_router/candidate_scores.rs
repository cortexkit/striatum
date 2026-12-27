use super::*;

/// A decision lists every route of the catalog that isn't decommissioned, ordered
/// by key. Rows with the same key stay apart, in the order of the catalog.
#[test]
fn every_candidate_row_says_whether_its_exact_route_was_admitted() {
    let row = |model: &str, variant: Option<&str>, elo: f64| {
        fact(FactBuilder {
            provider_id: "p".into(),
            model_id: model.into(),
            variant: variant.map(str::to_owned),
            scores: scores(elo, 1_800.0, 60.0),
            ..Default::default()
        })
    };
    let mut withdrawn = row("withdrawn", None, 1_900.0);
    withdrawn.decommissioned = true;
    let mut ungraded = row("ungraded", None, 1_900.0);
    ungraded.score_provenance = ScoreProvenance::Unscored;
    let facts = vec![
        row("twice", Some("high"), 1_810.0),
        withdrawn,
        row("twice", Some("low"), 1_800.0),
        ungraded,
        row("twice", Some("high"), 1_805.0),
        row("full", None, 1_800.0),
        row("alone", None, 1_800.0),
    ];
    let mut request = input(facts, req(20.0, 0.0), Extra::default());
    let mut snapshot = ModelRouteStateSnapshot {
        now: 1_000.0,
        ..Default::default()
    };
    for (model, variant) in [("full", None), ("twice", Some("low"))] {
        snapshot.by_route.insert(
            striatum_core::RouteId::from_parts("p", model, variant).to_owned_id(),
            RouteRuntimeState {
                quota_exhausted_until: Some(2_000.0),
                ..Default::default()
            },
        );
    }
    request.runtime_snapshot = Some(snapshot);
    let selected = select_model_route(request).unwrap();
    let candidates: Vec<_> = selected
        .score
        .candidates
        .iter()
        .map(|row| (row.route_key.as_str(), row.elo, row.eligible))
        .collect();
    assert_eq!(
        candidates,
        [
            ("p/alone", 1_800.0, true),
            ("p/full", 1_800.0, false),
            ("p/twice/high", 1_810.0, true),
            ("p/twice/high", 1_805.0, true),
            ("p/twice/low", 1_800.0, false),
            ("p/ungraded", 1_900.0, false),
        ]
    );
}
