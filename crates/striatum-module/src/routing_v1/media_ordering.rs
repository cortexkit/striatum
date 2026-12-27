//! Explicit media identities bypass ranking, never admission or reachability.

use std::collections::HashSet;

use striatum_core::{model_identity::CapacityLookup, CapacityId};

use super::{engine_capacity, wire, EngineCandidate, EvalScore, FactNumber};

pub(super) fn entry<'a>(
    request: &wire::SelectEngineRequest,
    candidates: &'a [EngineCandidate<EvalScore, FactNumber>],
    declared_routes: &HashSet<CapacityId>,
    entry: &str,
) -> Option<&'a EngineCandidate<EvalScore, FactNumber>> {
    // Engines have no variants or slots. Request pins are also checked by the
    // contract parser, but settings pins and ladder entries need the same shape.
    if !cortexkit_role_routing::select::is_route_key(entry) {
        return None;
    }
    let capacity = CapacityId::from_legacy_key(entry)?;
    let declared = declared_routes.contains(&capacity as &dyn CapacityLookup);
    candidates.iter().find(|candidate| {
        engine_capacity(candidate) == capacity
            && candidate.selected.caller_local != declared
            && wire::select_engine(request, std::slice::from_ref(*candidate)).is_ok()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slash_in_model_does_not_match_a_declaration_with_different_parts() {
        let request = wire::parse_select_engine_request(&serde_json::json!({
            "consumer":"voice-notes", "kind":"transcribe",
            "privacy":"local_only", "requirements":{}
        }))
        .unwrap();
        let local = |provider: &str, model: &str| {
            wire::Engine::new(
                wire::Kind::Transcribe,
                provider.to_owned(),
                model.to_owned(),
                true,
                vec![],
                wire::LatencyClass::Interactive,
            )
        };
        let declaration = ("test-vendor/team", "small");
        let candidates = [
            EngineCandidate::new(
                "voice-module".to_owned(),
                local(declaration.0, declaration.1),
            ),
            EngineCandidate::caller_local(0, local("test-vendor", "team/small")),
        ];
        let declared_routes =
            HashSet::from([CapacityId::from_parts(declaration.0, declaration.1).to_owned_id()]);
        let chosen = entry(
            &request,
            &candidates,
            &declared_routes,
            "test-vendor/team/small",
        )
        .expect("the entry names the caller's full model");
        assert_eq!(chosen.engine.provider, "test-vendor");
        assert_eq!(chosen.engine.model, "team/small");
        assert!(chosen.selected.caller_local);
    }
}
