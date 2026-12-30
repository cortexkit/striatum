use super::{measurements, wire, EngineCandidate, EvalScore, FactNumber, SelectMediaRequest};
use crate::fusiform_catalog::MediaOutputFacts;
use cortexkit_role_routing::errors::{PinUnavailableReason, Refusal};

/// Keep catalog fact names for unpinned diagnostics and request member names for pins.
pub(super) fn failed_output(
    request: &SelectMediaRequest,
    facts: Option<&MediaOutputFacts>,
) -> impl Iterator<Item = (&'static str, &'static str)> {
    let requirements = &request.requirements;
    // Input duration and caller-local declarations cannot supply catalog output facts.
    [
        (
            requirements.output_duration_ms.is_some_and(|duration| {
                facts
                    .and_then(|facts| facts.max_output_duration_ms)
                    .is_none_or(|limit| duration > limit)
            }),
            "output_duration_ms",
            "limit.output_duration_ms",
        ),
        (
            requirements.aspect_ratio.as_ref().is_some_and(|ratio| {
                facts
                    .and_then(|facts| facts.aspect_ratios.as_ref())
                    .is_none_or(|ratios| !ratios.contains(ratio))
            }),
            "aspect_ratio",
            "capability.aspect_ratios",
        ),
        (
            // Every engine can make a video without sound, so `false` asks nothing.
            requirements.audio == Some(true) && facts.and_then(|facts| facts.audio) != Some(true),
            "audio",
            "capability.output_audio",
        ),
    ]
    .into_iter()
    .filter_map(|(failed, member, fact)| failed.then_some((member, fact)))
}

pub(super) fn unmet(
    request: &wire::SelectEngineRequest,
    media: &SelectMediaRequest,
    candidate: &EngineCandidate<EvalScore, FactNumber>,
    output: Option<&MediaOutputFacts>,
    takes_words: bool,
    evaluations: &[measurements::EngineEvalRequest],
) -> Vec<&'static str> {
    let mut unmet: Vec<_> = failed_output(media, output)
        .map(|(member, _)| member)
        .collect();
    macro_rules! check_members {
        ($($member:ident),* $(,)?) => {$(
            if let Some(value) = &request.requirements.$member {
                let mut one = wire::EngineRequirements::default();
                one.$member = Some(value.clone());
                if !wire::meets_requirements(&candidate.engine, &one) {
                    unmet.push(stringify!($member));
                }
            }
        )*};
    }
    // Test each member with the shared matcher to preserve its language, MIME,
    // and latency matching rules even when multiple requirements fail.
    check_members!(
        language,
        voice,
        format,
        duration_ms,
        input_bytes,
        reference_formats,
        size,
        resolution,
        quality,
        latency_class,
    );
    if request.requirements.bias == Some(true) && !takes_words {
        unmet.push("bias");
    }
    if let Some(limit) = &media.requirements.metric_limit {
        // Check the pin's measurements independently of its other requirements.
        // The normal filter still chooses a comparable reference set for ranking.
        let mut floor = request.clone();
        floor.requirements = wire::EngineRequirements::default();
        floor.requirements.metric = Some(limit.metric.clone());
        let mut measured = candidate.clone();
        measurements::apply_evaluations(&floor, std::slice::from_mut(&mut measured), evaluations);
        if !limit.admits(measured.accuracy.map(EvalScore::get)) {
            unmet.push("metric_limit");
        }
    }
    unmet.sort_unstable();
    unmet
}

pub(super) fn pin_unavailable(pin: &str, unmet: &[&str]) -> Refusal {
    let mut refusal = Refusal::pin_unavailable(pin, PinUnavailableReason::NotAvailable, None);
    if !unmet.is_empty() {
        refusal
            .detail
            .insert("unmet".into(), serde_json::json!(unmet));
    }
    refusal
}
