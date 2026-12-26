//! Usage accounting facts and independent speed observations.
//!
//! Usage and independent timing samples share route and variant attribution,
//! while keeping accounting completeness separate from speed eligibility.

use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use crate::{make_capacity_key, make_route_key, UsageObservation};

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeUsageFacts {
    /// A timing-only delivery: its counters never enter usage accounting.
    #[serde(
        default,
        rename = "speed_sample",
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub speed_sample: bool,
    #[serde(
        default,
        rename = "service_tier",
        skip_serializing_if = "Option::is_none"
    )]
    pub service_tier: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub speed: Option<String>,
    #[serde(rename = "messageID")]
    pub message_id: String,
    #[serde(rename = "providerID")]
    pub provider_id: String,
    #[serde(rename = "modelID")]
    pub model_id: String,
    #[serde(default)]
    pub variant: Option<String>,
    #[serde(default)]
    pub input_tokens: Option<f64>,
    #[serde(default)]
    pub output_tokens: f64,
    #[serde(default)]
    pub reasoning_tokens: Option<f64>,
    #[serde(default)]
    pub cached_read_tokens: Option<f64>,
    #[serde(default)]
    pub cache_write_tokens: Option<f64>,
    #[serde(default)]
    pub account_key: Option<String>,
    pub created_ms: f64,
    pub completed_ms: f64,
    /// Wall time the message spent inside tools: the UNION of its call
    /// intervals, which the producer computes because only it holds them.
    ///
    /// Deliberately NOT the older `toolDurationMs`, which carried the SUM of
    /// per-call durations under a name that read like elapsed time. Subtracting
    /// a sum overstated speed whenever calls overlapped and discarded the sample
    /// outright once the sum passed the message's own wall clock.
    /// The old spelling is not accepted: a pre-rename host sends no exclusion at
    /// all, so its samples understate speed for one restart window rather than
    /// overstating it indefinitely.
    #[serde(default)]
    pub tool_elapsed_ms: Option<f64>,
    /// The producer measured no model timing, so this is not a speed sample.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub untimed: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct VariantFact {
    pub provider_id: String,
    pub model_id: String,
    pub variant: Option<String>,
}

impl NativeUsageFacts {
    pub fn explicit_variant(&self) -> Option<&str> {
        self.variant
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
    }
}

fn resolved_usage_route(
    facts: &NativeUsageFacts,
    variants: &[VariantFact],
) -> Option<(String, String, String)> {
    let message_id = facts.message_id.trim();
    let provider_id = facts.provider_id.trim();
    let model_id = facts.model_id.trim();
    if message_id.is_empty() || provider_id.is_empty() || model_id.is_empty() {
        return None;
    }

    let capacity_key = make_capacity_key(provider_id, model_id);
    let mut variant = facts.explicit_variant().map(str::to_owned);
    if variant.is_none() {
        let observed = variants
            .iter()
            .filter(|fact| make_capacity_key(&fact.provider_id, &fact.model_id) == capacity_key)
            .map(|fact| fact.variant.clone().unwrap_or_default())
            .collect::<HashSet<_>>();
        if observed.len() > 1 {
            return None;
        }
        variant = observed
            .into_iter()
            .next()
            .filter(|value| !value.is_empty());
    }

    Some((
        message_id.to_string(),
        make_route_key(provider_id, model_id, variant.as_deref()),
        capacity_key,
    ))
}

fn usage_duration_ms(facts: &NativeUsageFacts) -> f64 {
    // Unknown timing cannot enter the speed population.
    if facts.untimed {
        return f64::NAN;
    }
    let wall_duration = facts.completed_ms - facts.created_ms;
    let tool_elapsed = facts.tool_elapsed_ms.unwrap_or(0.0);
    let duration_ms = wall_duration - tool_elapsed;
    if !wall_duration.is_finite()
        || !tool_elapsed.is_finite()
        || tool_elapsed < 0.0
        || !duration_ms.is_finite()
    {
        f64::NAN
    } else {
        duration_ms
    }
}

fn combined_output_tokens(facts: &NativeUsageFacts) -> f64 {
    let output_tokens = facts.output_tokens.floor();
    if facts.speed_sample && facts.output_tokens == 0.0 {
        return facts.reasoning_tokens.unwrap_or(0.0).floor().max(0.0);
    }
    if !facts.output_tokens.is_finite() || facts.output_tokens <= 0.0 || output_tokens <= 0.0 {
        return facts.output_tokens;
    }
    output_tokens + facts.reasoning_tokens.unwrap_or(0.0).floor().max(0.0)
}

pub fn build_usage_observation(
    facts: &NativeUsageFacts,
    variants: &[VariantFact],
) -> Option<UsageObservation> {
    let (message_id, route_key, capacity_key) = resolved_usage_route(facts, variants)?;
    Some(UsageObservation {
        id: message_id,
        route_key,
        capacity_key,
        provider_id: facts.provider_id.trim().to_string(),
        input_tokens: facts.input_tokens,
        output_tokens: combined_output_tokens(facts),
        reasoning_tokens: facts.reasoning_tokens,
        cached_read_tokens: facts.cached_read_tokens,
        cache_write_tokens: facts.cache_write_tokens,
        account_key: facts.account_key.clone(),
        observed_at: facts.completed_ms,
    })
}

/// Independent generation timing, stored outside the accounting history.
#[derive(Debug, Clone, PartialEq)]
pub struct SpeedSampleObservation {
    pub id: String,
    pub route_key: String,
    pub provider_id: String,
    pub model_id: String,
    pub variant: Option<String>,
    pub service_tier: Option<String>,
    pub speed: Option<String>,
    /// Combined visible and reasoning output, matching timed OpenCode assistant usage rows.
    pub output_tokens: f64,
    pub reasoning_tokens: Option<f64>,
    pub duration_ms: f64,
    pub observed_at: f64,
}

pub fn build_speed_sample_observation(
    facts: &NativeUsageFacts,
    variants: &[VariantFact],
) -> Option<SpeedSampleObservation> {
    if !facts.speed_sample {
        return None;
    }
    let (id, route_key, capacity_key) = resolved_usage_route(facts, variants)?;
    let output_tokens = combined_output_tokens(facts);
    let duration_ms = usage_duration_ms(facts);
    if !output_tokens.is_finite()
        || output_tokens <= 0.0
        || !duration_ms.is_finite()
        || duration_ms <= 0.0
    {
        return None;
    }
    let variant = route_key
        .strip_prefix(&format!("{capacity_key}/"))
        .map(str::to_owned);
    Some(SpeedSampleObservation {
        id,
        route_key,
        provider_id: facts.provider_id.trim().to_owned(),
        model_id: facts.model_id.trim().to_owned(),
        variant,
        service_tier: facts.service_tier.clone(),
        speed: facts.speed.clone(),
        output_tokens,
        reasoning_tokens: facts.reasoning_tokens,
        duration_ms,
        observed_at: facts.completed_ms,
    })
}

/// Provider words stay raw in storage. Only the ordinary served modes share
/// the standard/standard population used by OpenCode assistant messages; every other
/// pair remains distinct, including absence.
pub fn speed_sample_population<'a>(
    service_tier: Option<&'a str>,
    speed: Option<&'a str>,
) -> (Option<&'a str>, Option<&'a str>) {
    if matches!(service_tier, None | Some("default" | "standard"))
        && matches!(speed, None | Some("standard"))
    {
        (Some("standard"), Some("standard"))
    } else {
        (service_tier, speed)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn speed_sample_population_keeps_provider_words_and_standard_aliases() {
        use super::speed_sample_population;
        for tier in [None, Some("default"), Some("standard")] {
            for speed in [None, Some("standard")] {
                assert_eq!(
                    speed_sample_population(tier, speed),
                    (Some("standard"), Some("standard")),
                    "{tier:?}/{speed:?}"
                );
            }
        }
        for (tier, speed) in [
            (Some("priority"), None),
            (Some("flex"), None),
            (Some("batch"), None),
            (Some("standard"), Some("fast")),
            (Some("default"), Some("fast")),
            (None, Some("fast")),
            (Some(""), None),
            (Some("Default"), None),
            (Some("standard"), Some("")),
            (Some(" standard "), None),
        ] {
            assert_eq!(speed_sample_population(tier, speed), (tier, speed));
        }
    }
    use super::*;

    fn usage_facts(id: &str) -> NativeUsageFacts {
        NativeUsageFacts {
            message_id: id.into(),
            provider_id: "provider".into(),
            model_id: "model".into(),
            variant: Some("high".into()),
            output_tokens: 100.0,
            reasoning_tokens: Some(25.0),
            created_ms: 1_780_000_000_000.0,
            completed_ms: 1_780_000_002_000.0,
            ..Default::default()
        }
    }

    fn ambiguous_variants() -> Vec<VariantFact> {
        vec![
            VariantFact {
                provider_id: "provider".into(),
                model_id: "model".into(),
                variant: Some("low".into()),
            },
            VariantFact {
                provider_id: "provider".into(),
                model_id: "model".into(),
                variant: Some("high".into()),
            },
        ]
    }

    #[test]
    fn usage_builder_carries_every_available_profile_field() {
        let mut facts = usage_facts("profile");
        facts.input_tokens = Some(300.0);
        facts.cached_read_tokens = Some(200.0);
        facts.cache_write_tokens = Some(10.0);
        facts.account_key = Some("provider/primary".into());
        let observation = build_usage_observation(&facts, &[]).unwrap();

        assert_eq!(observation.input_tokens, Some(300.0));
        assert_eq!(observation.output_tokens, 125.0);
        assert_eq!(observation.reasoning_tokens, Some(25.0));
        assert_eq!(observation.cached_read_tokens, Some(200.0));
        assert_eq!(observation.cache_write_tokens, Some(10.0));
        assert_eq!(observation.account_key.as_deref(), Some("provider/primary"));
    }

    #[test]
    fn ambiguous_variant_builds_no_usage_row() {
        let mut facts = usage_facts("ambiguous");
        facts.variant = None;
        assert!(build_usage_observation(&facts, &ambiguous_variants()).is_none());
    }

    #[test]
    fn empty_provider_or_model_builds_no_usage_row() {
        for (provider_id, model_id) in [("", "model"), ("provider", "")] {
            let mut facts = usage_facts("missing-route-part");
            facts.provider_id = provider_id.into();
            facts.model_id = model_id.into();
            assert!(build_usage_observation(&facts, &[]).is_none());
        }
    }

    #[test]
    fn empty_message_id_with_constructible_route_builds_no_usage_row() {
        let facts = usage_facts("");
        assert!(build_usage_observation(&facts, &[]).is_none());
    }

    #[test]
    fn reasoning_heavy_usage_keeps_the_pre_migration_output_token_meaning() {
        let mut facts = usage_facts("reasoning-heavy");
        facts.output_tokens = 100.0;
        facts.reasoning_tokens = Some(80.0);
        let observation = build_usage_observation(&facts, &[]).unwrap();

        assert_eq!(observation.output_tokens.to_bits(), 180.0_f64.to_bits());
        assert_eq!(observation.reasoning_tokens, Some(80.0));
    }
}
