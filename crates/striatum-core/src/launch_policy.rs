//! Routing policy resolution shared by the route-selection paths.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde::{Deserialize, Serialize};

use crate::provider_model_spec::CompiledSpecs;

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelRoutingPolicyInput {
    /// Routes this policy keeps out of automatic choice. Every automatic selection
    /// merges the operator's list with the caller's as a UNION: the two lists are
    /// resolved independently and the results OR-ed, so a negation here
    /// ("-anthropic") can only cancel an entry in the SAME list. A caller can add
    /// an exclusion; it can never lift one the operator wrote. A selection that
    /// names its model does not apply the operator's list.
    #[serde(default)]
    pub exclude: Vec<String>,
    #[serde(default)]
    pub subscription: Vec<String>,
}

/// Immutable rule tables and their wire/explanation strings, built together.
#[derive(Debug, Clone, Default)]
pub struct CompiledRoutingPolicy {
    pub input: ModelRoutingPolicyInput,
    pub exclusion: CompiledSpecs,
    pub subscription: CompiledSpecs,
}

impl CompiledRoutingPolicy {
    pub fn compile(input: ModelRoutingPolicyInput) -> Self {
        Self {
            exclusion: CompiledSpecs::compile(&input.exclude),
            subscription: CompiledSpecs::compile(&input.subscription),
            input,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedRoutingPolicy {
    pub available_models: Vec<String>,
    pub subscription_keys: Vec<String>,
    pub connected_model_count: usize,
}

/// Apply exclusion and subscription policy to raw connected-model and auth facts.
/// The output is deterministic so it can be returned as selection provenance.
///
/// `operator` is the machine owner's standing policy, read from the user-global
/// config by whoever serves the selection; `caller` is the per-call policy a
/// client attached to its own request. The operator policy is the BASELINE: it is
/// a required argument rather than an option so no selection path can reach the
/// scorer without it (a selection that silently saw an empty fence is the exact
/// defect this signature exists to make impossible).
pub fn resolve_routing_policy(
    available_models: impl IntoIterator<Item = String>,
    operator: &ModelRoutingPolicyInput,
    caller: &ModelRoutingPolicyInput,
    provider_auth_types: &HashMap<String, String>,
) -> ResolvedRoutingPolicy {
    // Compatibility wrapper compiles per call; request paths must use the compiled resolver.
    resolve_routing_policy_with_catalog_targets(
        available_models,
        operator,
        caller,
        provider_auth_types,
        &BTreeMap::new(),
    )
}

/// [`resolve_routing_policy`] for a selection that knows which providers
/// resolved to another provider's catalog rows (`catalog_targets`, resolved
/// provider to catalog provider, from
/// [`crate::score_alias::resolve_catalog_targets`]). A resolved provider is
/// never subscription-covered: it borrows the catalog provider's rows but bills
/// its own credential, so a subscription the catalog provider has must not
/// price it as quota.
pub fn resolve_routing_policy_with_catalog_targets(
    available_models: impl IntoIterator<Item = String>,
    operator: &ModelRoutingPolicyInput,
    caller: &ModelRoutingPolicyInput,
    provider_auth_types: &HashMap<String, String>,
    catalog_targets: &BTreeMap<String, String>,
) -> ResolvedRoutingPolicy {
    // Compatibility wrapper compiles per call; request paths must use the compiled resolver.
    resolve_compiled_routing_policy(
        available_models,
        &CompiledRoutingPolicy::compile(operator.clone()),
        caller,
        provider_auth_types,
        catalog_targets,
        true,
    )
}

pub fn resolve_compiled_routing_policy(
    available_models: impl IntoIterator<Item = String>,
    operator: &CompiledRoutingPolicy,
    caller: &ModelRoutingPolicyInput,
    provider_auth_types: &HashMap<String, String>,
    catalog_targets: &BTreeMap<String, String>,
    apply_operator_exclusion: bool,
) -> ResolvedRoutingPolicy {
    let connected: HashSet<String> = available_models.into_iter().collect();
    let connected_model_count = connected.len();
    let caller_exclusion = CompiledSpecs::compile(&caller.exclude);
    let filtered = connected.into_iter().filter(|key| {
        !(apply_operator_exclusion && operator.exclusion.resolve(key, false))
            && !caller_exclusion.resolve(key, false)
    });

    // Subscription specs are additive rather than a fence, so caller entries
    // follow the operator's and refine them for this call.
    let combined = (!caller.subscription.is_empty()).then(|| {
        let mut entries = operator.input.subscription.clone();
        entries.extend(caller.subscription.iter().cloned());
        CompiledSpecs::compile(&entries)
    });
    let subscription_specs = combined.as_ref().unwrap_or(&operator.subscription);

    let mut available_models = filtered.into_iter().collect::<Vec<_>>();
    available_models.sort();
    let subscription_keys = available_models
        .iter()
        .filter(|key| {
            settings_cover_subscription(
                key,
                subscription_specs,
                provider_auth_types,
                catalog_targets,
            )
        })
        .cloned()
        .collect();

    ResolvedRoutingPolicy {
        available_models,
        subscription_keys,
        connected_model_count,
    }
}

fn settings_cover_subscription(
    key: &str,
    subscription: &CompiledSpecs,
    provider_auth_types: &HashMap<String, String>,
    catalog_targets: &BTreeMap<String, String>,
) -> bool {
    let provider = key.split('/').next().unwrap_or(key);
    // A provider that borrows catalog rows bills its own metered credential.
    !catalog_targets.contains_key(provider)
        && subscription.resolve(
            key,
            provider_auth_types
                .get(provider)
                .is_some_and(|kind| kind == "oauth"),
        )
}

/// Apply standing settings to each catalog row's legacy spelling, retaining
/// coverage under the identity of that row, not under its spelling.
pub fn catalog_subscription_routes<'a>(
    routes: impl IntoIterator<Item = crate::RouteId<&'a str>>,
    policy: &CompiledRoutingPolicy,
    provider_auth_types: &HashMap<String, String>,
    catalog_targets: &BTreeMap<String, String>,
) -> crate::RouteSet {
    routes
        .into_iter()
        .filter(|route| {
            let key = route.legacy_route_key();
            !policy.exclusion.resolve(&key, false)
                && settings_cover_subscription(
                    &key,
                    &policy.subscription,
                    provider_auth_types,
                    catalog_targets,
                )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn auth_types() -> HashMap<String, String> {
        [
            ("anthropic", "oauth"),
            ("openai", "oauth"),
            ("xai", "oauth"),
            ("google", "oauth"),
            ("opencode-go", "api"),
            ("fireworks-ai", "api"),
            ("deepseek", "api"),
        ]
        .into_iter()
        .map(|(provider, kind)| (provider.to_string(), kind.to_string()))
        .collect()
    }

    fn resolve(keys: &[&str], policy: ModelRoutingPolicyInput) -> ResolvedRoutingPolicy {
        resolve_routing_policy(
            keys.iter().map(|key| (*key).to_string()),
            &ModelRoutingPolicyInput::default(),
            &policy,
            &auth_types(),
        )
    }

    fn resolve_with_operator(
        keys: &[&str],
        operator: ModelRoutingPolicyInput,
        caller: ModelRoutingPolicyInput,
    ) -> ResolvedRoutingPolicy {
        resolve_routing_policy(
            keys.iter().map(|key| (*key).to_string()),
            &operator,
            &caller,
            &auth_types(),
        )
    }

    #[test]
    fn only_oauth_is_subscription_without_configuration() {
        let resolved = resolve(
            &[
                "anthropic/claude-opus-4-8",
                "xai/grok-4.3",
                "google/antigravity-gemini-3.5-flash",
                "opencode-go/qwen3.7-max",
                "deepseek/deepseek-v4-flash",
            ],
            ModelRoutingPolicyInput::default(),
        );
        assert_eq!(
            resolved.subscription_keys,
            vec![
                "anthropic/claude-opus-4-8",
                "google/antigravity-gemini-3.5-flash",
                "xai/grok-4.3",
            ]
        );
    }

    #[test]
    fn missing_auth_data_leaves_only_configured_subscriptions() {
        let resolved = resolve_routing_policy(
            [
                "anthropic/claude-opus-4-8".to_string(),
                "opencode-go/qwen3.7-max".to_string(),
            ],
            &ModelRoutingPolicyInput {
                subscription: vec!["opencode-go".into()],
                ..Default::default()
            },
            &ModelRoutingPolicyInput::default(),
            &HashMap::new(),
        );
        assert_eq!(resolved.subscription_keys, vec!["opencode-go/qwen3.7-max"]);
    }

    #[test]
    fn user_subscription_specs_override_configured_and_oauth_defaults() {
        let resolved = resolve(
            &[
                "anthropic/claude-opus-4-8",
                "fireworks-ai/llama",
                "opencode-go/qwen3.7-max",
                "opencode-go/some-metered-model",
            ],
            ModelRoutingPolicyInput {
                subscription: vec![
                    "-anthropic".into(),
                    "fireworks-ai".into(),
                    "opencode-go".into(),
                    "-opencode-go/some-metered-model".into(),
                ],
                ..ModelRoutingPolicyInput::default()
            },
        );
        assert_eq!(
            resolved.subscription_keys,
            vec!["fireworks-ai/llama", "opencode-go/qwen3.7-max"]
        );
    }

    #[test]
    fn exclusion_policy_filters_connected_models_before_classification() {
        let resolved = resolve(
            &[
                "openai/gpt-5.5",
                "opencode-go/deepseek-v4-flash",
                "opencode-go/minimax-m2.5",
            ],
            ModelRoutingPolicyInput {
                exclude: vec!["openai/gpt-5.5".into()],
                subscription: vec![
                    "opencode-go".into(),
                    "-opencode-go/deepseek-v4-flash".into(),
                ],
                ..ModelRoutingPolicyInput::default()
            },
        );
        assert_eq!(
            resolved.available_models,
            vec!["opencode-go/deepseek-v4-flash", "opencode-go/minimax-m2.5"]
        );
        assert_eq!(resolved.subscription_keys, vec!["opencode-go/minimax-m2.5"]);
        assert_eq!(resolved.connected_model_count, 3);
    }

    #[test]
    fn operator_policy_is_the_baseline_a_caller_cannot_lift() {
        // An EMPTY caller policy is the module-side shape that used to see no fence
        // at all: every selection originating inside the daemon sent no policy, so
        // the operator's exclude list never reached the router.
        let baseline = resolve_with_operator(
            &["anthropic/claude-opus-4-8", "openai/gpt-5.5"],
            ModelRoutingPolicyInput {
                exclude: vec!["anthropic".into()],
                ..ModelRoutingPolicyInput::default()
            },
            ModelRoutingPolicyInput::default(),
        );
        assert_eq!(baseline.available_models, vec!["openai/gpt-5.5"]);

        // A caller negation of an operator entry does not lift it.
        let negated = resolve_with_operator(
            &["anthropic/claude-opus-4-8", "openai/gpt-5.5"],
            ModelRoutingPolicyInput {
                exclude: vec!["anthropic".into()],
                ..ModelRoutingPolicyInput::default()
            },
            ModelRoutingPolicyInput {
                exclude: vec!["-anthropic".into()],
                ..ModelRoutingPolicyInput::default()
            },
        );
        assert_eq!(negated.available_models, vec!["openai/gpt-5.5"]);

        // The caller may still ADD an exclusion of its own.
        let widened = resolve_with_operator(
            &["anthropic/claude-opus-4-8", "openai/gpt-5.5"],
            ModelRoutingPolicyInput {
                exclude: vec!["anthropic".into()],
                ..ModelRoutingPolicyInput::default()
            },
            ModelRoutingPolicyInput {
                exclude: vec!["openai".into()],
                ..ModelRoutingPolicyInput::default()
            },
        );
        assert!(widened.available_models.is_empty());
        assert_eq!(widened.connected_model_count, 2);

        // Operator and caller subscription specs are merged.
        let merged = resolve_with_operator(
            &["fireworks-ai/llama", "openai/gpt-5.5"],
            ModelRoutingPolicyInput {
                subscription: vec!["fireworks-ai".into()],
                ..ModelRoutingPolicyInput::default()
            },
            ModelRoutingPolicyInput {
                ..ModelRoutingPolicyInput::default()
            },
        );
        assert!(merged
            .subscription_keys
            .contains(&"fireworks-ai/llama".to_string()));
    }

    #[test]
    fn a_resolved_provider_is_never_subscription_covered() {
        let keys = ["anthropic/claude-opus-4-1", "platform/claude-opus-4-1"];
        let operator = ModelRoutingPolicyInput {
            subscription: vec!["platform".into()],
            ..ModelRoutingPolicyInput::default()
        };
        let mut auth = auth_types();
        auth.insert("platform".into(), "oauth".into());
        let targets = BTreeMap::from([("platform".to_string(), "anthropic".to_string())]);
        let resolved = resolve_routing_policy_with_catalog_targets(
            keys.iter().map(|key| (*key).to_string()),
            &operator,
            &ModelRoutingPolicyInput::default(),
            &auth,
            &targets,
        );
        assert_eq!(
            resolved.subscription_keys,
            vec!["anthropic/claude-opus-4-1"]
        );
        // Without a catalog target the provider is judged on its own id.
        let unresolved = resolve_routing_policy(
            keys.iter().map(|key| (*key).to_string()),
            &operator,
            &ModelRoutingPolicyInput::default(),
            &auth,
        );
        assert_eq!(unresolved.subscription_keys, keys);
    }
}
