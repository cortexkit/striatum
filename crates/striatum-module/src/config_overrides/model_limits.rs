use cortexkit_role_routing::limits::{
    catalog_output_known, LimitFrom, LimitLevel, LimitSource as WireSource,
    ResolvedLimits as WireLimits, PLACEHOLDER_OUTPUT_TOKENS,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, num::NonZeroU64};
use subc_protocol::config::Layer;

#[derive(Debug, Default, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
pub(crate) struct ModelLimits {
    /// Apply these rules first to calls attributed to the named Alfonso.
    #[serde(default)]
    #[schemars(title = "Alfonso overrides")]
    alfonsos: BTreeMap<String, BTreeMap<String, ModelLimitRule>>,
    #[serde(flatten)]
    rules: BTreeMap<String, ModelLimitRule>,
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct ModelLimitRule {
    /// Cap the total context window in tokens without raising the catalog window.
    #[schemars(title = "Context tokens")]
    context_tokens: Option<NonZeroU64>,
    /// Cap generated output in tokens without raising a known catalog limit.
    #[schemars(title = "Output tokens")]
    output_tokens: Option<NonZeroU64>,
    /// Apply more specific limits to these consumers and their dotted descendants.
    #[serde(default)]
    #[schemars(title = "Workload overrides")]
    workloads: BTreeMap<String, TokenLimits>,
    #[serde(skip)]
    layers: LeafLayers,
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct TokenLimits {
    /// Cap the total context window in tokens for this workload.
    #[schemars(title = "Context tokens")]
    context_tokens: Option<NonZeroU64>,
    /// Cap generated output in tokens for this workload.
    #[schemars(title = "Output tokens")]
    output_tokens: Option<NonZeroU64>,
    #[serde(skip)]
    layers: LeafLayers,
}

#[derive(Debug, Default, Clone, Copy, PartialEq)]
struct LeafLayers {
    context: Option<ScopedLayer>,
    output: Option<ScopedLayer>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScopedLayer {
    Workspace,
    Project,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LimitSource<'a> {
    Catalog,
    Rule {
        key: &'a str,
        workload: Option<&'a str>,
        alfonso: Option<&'a str>,
        scoped_layer: Option<ScopedLayer>,
    },
    Fallback,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ResolvedLimits<'a> {
    pub context_tokens: Option<u64>,
    context_source: LimitSource<'a>,
    pub output_tokens: u64,
    output_source: LimitSource<'a>,
}

impl ResolvedLimits<'_> {
    pub(crate) fn known_output(&self) -> Option<u64> {
        (self.output_source != LimitSource::Fallback).then_some(self.output_tokens)
    }
}

impl From<ResolvedLimits<'_>> for WireLimits {
    fn from(limits: ResolvedLimits<'_>) -> Self {
        let mut wire =
            Self::new().with_output_tokens(limits.output_tokens, limits.output_source.wire());
        if let Some(context) = limits.context_tokens {
            wire = wire.with_context_tokens(context, limits.context_source.wire());
        }
        wire
    }
}

impl LimitSource<'_> {
    fn wire(self) -> WireSource {
        match self {
            Self::Catalog => WireSource::new(LimitFrom::Catalog),
            Self::Fallback => WireSource::new(LimitFrom::Fallback),
            Self::Rule {
                key,
                workload,
                alfonso,
                scoped_layer,
            } => {
                let level = match (alfonso, scoped_layer) {
                    (Some(_), _) => LimitLevel::Alfonso,
                    (_, Some(ScopedLayer::Workspace)) => LimitLevel::Workspace,
                    (_, Some(ScopedLayer::Project)) => LimitLevel::Project,
                    (_, None) => LimitLevel::Computer,
                };
                let mut source = WireSource::new(LimitFrom::Rule)
                    .with_level(level)
                    .with_key(key);
                if let Some(workload) = workload {
                    source = source.with_workload(workload);
                }
                source
            }
        }
    }
}

type RuleValue<'a> = (u64, LimitSource<'a>);

impl ModelLimits {
    pub(crate) fn validate(&self) -> Result<(), String> {
        fn nonblank(value: &str) -> bool {
            !value.is_empty() && !value.chars().any(char::is_whitespace)
        }
        fn validate_rules(
            path: &str,
            rules: &BTreeMap<String, ModelLimitRule>,
        ) -> Result<(), String> {
            for (key, rule) in rules {
                if key == "alfonsos"
                    || !nonblank(key)
                    || key
                        .split_once('/')
                        .is_some_and(|(provider, model)| provider.is_empty() || model.is_empty())
                {
                    return Err(format!(
                        "{path}: expected a provider or provider/model key, not {key:?}"
                    ));
                }
                for workload in rule.workloads.keys() {
                    if !workload.split('.').all(nonblank) {
                        return Err(format!(
                            "{path}.{key}.workloads: invalid dotted consumer name {workload:?}"
                        ));
                    }
                }
            }
            Ok(())
        }
        validate_rules("model_limits", &self.rules)?;
        for (alfonso, rules) in &self.alfonsos {
            if !nonblank(alfonso) {
                return Err(format!(
                    "model_limits.alfonsos: invalid Alfonso ID {alfonso:?}"
                ));
            }
            validate_rules(&format!("model_limits.alfonsos.{alfonso}"), rules)?;
        }
        Ok(())
    }

    pub(crate) fn scoped(mut self, source: impl Fn(&str) -> Option<Layer>) -> Self {
        let layer = |path: &str| match source(path) {
            Some(Layer::Workspace) => Some(ScopedLayer::Workspace),
            Some(Layer::Project) => Some(ScopedLayer::Project),
            _ => None,
        };
        let retain =
            |path: &str, context: &mut Option<NonZeroU64>, output: &mut Option<NonZeroU64>| {
                let layers = LeafLayers {
                    context: layer(&format!("{path}/context_tokens")),
                    output: layer(&format!("{path}/output_tokens")),
                };
                if layers.context.is_none() {
                    *context = None;
                }
                if layers.output.is_none() {
                    *output = None;
                }
                layers
            };
        self.alfonsos.clear();
        self.rules.retain(|key, rule| {
            let path = super::settings_shape::pointer("/model_limits", key);
            rule.layers = retain(&path, &mut rule.context_tokens, &mut rule.output_tokens);
            rule.workloads.retain(|consumer, limits| {
                let path = super::settings_shape::pointer(&format!("{path}/workloads"), consumer);
                limits.layers =
                    retain(&path, &mut limits.context_tokens, &mut limits.output_tokens);
                limits.context_tokens.is_some() || limits.output_tokens.is_some()
            });
            rule.context_tokens.is_some()
                || rule.output_tokens.is_some()
                || !rule.workloads.is_empty()
        });
        self
    }

    pub(crate) fn resolve<'a>(
        &'a self,
        provider: &str,
        model: &str,
        catalog_context: Option<u64>,
        catalog_output: Option<u64>,
        consumer: &str,
        alfonso: Option<&str>,
        scoped: Option<&'a ModelLimits>,
    ) -> ResolvedLimits<'a> {
        let attributed = alfonso.and_then(|id| self.alfonsos.get_key_value(id));
        // A provider rule at a higher level wins over a model rule at a lower
        // level. Each token limit can still fall through on its own.
        let levels = attributed
            .map(|(id, rules)| (Some(id.as_str()), None, rules))
            .into_iter()
            .chain(scoped.into_iter().flat_map(|settings| {
                [ScopedLayer::Project, ScopedLayer::Workspace]
                    .map(|layer| (None, Some(layer), &settings.rules))
            }))
            .chain([(None, None, &self.rules)])
            .filter(|(_, _, rules)| !rules.is_empty());
        let mut context = None;
        let mut output = None;
        let mut model_key = None;
        for (alfonso, layer, rules) in levels {
            let model_key = model_key.get_or_insert_with(|| format!("{provider}/{model}"));
            for (key, rule) in [model_key.as_str(), provider]
                .into_iter()
                .filter_map(|key| rules.get_key_value(key))
            {
                let mut fill = |values: (Option<NonZeroU64>, Option<NonZeroU64>),
                                workload,
                                layers: LeafLayers| {
                    let source = |scoped_layer| LimitSource::Rule {
                        key,
                        workload,
                        alfonso,
                        scoped_layer,
                    };
                    if layers.context == layer {
                        context = context.or(values.0.map(|value| (value.get(), source(layer))));
                    }
                    if layers.output == layer {
                        output = output.or(values.1.map(|value| (value.get(), source(layer))));
                    }
                };
                if !rule.workloads.is_empty() {
                    let mut prefix = consumer;
                    loop {
                        if let Some((name, values)) = rule.workloads.get_key_value(prefix) {
                            fill(
                                (values.context_tokens, values.output_tokens),
                                Some(name.as_str()),
                                values.layers,
                            );
                        }
                        let Some((parent, _)) = prefix.rsplit_once('.') else {
                            break;
                        };
                        prefix = parent;
                    }
                }
                fill((rule.context_tokens, rule.output_tokens), None, rule.layers);
                if context.is_some() && output.is_some() {
                    break;
                }
            }
            if context.is_some() && output.is_some() {
                break;
            }
        }
        resolve_catalog_limits(catalog_context, catalog_output, context, output)
    }
}

fn resolve_catalog_limits<'a>(
    catalog_context: Option<u64>,
    catalog_output: Option<u64>,
    context: Option<RuleValue<'a>>,
    output: Option<RuleValue<'a>>,
) -> ResolvedLimits<'a> {
    let catalog_output =
        catalog_output.filter(|_| catalog_output_known(catalog_output, catalog_context));
    let (context_tokens, context_source) = match context {
        Some((value, source)) if catalog_context.is_none_or(|window| value < window) => {
            (Some(value), source)
        }
        _ if catalog_context.is_some() => (catalog_context, LimitSource::Catalog),
        _ => (None, LimitSource::Fallback),
    };
    let (output_tokens, output_source) = match output {
        Some((value, source)) => match catalog_output.or(catalog_context) {
            Some(cap) if cap <= value => (cap, LimitSource::Catalog),
            _ => (value, source),
        },
        None => match catalog_output {
            Some(limit) => (limit, LimitSource::Catalog),
            None => (PLACEHOLDER_OUTPUT_TOKENS, LimitSource::Fallback),
        },
    };
    ResolvedLimits {
        context_tokens,
        context_source,
        output_tokens,
        output_source,
    }
}

#[cfg(test)]
#[path = "model_limits_tests.rs"]
mod tests;
