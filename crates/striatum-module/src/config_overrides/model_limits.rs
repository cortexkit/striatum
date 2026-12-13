use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, num::NonZeroU64};

const UNKNOWN_OUTPUT_TOKENS: u64 = 32_000;

#[derive(Debug, Default, Clone, Deserialize, Serialize, JsonSchema)]
pub(crate) struct ModelLimits {
    /// Apply these rules first to calls attributed to the named Alfonso.
    #[serde(default)]
    #[schemars(title = "Alfonso overrides")]
    alfonsos: BTreeMap<String, BTreeMap<String, ModelLimitRule>>,
    #[serde(flatten)]
    rules: BTreeMap<String, ModelLimitRule>,
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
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
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct TokenLimits {
    /// Cap the total context window in tokens for this workload.
    #[schemars(title = "Context tokens")]
    context_tokens: Option<NonZeroU64>,
    /// Cap generated output in tokens for this workload.
    #[schemars(title = "Output tokens")]
    output_tokens: Option<NonZeroU64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LimitSource<'a> {
    Catalog,
    Rule {
        key: &'a str,
        workload: Option<&'a str>,
        alfonso: Option<&'a str>,
    },
    Fallback,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ResolvedLimits<'a> {
    pub context_tokens: Option<u64>,
    pub context_source: LimitSource<'a>,
    pub output_tokens: u64,
    pub output_source: LimitSource<'a>,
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

    pub(crate) fn scoped(mut self, is_scoped: impl Fn(&str) -> bool) -> Self {
        self.alfonsos.clear();
        self.rules.retain(|key, rule| {
            let path = super::settings_shape::pointer("/model_limits", key);
            if !is_scoped(&format!("{path}/context_tokens")) {
                rule.context_tokens = None;
            }
            if !is_scoped(&format!("{path}/output_tokens")) {
                rule.output_tokens = None;
            }
            rule.workloads.retain(|consumer, limits| {
                let path = super::settings_shape::pointer(&format!("{path}/workloads"), consumer);
                if !is_scoped(&format!("{path}/context_tokens")) {
                    limits.context_tokens = None;
                }
                if !is_scoped(&format!("{path}/output_tokens")) {
                    limits.output_tokens = None;
                }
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
        let scoped = scoped
            .map(|settings| &settings.rules)
            .filter(|rules| !rules.is_empty());
        let mut context = None;
        let mut output = None;
        if !self.rules.is_empty()
            || scoped.is_some()
            || attributed.is_some_and(|(_, rules)| !rules.is_empty())
        {
            let model_key = format!("{provider}/{model}");
            let general = (None, &self.rules);
            for (alfonso, rules) in attributed
                .map(|(id, rules)| (Some(id.as_str()), rules))
                .into_iter()
                .chain([general])
            {
                for key in [model_key.as_str(), provider] {
                    let base = rules.get_key_value(key);
                    let overlay = scoped
                        .filter(|_| alfonso.is_none())
                        .and_then(|rules| rules.get_key_value(key));
                    let Some((key, _)) = overlay.or(base) else {
                        continue;
                    };
                    let base = base.map(|(_, rule)| rule);
                    let overlay = overlay.map(|(_, rule)| rule);
                    let mut fill = |values: (Option<NonZeroU64>, Option<NonZeroU64>), workload| {
                        let source = LimitSource::Rule {
                            key,
                            workload,
                            alfonso,
                        };
                        context = context.or(values.0.map(|value| (value.get(), source)));
                        output = output.or(values.1.map(|value| (value.get(), source)));
                    };
                    if [overlay, base]
                        .into_iter()
                        .flatten()
                        .any(|rule| !rule.workloads.is_empty())
                    {
                        let mut prefix = consumer;
                        loop {
                            let workload = |rule: Option<&'a ModelLimitRule>| {
                                rule.and_then(|rule| rule.workloads.get_key_value(prefix))
                            };
                            let base = workload(base);
                            let overlay = workload(overlay);
                            if let Some((name, _)) = overlay.or(base) {
                                for (_, values) in [overlay, base].into_iter().flatten() {
                                    fill(
                                        (values.context_tokens, values.output_tokens),
                                        Some(name.as_str()),
                                    );
                                }
                            }
                            let Some((parent, _)) = prefix.rsplit_once('.') else {
                                break;
                            };
                            prefix = parent;
                        }
                    }
                    for rule in [overlay, base].into_iter().flatten() {
                        fill((rule.context_tokens, rule.output_tokens), None);
                    }
                    if context.is_some() && output.is_some() {
                        break;
                    }
                }
                if context.is_some() && output.is_some() {
                    break;
                }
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
    // A window-sized output is a catalog placeholder, not a generation limit.
    let catalog_output =
        catalog_output.filter(|limit| catalog_context.is_none_or(|window| *limit < window));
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
            None => (
                UNKNOWN_OUTPUT_TOKENS.min(catalog_context.unwrap_or(u64::MAX)),
                LimitSource::Fallback,
            ),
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
