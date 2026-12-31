//! Closed operator policy shapes. Consumer admission and panel selection read
//! these values from the same immutable snapshot as the model overrides.

use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::BTreeMap;

pub(crate) const ATHENA_SYNTHESIZER_CONSUMER: &str = "prefrontal.athena.synthesizer";

/// Operator spelling of the contract's consumer scheduling classes.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PriorityClass {
    Interactive,
    Blocking,
    Worker,
    Background,
}

impl From<PriorityClass> for cortexkit_role_routing::declarations::ConsumerPriority {
    fn from(value: PriorityClass) -> Self {
        match value {
            PriorityClass::Interactive => Self::Interactive,
            PriorityClass::Blocking => Self::Blocking,
            PriorityClass::Worker => Self::Worker,
            PriorityClass::Background => Self::Background,
        }
    }
}

fn present_value<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

#[derive(Debug, Default, Clone, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct ExcludeGroups {
    pub all: Vec<String>,
    pub mason: Vec<String>,
    pub sidekick: Vec<String>,
    pub athena: Vec<String>,
    pub lab: Vec<String>,
    pub core: Vec<String>,
    pub codemode: Vec<String>,
    pub flow: Vec<String>,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Ranking {
    Iq,
    Eq,
    Cost,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ExtraRanking {
    Random,
    Iq,
    Eq,
    Cost,
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PanelPolicy {
    /// Number of leading models to select, from 1 to 8.
    #[schemars(range(min = 1, max = 8))]
    #[schemars(title = "Number of leading models")]
    pub top_k: u8,
    /// Rank the leading models by reasoning quality, collaboration quality, or cost.
    #[schemars(title = "Ranking for leading models")]
    pub by: Ranking,
    /// Number of additional models to select, from 0 to 8 minus the leading count.
    #[serde(default)]
    #[schemars(range(min = 0, max = 7))]
    #[schemars(title = "Number of additional models")]
    pub extra: u8,
    /// Choose how additional models are selected when the additional count is above zero.
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(title = "Selection of additional models")]
    pub extra_by: Option<ExtraRanking>,
    /// Set the lowest quality score that each model on the panel must have, or omit it to use the
    /// request's quality rules.
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(range(min = 0, max = 100))]
    #[schemars(title = "Lowest quality score of a panel's models")]
    pub floor: Option<u8>,
}

impl PanelPolicy {
    fn invalid(&self) -> Option<(&'static [&'static str], &'static str)> {
        let width_error = "top_k must be >= 1 and top_k + extra must be <= 8";
        if self.top_k == 0 {
            return Some((&["top_k"], width_error));
        }
        if u16::from(self.top_k) + u16::from(self.extra) > 8 {
            return Some((&["top_k", "extra"], width_error));
        }
        if self.extra > 0 && self.extra_by.is_none() {
            return Some((
                &["extra_by", "extra"],
                "extra_by is required when extra > 0",
            ));
        }
        if self.floor.is_some_and(|floor| floor > 100) {
            return Some((&["floor"], "floor must be an integer from 0 to 100"));
        }
        None
    }
}

#[derive(Debug, Default, Clone, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct PanelPolicies {
    /// Customize model selection for audit panels.
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(title = "Audit panel")]
    pub audit: Option<PanelPolicy>,
    /// Customize model selection for design review panels.
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(title = "Design review panel")]
    pub design_review: Option<PanelPolicy>,
    /// Customize model selection for diagnosis panels.
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(title = "Diagnosis panel")]
    pub diagnose: Option<PanelPolicy>,
    /// Customize model selection for evaluation panels.
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(title = "Evaluation panel")]
    pub evaluate: Option<PanelPolicy>,
    /// Customize model selection for explanation panels.
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(title = "Explanation panel")]
    pub explain: Option<PanelPolicy>,
    /// Customize model selection for specification panels.
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(title = "Specification panel")]
    pub spec: Option<PanelPolicy>,
    /// Customize model selection for lab panels.
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(title = "Lab panel")]
    pub lab: Option<PanelPolicy>,
}

impl PanelPolicies {
    pub(crate) fn validate(&self, mut report_paths: impl FnMut(Vec<String>)) -> Result<(), String> {
        for (class, policy) in [
            ("audit", &self.audit),
            ("design_review", &self.design_review),
            ("diagnose", &self.diagnose),
            ("evaluate", &self.evaluate),
            ("explain", &self.explain),
            ("spec", &self.spec),
            ("lab", &self.lab),
        ] {
            if let Some((fields, reason)) = policy.as_ref().and_then(PanelPolicy::invalid) {
                report_paths(
                    fields
                        .iter()
                        .map(|field| format!("/panels/{class}/{field}"))
                        .collect(),
                );
                return Err(format!("panels.{class}: {reason}"));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SynthesizerPin {
    /// Route to pin, written as provider/model.
    #[schemars(regex(pattern = r"^[^/\s]+/[^\s]+$"))]
    #[schemars(title = "Pinned model")]
    pub model: String,
    /// Optional named model variant. Omit to use the model's usual variant.
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(regex(pattern = r"\S"))]
    #[schemars(title = "Model variant")]
    pub variant: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LabPlannerPin {
    #[schemars(regex(pattern = r"^[^/\s]+/[^\s]+$"))]
    pub model: String,
}

#[derive(Debug, Default, Clone, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct Pins {
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "SynthesizerPin", !default)]
    pub synthesizer: Option<SynthesizerPin>,
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "LabPlannerPin", !default)]
    pub lab_planner: Option<LabPlannerPin>,
    // The Spec Campaigns V2 designer's model, requested on `route.select` as
    // the `spec_designer` pin slot. It has the synthesizer pin's shape: a
    // `provider/model` and an optional variant the designer then runs at.
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "SynthesizerPin", !default)]
    pub spec_designer: Option<SynthesizerPin>,
}

impl Pins {
    pub fn validate(&self) -> Result<(), String> {
        for (slot, model) in [
            (
                "synthesizer",
                self.synthesizer.as_ref().map(|pin| pin.model.as_str()),
            ),
            (
                "lab_planner",
                self.lab_planner.as_ref().map(|pin| pin.model.as_str()),
            ),
            (
                "spec_designer",
                self.spec_designer.as_ref().map(|pin| pin.model.as_str()),
            ),
        ] {
            if let Some(model) = model {
                if !model
                    .split_once('/')
                    .is_some_and(|(provider, model)| !provider.is_empty() && !model.is_empty())
                    || model.chars().any(char::is_whitespace)
                {
                    return Err(format!(
                        "model_routing.pins.{slot}.model must be provider/model"
                    ));
                }
            }
        }
        for (slot, pin) in [
            ("synthesizer", &self.synthesizer),
            ("spec_designer", &self.spec_designer),
        ] {
            if pin
                .as_ref()
                .and_then(|pin| pin.variant.as_ref())
                .is_some_and(|variant| variant.trim().is_empty())
            {
                return Err(format!(
                    "model_routing.pins.{slot}.variant must be non-empty"
                ));
            }
        }
        Ok(())
    }
}
impl ExcludeGroups {
    /// The exclusion list a consumer group names, or nothing when no group of
    /// that name exists. Looked up through the serialized field names so a
    /// group added to this struct is found without a second list to update.
    #[cfg(test)]
    pub fn named_group(&self, group: &str) -> Vec<String> {
        if group == "all" {
            return Vec::new();
        }
        serde_json::to_value(self)
            .ok()
            .and_then(|groups| groups.get(group).cloned())
            .and_then(|entries| serde_json::from_value(entries).ok())
            .unwrap_or_default()
    }
}
/// Configure a module that can run selected models; earlier runners are preferred when available.
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RunnerPolicy {
    /// Name of the module that runs the selected model.
    #[schemars(regex(pattern = r"^\S+$"))]
    #[schemars(title = "Runner module")]
    pub module: String,
    /// Use this entry only for one of the apps that the runner can run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(title = "App")]
    pub harness: Option<String>,
    /// Choose the providers, models, or variants this runner may use, or omit this setting to allow every route it supports.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(title = "Allowed routes")]
    pub routes: Option<Vec<String>>,
    /// Tools this runner can provide, named by capability tags.
    #[serde(default)]
    #[schemars(title = "Available tool capabilities")]
    pub tool_capabilities: Vec<String>,
    /// Require an available account credential before choosing this runner.
    #[serde(default)]
    #[schemars(title = "Require an account credential")]
    pub via_vault: bool,
}

fn dotted_prefix(prefix: &str, consumer: &str) -> bool {
    consumer == prefix
        || consumer
            .strip_prefix(prefix)
            .is_some_and(|tail| tail.starts_with('.'))
}

pub fn consumer_specificity(name: &str) -> usize {
    name.len()
}

pub fn consumer_entry<'a, T>(entries: &'a BTreeMap<String, T>, name: &str) -> Option<&'a T> {
    entries.get(name)
}

/// Match whole dotted segments, so children inherit their namespace's policy.
pub fn consumer_matches(prefix: &str, consumer: &str) -> bool {
    dotted_prefix(prefix, consumer)
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct EntityPolicy {
    /// Service speed to request for this provider or model. Omit to follow the broader routing policy.
    #[schemars(title = "Service speed")]
    pub service_tier: Option<crate::tier_settings::Tier>,
    /// Only these tasks and their subtasks can use it. Leave it out to keep the broader list.
    #[schemars(title = "Allowed tasks")]
    pub only_for: Option<Vec<String>>,
    /// These tasks and their subtasks can't use it. Leave it out to keep the broader list.
    #[schemars(title = "Blocked tasks")]
    pub not_for: Option<Vec<String>>,
    /// Require an explicitly named model instead of choosing it automatically. Omit to follow the provider or billing policy.
    #[schemars(title = "Require an explicitly named model")]
    pub pin_only: Option<bool>,
    /// These tasks and their subtasks may choose this provider or model automatically, although it
    /// otherwise has to be named.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(title = "Tasks that may choose it automatically")]
    pub automatic_for: Option<Vec<String>>,
    /// Only these tasks and their subtasks have to name the model.
    #[schemars(title = "Tasks that must name a model")]
    pub pin_only_for: Option<Vec<String>>,
    /// Set true for a flat-rate subscription or false for pay-per-use, overriding each key's own cost setting.
    #[schemars(title = "Treat as a flat-rate subscription")]
    pub subscription: Option<bool>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct ProviderPolicy {
    #[serde(flatten)]
    pub rules: EntityPolicy,
    /// Allow this provider to use cached prompts when available.
    #[schemars(title = "Allow prompt caching")]
    pub prompt_cache: Option<bool>,
    /// Divide the estimated cost of using a subscription by this number. Use a number greater than 0.
    #[schemars(title = "Subscription cost divisor")]
    pub subscription_multiplier: Option<f64>,
    /// Keeps this share of each account's weekly limit free for your chats, from 0 to 100.
    /// Background work whose model routing chooses doesn't start on an account that has no more
    /// than this left. Work that has already started may finish there, and a job that names its
    /// model may use the reserve, also when a Fonso named it.
    #[schemars(title = "Weekly reserve for your chats (%)")]
    pub keep_free_percent: Option<f64>,
    /// Count saved resets as extra room in the weekly limit, either always or only when Usage
    /// Limits can use one by itself to keep work going.
    #[schemars(title = "When to count saved resets")]
    pub banked_resets: BankedResets,
    /// Models this provider may serve. Omit to allow every model offered by the provider.
    #[schemars(title = "Allowed models")]
    pub models: Option<Vec<String>>,
    /// Account selection and spending rules that override the global account settings for this provider.
    #[schemars(title = "Account settings override")]
    pub accounts: ProviderAccountsPolicy,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum BankedResets {
    #[default]
    Automatic,
    Capacity,
}

/// Per-provider account controls. Metered fallback requires explicit opt-in.
#[derive(Debug, Clone, Default, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct ProviderAccountsPolicy {
    /// Allow this provider to use a pay-per-token account when its subscription accounts are unavailable, also when they only pause for a moment.
    #[schemars(title = "Allow pay-per-token fallback")]
    pub metered_fallback: bool,
    #[serde(flatten)]
    pub selection: DefaultAccountsPolicy,
}

/// Account controls that providers can inherit or override.
#[derive(Debug, Clone, Default, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct DefaultAccountsPolicy {
    /// How routing chooses which of your accounts serves each chat.
    #[schemars(title = "Account selection")]
    pub strategy: Option<String>,
    /// Fixed order uses this list for new chats and when a chat must change accounts.
    #[schemars(title = "Preferred account order")]
    pub order: Option<Vec<String>>,
    /// For the ordered strategy, whether your preferred account order is tried from the first account or from the last.
    #[schemars(title = "Main or fallback accounts first")]
    pub ordered: Option<String>,
    /// Prefer accounts that have at least this share of their limits left, from 0 to 100.
    #[schemars(title = "Prefer accounts with at least this left (%)")]
    pub soft_quota_remaining_percent: Option<f64>,
    /// Share that has to stay free in single limits of a plan.
    #[schemars(title = "Reserve per limit")]
    pub floors: Option<Vec<AccountPoolFloor>>,
    /// Share of each weekly limit that new chats leave free.
    #[schemars(
        title = "Weekly reserve, not for new chats (%)",
        range(min = 0, max = 100)
    )]
    pub weekly_reserve_percent: Option<f64>,
    /// Set the longest time a request may wait for an account.
    #[schemars(title = "Maximum wait for an account")]
    pub max_hold: Option<AccountDuration>,
    /// Wait for an account only when its limit resets within this time.
    #[schemars(title = "Longest time to wait for a limit's reset")]
    pub hold_when_reset_within: Option<AccountDuration>,
    /// This setting has no effect any more: an account whose limit has no known reset time is tried
    /// again after 15 minutes. You can remove it.
    #[schemars(
        title = "Retry delay when reset time is unknown (no longer used)",
        extend("deprecated" = true)
    )]
    pub unknown_reset_retry: Option<AccountDuration>,
    /// Allow requests to draw on the account's paid credits. When off, a chat that already uses
    /// them leaves the account at its next run, or waits for the plan's reset.
    #[schemars(title = "Allow paid credits")]
    pub paid_credits: Option<bool>,
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(transparent)]
pub struct AccountDuration(String);

impl AccountDuration {
    pub fn seconds(&self) -> Result<u64, String> {
        let text = &self.0;
        let (number, factor) = if let Some(number) = text.strip_suffix('s') {
            (number, 1)
        } else if let Some(number) = text.strip_suffix('m') {
            (number, 60)
        } else if let Some(number) = text.strip_suffix('h') {
            (number, 3600)
        } else {
            return Err("duration must use s, m or h".into());
        };
        number
            .parse::<u64>()
            .ok()
            .and_then(|number| number.checked_mul(factor))
            .ok_or_else(|| "duration must be a non-negative whole number of seconds".into())
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AccountPoolFloor {
    /// Name of the plan's limit. Give a name, a length, or both.
    #[schemars(title = "Name of the limit")]
    pub pool: Option<String>,
    /// Time after which the limit resets, in minutes, for example 300 for five hours. Give a
    /// length, a name, or both.
    #[schemars(title = "Limit resets after (minutes)")]
    pub window_minutes: Option<u32>,
    /// The model this reserve is for. Leave it out for every model that uses the limit.
    #[schemars(title = "Model that this reserve is for")]
    pub model: Option<String>,
    /// Share of the limit that has to stay free, from 0 to 100.
    #[schemars(title = "Reserve to keep (%)")]
    pub remaining_percent: f64,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ConsumerMode {
    Demand,
    Ladder,
}

#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BelowBarPolicy {
    #[default]
    BestEffort,
    Refuse,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProjectPolicy {
    /// In this project, always use provider/model or provider/model:variant. Requests are refused while it can't serve; remove the entry for ordinary selection.
    #[schemars(title = "Fixed model")]
    pub pin: String,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct ConsumerPolicy {
    /// Name of the workload this task belongs to. Omit when it does not declare a workload.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(title = "Workload name")]
    pub workload: Option<String>,
    /// Service speed to request for this task. Omit to follow the broader routing policy.
    #[schemars(title = "Service speed")]
    pub service_tier: Option<crate::tier_settings::Tier>,
    /// Service speed to request for particular model or provider IDs.
    #[schemars(title = "Service speeds by provider or model")]
    pub service_tiers: Option<BTreeMap<String, crate::tier_settings::Tier>>,
    /// Choose a model for each request or try models in the order listed.
    #[schemars(title = "Model selection method")]
    pub mode: Option<ConsumerMode>,
    /// Decline the request or try the best available model when none meets the quality target.
    #[schemars(title = "When no model meets the quality target")]
    pub below_bar: Option<BelowBarPolicy>,
    /// Routing tries these models from top to bottom and uses the first available one.
    #[schemars(title = "Model preference order")]
    pub ladder: Option<Vec<String>>,
    /// Internal provenance: only an operator-written ladder admits pin-only routes.
    #[serde(skip)]
    #[schemars(skip)]
    pub(crate) ladder_source: Option<ConsumerLadderSource>,
    /// Name of the preferred module that runs this task's models.
    #[schemars(title = "Preferred runner")]
    pub runner: Option<String>,
    /// Replace the list of runners for this task and its subtasks. An empty list disables all runners. Workspace and project settings can only narrow the list.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(title = "Runners for this task")]
    pub runners: Option<Vec<RunnerPolicy>>,
    /// Module responsible for this task. Leave it out to use the module that declares the task.
    #[schemars(title = "Responsible module")]
    pub owner: Option<String>,
    /// Limit this task to routes priced per token.
    #[schemars(title = "Only use pay-per-token routes")]
    pub pay_per_token: Option<bool>,
    /// Always use this model for this task, with an optional variant. Requests are refused while it
    /// can't serve.
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(title = "Fixed model")]
    pub pin: Option<SynthesizerPin>,
    /// Model preferences for this task in single projects.
    #[schemars(title = "Model preferences by project")]
    pub projects: BTreeMap<String, ProjectPolicy>,
    /// Minimum reasoning quality requested, from 0 to 100.
    #[schemars(range(min = 0, max = 100))]
    #[schemars(title = "Minimum reasoning level")]
    pub iq: Option<f64>,
    /// Minimum collaboration quality requested, from 0 to 100.
    #[schemars(range(min = 0, max = 100))]
    #[schemars(title = "Minimum judgment level")]
    pub eq: Option<f64>,
    /// Minimum context capacity in tokens.
    #[schemars(title = "Minimum context (tokens)")]
    pub context_tokens: Option<u64>,
    /// Minimum output capacity in tokens.
    #[schemars(title = "Minimum output capacity (tokens)")]
    pub max_output_tokens: Option<u64>,
    /// Tools the selected runner must provide, named by capability tags.
    #[schemars(title = "Required tool capabilities")]
    pub tool_capabilities: Option<Vec<String>>,
}

pub fn is_slot(name: &str) -> bool {
    slot_consumer(name).is_some()
}

/// The `route.select` consumer a pin slot is requested under, so the slot's
/// pin is judged by that consumer's `only_for` / `not_for` rules. Core asks for
/// the synthesizer pin and the Spec Campaigns designer's `spec_designer` slot as
/// prefrontal's Athena consumer, and `lab_planner` as its Lab consumer.
pub fn slot_consumer(slot: &str) -> Option<&'static str> {
    match slot {
        "synthesizer" | "spec_designer" => Some("prefrontal.athena"),
        "lab_planner" => Some("prefrontal.lab"),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConsumerLadderSource {
    OperatorSettings,
    Declaration,
    Request,
}

impl ConsumerPolicy {
    pub(crate) fn operator_ladder(&self) -> bool {
        self.mode == Some(ConsumerMode::Ladder)
            && self.ladder_source == Some(ConsumerLadderSource::OperatorSettings)
    }
}

/// Resolve each key independently, exhausting operator ancestors before looking
/// at the request or declaration. A more specific lower-priority source cannot
/// override an operator's parent entry.
pub fn resolve_consumer_policy(
    consumer: &str,
    operator: &BTreeMap<String, ConsumerPolicy>,
    request: &ConsumerPolicy,
    declared: &BTreeMap<String, ConsumerPolicy>,
) -> ConsumerPolicy {
    let mut result = serde_json::Map::new();
    if consumer_matches("prefrontal.mason", consumer) {
        result.insert("below_bar".into(), serde_json::json!("refuse"));
    }
    let mut ladder_source = None;
    let mut overlay = |entry: &ConsumerPolicy, source: ConsumerLadderSource| {
        if entry.ladder.is_some() {
            ladder_source = Some(source);
        }
        // Loaded legacy entries carry their expanded list and original module.
        // A child's own list must clear that module as well as replace the list.
        if entry.runners.is_some() {
            result.remove("runner");
        }
        for (key, value) in serde_json::to_value(entry).unwrap().as_object().unwrap() {
            if !value.is_null() && value != &serde_json::json!({}) {
                result.insert(key.clone(), value.clone());
            }
        }
    };
    for (source, is_operator) in [(declared, false), (operator, true)] {
        if is_operator {
            overlay(
                request,
                request
                    .ladder_source
                    .unwrap_or(ConsumerLadderSource::Request),
            );
        }
        let mut chain: Vec<_> = source
            .iter()
            .filter(|(name, _)| {
                (!is_slot(name) || consumer_matches(consumer, name))
                    && consumer_matches(name, consumer)
            })
            .collect();
        chain.sort_by_key(|(name, _)| consumer_specificity(name));
        for (_, entry) in chain {
            overlay(
                entry,
                if is_operator {
                    ConsumerLadderSource::OperatorSettings
                } else {
                    ConsumerLadderSource::Declaration
                },
            );
        }
    }
    let mut result: ConsumerPolicy =
        serde_json::from_value(serde_json::Value::Object(result)).unwrap();
    result.ladder_source = ladder_source;
    if let Some(pin) = &result.pin {
        result.mode = Some(ConsumerMode::Ladder);
        result.ladder = Some(vec![pin.variant.as_ref().map_or_else(
            || pin.model.clone(),
            |variant| format!("{}:{variant}", pin.model),
        )]);
    }
    result
}
