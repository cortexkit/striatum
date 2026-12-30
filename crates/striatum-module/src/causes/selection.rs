//! Facts established while selecting a route, not a result of running it.

use cortexkit_causes::{
    Cause, StaticCauseDefinition as Definition, StaticValueSpec, Value, ValueType,
};
use cortexkit_role_routing::errors::Refusal;

use super::{attach_to_fields, exact_time, local_cause, merge};

const PROVIDER: StaticValueSpec = StaticValueSpec::thing("provider", "provider").optional();
const WHEN: StaticValueSpec = StaticValueSpec::new("when", ValueType::Time).optional();
const DELAY: StaticValueSpec = StaticValueSpec::new("delay", ValueType::Duration).optional();

pub(crate) const PROVIDER_VERIFICATION: Definition = Definition::new(
    "provider_verification_required",
    "provider",
    "The AI service requires verification before this sign-in can be used.",
)
.with_values(&[PROVIDER]);
pub(crate) const QUOTA_EXHAUSTED: Definition = Definition::new(
    "quota_exhausted",
    "limit",
    "An account has reached its usage limit. Wait for a reset or choose another service.",
)
.with_values(&[PROVIDER, WHEN]);
pub(crate) const QUOTA_RESERVED: Definition = Definition::new(
    "quota_reserved",
    "settings",
    "The remaining quota is reserved. Review the reserve or wait for more quota.",
)
.with_values(&[PROVIDER]);
pub(crate) const CONCURRENT_LIMIT: Definition = Definition::new(
    "concurrent_limit",
    "limit",
    "All suitable places are in use. Wait for one to become free.",
)
.with_values(&[DELAY]);
pub(crate) const RESET_IN_PROGRESS: Definition = Definition::new(
    "reset_in_progress",
    "wait",
    "Usage Limits is applying a saved reset. Wait for the new reading.",
)
.with_values(&[PROVIDER]);
pub(crate) const PAID_NOT_ALLOWED: Definition = Definition::new(
    "paid_use_not_allowed", "permission",
    "Automatic paid use has not been allowed for a model that meets the request. Review the key’s automatic-use setting.",
).with_values(&[PROVIDER]);
pub(crate) const QUALITY_UNAVAILABLE: Definition = Definition::new(
    "quality_unavailable",
    "other",
    "No available model meets the task’s quality requirement.",
);
pub(crate) const REQUIRED_FEATURE: Definition = Definition::new(
    "required_feature_missing",
    "input",
    "No available model offers all the features this task needs.",
);
pub(crate) const PROMPT_TOO_LARGE: Definition = Definition::new(
    "prompt_too_large",
    "limit",
    "The available models do not have enough room for this request.",
);
pub(crate) const NO_SUITABLE_MODEL: Definition = Definition::new(
    "no_suitable_model",
    "other",
    "No available model can handle this task.",
);
pub(crate) const RUNNER_UNAVAILABLE: Definition = Definition::new(
    "runner_unavailable",
    "settings",
    "No allowed chat program can start this task with the required features.",
);
pub(crate) const MODEL_MISSING: Definition = Definition::new(
    "model_missing",
    "not_found",
    "The named model or service is not in the current list. Check the choice.",
)
.with_values(&[PROVIDER]);
pub(crate) const MODEL_RETIRED: Definition = Definition::new(
    "model_retired",
    "provider",
    "The provider stopped serving the model. Choose another one.",
)
.with_values(&[PROVIDER]);
pub(crate) const EFFORT_UNAVAILABLE: Definition = Definition::new(
    "effort_unavailable",
    "input",
    "The chosen model does not offer that reasoning effort.",
)
.with_values(&[PROVIDER]);
pub(crate) const MODEL_CHOICE_INVALID: Definition = Definition::new(
    "model_choice_invalid",
    "settings",
    "The requested model choice is invalid or unavailable. Check the model or the named choice.",
)
.with_values(&[StaticValueSpec::choice("field", &["pin", "pin_slot"]).optional()]);
pub(crate) const MODEL_PAUSED: Definition = Definition::new(
    "model_paused",
    "wait",
    "The model is paused after earlier failures. Wait or choose another one.",
)
.with_values(&[PROVIDER, DELAY]);
const MEDIA_KINDS: &[&str] = &[
    "transcribe",
    "stream_transcribe",
    "synthesize",
    "image",
    "video",
    "realtime",
];
pub(crate) const ENGINE_UNAVAILABLE: Definition = Definition::new(
    "engine_unavailable",
    "other",
    "No eligible engine can handle this request.",
)
.with_values(&[StaticValueSpec::choice("kind", MEDIA_KINDS).optional()]);
const TASK_MISSING: Definition = Definition::new(
    "task_missing",
    "not_found",
    "The task is not registered. Check that the program providing it is running.",
);
const TASK_NOT_ALLOWED: Definition = Definition::new(
    "task_not_allowed",
    "permission",
    "This program cannot act for the task it named.",
);
pub(crate) const PROJECT_PROVIDER_NOT_ALLOWED: Definition = Definition::new(
    "project_provider_not_allowed",
    "settings",
    "The project's delegated_providers in .cortexkit/striatum.jsonc does not allow this choice.",
)
.with_values(&[PROVIDER]);
pub(crate) const PROJECT_PROVIDER_RULE_UNUSABLE: Definition = Definition::new(
    "project_provider_rule_unusable",
    "settings",
    "The project's delegated_providers in .cortexkit/striatum.jsonc could not be applied.",
);

pub(crate) const DEFINITIONS: &[Definition] = &[
    PROVIDER_VERIFICATION,
    QUOTA_EXHAUSTED,
    QUOTA_RESERVED,
    CONCURRENT_LIMIT,
    RESET_IN_PROGRESS,
    PAID_NOT_ALLOWED,
    QUALITY_UNAVAILABLE,
    REQUIRED_FEATURE,
    PROMPT_TOO_LARGE,
    NO_SUITABLE_MODEL,
    RUNNER_UNAVAILABLE,
    MODEL_MISSING,
    MODEL_RETIRED,
    EFFORT_UNAVAILABLE,
    MODEL_CHOICE_INVALID,
    MODEL_PAUSED,
    ENGINE_UNAVAILABLE,
    TASK_MISSING,
    TASK_NOT_ALLOWED,
    PROJECT_PROVIDER_NOT_ALLOWED,
    PROJECT_PROVIDER_RULE_UNUSABLE,
];

pub(crate) fn engine_unavailable(kind: &str) -> Option<Cause> {
    // The engine protocol also accepts future kinds. Only names known to
    // the translation list can be used as choices in a sentence.
    let value = MEDIA_KINDS
        .contains(&kind)
        .then(|| ("kind", Value::choice(kind)));
    local_cause(&ENGINE_UNAVAILABLE, value)
}

pub(crate) fn task_admission(refusal: Refusal) -> Refusal {
    let definition = match refusal.code.as_str() {
        "unknown_consumer" => &TASK_MISSING,
        "consumer_not_owned" => &TASK_NOT_ALLOWED,
        _ => return refusal,
    };
    attach(refusal, local_cause(definition, []))
}

pub(crate) fn attach(mut refusal: Refusal, causes: impl IntoIterator<Item = Cause>) -> Refusal {
    attach_to_fields(&mut refusal.detail, merge(causes, None).as_ref());
    refusal
}

pub(crate) fn for_provider(definition: &Definition, provider: Option<&str>) -> Option<Cause> {
    with_optional(definition, provider, None)
}

pub(crate) fn quota_exhausted(
    provider: Option<&str>,
    when: Option<i64>,
    now: u64,
) -> Option<Cause> {
    let when = when
        .and_then(|ms| u64::try_from(ms).ok())
        .filter(|ms| *ms > now);
    with_optional(
        &QUOTA_EXHAUSTED,
        provider,
        when.and_then(exact_time).map(|v| (WHEN.name, v)),
    )
}

pub(crate) fn timed(
    definition: &Definition,
    provider: Option<&str>,
    deadline: Option<u64>,
    now: u64,
) -> Option<Cause> {
    let delay = deadline
        .and_then(|at| at.checked_sub(now))
        .filter(|ms| *ms > 0);
    let value = delay
        .filter(|ms| *ms <= cortexkit_causes::MAX_SAFE_INTEGER)
        .map(Value::duration);
    with_optional(definition, provider, value.map(|v| (DELAY.name, v)))
}

fn with_optional(
    definition: &Definition,
    provider: Option<&str>,
    value: Option<(&'static str, Value)>,
) -> Option<Cause> {
    let provider = provider.map(|provider| (PROVIDER.name, Value::thing(provider)));
    local_cause(definition, provider.into_iter().chain(value.clone()))
        .or_else(|| local_cause(definition, value))
}
