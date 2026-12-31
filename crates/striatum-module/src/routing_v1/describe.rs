//! `role.describe`: the role, its ops, the configured consumers and the
//! requirement members this provider reads.

use cortexkit_role_routing::capabilities::{
    CONSUMER_DESCRIPTIONS, SELECT_HARNESS_CAPABILITIES, SELECT_WORKLOAD,
};
use cortexkit_role_routing::describe::{ConsumerEntry, RoleDescribe};
use cortexkit_role_routing::errors::Refusal;
use serde_json::Value;

use super::{operator_config, Deps};

const ACCOUNT_CONTINUE_RESUME: &str = "account_continue_resume";

/// The optional routing/v1 groups this provider serves, listed in
/// `role.describe` as `capabilities` and passed to the select and account request
/// parsers, so declarations and accepted members agree. Harnesses come from
/// runner declarations.
pub(super) const CAPABILITIES: &[&str] = &[
    SELECT_HARNESS_CAPABILITIES,
    cortexkit_role_routing::capabilities::CONSUMER_DECLARATIONS,
    cortexkit_role_routing::capabilities::CONSUMER_PRIORITY,
    cortexkit_role_routing::capabilities::CONSUMER_TITLES,
    CONSUMER_DESCRIPTIONS,
    SELECT_WORKLOAD,
    cortexkit_role_routing::capabilities::SELECT_KIND,
    cortexkit_role_routing::capabilities::SELECT_MEDIA,
    cortexkit_role_routing::capabilities::MEDIA_OTHER_KEY,
    cortexkit_role_routing::capabilities::ACCOUNT_FOR_OTHER_KEY,
    cortexkit_role_routing::capabilities::SELECT_MEDIA_PREFERRED,
    cortexkit_role_routing::capabilities::SELECT_SEARCH,
    "select_engine",
    "engine_reports",
    "engine_evals",
    "select_panel",
    cortexkit_role_routing::capabilities::SELECT_PANEL_ESTIMATE,
    cortexkit_role_routing::capabilities::COST_NOTHING_EXTRA,
    "consumer_models",
    "media_choices",
    cortexkit_role_routing::capabilities::PINNABLE_MODELS,
    "explain",
    "budget_quote",
    "account_status",
    cortexkit_role_routing::capabilities::POOL_BLOCK,
    cortexkit_role_routing::capabilities::POOL_BLOCK_RUNNER,
    cortexkit_role_routing::capabilities::ACCOUNT_FOR_CARD,
    cortexkit_role_routing::capabilities::ACCOUNT_FIRST_STEP,
    cortexkit_role_routing::capabilities::ACCOUNT_RELEASE,
    "head_choices",
    "report_outcomes",
    cortexkit_role_routing::capabilities::REPORT_ATTEMPT_OUTCOMES,
    "report_usage_run_id",
    "select_pin_slot",
    cortexkit_role_routing::capabilities::SELECT_PIN_ORIGIN,
    "select_available_routes",
    cortexkit_role_routing::capabilities::SELECT_ELIGIBLE_ROUTES,
    "select_prefer_prompt_cache",
    "select_settings",
    cortexkit_role_routing::capabilities::SELECT_PRICE,
    cortexkit_role_routing::capabilities::RESOLVED_LIMITS,
    "observe_backoff",
    "observe_credential_refused",
    "observe_model_retired",
    cortexkit_role_routing::capabilities::ACCOUNT_OBSERVE_SUCCESS,
    cortexkit_role_routing::capabilities::SELECT_HARNESS,
    cortexkit_role_routing::capabilities::RUNNER_HARNESS_FACTS,
    cortexkit_role_routing::capabilities::DECISION_HARNESS,
    "select_hold_control",
    cortexkit_role_routing::capabilities::SELECT_PREFER,
    cortexkit_role_routing::capabilities::SELECT_EXCLUDE_PROVIDERS,
    cortexkit_role_routing::capabilities::SELECT_TASK_REF,
    "service_tier",
    "service_tier_settings",
    cortexkit_role_routing::capabilities::ACCOUNT_CONTINUE,
    cortexkit_role_routing::capabilities::ACCOUNT_CONTINUE_SIGNED_OUT,
    cortexkit_role_routing::capabilities::ACCOUNT_CONTINUE_BILLING,
    cortexkit_role_routing::capabilities::ACCOUNT_WARM_CREDENTIAL,
    cortexkit_role_routing::capabilities::ACCOUNT_HEAD_TURN,
    cortexkit_role_routing::capabilities::ACCOUNT_FORK_OF,
    ACCOUNT_CONTINUE_RESUME,
];

/// Advertisement and serving validation share the same list. Production always
/// borrows the advertised groups; candidate readers can only be enabled by tests.
pub(crate) fn capabilities() -> std::borrow::Cow<'static, [&'static str]> {
    #[cfg(test)]
    if let Ok(candidate) = CANDIDATE_CAPABILITIES.try_with(Clone::clone) {
        return std::borrow::Cow::Owned(candidate);
    }
    std::borrow::Cow::Borrowed(CAPABILITIES)
}

/// Historical replies predate the other-key and first-step groups. Check that
/// the live reply advertises them before comparing the historical fields.
#[cfg(test)]
pub(super) fn project_later_groups_for_history(groups: &mut Vec<Value>) {
    use cortexkit_role_routing::capabilities::{ACCOUNT_FIRST_STEP, ACCOUNT_FOR_OTHER_KEY};
    for later_group in [ACCOUNT_FOR_OTHER_KEY, ACCOUNT_FIRST_STEP] {
        let advertised = capabilities().contains(&later_group);
        let count = groups.iter().filter(|group| *group == later_group).count();
        assert_eq!(count, usize::from(advertised), "{groups:?}");
        groups.retain(|group| group != later_group);
    }
}

#[cfg(test)]
tokio::task_local! {
    static CANDIDATE_CAPABILITIES: Vec<&'static str>;
}

/// A task-local scope cannot change another request's groups, even when the
/// requests run on the same thread. Dropping the future also drops the override.
#[cfg(test)]
pub(super) async fn with_candidate_capabilities<T>(
    groups: &[&'static str],
    future: impl std::future::Future<Output = T>,
) -> T {
    let mut candidate = capabilities().into_owned();
    for group in groups {
        if !candidate.contains(group) {
            candidate.push(group);
        }
    }
    CANDIDATE_CAPABILITIES.scope(candidate, future).await
}

#[cfg(test)]
pub(super) async fn without_price<T>(future: impl std::future::Future<Output = T>) -> T {
    without_capability(cortexkit_role_routing::capabilities::SELECT_PRICE, future).await
}

/// Serve every advertised group except `group`, to pin what a router that
/// doesn't serve it answers.
#[cfg(test)]
pub(super) async fn without_capability<T>(
    group: &str,
    future: impl std::future::Future<Output = T>,
) -> T {
    let groups = capabilities()
        .iter()
        .copied()
        .filter(|served| *served != group)
        .collect();
    CANDIDATE_CAPABILITIES.scope(groups, future).await
}

/// Capture the test request's scope before dispatch moves it to another task
/// or the blocking pool. Unrelated requests keep their own capability list.
#[cfg(test)]
pub(crate) fn inherit_capabilities<F: std::future::Future>(
    future: F,
) -> impl std::future::Future<Output = F::Output> {
    let candidate = CANDIDATE_CAPABILITIES.try_with(Clone::clone).ok();
    let future =
        crate::fusiform_catalog::inherit_calls(super::engines::grade_observer::inherit(future));
    async move {
        match candidate {
            Some(candidate) => CANDIDATE_CAPABILITIES.scope(candidate, future).await,
            None => future.await,
        }
    }
}

/// Params are ignored: the role defines `{}` and no refusal for this op.
pub(super) fn describe(deps: &Deps<'_>) -> Result<Value, Refusal> {
    let config = operator_config(deps);
    let registry = super::consumers::effective(&config);
    let mut capabilities = capabilities();
    let serves_descriptions = capabilities.contains(&CONSUMER_DESCRIPTIONS);
    let consumers = registry
        .names()
        .into_iter()
        .map(|id| {
            // The contract flag describes a restriction, not whether a route
            // happens to have prices. Only explicit consumer policy sets it.
            let priced_only = config
                .consumer_policy(&id, &Default::default(), &registry.policies)
                .pay_per_token
                .unwrap_or(false);
            let mut entry = ConsumerEntry::new(id, priced_only);
            entry.title = registry.title(&entry.id).map(str::to_owned);
            if serves_descriptions {
                entry.description = registry.description(&entry.id).map(str::to_owned);
            }
            entry
        })
        .collect();
    // A `detail: true` select is answered with the selection's explanation
    // lines, rejections and score.
    if deps
        .quota_cache
        .lock()
        .ok()
        .is_some_and(|cache| cache.consumer.route_facts.ready(cache.consumer.attached))
    {
        capabilities
            .to_mut()
            .push(cortexkit_role_routing::capabilities::ROUTE_FACT_STREAM);
    }
    let mut describe = capabilities.iter().fold(
        RoleDescribe::new(consumers, true),
        |describe, capability| describe.with_capability(*capability),
    );
    if capabilities.contains(&cortexkit_role_routing::capabilities::SELECT_MEDIA) {
        // Advertise the handler's fixed wire kinds, even before any engine is
        // declared. Availability affects selection, not the supported protocol.
        describe.kinds = super::engines::MEDIA_KINDS
            .iter()
            .map(|kind| cortexkit_role_routing::placement::Kind::parse(kind))
            .collect();
        if capabilities.contains(&"select_search") {
            describe
                .kinds
                .push(cortexkit_role_routing::placement::Kind::Search);
        }
    }
    for &(op, group) in cortexkit_role_routing::capabilities::OP_GROUPS {
        if capabilities.contains(&group) && !describe.ops.iter().any(|name| name == op) {
            describe.ops.push(op.into());
        }
    }
    let mut value = serde_json::to_value(describe)
        .map_err(|error| super::provider_refusal("internal_error", error.to_string()))?;
    if let Some(fields) = value["requirement_fields"].as_array_mut() {
        fields.extend(
            cortexkit_role_routing::select::OPTIONAL_REQUIREMENT_FIELDS
                .iter()
                .copied()
                .filter(|field| match *field {
                    "workload" => capabilities.contains(&SELECT_WORKLOAD),
                    "harness_capabilities" => capabilities.contains(&SELECT_HARNESS_CAPABILITIES),
                    _ => true,
                })
                .map(|field| Value::String(field.into())),
        );
        if capabilities.contains(&"select_media") {
            fields.extend(
                cortexkit_role_routing::select_media::REQUIREMENT_FIELDS
                    .iter()
                    .map(|field| Value::String((*field).into())),
            );
        }
    }
    // Describe lists runner modules, not placements. Retain the first entry's
    // policy when several placements name the same module.
    let mut seen = std::collections::HashSet::new();
    let runners: Vec<_> = super::runners::effective(deps)
        .entries
        .into_iter()
        .filter(|runner| seen.insert(runner.policy.module.clone()))
        .map(|mut runner| {
            runner.policy.harness = None;
            runner
        })
        .collect();
    value["runners"] = serde_json::to_value(runners)
        .map_err(|error| super::provider_refusal("internal_error", error.to_string()))?;
    value["account_policies"] = config.effective_account_policies();
    Ok(value)
}
